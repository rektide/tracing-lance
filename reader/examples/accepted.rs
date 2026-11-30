//! `cargo run -p tracing-lance-reader --example accepted -- DATASET SOURCE_ID STATE_DIR`
//!
//! Use an existing private consumer directory outside the dataset, with one
//! process accessing it at a time. Each invocation handles at most three more
//! rows per run. The example's idempotent effect is a durable, empty receipt
//! file per occurrence. It writes no row payloads. A real sink can instead
//! commit its effect and the advance together in one transaction.

use std::{
    collections::BTreeMap,
    env,
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    thread,
};
use tracing_lance_reader::{Advance, Bookmark, MAX_BOOK_BYTES, Mode, Reader, SourceId, Step};

fn restore(state: &Path, source: SourceId) -> Result<Bookmark, Box<dyn Error>> {
    let file = match File::open(state.join("accepted.book")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Bookmark::empty(source)),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(MAX_BOOK_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    Ok(std::str::from_utf8(&bytes)?.parse()?)
}

fn checkpoint(state: &Path, directory: &File, book: &Bookmark) -> io::Result<()> {
    let temporary = state.join("accepted.book.new");
    let mut file = OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&temporary)?;
    write!(file, "{book}")?; // exactly the canonical bytes
    file.sync_all()?;
    fs::rename(temporary, state.join("accepted.book"))?;
    directory.sync_all()
}

fn handle(state: &Path, directory: &File, advance: Advance) -> io::Result<()> {
    let path = state.join(format!(
        "handled-{}-{}-{}",
        advance.source_id, advance.occurrence.capture_id, advance.occurrence.producer_seq
    ));
    let receipt = match OpenOptions::new().write(true).create_new(true).mode(0o600).open(&path) {
        Ok(file) => file,
        // A prior process may have committed this effect without saving its
        // book. The receipt name itself is the effect, with no separate body.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => File::open(path)?,
        Err(error) => return Err(error),
    };
    receipt.sync_all()?;
    directory.sync_all()
}

fn main() -> Result<(), Box<dyn Error>> {
    let [dataset, source, state] = env::args_os()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| "expected DATASET SOURCE_ID STATE_DIR")?;
    let source: SourceId = source.to_str().ok_or("source ID must be UTF-8")?.parse()?;
    let dataset = fs::canonicalize(dataset)?;
    let state = fs::canonicalize(state)?;
    if state.starts_with(&dataset) || !state.is_dir() {
        return Err("state must be a private directory outside the dataset".into());
    }
    let directory = File::open(&state)?;
    let mut book = restore(&state, source)?;
    let mut reader = Reader::open(&dataset, source, &book, Mode::Once)?;
    let mut counts = BTreeMap::new();
    loop {
        match reader.step()? {
            Step::Rows(page) => {
                for record in page {
                    let count = counts.entry(record.advance.occurrence.capture_id).or_insert(0);
                    if *count >= 3 {
                        continue; // offered siblings do not enter the book
                    }
                    handle(&state, &directory, record.advance)?;
                    book.accept(record.advance)?;
                    *count += 1;
                }
            }
            Step::Progress => {}
            Step::Idle(wait) => thread::sleep(wait),
            Step::RunFailed(issue) => eprintln!("{issue}"),
            Step::Done => break,
            Step::Partial => return Err("partial replay; nothing newly checkpointed".into()),
        }
    }
    // Checkpoint only after acceptance; a crash before this point may replay
    // unsaved advances, which the receipts deduplicate by occurrence key.
    checkpoint(&state, &directory, &book)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_lance_reader::Occurrence;

    #[test]
    fn unsaved_effect_replays_and_checkpoint_restores_only_the_accepted_prefix() {
        let tmp = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/tmp");
        fs::create_dir_all(&tmp).unwrap();
        let state = tempfile::tempdir_in(tmp).unwrap();
        let directory = File::open(state.path()).unwrap();
        let source: SourceId = "64042832-9701-4907-80fa-3c3b89c8518b".parse().unwrap();
        let capture_id = "b1032134-fc7e-4aff-9cc3-9c89d36126f8".parse().unwrap();
        let advance = |seq: u64| Advance {
            source_id: source,
            occurrence: Occurrence {
                capture_id,
                producer_seq: seq.try_into().unwrap(),
            },
        };
        handle(state.path(), &directory, advance(1)).unwrap(); // crash before checkpoint
        let mut book = restore(state.path(), source).unwrap();
        assert_eq!(book, Bookmark::empty(source));
        handle(state.path(), &directory, advance(1)).unwrap(); // idempotent replay
        book.accept(advance(1)).unwrap();
        checkpoint(state.path(), &directory, &book).unwrap();

        assert_eq!(
            fs::read_to_string(state.path().join("accepted.book")).unwrap(),
            format!("tlb1:{source}:{capture_id}=1")
        );
        assert_eq!(restore(state.path(), source).unwrap(), book);
        assert_eq!(fs::read_dir(state.path()).unwrap().count(), 2); // one book, one receipt, no offered sibling
    }
}
