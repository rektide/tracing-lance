use std::{collections::BTreeMap, fmt, str::FromStr};
use tracing_lance_native::{CaptureId, Occurrence, SourceId};
use uuid::{Uuid, Variant};

/// Maximum canonical bookmark size, excluding any file-level terminal LF.
pub const MAX_BOOK_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_BOOK_POSITIONS: usize = 65_536;
const PREFIX: &str = "tlb1";

/// The key of an offered observation, not evidence of acceptance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Advance {
    pub source_id: SourceId,
    pub occurrence: Occurrence,
}

/// A consumer's accepted prefix per capture run, bound to one source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bookmark {
    source_id: SourceId,
    pub(crate) positions: BTreeMap<CaptureId, u64>,
}

impl Bookmark {
    /// Start a book for the independently provisioned source ID.
    pub fn empty(expected: SourceId) -> Self {
        Self {
            source_id: expected,
            positions: BTreeMap::new(),
        }
    }

    pub fn source_id(&self) -> SourceId {
        self.source_id
    }

    /// Mark just the next observation of this run accepted. Call only when the
    /// application has handled the observation, or is committing its effect and
    /// this advance in the same transaction. Refusal leaves the book unchanged.
    pub fn accept(&mut self, advance: Advance) -> Result<(), AcceptError> {
        if advance.source_id != self.source_id {
            return Err(AcceptError::ForeignSource);
        }
        let Occurrence { capture_id, producer_seq } = advance.occurrence;
        if !valid_uuid(capture_id.0) {
            return Err(AcceptError::InvalidCaptureId);
        }
        let seq = producer_seq.get();
        if let Some(last) = self.positions.get_mut(&capture_id) {
            let next = last.checked_add(1).ok_or(AcceptError::SequenceExhausted)?;
            if seq != next {
                return Err(AcceptError::Nonconsecutive);
            }
            *last = seq;
        } else {
            if seq != 1 {
                return Err(AcceptError::Nonconsecutive);
            }
            if self.positions.len() >= MAX_BOOK_POSITIONS {
                return Err(AcceptError::TooManyPositions);
            }
            self.positions.insert(capture_id, seq);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AcceptError {
    #[error("foreign_source")]
    ForeignSource,
    #[error("invalid_capture_id")]
    InvalidCaptureId,
    #[error("nonconsecutive_advance")]
    Nonconsecutive,
    #[error("sequence_exhausted")]
    SequenceExhausted,
    #[error("too_many_positions")]
    TooManyPositions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BookParseError {
    #[error("book_too_large")]
    TooLarge,
    #[error("too_many_positions")]
    TooManyPositions,
    #[error("invalid_book_version")]
    Version,
    #[error("invalid_book_syntax")]
    Syntax,
    #[error("invalid_book_uuid")]
    Uuid,
    #[error("invalid_book_sequence")]
    Sequence,
    #[error("unordered_book_positions")]
    UnorderedPositions,
}

impl fmt::Display for Bookmark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{PREFIX}:{}:", self.source_id)?;
        for (i, (run, seq)) in self.positions.iter().enumerate() {
            if i != 0 {
                f.write_str(",")?;
            }
            write!(f, "{run}={seq}")?;
        }
        Ok(())
    }
}

impl FromStr for Bookmark {
    type Err = BookParseError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        use BookParseError as E;
        if text.len() > MAX_BOOK_BYTES {
            return Err(E::TooLarge);
        }
        let rest = text.strip_prefix("tlb1:").ok_or(E::Version)?;
        let (source, pairs) = rest.split_once(':').ok_or(E::Syntax)?;
        let mut book = Self::empty(SourceId(parse_uuid(source)?));
        if pairs.is_empty() {
            return Ok(book);
        }
        // Check the member bound before allocating any tree nodes.
        if pairs.split(',').take(MAX_BOOK_POSITIONS + 1).count() > MAX_BOOK_POSITIONS {
            return Err(E::TooManyPositions);
        }
        let mut previous = None;
        for pair in pairs.split(',') {
            let (run, seq) = pair.split_once('=').ok_or(E::Syntax)?;
            let run = CaptureId(parse_uuid(run)?);
            if previous.is_some_and(|previous| previous >= run) {
                return Err(E::UnorderedPositions);
            }
            if !matches!(seq.as_bytes(), [b'1'..=b'9', ..]) || !seq.bytes().all(|b| b.is_ascii_digit()) {
                return Err(E::Sequence);
            }
            let seq = seq.parse().map_err(|_| E::Sequence)?;
            book.positions.insert(run, seq);
            previous = Some(run);
        }
        Ok(book)
    }
}

fn valid_uuid(id: Uuid) -> bool {
    id.get_version_num() == 4 && id.get_variant() == Variant::RFC4122
}

fn parse_uuid(text: &str) -> Result<Uuid, BookParseError> {
    let id = Uuid::try_parse(text).map_err(|_| BookParseError::Uuid)?;
    if !valid_uuid(id) || id.hyphenated().encode_lower(&mut Uuid::encode_buffer()) != text {
        return Err(BookParseError::Uuid);
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write;

    const SOURCE: &str = "64042832-9701-4907-80fa-3c3b89c8518b";
    const A: &str = "21032134-fc7e-4aff-9cc3-9c89d36126f8";
    const B: &str = "b1032134-fc7e-4aff-9cc3-9c89d36126f8";

    fn advance(source: &str, run: &str, seq: u64) -> Advance {
        Advance {
            source_id: source.parse().unwrap(),
            occurrence: Occurrence {
                capture_id: run.parse().unwrap(),
                producer_seq: seq.try_into().unwrap(),
            },
        }
    }

    #[test]
    fn canonical_bytes_round_trip() {
        for pairs in [String::new(), format!("{A}=41,{B}={}", u64::MAX)] {
            let text = format!("tlb1:{SOURCE}:{pairs}");
            let book: Bookmark = text.parse().unwrap();
            assert_eq!(book.source_id(), SOURCE.parse().unwrap());
            assert_eq!(book.to_string(), text);
            assert_eq!(book.clone(), book);
        }
    }

    #[test]
    fn rejects_noncanonical_books() {
        use BookParseError as E;
        for (text, error) in [
            (format!("tlb2:{SOURCE}:"), E::Version),
            (format!("tlb1:{SOURCE}"), E::Syntax),
            (format!("tlb1:{}:", SOURCE.to_uppercase()), E::Uuid),
            (format!("tlb1:{}:", SOURCE.replace('-', "")), E::Uuid),
            (format!("tlb1:{}:", SOURCE.replacen("4907", "1907", 1)), E::Uuid),
            (format!("tlb1:{}:", SOURCE.replacen("80fa", "70fa", 1)), E::Uuid),
            (format!("tlb1:{SOURCE}:{{{A}}}=1"), E::Uuid),
            (format!("tlb1:{SOURCE}:00000000-0000-0000-0000-000000000000=1"), E::Uuid),
            (format!("tlb1:{SOURCE}:{A}=1,{A}=2"), E::UnorderedPositions),
            (format!("tlb1:{SOURCE}:{B}=1,{A}=1"), E::UnorderedPositions),
            (format!("tlb1:{SOURCE}:{A}=1,"), E::Syntax),
            (format!("tlb1:{SOURCE}:{A}=1,,{B}=1"), E::Syntax),
            (format!("tlb1:{SOURCE}:,{A}=1"), E::Syntax),
            (format!("tlb1:{SOURCE}:{A}"), E::Syntax),
        ] {
            assert_eq!(text.parse::<Bookmark>(), Err(error), "{text:?}");
        }
        for seq in [
            "",
            "0",
            "00",
            "01",
            "-1",
            "+1",
            " 1",
            "1 ",
            "1\n",
            "1\r",
            "1\0",
            "1=2",
            "١",
            "18446744073709551616",
        ] {
            assert_eq!(format!("tlb1:{SOURCE}:{A}={seq}").parse::<Bookmark>(), Err(E::Sequence), "{seq:?}");
        }
    }

    #[test]
    fn acceptance_is_consecutive_sparse_and_nonmutating_on_error() {
        use AcceptError as E;
        let mut book = Bookmark::empty(SOURCE.parse().unwrap());
        book.accept(advance(SOURCE, B, 1)).unwrap();
        book.accept(advance(SOURCE, A, 1)).unwrap();
        book.accept(advance(SOURCE, B, 2)).unwrap();
        let accepted = book.clone();
        assert_eq!(accepted.to_string(), format!("tlb1:{SOURCE}:{A}=1,{B}=2"));
        for (a, error) in [
            (advance(SOURCE, A, 3), E::Nonconsecutive),
            (advance(SOURCE, B, 2), E::Nonconsecutive),
            (advance(B, A, 2), E::ForeignSource),
            (advance(SOURCE, SOURCE, 2), E::Nonconsecutive),
            (advance(SOURCE, "00000000-0000-0000-0000-000000000000", 1), E::InvalidCaptureId),
        ] {
            assert_eq!(book.accept(a), Err(error));
            assert_eq!(book, accepted);
        }
        book = format!("tlb1:{SOURCE}:{A}={}", u64::MAX - 1).parse().unwrap();
        book.accept(advance(SOURCE, A, u64::MAX)).unwrap();
        let exhausted = book.clone();
        assert_eq!(book.accept(advance(SOURCE, A, 1)), Err(E::SequenceExhausted));
        assert_eq!(book, exhausted);
    }

    #[test]
    fn byte_and_position_limits() {
        let oversized = " ".repeat(MAX_BOOK_BYTES + 1);
        assert_eq!(oversized.parse::<Bookmark>(), Err(BookParseError::TooLarge));
        assert_eq!(oversized[..MAX_BOOK_BYTES].parse::<Bookmark>(), Err(BookParseError::Version));

        let run = |i| format!("00000000-0000-4000-8000-{i:012x}");
        let mut text = format!("tlb1:{SOURCE}:{}=1", run(0));
        for i in 1..MAX_BOOK_POSITIONS {
            write!(text, ",{}={}", run(i), u64::MAX).unwrap();
        }
        assert!(text.len() < MAX_BOOK_BYTES);
        let mut book: Bookmark = text.parse().unwrap();
        assert_eq!(book.to_string(), text);
        let next = run(MAX_BOOK_POSITIONS);
        assert_eq!(book.accept(advance(SOURCE, &next, 1)), Err(AcceptError::TooManyPositions));
        assert_eq!(book.to_string(), text);
        book.accept(advance(SOURCE, &run(0), 2)).unwrap();
        write!(text, ",{next}=1").unwrap();
        assert_eq!(text.parse::<Bookmark>(), Err(BookParseError::TooManyPositions));
    }
}
