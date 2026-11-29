//! Offline routing example. All inputs are synthetic; no journal is opened.
#[path = "routing/demo.rs"]
mod demo;

use std::{error::Error, fs, io, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/routing");
    let dir = demo::scratch(&scratch)?;
    let root = dir.path().join("source");
    let route = |name| dir.path().join(name);
    let (run, outlets) = match (args.next().as_deref(), args.next()) {
        (Some("shared"), None) => (demo::shared(&root, demo::Output::create(&route("both"))?)?, vec!["both"]),
        (Some("external-split"), None) => (
            demo::external_split(&root, demo::Output::create(&route("records"))?, demo::Output::create(&route("ops"))?)?,
            vec!["records", "ops"],
        ),
        (Some("split"), None) => (demo::split(&root, Some(demo::Output::create(&route("ops"))?))?, vec!["ops"]),
        _ => return Err(io::Error::other("usage: routing shared|external-split|split").into()),
    };
    for outlet in outlets {
        println!("{outlet}:\n{}", fs::read_to_string(route(outlet))?);
    }
    println!(
        "sealed={}, dropped={}, replayed={}",
        run.progress.wal_ordinal,
        run.progress.dropped,
        run.rows.len()
    );
    for row in run.rows {
        println!("{} {} {} {}", row.ordinal(), row.row.target, row.row.name, row.row.fields_json);
    }
    Ok(())
}
