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

#[cfg(test)]
#[test]
fn composed_routes_include_reader_open() {
    use serde_json::{Value, json};

    // Cargo only runs this example's test harness with both features enabled.
    let dir = demo::scratch(&PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/routing")).unwrap();
    let file = |name| dir.path().join(name);
    let output = |name| demo::Output::create(&file(name)).unwrap();
    demo::shared(&file("shared-source"), output("both")).unwrap();
    demo::external_split(&file("external-source"), output("records"), output("external-ops")).unwrap();
    demo::split(&file("lance-source"), Some(output("lance-ops"))).unwrap();
    for (outlet, count, cut_ordinal) in [("both", 7, 0), ("external-ops", 6, 0), ("lance-ops", 6, 1)] {
        let text = fs::read_to_string(file(outlet)).unwrap();
        let frames: Vec<Value> = text.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(frames.len(), count, "{outlet}");
        assert_eq!(
            frames.last(),
            Some(&json!({
                "target": tracing_lance_reader::DIAGNOSTIC_TARGET, "name": "reader.open", "level": "DEBUG", "root": true,
                "fields": {"mode": "once", "start_kind": "beginning", "cut_ordinal": cut_ordinal},
            })),
            "{outlet}"
        );
    }
}
