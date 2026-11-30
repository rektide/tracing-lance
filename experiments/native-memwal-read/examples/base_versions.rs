//! Control for an archive-only consumer: no app-supplied occurrence column.
use std::{error::Error, sync::Arc};

use arrow_array::{RecordBatch, RecordBatchIterator, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use lance::{Dataset, dataset::WriteParams};

fn stream(values: Vec<&str>) -> RecordBatchIterator<impl Iterator<Item = Result<RecordBatch, arrow_schema::ArrowError>>> {
    let schema = Arc::new(Schema::new(vec![Field::new("message", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(values))]);
    RecordBatchIterator::new([batch].into_iter(), schema)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("events.lance");
    let uri = path.to_str().unwrap();
    let mut writer = Dataset::write(
        stream(vec!["older"]),
        uri,
        Some(WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        }),
    )
    .await?;
    let last = writer.version().version;
    writer.append(stream(vec!["same", "same"]), None).await?;
    let through = writer.version().version;
    drop(writer);

    let reader = Dataset::open(uri).await?.checkout_version(through).await?;
    let mut query = reader.scan();
    query.project(&["message", "_rowid", "_row_created_at_version"])?;
    query.filter(&format!("_row_created_at_version > {last} AND _row_created_at_version <= {through}"))?;
    let b = query.try_into_batch().await?;
    let messages = b["message"].as_any().downcast_ref::<StringArray>().unwrap();
    let versions = b["_row_created_at_version"].as_any().downcast_ref::<UInt64Array>().unwrap();
    let ids = b["_rowid"].as_any().downcast_ref::<UInt64Array>().unwrap();
    assert_eq!(b.num_rows(), 2);
    assert!((0..2).all(|i| messages.value(i) == "same" && versions.value(i) == through));
    assert_ne!(ids.value(0), ids.value(1));
    println!(
        "base versions ({last},{through}]: two identical messages, distinct native row IDs {:?}",
        ids.values()
    );
    Ok(())
}
