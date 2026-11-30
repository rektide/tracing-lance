//! Construct output choices at runtime; bind once to the table, then write through native MemWAL.
use std::{
    collections::{HashMap, HashSet},
    error::Error,
    sync::Arc,
};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, StringArray, UInt64Array, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lance::{
    Dataset,
    dataset::mem_wal::{DatasetMemWalExt, ShardWriterConfig, WalTailer},
};
use lance_io::object_store::ObjectStore;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy)]
enum Number {
    Signed(i64),
    Unsigned(u64),
}
type Encode = Box<dyn Fn(&[Number]) -> Result<ArrayRef>>;

struct Choice {
    field: Field,
    encode: Encode,
}
fn choice(name: &str, ty: DataType, encode: impl Fn(&[Number]) -> Result<ArrayRef> + 'static) -> Choice {
    Choice {
        field: Field::new(name, ty, false),
        encode: Box::new(encode),
    }
}

// One constructor can contribute multiple columns. Each column's first choice is its create default.
type Output = Vec<Choice>;
fn integer(name: &str, checked_signed_fallback: bool) -> Output {
    let mut out = vec![choice(name, DataType::UInt64, |rows| {
        let values = rows
            .iter()
            .map(|v| {
                Ok(match *v {
                    Number::Unsigned(n) => n,
                    Number::Signed(n) => u64::try_from(n)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(UInt64Array::from(values)))
    })];
    if checked_signed_fallback {
        out.push(choice(name, DataType::Int64, |rows| {
            let values = rows
                .iter()
                .map(|v| {
                    Ok(match *v {
                        Number::Unsigned(n) => i64::try_from(n)?,
                        Number::Signed(n) => n,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(Int64Array::from(values)))
        }));
    }
    out
}

struct Layout(Vec<Output>);
impl Layout {
    fn new(outputs: Vec<Output>) -> Result<Self> {
        let mut names = HashSet::new();
        for output in &outputs {
            let first = output.first().ok_or("empty output choices")?;
            if !names.insert(first.field.name()) {
                return Err("duplicate output name".into());
            }
            if output.iter().any(|c| c.field.name() != first.field.name()) {
                return Err("alternatives must name the same column".into());
            }
        }
        Ok(Self(outputs))
    }
    fn create_schema(&self) -> SchemaRef {
        Arc::new(Schema::new(self.0.iter().map(|out| out[0].field.clone()).collect::<Vec<_>>()))
    }
    fn bind(&self, schema: SchemaRef) -> Result<Bound<'_>> {
        let mut outputs: HashMap<_, _> = self.0.iter().map(|o| (o[0].field.name(), o)).collect();
        let mut slots = Vec::new();
        let mut seen = HashSet::new();
        for f in schema.fields() {
            if !seen.insert(f.name()) {
                return Err("ambiguous table column".into());
            }
            let slot = match outputs.remove(f.name()) {
                Some(choices) => Some(
                    choices
                        .iter()
                        .find(|c| c.field == **f)
                        .ok_or_else(|| format!("no compatible encoder for {}: {:?}", f.name(), f.data_type()))?,
                ),
                None if f.is_nullable() => None,
                None => return Err(format!("unmapped required column: {}", f.name()).into()),
            };
            slots.push(slot);
        }
        if !outputs.is_empty() {
            return Err("configured output absent from table".into());
        }
        Ok(Bound { schema, slots })
    }
}
struct Bound<'a> {
    schema: SchemaRef,
    slots: Vec<Option<&'a Choice>>,
}
impl Bound<'_> {
    fn batch(&self, rows: &[Number]) -> Result<RecordBatch> {
        let arrays = self
            .slots
            .iter()
            .zip(self.schema.fields())
            .map(|(slot, f)| match slot {
                Some(c) => (c.encode)(rows),
                None => Ok(new_null_array(f.data_type(), rows.len())),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new(self.schema.clone(), arrays)?)
    }
}

async fn empty_table(uri: &str, schema: SchemaRef) -> Result<Dataset> {
    let stream = RecordBatchIterator::new([Ok(RecordBatch::new_empty(schema.clone()))].into_iter(), schema);
    let mut ds = Dataset::write(stream, uri, None).await?;
    ds.initialize_mem_wal().execute().await?;
    Ok(ds)
}

#[tokio::main]
async fn main() -> Result<()> {
    let root = std::env::args().nth(1).ok_or("supply a fresh absolute scratch directory")?;
    let layout = Layout::new(vec![
        integer("count", true),
        vec![choice("source", DataType::Utf8, |rows| {
            Ok(Arc::new(StringArray::from(vec!["probe"; rows.len()])))
        })],
    ])?;
    let create = layout.create_schema();
    let established = |ty| {
        Arc::new(Schema::new(vec![
            Field::new("source", DataType::Utf8, false),
            Field::new("extra", DataType::UInt64, true),
            Field::new("count", ty, false),
        ]))
    };
    let uri = |name| format!("file://{root}/{name}.lance");
    let wrong = uri("float");
    let ds = empty_table(&wrong, established(DataType::Float64)).await?;
    assert!(layout.bind(Arc::new(Schema::from(ds.schema()))).is_err());
    assert!(ds.list_mem_wal_latest_shard_ids().await?.is_empty());
    println!("Float64 refused at bind; no shard claim");

    for (name, schema, good, bad) in [
        ("new", create, Number::Unsigned(u64::MAX), Number::Signed(-1)),
        ("existing", established(DataType::Int64), Number::Signed(-1), Number::Unsigned(u64::MAX)),
    ] {
        let uri = uri(name);
        empty_table(&uri, schema).await?;
        let ds = Dataset::open(&uri).await?;
        let bound = layout.bind(Arc::new(Schema::from(ds.schema())))?;
        let shard = Uuid::new_v4();
        let writer = ds.mem_wal_writer(shard, ShardWriterConfig::new(shard).with_durable_write(true)).await?;
        assert!(bound.batch(&[Number::Unsigned(7), bad]).is_err());
        writer.put(vec![bound.batch(&[Number::Unsigned(7), good])?]).await?;
        let (store, path) = ObjectStore::from_uri(&uri).await?;
        let tail = WalTailer::new(store, path, shard);
        let raw = tail.read_entry(1).await?.ok_or("missing WAL entry")?;
        assert!(tail.read_entry(2).await?.is_none());
        let [b] = raw.batches.as_slice() else {
            return Err("expected one batch".into());
        };
        let col = b.column_by_name("count").ok_or("missing count")?;
        if name == "new" {
            assert_eq!(col.as_any().downcast_ref::<UInt64Array>().unwrap().values().as_ref(), &[7, u64::MAX]);
        } else {
            assert_eq!(col.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[7, -1]);
            assert_eq!(b["extra"].null_count(), 2);
        }
        assert_eq!(
            b["source"].as_any().downcast_ref::<StringArray>().unwrap().iter().collect::<Vec<_>>(),
            [Some("probe"), Some("probe")]
        );
        println!("{name}: {:?}; checked conversion; 2 exact rows in native WAL", col.data_type());
        writer.abort().await?;
    }
    Ok(())
}
