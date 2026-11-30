//! Cross-process schema and occurrence checks against native Lance 14.0.3.
use std::{error::Error, sync::Arc, time::Duration};

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, RecordBatchIterator, StringArray, StructArray, UInt32Array, UInt64Array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use lance::Dataset;
use lance::dataset::mem_wal::{DatasetMemWalExt, ShardManifestStore, ShardWriterConfig, WalTailer};
use lance_io::object_store::ObjectStore;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Text,
    Signed,
    Unsigned,
    Float,
}

impl Kind {
    fn field(self) -> (&'static str, DataType) {
        match self {
            Kind::Text => ("text", DataType::Utf8),
            Kind::Signed => ("i64", DataType::Int64),
            Kind::Unsigned => ("u64", DataType::UInt64),
            Kind::Float => ("f64", DataType::Float64),
        }
    }
}

const KINDS: [Kind; 4] = [Kind::Text, Kind::Signed, Kind::Unsigned, Kind::Float];

#[derive(Clone, Copy, PartialEq, Eq)]
struct Width {
    list: bool,
    signed: bool,
    unsigned: bool,
    float: bool,
}

// Capabilities of this binary, not a runtime switch. Arrow/Lance remain built with
// support for all these physical types; this does not measure binary-size savings.
const LOCAL: Width = Width {
    list: cfg!(feature = "list-struct"),
    signed: cfg!(feature = "i64"),
    unsigned: cfg!(feature = "u64"),
    float: cfg!(feature = "f64"),
};

impl Width {
    fn accepts(self, kind: Kind) -> bool {
        self.list
            && match kind {
                Kind::Text => true,
                Kind::Signed => self.signed,
                Kind::Unsigned => self.unsigned,
                Kind::Float => self.float,
            }
    }

    fn from_label(label: &str) -> Self {
        assert!(["off", "text", "signed", "unsigned", "float", "wide"].contains(&label));
        Self {
            list: label != "off",
            signed: matches!(label, "signed" | "wide"),
            unsigned: matches!(label, "unsigned" | "wide"),
            float: matches!(label, "float" | "wide"),
        }
    }

    fn label(self) -> &'static str {
        ["off", "text", "signed", "unsigned", "float", "wide"]
            .into_iter()
            .find(|name| Self::from_label(name) == self)
            .unwrap_or("custom")
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Value<'a> {
    Text(&'a str),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
}

impl Value<'_> {
    fn kind(self) -> Kind {
        match self {
            Self::Text(_) => Kind::Text,
            Self::Signed(_) => Kind::Signed,
            Self::Unsigned(_) => Kind::Unsigned,
            Self::Float(_) => Kind::Float,
        }
    }
}

type Attr<'a> = (&'a str, Value<'a>);
type Row<'a> = (u32, Vec<Attr<'a>>);

use Value::{Float, Signed, Text, Unsigned};
const FIXTURE: &[&[Attr<'static>]] = &[
    &[
        ("same", Text("left")),
        ("same", Signed(-19)),
        ("same", Unsigned(u64::MAX)),
        ("same", Text("left")),
        ("fraction", Float(-1.25)),
        ("zero", Unsigned(0)),
        ("same", Signed(-19)),
        ("zero", Signed(0)),
        ("last", Text("")),
    ],
    &[("unsigned-only", Unsigned(u64::MAX))],
    &[("signed-only", Signed(-7))],
    &[("float-only", Float(0.125))],
    &[],
];

fn fixture(start: u32, writer: Width, reader: Width) -> Vec<Row<'static>> {
    FIXTURE
        .iter()
        .enumerate()
        .map(|(n, attrs)| {
            (
                start + n as u32,
                attrs
                    .iter()
                    .copied()
                    .filter(|(_, v)| writer.accepts(v.kind()) && reader.accepts(v.kind()))
                    .collect(),
            )
        })
        .collect()
}

fn write_batch(start: u32, reversed: bool) -> Result<RecordBatch> {
    let rows = fixture(start, LOCAL, LOCAL);
    let mut fields = vec![Field::new("id", DataType::UInt32, false)];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.0)))];
    if LOCAL.list {
        let attrs: Vec<_> = rows.iter().flat_map(|r| r.1.iter().copied()).collect();
        let mut children = vec![Field::new("name", DataType::Utf8, false)];
        let mut values: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(attrs.iter().map(|a| a.0)))];
        for kind in KINDS.into_iter().filter(|&kind| LOCAL.accepts(kind)) {
            let (name, dtype) = kind.field();
            children.push(Field::new(name, dtype, true));
            let array: ArrayRef = match kind {
                Kind::Text => Arc::new(StringArray::from_iter(attrs.iter().map(|a| match a.1 {
                    Text(v) => Some(v),
                    _ => None,
                }))),
                Kind::Signed => Arc::new(Int64Array::from_iter(attrs.iter().map(|a| match a.1 {
                    Signed(v) => Some(v),
                    _ => None,
                }))),
                Kind::Unsigned => Arc::new(UInt64Array::from_iter(attrs.iter().map(|a| match a.1 {
                    Unsigned(v) => Some(v),
                    _ => None,
                }))),
                Kind::Float => Arc::new(Float64Array::from_iter(attrs.iter().map(|a| match a.1 {
                    Float(v) => Some(v),
                    _ => None,
                }))),
            };
            values.push(array);
        }
        if reversed {
            children.reverse();
            values.reverse();
        }
        let items = Arc::new(StructArray::try_new(children.into(), values, None)?);
        let item = Arc::new(Field::new("item", items.data_type().clone(), false));
        let list = ListArray::try_new(item, OffsetBuffer::from_lengths(rows.iter().map(|r| r.1.len())), items, None)?;
        fields.push(Field::new("attrs", list.data_type().clone(), false));
        arrays.push(Arc::new(list));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

fn children(schema: &Schema) -> Option<&Fields> {
    let attrs = schema.field_with_name("attrs").ok()?;
    let DataType::List(item) = attrs.data_type() else {
        panic!("not List: {attrs:?}")
    };
    assert_eq!(item.name(), "item");
    let DataType::Struct(fields) = item.data_type() else {
        panic!("not Struct: {item:?}")
    };
    Some(fields)
}

fn layout(schema: &Schema) -> Vec<(&str, DataType)> {
    children(schema)
        .into_iter()
        .flatten()
        .map(|f| (f.name().as_str(), f.data_type().clone()))
        .collect()
}

fn assert_layout(schema: &Schema, writer: Width, reversed: bool) {
    let mut want = vec![];
    assert_eq!(children(schema).is_some(), writer.list);
    if writer.list {
        want.push(("name", DataType::Utf8));
        want.extend(KINDS.into_iter().filter(|&kind| writer.accepts(kind)).map(Kind::field));
    }
    if reversed {
        want.reverse();
    }
    assert_eq!(layout(schema), want);
}

fn as_array<T: 'static>(array: &dyn Array) -> &T {
    array.as_any().downcast_ref::<T>().expect("unexpected Arrow type")
}

fn decode(batch: &RecordBatch) -> Vec<Row<'_>> {
    let ids: &UInt32Array = as_array(batch["id"].as_ref());
    let mut out: Vec<_> = ids.values().iter().map(|&id| (id, vec![])).collect();
    if let Some(attrs) = batch.column_by_name("attrs").filter(|_| LOCAL.list) {
        let lists: &ListArray = as_array(attrs.as_ref());
        let items: &StructArray = as_array(lists.values().as_ref());
        let names: &StringArray = as_array(items.column_by_name("name").unwrap().as_ref());
        let values: Vec<_> = KINDS
            .into_iter()
            .filter(|&kind| LOCAL.accepts(kind))
            .filter_map(|kind| Some((kind, items.column_by_name(kind.field().0)?)))
            .collect();
        assert_eq!(lists.null_count() + items.null_count() + names.null_count(), 0);
        for ((_, occurrences), range) in out.iter_mut().zip(lists.value_offsets().windows(2)) {
            for i in range[0] as usize..range[1] as usize {
                let mut populated = values.iter().copied().filter(|(_, a)| a.is_valid(i));
                let Some((kind, a)) = populated.next() else { continue };
                assert!(populated.next().is_none(), "multiple supported values on occurrence {i}");
                let value = match kind {
                    Kind::Text => Text(as_array::<StringArray>(a.as_ref()).value(i)),
                    Kind::Signed => Signed(as_array::<Int64Array>(a.as_ref()).value(i)),
                    Kind::Unsigned => Unsigned(as_array::<UInt64Array>(a.as_ref()).value(i)),
                    Kind::Float => Float(as_array::<Float64Array>(a.as_ref()).value(i)),
                };
                occurrences.push((names.value(i), value));
            }
        }
    }
    out
}

fn fixture_batches(batch: RecordBatch) -> impl arrow_array::RecordBatchReader + Send + 'static {
    let schema = batch.schema();
    RecordBatchIterator::new(std::iter::once(Ok(batch)), schema)
}

async fn create(uri: &str, reversed: bool) -> Result<()> {
    let seed = write_batch(0, reversed)?;
    let mut ds = Dataset::write(fixture_batches(seed), uri, None).await?;
    ds.initialize_mem_wal().execute().await?;
    let shard = Uuid::new_v4();
    let writer = ds
        .mem_wal_writer(shard, ShardWriterConfig::new(shard).with_durable_write(true).with_max_memtable_rows(1024))
        .await?;
    writer.put(vec![write_batch(10, reversed)?]).await?;
    writer.abort().await?;
    println!("created {} base format {:?} and durable WAL", LOCAL.label(), ds.manifest().data_storage_format);
    Ok(())
}

fn check_rows(label: &str, got: Vec<Row<'_>>, want: Vec<Row<'_>>) {
    assert_eq!(got, want, "{label}"); // row/occurrence order, multiplicity, signedness, exact fixture values
    println!("{label} rows={} attrs={:?}", got.len(), got.iter().map(|r| r.1.len()).collect::<Vec<_>>());
}

fn file_columns(ds: &Dataset) -> Result<Vec<Vec<(String, i32)>>> {
    let mut files = vec![];
    for fragment in ds.get_fragments() {
        let [file] = fragment.metadata().files.as_slice() else {
            panic!("expected one file per fixture fragment")
        };
        assert_eq!(file.fields.len(), file.column_indices.len());
        files.push(
            file.fields
                .iter()
                .zip(file.column_indices.iter())
                .map(|(&id, &column)| Ok((ds.schema().field_path(id)?, column)))
                .collect::<Result<_>>()?,
        );
    }
    Ok(files)
}

async fn read(uri: &str, expected_writer: Width, reversed: bool) -> Result<()> {
    let ds = Dataset::open(uri).await?;
    let schema: Schema = ds.schema().into();
    assert_layout(&schema, expected_writer, reversed);
    println!("{} -> {} manifest={:?}", expected_writer.label(), LOCAL.label(), layout(&schema));
    let files = file_columns(&ds)?;
    let [columns] = files.as_slice() else { panic!("expected one seed fragment") };
    for (name, _) in layout(&schema) {
        let path = format!("attrs.item.{name}");
        assert!(columns.iter().any(|(name, column)| name == &path && *column >= 0), "unmapped field: {path}");
    }
    println!("base/fragment file columns={columns:?}");

    // Build a projection only from the table's actual fields. The CLI's expected
    // writer width is a test oracle, never an input to projection or decoding.
    let mut paths = vec!["id".to_string()];
    if let Some(children) = children(&schema).filter(|_| LOCAL.list) {
        for f in children {
            if f.name() == "name" || KINDS.into_iter().any(|k| LOCAL.accepts(k) && f.name() == k.field().0) {
                paths.push(format!("attrs.item.{}", f.name()));
            }
        }
    }
    let mut full = ds.scan();
    full.scan_stats_callback(Arc::new(|s| println!("base/full stats: requests={} bytes={}", s.requests, s.bytes_read)));
    let batch = full.try_into_batch().await?;
    assert_layout(batch.schema().as_ref(), expected_writer, reversed);
    check_rows("base/full", decode(&batch), fixture(0, expected_writer, LOCAL));

    // A negative control: supplying a schema with a missing child is not the
    // same as intersecting with the table. Test this straight on the native API.
    if LOCAL == Width::from_label("wide") && expected_writer != LOCAL {
        let probe = write_batch(0, false)?;
        let want = lance_schema(probe.schema().as_ref())?;
        let Err(err) = ds.scan().project_with_schema(&want).map(|_| ()) else {
            panic!("blind wide projection unexpectedly accepted missing children");
        };
        println!("base/blind-wide rejected: {err}");
    }

    // The schema API, rather than the expression/dotted-name scan API, projects
    // a partial list-of-struct and retains all its list entries.
    let projection = ds.schema().project(&paths)?;
    let mut projected = Dataset::open(uri).await?.scan();
    projected.project_with_schema(&projection)?;
    projected.scan_stats_callback(Arc::new(|s| println!("base/projected stats: requests={} bytes={}", s.requests, s.bytes_read)));
    let selected = projected.try_into_batch().await?;
    let intersected = Width {
        list: expected_writer.list && LOCAL.list,
        signed: expected_writer.signed && LOCAL.signed,
        unsigned: expected_writer.unsigned && LOCAL.unsigned,
        float: expected_writer.float && LOCAL.float,
    };
    assert_layout(selected.schema().as_ref(), intersected, reversed);
    let slots = |b: &RecordBatch| b.column_by_name("attrs").map(|a| as_array::<ListArray>(a.as_ref()).value_offsets().to_vec());
    if intersected.list {
        assert_eq!(slots(&selected), slots(&batch));
    }
    println!("base/projected paths={paths:?} slots={:?}", slots(&selected));
    check_rows("base/projected", decode(&selected), fixture(0, expected_writer, LOCAL));

    // WalTailer decodes the whole entry; there is no native child projection in
    // this path. Check that this really is retained WAL, not an SSTable/base scan.
    let (store, path) = ObjectStore::from_uri(uri).await?;
    let shards = ds.list_mem_wal_latest_shard_ids().await?;
    assert_eq!(shards.len(), 1);
    let shard = shards[0];
    let manifest = ShardManifestStore::new(store.clone(), &path, shard, 2).latest().await?.unwrap();
    assert!(manifest.sstables.is_empty());
    assert_eq!(manifest.replay_after_wal_entry_position, 0);
    let tailer = WalTailer::new(store, path, shard);
    let mut found = vec![];
    let mut next = 1;
    while let Some(entry) = tailer.read_entry(next).await? {
        assert!(next <= 2, "expected one write and at most one fence");
        found.extend(entry.batches);
        next += 1;
    }
    assert_eq!(found.len(), 1);
    assert_layout(found[0].schema().as_ref(), expected_writer, reversed);
    println!(
        "wal/full children={:?} slots={:?} (SSTables=0)",
        layout(found[0].schema().as_ref()),
        slots(&found[0])
    );
    check_rows("wal/full", decode(&found[0]), fixture(10, expected_writer, LOCAL));
    Ok(())
}

fn lance_schema(schema: &Schema) -> Result<lance_core::datatypes::Schema> {
    Ok(schema.try_into()?)
}

async fn mixed_append(uri: &str, established: Width) -> Result<()> {
    let mut ds = Dataset::open(uri).await?;
    let version = ds.manifest().version;
    let base = ds.scan().try_into_batch().await?;
    let batch = write_batch(20, false)?;
    assert_layout(base.schema().as_ref(), established, false);
    let pair = format!("{} -> established {}", LOCAL.label(), established.label());

    let shard = Uuid::new_v4();
    let writer = ds
        .mem_wal_writer(shard, ShardWriterConfig::new(shard).with_durable_write(true).with_max_memtable_rows(1024))
        .await?;
    let wal = writer.put(vec![batch.clone()]).await;
    writer.abort().await?;
    let err = wal.expect_err("mixed-width MemWAL put");
    println!("{pair} WAL rejected: {err}");
    let (store, path) = ObjectStore::from_uri(uri).await?;
    let tailer = WalTailer::new(store, path, shard);
    let mut pos = 1;
    while let Some(entry) = tailer.read_entry(pos).await? {
        assert!(entry.batches.iter().all(|b| b.num_rows() == 0), "rejected put wrote data");
        pos += 1;
    }

    let result = ds.append(fixture_batches(batch), None).await;
    let reopened = Dataset::open(uri).await?;
    let after = reopened.scan().try_into_batch().await?;
    if LOCAL == Width::from_label("text") {
        result?; // Missing nullable children are allowed in this base append.
        assert_eq!(reopened.manifest().version, version + 1);
        assert_layout(after.schema().as_ref(), established, false);
        assert_eq!(after.slice(0, base.num_rows()), base);
        let files = file_columns(&reopened)?;
        let [_, appended] = files.as_slice() else {
            panic!("expected two base fragments")
        };
        assert_eq!(
            appended.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(),
            ["id", "attrs.item.name", "attrs.item.text"]
        );
        println!("{pair} base accepted: fragment file columns={files:?}");
        let lists: &ListArray = as_array(after["attrs"].as_ref());
        assert_eq!(lists.value_offsets(), &[0, 9, 10, 11, 12, 12, 15, 15, 15, 15, 15]);
        let values: &StructArray = as_array(lists.values().as_ref());
        for kind in [Kind::Signed, Kind::Unsigned, Kind::Float] {
            let numeric = values.column_by_name(kind.field().0).unwrap();
            assert_eq!(numeric.slice(12, 3).null_count(), 3);
        }
        let want = fixture(0, established, LOCAL).into_iter().chain(fixture(20, LOCAL, LOCAL)).collect();
        check_rows("base/after append", decode(&after), want);
    } else {
        let err = result.expect_err("extra children in mixed-width base append");
        println!("{pair} base rejected: {err}");
        assert_eq!(reopened.manifest().version, version);
        assert_eq!(after, base);
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    tokio::time::timeout(Duration::from_secs(30), async {
        match args.as_slice() {
            [op, uri, order] if op == "create" => create(uri, order == "reverse").await,
            [op, uri, writer, order] if op == "read" => read(uri, Width::from_label(writer), order == "reverse").await,
            [op, uri, established] if op == "mixed-append" => mixed_append(uri, Width::from_label(established)).await,
            _ => Err("usage: field-features {create URI ORDER | read URI WRITER ORDER | mixed-append URI ESTABLISHED}".into()),
        }
    })
    .await?
}
