use super::*;
use arrow_schema::{DataType, Field};
use tracing_lance_native::TableLayout;
use tracing_lance_reader::{Advance, CaptureId, Occurrence, SourceId};

const SOURCE: &str = "64042832-9701-4907-80fa-3c3b89c8518b";
const RUN: &str = "b1032134-fc7e-4aff-9cc3-9c89d36126f8";
const REMOTE: &str = "21032134-fc7e-4aff-9cc3-9c89d36126f8";

fn key(seq: u64) -> Advance {
    Advance {
        source_id: SOURCE.parse::<SourceId>().unwrap(),
        occurrence: Occurrence {
            capture_id: RUN.parse::<CaptureId>().unwrap(),
            producer_seq: seq.try_into().unwrap(),
        },
    }
}

fn item(name: &str, value: FieldValue) -> FieldItem {
    FieldItem {
        name: name.to_owned(),
        slot: value.stock_slot().to_owned(),
        value,
    }
}

fn example_record() -> Record {
    Record {
        advance: key(8),
        row: Observation {
            captured_us: 7,
            kind: "event".into(),
            level: Some("INFO".into()),
            target: Some("demo".into()),
            fields: vec![
                item("x", FieldValue::F64(-0.0)),
                FieldItem {
                    slot: "count".into(),
                    ..item("x", FieldValue::U64(u64::MAX))
                },
            ],
            ..Observation::default()
        },
    }
}

fn bytes(record: &Record) -> Vec<u8> {
    let mut got = Vec::new();
    write_row(&mut got, record).unwrap();
    assert_eq!(got.iter().filter(|&&byte| byte == b'\n').count(), 1);
    assert!(got.ends_with(b"\n"));
    got
}

fn encode_decode(layout: &TableLayout, record: Record) -> Record {
    let Advance { source_id, occurrence } = record.advance;
    let batch = layout
        .encode(layout.schema().into(), occurrence.capture_id, occurrence.producer_seq, &[record.row])
        .unwrap();
    let mut rows = layout.decode(&batch).unwrap().into_iter();
    let (decoded, row) = rows.next().unwrap();
    assert_eq!(decoded, occurrence);
    assert!(rows.next().is_none());
    Record {
        advance: Advance {
            source_id,
            occurrence: decoded,
        },
        row,
    }
}

#[test]
fn rfc_frame_is_exact_after_narrow_layout_round_trip() {
    let layout = TableLayout::list_struct_slots([Field::new("f64", DataType::Float64, true), Field::new("count", DataType::UInt64, true)]).unwrap();
    let golden = include_bytes!("../../testdata/v1-narrow.jsonl");
    assert_eq!(bytes(&example_record()), golden);
    assert_eq!(bytes(&encode_decode(&layout, example_record())), golden);
}

fn rich_record() -> Record {
    let mut fields = vec![
        item("dup", FieldValue::Text("quoted \"α\"\nsecond line".into())),
        item("flag", FieldValue::Bool(false)),
        item("min", FieldValue::I64(i64::MIN)),
        item("dup", FieldValue::U64(u64::MAX)),
        item("wide min", FieldValue::I128(i128::MIN)),
        item("wide max", FieldValue::U128(u128::MAX)),
        item("bytes", FieldValue::Bytes(vec![0, 0x7f, 0xff])),
        item("empty bytes", FieldValue::Bytes(Vec::new())),
        item("omission", FieldValue::Omitted("reason\nexact".into())),
    ];
    fields.extend(
        [
            ("-zero", 0x8000_0000_0000_0000),
            ("+inf", 0x7ff0_0000_0000_0000),
            ("-inf", 0xfff0_0000_0000_0000),
            ("nan", 0xfff8_0000_0000_1234),
            ("subnormal", 1),
        ]
        .map(|(name, bits)| item(name, FieldValue::F64(f64::from_bits(bits)))),
    );
    Record {
        advance: key(u64::MAX),
        row: Observation {
            captured_us: 0,
            kind: "future\nkind".into(),
            level: None,
            target: Some("demo\\target".into()),
            name: Some("named".into()),
            module_path: Some("version::one".into()),
            file: Some("α.rs".into()),
            line: Some(u32::MAX),
            span_id: Some(u64::MAX.try_into().unwrap()),
            parent_id: Some(1.try_into().unwrap()),
            related: Some(SpanKey {
                capture_id: REMOTE.parse().unwrap(),
                span_id: (u64::MAX - 1).try_into().unwrap(),
            }),
            thread_id: Some(2.try_into().unwrap()),
            fields,
        },
    }
}

#[test]
fn stock_and_tagged_jsonb_round_trip_to_identical_frame_bytes() {
    let golden = include_bytes!("../../testdata/v1-stock.jsonl");
    // Equality here checks the actual emitted float bit strings, not float ==.
    assert_eq!(bytes(&rich_record()), golden);
    for layout in [TableLayout::default(), TableLayout::tagged_jsonb()] {
        assert_eq!(bytes(&encode_decode(&layout, rich_record())), golden);
    }
}

#[test]
fn custom_typed_slots_round_trip_with_exact_decimal_and_slot_identity() {
    let layout = TableLayout::list_struct([
        Field::new("count", DataType::UInt64, true),
        Field::new("money", DataType::Decimal128(38, -2), true),
    ])
    .unwrap();
    let mut record = rich_record();
    record.row.fields.extend([
        FieldItem {
            slot: "count".into(),
            ..item("dup", FieldValue::U64(0))
        },
        FieldItem {
            slot: "money".into(),
            ..item("dup", FieldValue::Decimal128(-42, 38, -2))
        },
    ]);
    assert_eq!(bytes(&encode_decode(&layout, record)), include_bytes!("../../testdata/v1-typed.jsonl"));
}

#[test]
fn partial_write_then_epipe_stops_without_restarting_frame_or_flushing() {
    #[derive(Default)]
    struct Sink(Vec<u8>, usize);
    impl Write for Sink {
        fn write(&mut self, part: &[u8]) -> io::Result<usize> {
            self.1 += 1;
            match self.1 {
                1 => {
                    self.0.extend_from_slice(&part[..3]);
                    Ok(3)
                }
                2 => {
                    assert!(part.starts_with(b"\":1,"));
                    Err(io::ErrorKind::BrokenPipe.into())
                }
                _ => panic!("write retried after EPIPE"),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            panic!("flushed after a failed frame write")
        }
    }
    let mut sink = Sink::default();
    assert_eq!(write_row(&mut sink, &example_record()), Err("output_io"));
    assert_eq!(sink.0, b"{\"v");
    assert_eq!(sink.1, 2);
}

#[test]
fn writes_one_complete_line_before_flush_failure_and_does_not_retry() {
    #[derive(Default)]
    struct Sink(Vec<u8>, usize);
    impl Write for Sink {
        fn write(&mut self, part: &[u8]) -> io::Result<usize> {
            let count = part.len().min(3);
            self.0.extend_from_slice(&part[..count]);
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.1 += 1;
            Err(io::ErrorKind::BrokenPipe.into())
        }
    }
    let mut sink = Sink::default();
    assert_eq!(write_row(&mut sink, &example_record()), Err("output_io"));
    assert_eq!(sink.0, include_bytes!("../../testdata/v1-narrow.jsonl"));
    assert_eq!(sink.1, 1);
}

#[test]
fn real_closed_pipe_is_an_output_error() {
    let (reader, mut writer) = io::pipe().unwrap();
    drop(reader);
    assert_eq!(write_row(&mut writer, &example_record()), Err("output_io"));
}
