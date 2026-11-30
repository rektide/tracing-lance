---
type: ExperimentReceipt
title: Reader and writer numeric features on Lance JSONB fields
description: Tagged tracing fields preserve positive integer signedness when writers and readers support different sets of numeric values.
resource: /experiments/jsonb-field-features/README.md
status: tested-at-pin
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Test the JSONB encoding across numeric feature policies and a mixed-writer append }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/guide/json.md', title: Native Lance JSONB storage with the Arrow JSON extension type }
  - { resource: /experiments/jsonb-field-features/probe.py, title: Executed field-policy matrix }
---

# Named numeric kinds in Lance JSONB

**Both read directions work with one fixed physical column.** A writer that lacks `u64` omits the *entry*; a reader that lacks `u64` skips that entry and still delivers its event. For instance the positive Rust values `7_i64` and `7_u64` both ordinarily serialize as JSON `7`. The probe instead writes `[["repeat","i64",7],["repeat","u64",7]]` into a `pa.json_()` field, which Lance stores as JSONB. The explicit kind recovers information the bare number does not have. The outer array keeps order and duplicate names.

On Lance 14.0.3, all 8 writer policies × 8 reader policies for `i64`, `u64`, `f64` passed. A single dataset also accepted an `i64`-only writer and then a `u64`-only writer; a full reader recovered the expected six rows. The controls included `i64::MIN`, `u64::MAX`, signed and unsigned positive 7, unsigned 0, a finite fraction, text, an unsigned-only row and an empty row. The read removed unsupported entries only from its local output. Reopening with a full reader still saw everything the writer had stored.

From the checkout root, with PyLance 14.0.3 and PyArrow 26.0.1 (the [LSM study](../lsm-freshness/run.sh) uses these versions):

```sh
python3 experiments/jsonb-field-features/probe.py
```

This exercise uses policy masks in one Python process and the base dataset API; the `fields` schema stays JSON at every width. It checks logical decoding rather than reduced JSONB I/O, Rust binary size, special float payloads or mixed MemWAL writers. A Rust product design would compile the supported codecs and numeric kinds as independent additive features, choose **one** codec when creating a dataset, and identify its encoding on open. `u64` here controls user fields only; the reader still needs the source's native ordinals and span IDs.
