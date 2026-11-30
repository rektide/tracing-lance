# Retired benchmarks

`capture_v1/emit32`, `capture_v1/emit32_flush`, `memwal_v1/first_append_32x256`,
`replay_v1/wal_after65` and `replay_v1/archive_after65` measured the envelope
WAL and ordinal reader. They are not Cargo targets in the native workspace.
Use their original revision for old measurements. Native benchmarks should
use new IDs and a verified multi-producer fixture; replay benchmarks wait for
the replacement reader.
