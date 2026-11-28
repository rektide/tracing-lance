---
type: ProjectGuide
title: tracing-lance
description: Local Lance MemWAL storage for future Rust tracing output.
resource: /README.md
status: storage-foundation
generated: { by: 'model:openai/gpt-6.2-astra#xhigh', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddef207cfffe8OAl0jZktELvGq', title: Extract the qualified storage mechanics into a standalone workspace }
  - { resource: /storage/memwal/README.md, title: Port receipt, storage contract and reproduction }
---

# tracing-lance

[`tracing-lance-memwal`](storage/memwal/README.md) writes a bounded batch of byte strings to one local Lance WAL entry. A separate process can read the complete batch without taking the writer lock or waiting for a table or index. The crate runs on a blocking owner thread and has no dependency on Journallogue or libsystemd.

**The intended output interface is Rust `tracing`.** Applications would emit events and spans with `tracing-*`; a future capture component would decide what those mean, copy what it accepts, and hand bounded batches to storage. Today's API starts at `Writer::append(&[&[u8]])`. It doesn't subscribe to events, define a trace encoding, or promise that an emitted event reached storage. In particular, storage ordinals cannot stand in for a source checkpoint.

The library emits its own status via `tracing` and installs no global subscriber. A future capture component must exclude those diagnostics from its own input. The [port receipt](storage/memwal/README.md) explains exactly where a write becomes visible and what a replacement writer can establish after an uncertain return.
