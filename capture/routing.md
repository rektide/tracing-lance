# Subscriber routing

The layer records only its explicitly selected application target roots. It
doesn't install a global filter or disable another layer's callsites. Use
`ProducerConfig::target_roots` for additional roots. Capture rejects roots in
backend namespaces such as `lance` and `tracing_lance`. Reserve a distinct
target for application operational logs if they must not feed capture.

Counters, blocking control results, and optional checked field diagnostics are
the producer's reporting surfaces. A checked diagnostic hook is synchronous,
reports names/layout rather than values, and is under the mapper reentrancy
guard. Avoid blocking I/O or emitting diagnostic events into the capture layer.

The `routing` example demonstrates anchored root matching using the native
public API. Earlier product/reader diagnostics and `local_io` measurements
belong to the old envelope/ordinal implementation.
