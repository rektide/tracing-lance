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

## Relationship IDs are dispatch-local

Use explicit parents and `follows_from` predecessors from the same live
`Dispatch` as the event or subject. A foreign span's raw ID can equal a live
local span's ID: the subscriber sees only the number and may resolve it to that
local span. Check provenance where the application still has both handles.

Target roots are not the same as `Layer::with_filter`: another layer can see a
span capture does not. For example, subscriber filtering can hide a contextual
parent and expose a visible ancestor, or suppress a follows-from callback when
one endpoint is disabled for capture. An explicit hidden parent does not fall
back to a contextual ancestor. If a callback arrives and only the predecessor's
target was excluded by capture, the edge row can survive with a null related
endpoint. `Span::none()` supplies no predecessor ID and produces no edge.

The `routing` example demonstrates anchored root matching using the native
public API. Earlier product/reader diagnostics and `local_io` measurements
belong to the old envelope/ordinal implementation.
