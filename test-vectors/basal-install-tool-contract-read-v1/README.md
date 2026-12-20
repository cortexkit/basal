# Install-time tool contract reads

These are synthetic compact JSON **request bodies**, in send order, for the
`SubcCatalog::tool_contract` read of a declared tool on module `cerebellum`.
They are not complete protocol frames or route-open messages. Each file ends in
a newline for use as a text fixture; that newline is not sent on the wire.

1. `role-describe.json` is sent first with empty arguments.
2. `tool-catalog.json` has no preset, but does contain `params: {}`.
3. `tool-catalog-flow-preset.json` is sent only if the first catalog answer's
   tools are empty and it lists the `flow` preset. The preset is in the catalog
   arguments, not the tool-call envelope. A nonempty answer or an empty answer
   without `flow` stops after the second request.

The production read generates a fresh `call_key` for every request as
`basal-catalog-read-{nanos}-{sequence}`, with nanoseconds since the Unix epoch
(zero if the clock is before it) and a process-local atomic counter starting at
zero. The keys are not stable across calls or restarts. To make the samples
reproducible, the recorder checks the real generated keys and replaces only
their values with the synthetic keys shown, using zero for the timestamp and
the request index for the sequence. Every other byte is the output of the real
`tool_body` builder and the same JSON serialization as `SubcTransport::call`.

## Route and bind

For all three requests, `SubcTransport::tool` passes
`RouteTarget::ToolProvider { module_id: "cerebellum" }` to `call`, with
`management = false`. The transport's bind identity is
`{"harness":"basal","session":"basal:flows"}`; its optional build class
is absent. The supervised basal connection supplies the daemon-verified
`reserved:basal` principal; the bind identity itself is not authority.

`call` uses `SubcConsumer::call` with the transport's timeout and otherwise
default `CallOptions` (subc-client-rs 0.49.0). The managed route is unscoped
(`scope: None`), so its call mode is **classic**, not codemode. Call mode is
determined on the provider bind, not sent by basal as a route-open option; the
SDK derives classic from an absent scope if an older daemon omits the mode.
No role versions are declared (`role_versions: None`, omitted on route.open); in particular,
the provider's `tool-provider/v1` description is not a version declaration on
this route. No extra consumer capabilities or explicit consumer identity are
set. The client can reuse a cached route for the same target and identity.
This describes the plain install-time route, not a run-scoped catalog read.

## Regeneration

The test drives `tool_contract` through `read_tool_catalog`, and its recording
transport calls the production `tool_body` function. It uses synthetic catalog
and role answers, verifies ordering, both fallback conditions and fresh key
shape, then compares the serialized bytes and `SHA256SUMS`. No daemon is
simulated by the recorder. Update the samples deliberately with:

```sh
BASAL_WRITE_VECTORS=1 cargo test -p basal-host --lib install_tool_contract_vectors --locked
```
