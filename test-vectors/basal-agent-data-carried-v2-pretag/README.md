# Basal carried movement exchanges (`basal-flows/2`, pre-tag)

Captured from the real `agent-data` service with synthetic IDs and an in-memory
Engram door. Each named JSON exchange holds a `request` and either a `reply`
(with a `result` envelope) or an `error`.

The source writes a `basal-flows/2` stream. Receivers read that original
stream without a sealed cut: `late.json` imports after the move, and `move.json`
imports under a subsequent cut. In both cases the flow waits for local approval.
`refusals.json` records refusal to import a trimmed stream.

Regenerate on Linux from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --lib basal_agent_data_carried_vectors_match_service
```

Without `BASAL_WRITE_VECTORS=1` the test compares the recordings and
`SHA256SUMS` byte for byte. The tagged `basal-agent-data-carried-v1` recordings
are unchanged and serve as legacy reader fixtures.
