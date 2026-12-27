# Basal movement exchanges (`basal-flows/2`, pre-tag)

Captured from the real `agent-data` service with synthetic IDs and an in-memory
Engram door. Each named JSON exchange holds a `request` and either a `reply`
(with a `result` envelope) or an `error`. The source advertises both reader
formats and only `basal-flows/2` for writes. Nonempty cuts name one Basal item
whose digest covers the `basal-flows/2` stream header and records.

| Files | Cases |
| --- | --- |
| `source-flows.json`, `receiver-flows.json` | Prepare, export, import with a dropped queued event, activate, release. |
| `source-empty.json`, `receiver-empty.json` | Move without a Basal item. |
| `receiver-clean.json` | Import without drops. |
| `source-refusals.json`, `receiver-refusals.json` | Busy, early release, wrong caller and a local flow conflict. |

Regenerate on Linux from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --lib basal_agent_data_vectors_match_service
```

Without `BASAL_WRITE_VECTORS=1` the test compares the recordings and
`SHA256SUMS` byte for byte. The tagged `basal-agent-data-v1` recordings are
unchanged and serve as legacy reader fixtures.
