# Basal archive and restore exchanges (`basal-flows/2`, pre-tag)

Captured from the real `agent-data` service with synthetic IDs and an in-memory
Engram door. Each named JSON exchange holds a `request` and either a `reply`
(with a `result` envelope) or an `error`.

In `source-archive.json`, Basal prepares a `basal-flows/2` item and releases
it to an archive. Entorhinal publishes the same item under each restore cut.
`restore-same-computer.json` reopens a retained copy with approvals intact;
`restore-elsewhere.json` restores to a machine that has not approved the flow;
`restore-abort.json` leaves the retained copy archived. The other captures
cover an invalid prepare request and an attempt to reinstall while archived.

Regenerate on Linux from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --lib basal_agent_data_archive_vectors_match_service
```

Without `BASAL_WRITE_VECTORS=1` the test compares the recordings and
`SHA256SUMS` byte for byte. The tagged `basal-agent-data-archive-v1`
recordings are unchanged and serve as legacy reader fixtures.
