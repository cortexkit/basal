# Catalog compact flow views v1.3

These files record successful results of Basal's real
`catalog_consumer.check` handler. They are pretty-printed JSON with a final
newline. The keeper package is public CortexKit source.

Compared with earlier folders, this set supersedes only the four files whose
bytes changed. The other samples in
[catalog-flow-view-v1](../catalog-flow-view-v1/),
[v1.1](../catalog-flow-view-v1.1/) and
[v1.2](../catalog-flow-view-v1.2/) are unchanged and stay in those folders,
where their tests still check them.

What differs from the earlier captures:

- `keeper-v1-initial.json` and `keeper-v2-changed.json` supersede the files in
  v1.2. The test catalog now gives Magic Context's `memory_keeper_list` event
  the summary `the daily list of memory suggestions is ready`, which Magic
  Context declares now, instead of the outdated noun phrase
  `Magic Context's daily list of memory keeper decisions`. The Runs text is now
  `When the daily list of memory suggestions is ready`. It changes
  `flows[0].flow.runs` in both files and the `Runs:` line of `card_section` in
  `keeper-v1-initial.json`. Nothing else changes in those two files.
- `template-parameter.json` and `persona-cto-check.reply.json` supersede the
  files in v1. Only `card_section` changes, in its template fact lines:
  `Parameter <name>` is now `Setting: <name>`, `Instance lifetime` is now
  `How long a copy lives`, and `Set per instance` is now `Set for each copy`
  for non-schedule placeholders with clearer wording (`endpoint names the
  website it may load from, any page there`). The `Set per instance` row for the
  schedule placeholder `at` is omitted because the Runs row already says
  `once, at a time each Fonso sets`. The typed compact views are unchanged.

- `keeper-v1-initial.json`: the initial review of keeper package version 1.
- `keeper-v2-changed.json`: keeper version 2 (`2.0.0`) reviewed as an update over
  an installed version 1.
- `template-parameter.json`: a parameterized web-watch package review.
- `persona-cto-check.reply.json`: the full check reply for the published
  board-tidy and remind-at packages (`{"result": ...}`).

`SHA256SUMS` covers this README and the four JSON vectors. Verify it with:

```sh
(cd test-vectors/catalog-flow-view-v1.3 && shasum -a 256 -c SHA256SUMS)
```

The focused handler tests compare fresh replies byte-for-byte with these files
and verify their checksums (and v1 and v1.1 for the unchanged files):

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_
```

To regenerate into a scratch directory, then review and copy the four JSON files
listed above here:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v1.3 \
  cargo test --locked -p basal-module --lib catalog_flow_view_
```
