# Catalog compact flow views v1.2

These files record successful results of Basal's real
`catalog_consumer.check` handler. They are pretty-printed JSON with a final
newline. The keeper package is public CortexKit source.

Compared with [v1](../catalog-flow-view-v1/), the keeper event's Runs text uses Magic Context's declared `summary`.

- `keeper-v1-initial.json`: the initial review of keeper package version 1.
- `keeper-v2-changed.json`: keeper version 2 (`2.0.0`) reviewed as an update over
  an installed version 1, including its approved wording and unchanged script.

`SHA256SUMS` covers this README and both JSON vectors. Verify it with:

```sh
(cd test-vectors/catalog-flow-view-v1.2 && shasum -a 256 -c SHA256SUMS)
```

The focused handler test compares fresh replies byte-for-byte with these files
and verifies their checksums:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_keeper_v2_full_object_and_real_handler_samples
```

To regenerate into a scratch directory, then review and copy the files here:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v1.2 \
  cargo test --locked -p basal-module --lib catalog_flow_view_keeper_v2_full_object_and_real_handler_samples
```
