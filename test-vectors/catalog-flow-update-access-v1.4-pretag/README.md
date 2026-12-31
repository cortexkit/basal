# Catalog flow update access v1.4 (not yet tagged)

`spend-events-templates.json` is the current complete `catalog_consumer.check`
reply with `review: "compact/v2"` for the same examples in
[v1.3](../catalog-flow-update-access-v1.3/README.md). A longer lifetime alone
is no longer treated as more access, so the shipment reminder no longer has a
`template_changed` entry for its template limit. Its wider setting and event
trigger still appear. The other v1.3 samples are unchanged.

The test compares the reply byte for byte. To record it in a scratch directory:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-update-access-v1.4-pretag \
  cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
```

`SHA256SUMS` covers the reply and this README.
