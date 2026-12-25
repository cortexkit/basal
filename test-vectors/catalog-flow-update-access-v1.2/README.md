# Catalog flow update access v1.2

These are complete replies from the real `catalog_consumer.check` handler with
`"review": "compact/v2"`, recorded the same way as
[v1.1](../catalog-flow-update-access-v1.1/). Only `card_section` changes in two
files, because approval-card labels and stored-value reset wording changed:

| Reply | Supersedes | Change from v1.1 in `card_section` |
| --- | --- | --- |
| `clearing.json` | v1.1 `clearing.json` | `Upgrade warning: Upgrading clears stored values for every instance whose epoch differs.` is now `Before you update: This update clears what copies of the old version have stored.` |
| `spend-events-templates.json` | v1.1 `spend-events-templates.json` | On the shipment reminder lines, `Parameter batch_size` is now `Setting: batch_size` and `Instance lifetime` is now `How long a copy lives` (`Up to 2 hours`). |

Nothing else differs in these two files: `card_facts.update` (`wider`, `growth`,
`clears_values`), the growth kinds and the compact typed views are unchanged.
The other six samples from v1.1 (`ops.json`, `sinks.json`, `facts-claims.json`,
`roots.json`, `web-keys.json` and `notice-refused.json`) keep their bytes and
stay only in `catalog-flow-update-access-v1.1`, where the test still checks them
and checks their `SHA256SUMS`. Together with those six, the recordings still
cover all 26 reachable growth kinds and the notice-sink refusal, as described in
v1.1's README.

## Provenance and verification

Recorder: `catalog_flow_update_access_recordings` in
`crates/basal-module/src/catalog_flow_update_access_tests.rs`. Without a
recording switch, the test checks `clearing.json` and
`spend-events-templates.json` against this folder, checks the other six against
`catalog-flow-update-access-v1.1`, verifies each folder's checksums, and checks
growth-kind coverage across all of them. On Windows it verifies the committed
roots sample from v1.1 without creating folders in the Windows profile.

```sh
cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-update-access-v1.2 \
  cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
```

Regenerate with the switch in a scratch directory, review and copy only
`clearing.json` and `spend-events-templates.json` here, then check the manifest:

```sh
cd test-vectors/catalog-flow-update-access-v1.2
shasum -a 256 README.md clearing.json spend-events-templates.json > SHA256SUMS
shasum -a 256 -c SHA256SUMS
```
