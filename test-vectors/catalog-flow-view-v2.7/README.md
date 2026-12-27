# Catalog compact flow views v2.7

Complete replies of the real `catalog_consumer.check` handler, recorded as
described in [v2](../catalog-flow-view-v2/README.md). Reviews now say
"automation":

| Where | Before | Now |
| --- | --- | --- |
| Title of a new version | `New flow` | `New automation` |
| Title of an update | `Flow update` | `Automation update` |
| `Waits` | `Can mark your board waits on this flow as met or failed` | `Can mark your board waits on this automation as met or failed` |

The texts change only in `card_section`. Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.

| File | Supersedes |
| --- | --- |
| `cto-added.json`, `cto-added-legacy.json` | [v2.6](../catalog-flow-view-v2.6/README.md) |
| `present-and-added.json`, `update-changed.json`, `update-empty.json`, `added-provider-need.json`, `added-two-keyed-flows.json` | v2 |

`review-too-large.json` didn't change and stays in v2.

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/catalog-flow-view-v2.7 && shasum -a 256 -c SHA256SUMS)
```

The tests compare fresh handler replies with these files byte for byte. To record
them again, run the same command with a scratch folder, then copy the files of
this set and write `SHA256SUMS` anew:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_compact_v2_
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v2.7 \
  cargo test --locked -p basal-module --lib catalog_flow_view_compact_v2_
```
