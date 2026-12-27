# Catalog compact flow views v1.4

Complete replies of the real `catalog_consumer.check` handler, recorded as
described in [v1](../catalog-flow-view-v1/README.md) and
[v1.3](../catalog-flow-view-v1.3/README.md). Reviews now say "automation":

| Where | Before | Now |
| --- | --- | --- |
| Title of a new version | `New flow` | `New automation` |
| Title of an update | `Flow update` | `Automation update` |
| `Waits` | `Can mark your board waits on this flow as met or failed` | `Can mark your board waits on this automation as met or failed` |

The texts change only in `card_section`. Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.

| File | Supersedes |
| --- | --- |
| `keeper-v1-initial.json`, `keeper-v2-changed.json`, `extra-access.json`, `persona-cto-check.reply.json` | v1.3 |
| `persona-mixed.json` | [v1.1](../catalog-flow-view-v1.1/README.md) |
| `two-flows.json`, `oversize-omitted.json` | v1 |

The other samples in those sets didn't change and stay there.

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/catalog-flow-view-v1.4 && shasum -a 256 -c SHA256SUMS)
```

The tests compare fresh handler replies with these files byte for byte. To record
them again, run the same command with a scratch folder, then copy the files of
this set and write `SHA256SUMS` anew:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v1.4 \
  cargo test --locked -p basal-module --lib catalog_flow_view_
```
