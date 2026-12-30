# Catalog flow update access v1.3

Complete replies of the real `catalog_consumer.check` handler with
`"review": "compact/v2"`, recorded as described in
[v1.1](../catalog-flow-update-access-v1.1/README.md). Reviews now say "automation":

| Where | Before | Now |
| --- | --- | --- |
| Title of an update | `Flow update` | `Automation update` |
| Wake permission | `even during do-not-disturb` | `even during quiet hours` |
| Warning about a missing event | `…, so for now this flow runs only every minute.` | `…, so for now this automation runs only every minute.` |

The title is in `card_section`. The warning is there and in the typed view's
`warnings`. Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.
Only the wording changes. The `kind` and `item` fields that identify each added
permission stay the same. A wake can interrupt a Fonso's quiet hours, but it
cannot override Do not disturb.

`clearing.json` and `spend-events-templates.json` supersede the files in
[v1.2](../catalog-flow-update-access-v1.2/README.md). `facts-claims.json`,
`ops.json`, `roots.json`, `sinks.json` and `web-keys.json` supersede the files in
v1.1. `notice-refused.json` didn't change and stays in v1.1.

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/catalog-flow-update-access-v1.3 && shasum -a 256 -c SHA256SUMS)
```

The tests compare fresh handler replies with these files byte for byte. To record
them again, run the same command with a scratch folder, then copy the files of
this set and write `SHA256SUMS` anew:

```sh
cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-update-access-v1.3 \
  cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
```
