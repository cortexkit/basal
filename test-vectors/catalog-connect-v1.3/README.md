# Catalog flow Connect v1.3

The three samples of [catalog-connect-v1](../catalog-connect-v1/README.md), which
describes them. The number skips to v1.3 because the tags v1.1 and v1.2 were given
to earlier states of this repository. Reviews and cards now say "automation":

| File | Where | Before | Now |
| --- | --- | --- | --- |
| `check-needs.json` | Title in `card_section` | `New flow` | `New automation` |
| `ensure-provider.json` | `title` of the filed card | `New flow` | `New automation` |
| `ensure-provider.json` | Label of the fact with the id | `Flow` | `Automation` |

`ensure-missing-reference.json` has the same bytes as in v1. Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.

`SHA256SUMS` covers the three JSON files. The test compares them byte for byte.
To record the files and `SHA256SUMS` again:

```sh
BASAL_RECORD_CATALOG_CONNECT_VECTORS="$PWD/test-vectors/catalog-connect-v1.3" \
  cargo test --locked -p basal-module --lib catalog_provider_connection_files_version_scoped_statements
```
