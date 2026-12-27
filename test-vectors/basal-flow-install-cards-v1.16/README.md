# Approval cards that say "automation"

These are the [five v1.15 cases](../basal-flow-install-cards-v1.15/README.md) and
the [card of a removed automation from v1.11](../basal-flow-install-cards-v1.11/README.md),
`removed.json`. They supplement the other earlier sets, which show the same
words for other grants. Only these texts changed:

| Where | Before | Now |
| --- | --- | --- |
| Title of a new version | `New flow` | `New automation` |
| Title of an update | `Flow update` | `Automation update` |
| Label of the fact with the id | `Flow` | `Automation` |

The fact label `Package` and the titles of templates stay. Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.

Cards that were filed before this change keep their earlier words, and Basal
sends such a card again as it was. So a reader has to accept both.

`SHA256SUMS` covers the six JSON files. The test compares all of them byte for
byte. With `BASAL_WRITE_VECTORS=1` in front, the same command writes them and
`SHA256SUMS`:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_say_for_whom_a_flow_works_and_name_its_recipients -- --exact
```
