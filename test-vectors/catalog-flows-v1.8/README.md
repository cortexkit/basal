# Catalog flow replies v1.8

Two samples from the real handlers. `check-reply.json` supersedes the file in
[v1.6](../catalog-flows-v1.6/README.md), and `first-use-card-request.json` the file
in [v1](../catalog-flows-v1/README.md). Reviews and cards now say "automation":

| Where | Before | Now |
| --- | --- | --- |
| Title of a new version | `New flow` | `New automation` |
| Title of an update | `Flow update` | `Automation update` |
| Fact label for the id, in `first-use-card-request.json` | `Flow` | `Automation` |

Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.
`first-use-card-request.json` also has no `flow_install.token_usage`, which Basal
stopped sending before this set.

The other samples of v1 and [v1.7](../catalog-flows-v1.7/README.md) didn't change
and stay there.

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/catalog-flows-v1.8 && shasum -a 256 -c SHA256SUMS)
```

Two tests compare fresh results with these files byte for byte. To record them
again, run them with a scratch folder, then copy these two files and write
`SHA256SUMS` anew:

```sh
cargo test --locked -p basal-module --lib catalog_consumer_records_real_handler_replies_and_generation_read
cargo test --locked -p basal-module --lib catalog_copy_records_real_first_use_card_and_runs_catalog_bytes
```

The switch is `BASAL_RECORD_CATALOG_VECTORS="$PWD/target/scratch/catalog-flows-v1.8"`.
