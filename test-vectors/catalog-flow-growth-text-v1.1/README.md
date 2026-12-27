# New access in the provider's own words, v1.1

The two replies of [v1](../catalog-flow-growth-text-v1/README.md), which they
supersede. Only the title in `card_section` changed:

| Where | Before | Now |
| --- | --- | --- |
| Title of an update | `Flow update` | `Automation update` |

Member names, `flow` as a `kind`, ids, code hashes and scripts are unchanged.

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/catalog-flow-growth-text-v1.1 && shasum -a 256 -c SHA256SUMS)
```

The tests compare fresh handler replies with these files byte for byte. To record
them again, run the same command with a scratch folder, then copy the files of
this set and write `SHA256SUMS` anew:

```sh
cargo test --locked -p basal-module --lib new_operations_carry_their_providers_words_for_a_caller_that_reads_them
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-growth-text-v1.1 \
  cargo test --locked -p basal-module --lib new_operations_carry_their_providers_words_for_a_caller_that_reads_them
```
