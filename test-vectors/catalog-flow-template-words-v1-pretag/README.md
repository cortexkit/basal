# Catalog template update phrases, version 1 (not yet tagged)

Two complete `catalog_consumer.check` replies use `review: "compact/v2"`.
The invented packages in `fixtures/examples.json` demonstrate an increased
per-Fonso copy limit, a wider setting, both changes together, showing a due
date, and six widened settings in one growth entry. The last entry's English
text is cut short, but its phrase list includes all six changes in order.

- `with-template-words.json` requests `flow.growth_text`, `flow.template_text`
  and `flow.template_words`: template growth entries have both `text` and
  `words`. The phrases name Basal as their owner and use the codes in
  `causes-basal.json`.
- `without-template-words.json` makes the same request without
  `flow.template_words`: the English `text` is identical, and there is no
  `words` member.

The test constructs the manifests from these example fields and compares both
handler replies byte for byte. To record the replies to a scratch directory:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-template-words-v1-pretag \
  cargo test --locked -p basal-module --lib catalog_flow_update_template_words_examples
```

`SHA256SUMS` covers the inputs in `fixtures/`, both replies and this README.
