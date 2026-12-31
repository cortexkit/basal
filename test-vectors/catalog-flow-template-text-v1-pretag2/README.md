# Catalog template update wording, version 1 (not yet tagged)

Two complete `catalog_consumer.check` replies use `review: "compact/v2"`.
The invented packages in `fixtures/examples.json` demonstrate an increased
per-Fonso copy limit, a wider setting, both changes together, and a longer
running time alone. The last update has no growth and is not wider.

- `growth-text-only.json` requests `flow.growth_text`: template growth entries
  contain only `kind` and `item`.
- `with-template-text.json` requests both `flow.growth_text` and
  `flow.template_text`: template growth entries also contain Basal's wording.
  A reader must not request `flow.template_text` unless it accepts `text` on a
  `template_changed` entry.

The test constructs the manifests from these example fields and compares both
handler replies byte for byte. To record the replies to a scratch directory:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-template-text-v1-pretag2 \
  cargo test --locked -p basal-module --lib catalog_flow_update_template_text_examples
```

`SHA256SUMS` covers the inputs in `fixtures/`, both replies and this README.
