# Catalog template update wording, version 1 (not yet tagged)

Two complete `catalog_consumer.check` replies using `review: "compact/v2"`.
Each checks three Catalog updates: GitHub CI failures (5 to 6), GitHub activity
(8 to 9), and Pull request review feedback (5 to 6). In all three, the only
wider permission is letting new copies run without a scheduled end.

- `growth-text-only.json` was recorded with Basal before this change. The
  request's `accepts` is `["flow.growth_text"]`. New Basal returns the same
  bytes, including exactly one `{ "kind": "template_changed", "item":
  "template" }` growth entry per package.
- `with-template-text.json` names both `flow.growth_text` and
  `flow.template_text` in `accepts`. The only new line in each package's
  `card_facts.*.update.growth[0]` is `text`: “New copies can run until you stop
  them. Before, they ended after 365 days at most.” A reader must not ask for
  `flow.template_text` unless it accepts `text` on a `template_changed` entry.

The before manifests in `fixtures/` come from the parent of commit `ab7a204f4`,
as does the old GitHub activity script; the other two scripts did not change.
The test uses the current versions from `templates/`, wraps them for Catalog
with the matching Catalog ids, and stands in for Service Connections.

The tests compare both handler replies byte for byte. To record the current
replies to a scratch directory:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-template-text-v1-pretag \
  cargo test --locked -p basal-module --lib catalog_template_text
```

`SHA256SUMS` covers the inputs in `fixtures/`, both replies and this README.
