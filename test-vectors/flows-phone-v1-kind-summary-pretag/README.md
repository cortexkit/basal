# Phone samples: automation kinds and short rows

These are bare replies from the phone's real handlers for a synthetic computer.

- `overview.json`: three Catalog reminder copies for two Fonsos, plus one
  reminder still running from the old package name. All four have the same
  `kind`; their original titles and versions still describe the copies. The
  installed Catalog version supplies the kind's words. The other rows are a
  persona copy, an automation managed by a module, and a Fonso's own automation
  with no package and a purpose long enough to end its summary with an ellipsis.
  The Fonso's automation shows a recurring due time; the reminders show a
  one-time due time. Event-started rows have no next run time.
- `details-old-reminder.json`: the old reminder's one-time due time, short
  purpose, old template name and current kind, alongside its full manifest.
- `templates.json`: the installed Catalog reminder template, with its purpose
  and short summary.

`SHA256SUMS` covers the JSON files. To record them:

```sh
BASAL_RECORD_PHONE_KIND_VECTORS="$PWD/test-vectors/flows-phone-v1-kind-summary-pretag" \
  cargo test -p basal-module --test phone_flows phone_kind_vectors::phone_kind_summary_and_next_run_vectors -- --exact
```
