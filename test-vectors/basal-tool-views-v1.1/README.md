# Basal tool display fixtures, with summary words

These are synthetic captures from the `tool_display_` tests in Basal's
`tool_provider_conformance` integration test, the same tests and layout as
`test-vectors/basal-tool-views-v1/` in commit
`74759ba8860ad6a45f8046a81f86c3b00791dca5`. Basal now builds on
cortexkit-role-tool-provider 0.15.38 and cortexkit-role-tool-display 0.1.19.

What changed from v1:

- Every view in `tool-views.json` carries `summary` (tool-provider CONTRACT
  §2.1, "Summary words") and `template_revision: 1`. The pins are unchanged:
  summary words are not part of a pin, and the contract allows them to change
  only with a higher `template_revision`. The four historical pins carry the
  same words as the current ones and are still served.
- `display-writes-inline.json` and `display-writes-held.json` are unchanged
  from v1. The records keep the same fields.

## Words and kinds

The apps use the first case whose `when` holds. `kind` is one of the seven
call kinds the contract lists (`command`, `edit`, `read`, `worker`, `message`,
`housekeeping`, `other`); each app's own table of these kinds decides at
which detail level a call shows. App owners: please check the kinds below
against your table.

| Tool | Case (`when`) | `verb` / `now` | `one` / `many` | `same`, `what` | `kind` |
| --- | --- | --- | --- | --- | --- |
| `codemode` | every call | Ran / Running | program / programs | none | `command` |
| `flow` | `action` is `list` or `events` | Checked flows / Checking flows | none | none | `housekeeping` |
| `flow` | `action` is `dry_run` | Previewed / Previewing | flow / flows | `flow_id` | `read` |
| `flow` | `action` is `install`, `instantiate`, `enable`, `disable` or `end` | Changed / Changing | flow / flows | `flow_id` | `edit` |

Calls get the same words whatever their outcome. Apps tell failed and held
calls apart by the standard `outcome` field (`error`, `held`), and Basal's
`basal_outcome` stays in the record as before.

Basal writes no start records, so a running call has no record to match until
its reply. The one exception is a held `codemode` program, whose first record
has `outcome: "held"`. An `install` record gets its `flow_id` only from the
reply, and `instantiate` records carry `template`, not `flow_id`, so those
calls each count once.

## Regenerating

On Linux, from the repository root:

```sh
BASAL_TOOL_DISPLAY_SAMPLES="$PWD/test-vectors/basal-tool-views-v1.1" \
  cargo test --locked -p basal-module --test tool_provider_conformance tool_display_
cd test-vectors/basal-tool-views-v1.1
sha256sum tool-views.json display-writes-inline.json display-writes-held.json > SHA256SUMS
```

The fixtures are formatted for reading, so their whitespace is not the wire
format. Measured durations can differ between runs.
