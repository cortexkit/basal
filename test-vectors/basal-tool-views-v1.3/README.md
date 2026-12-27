# Automations in chat summaries

The `flow` tool now uses template revision 2 for every tool definition it serves.
The tool name, record schema, action values and grouping by `flow_id` stay the
same. A reader with revision 1 replaces the summary words, not the records.

| Actions | Completed | In progress |
| --- | --- | --- |
| `list`, `events` | Checked automations | Checking automations |
| `dry_run` | Previewed 1 automation | Previewing 1 automation |
| `install`, `instantiate`, `enable`, `disable`, `end` | Changed 2 automations | Changing 2 automations |

Compared with [v1.2](../basal-tool-views-v1.2/), the views also include the
two `tp2` identifiers, which use the tool's major version rather than its
semantics number to identify a definition. The `codemode` summary and
both `display.write` recordings are unchanged.

To record the examples from the repository root on Linux:

```sh
BASAL_TOOL_DISPLAY_SAMPLES="$PWD/test-vectors/basal-tool-views-v1.3" \
  cargo test --locked -p basal-module --test tool_provider_conformance tool_display_
cd test-vectors/basal-tool-views-v1.3
sha256sum tool-views.json display-writes-inline.json display-writes-held.json > SHA256SUMS
```

Recorded durations can vary.
