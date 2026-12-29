# flows-phone-v1 vectors

Generated from basal's real handlers (`flows-phone-v1`).

- Each **success** file holds the bare op result. Basal's live management
  reply wraps that body as `{"result": <body>}`
  (`crates/basal-module/src/serve.rs:464`).
- Each **refusal** file holds `{"error": {code, message}}`, which arrives
  live as a protocol error frame.
- `SHA256SUMS` covers the vector files in this directory.

## Held installs

`overview-held.json` and `details-held.json` show a held install with
`reason: "catalog_status_stale"` and `since_ms` present.
`overview-held-no-since.json` and `details-held-no-since.json` show the same
hold with `since_ms` absent because core supplied no stale time.
`install_hold` is optional and present only while the pinned flow version is
held; a hold does not disable the flow.

The overview request is `flow.overview` with `{}`; the details request is
`flow.details` with `{"flow_id":"flow-phone-held"}`. Like the other success
samples, these files contain the bare handler result, not a request or a
protocol envelope.

Regenerate the ordinary vectors and their checksums through the real handlers with:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --test phone_flows phone_vectors_match_real_dispatch_and_sha256sums -- --exact
```

Run the same command without `BASAL_WRITE_VECTORS=1` to check for drift.

## Pause and resume

Pausing is `flow.disable {"flow_id":...}` and resuming is `flow.enable
{"flow_id":...}`; the apps send no `reason`. The `phone` files are answers to
Connected Devices, the `desktop` files to the stamped desktop app. The answers
are the same for both.

| File | What it shows |
| --- | --- |
| `pause-phone.json`, `pause-desktop.json` | The flow was running and is now paused: `changed: true`. |
| `pause-phone-repeat.json`, `pause-desktop-repeat.json` | The same request again: `changed: false`. |
| `resume-phone.json`, `resume-desktop.json` | The flow was paused and now runs again: `changed: true`. |
| `resume-phone-repeat.json`, `resume-desktop-repeat.json` | The same request again: `changed: false`. |
| `details-paused-phone.json`, `details-paused-desktop.json` | `flow.details` while paused from there. Both show `disabled.by: "operator"`. |
| `refusal-resume-persona-off.json` | The persona switch holds the flow: `persona_off`. |
| `refusal-resume-agent-retired.json` | The flow's agent is retired: `agent_retired`, with the evidence in `detail`. |
| `refusal-pause-operator-carrier-required.json`, `refusal-resume-operator-carrier-required.json` | A local caller without the daemon's stamp. |

## Allowed actions

Every row of `flow.overview` and its watch, and `flow.details`, has
`allowed_actions`: any of `pause`, `resume` and `uninstall`, or `[]`. A row
without it comes from an older version. Examples:

| File | `allowed_actions` |
| --- | --- |
| `details.json` | `["pause", "uninstall"]`: an enabled flow. |
| `details-paused-phone.json` | `["resume", "uninstall"]`: a paused flow. |
| `overview-managed-by-persona.json` | `["pause"]`: a copy that a module keeps in place, so it can't be uninstalled here. |
| `details-persona-switch-disabled.json` | `[]`: such a copy while its persona is off. |
| `overview-copies-and-removed.json` | `[]` for the removed flow. |

Every overview, details and watch sample from before gained only this member.

## Persona switch

`overview-persona-off.json` is the result of `flow.overview {}` after an
operator switches a bound pair off and one agent records its own disable.
Both rows have `persona.off: true`, but `disabled.by` distinguishes the switch
(`persona`) from the agent (`owner`). `details-persona-switch-disabled.json`
and `details-persona-owner-disabled.json` show `flow.details` for the two
respective flow ids in that overview. The generator above captures all three
replies and uses `persona.package` and `persona.id` from the bound row to make
the switch request.

`overview-persona-title.json` shows `persona.title` for a flow whose persona
was registered with a display title. `templates-persona-title.json` shows
the same persona's title under `made_by.persona_titles`, alongside the
unchanged `made_by.personas` ID list. The untitled samples omit both new fields.

## Managed copies

Each of these `flow.overview {}` replies contains one copy:

| File | What the entry shows |
| --- | --- |
| `overview-managed-by-persona.json` | An ensured board-tidy copy with `managed_by.kind: "persona"` and the persona's id and title. |
| `overview-managed-by-module.json` | An ensured copy with `managed_by.kind: "module"` and the reconciling module's id. |
| `overview-own-remind-at.json` | An agent's own remind-at copy shows the version's `persona` binding and the owner as `made_by`, but omits `managed_by`. |
| `overview-own-docs-proposals.json` | An agent instantiated a docs-proposals copy before any ensure. It shows the owner as `made_by` and omits `managed_by`. |

### Changes to existing vectors

The following existing vectors gained only `managed_by` on ensured copies;
clients pinning these vectors should update the corresponding hashes:

- `details-persona-owner-disabled.json`
- `details-persona-switch-disabled.json`
- `overview-copies-and-removed.json`
- `overview-persona-off.json`
- `overview-persona-title.json`

## Trigger and run facts

`flow.overview`, the overview watch bodies, and `flow.details` include `when`
alongside the existing display text `trigger` when the version's manifest is
available. `when.schedule` contains only the declared `cron`, `interval`, `at`,
and `tz` members; a template's `at` is the resolved RFC 3339 instant.
`when.events` lists only each event's `module` and `name`. Either member is
omitted if no such trigger is declared. `when.repeats` is false only for an
`at` schedule without events.

| File | What the entry shows |
| --- | --- |
| `overview-own-cron.json` | An agent-owned flow with `when.schedule.cron` and `tz`, and `repeats: true`. |
| `overview-own-remind-at.json` | A template copy with `when.schedule.at`, `repeats: false`, `expires_at_ms`, and `made_by.agent_id` matching `owner`. |
| `overview-own-docs-proposals.json` | An event template copy with `when.events` and `repeats: true`. |
| `overview-first-match.json`, `details-first-match.json` | A synthetic event template version with `ends: "first_match"`, still with `repeats: true`. `ends` is the author's declaration, not a change to the trigger or a runtime guarantee. |

`made_by` is present whenever the maker was recorded, including for self-made
copies; `managed_by` continues to identify reconciled copies. `ends` is omitted
when the serving version has no declaration. Older samples gain only these
additive reply facts (`when` and recorded self-makers); watch digests and file
checksums are computed from the new bytes.

`last_run` is `null` until a run has completed. Otherwise it gives `at_ms`
(completion time) and `outcome`. The details `runs` array also shows
`run_id`, `trigger`, `admitted_at_ms`, `ended_at_ms`, `outcome`, `error_kind`,
and `error` for each included run. `overview.json` and `details.json` show a
failed run.

## Templates and removed flows

`overview-copies-and-removed.json` is the result of `flow.overview`
with `{"include_removed":true,"removed_limit":1}`. It includes two template
copies created by prefrontal for an agent, a persona package copy, and a removed
page with a cursor. The older template copy uses the later name pattern because
it has no `at` parameter. `templates.json` is `flow.templates {}` over the same
store and shows a declared icon, parameter titles and enum labels. In that
reply `limit` has numeric bounds (`1`, `5`) and `every` has duration strings
(`"5m"`, `"1d"`). Readers must accept both in one list.

`details-copy-no-display.json` shows the older copy before the template had a
`display` block; `icon` and `name` are absent. `details-copy-display.json` shows
the newer copy, whose `name.parts` includes a `time_ms` piece. The same part
appears in `overview-copies-and-removed.json`.

## Overview watch

`overview-watch.json` captures `flow.overview_watch {"include_removed":true}`
from the real SDK handler: the open snapshot, the snapshot after approving
new display wording for a copy that still runs version 1, and the empty
protocol `StreamEnd` on cancel. `read` and `changedRead`
are the corresponding bare `flow.overview` answers. `snapshot` and `changed`
are the actual app-read-watch-v1 StreamData JSON bodies, including the SHA-256
digest of each encoded answer. `end` records the protocol frame type and its
empty body bytes; it is not a JSON notice emitted to the app.

The asynchronous SDK generator owns this sample and its checksum. Regenerate the
watch sample before running the ordinary generator above:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --lib overview_watch_vectors_match_real_handler_and_sha256sums
```

Without `BASAL_WRITE_VECTORS=1`, the same test checks frame and checksum drift.
Both generators support `BASAL_PRINT_PHONE_VECTORS=1` to print their generated
files without rewriting the checkout.

## Catalog copies

`overview-catalog-update-open.json` and `details-catalog-update-open.json`
show a wider update waiting on a card while the copy still serves its approved
version. The matching `*-catalog-update-vault-failed.json` samples show a vault
refusal instead of an open card: `update_pending` has a null `card_id` and a
`code`. Otherwise `update_pending` is omitted.

`details-catalog-approved.json` shows the first card approval.
`details-catalog-no-growth.json` shows the same copy after two not-wider
updates, including the serving version's approval provenance and the three
versions in `installs`.

Regenerate these six samples and their checksums through the real handlers:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --lib catalog_phone_vectors_match_real_handlers
```

Omit `BASAL_WRITE_VECTORS=1` to compare against the checked-in bytes.

## Catalog templates

`templates-catalog-template.json` is `flow.templates {}` with one catalog
template installed and its old per-computer package superseded.
`details-catalog-template.json` is `flow.details` for an instance created from
version 1 of that template. The listing shows version 2 after an update, while
the instance details retain the version and manifest that started the copy.

To record these samples from the handlers, set
`BASAL_RECORD_CATALOG_TEMPLATE_PHONE_VECTORS` to the output directory and run
`cargo test --locked -p basal-module --lib catalog_templates_phone_vectors_use_installed_and_pinned_versions`.
Update the two corresponding entries in `SHA256SUMS` with the recorded hashes.
