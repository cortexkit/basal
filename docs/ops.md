# Agent-facing basal operations

Basal serves the `flow` tool alongside `codemode`. Core selects it with the tool capability tag `basal:flow.manage/v1`; until core selects that tag and retires its wrapper, agents use core's scoped relay to `flow.install`, `flow.dry_run`, `flow.disable`, `flow.enable`, `flow.list`, `flow.instantiate` and `flow.instance.end`. Caller identity comes from `attributes.agent_id` on the daemon's core-owned route scope stamp, never request parameters. `flow.health` is an operator and core pull view, not relayed to agents. Core does not poll it; basal pushes durable owner notices for failure episodes and rate auto-disables.

The daemon delivers agent-facing `codemode` calls directly to basal; prefrontal does not forward them. See [codemode](#codemode).

Basal routes to `prefrontal` and admits only `reserved:prefrontal` as that module. Stored flow, template and package versions may still name `prefrontal-core` in their approved bytes; basal uses `prefrontal` when running those versions without changing their bytes or approval hash. New manifest bytes must use `prefrontal`. Re-sending an identical stored version remains idempotent.

Package management is not agent-relayed: `package.register` is available to the attested operator and core; `package.get`, `package.catalog_status`, `flow.instance.ensure`, and `flow.instance.remove` are core-only. The attested operator is a caller on a route the daemon stamps as the reserved `callosum` module, the operator's own module. A plain local caller is a process holding the daemon's direct connection key, on a route with no scope, which the daemon cannot vouch for. A plain local caller refused any of these receives `operator_attestation_required`, consistently with the other management operations; other unauthorized callers receive `not_permitted`. See [package manifests](packages.md).

Shapes below use type names, `|` for alternatives, and a one-element array to describe each array item. `?` on a request key means optional. Reply keys are always present unless a key is marked optional with `?`. `object` and `any` describe open JSON values.

## attribution.read

Read-only management **query**, admitted only for the daemon-attested,
unscoped `reserved:astrocyte` caller. All other callers, including the operator,
core, local callers and scoped routes, receive `not_permitted`.

Request: `{"method":"attribution.read","params":{"after":0,"limit":100}}`.
`after` is a nonnegative integer sequence cursor (default 0); `limit` is an
integer from 1 to 500 (default 100). Unknown fields and invalid values are
refused with `invalid_params`. Response: `{"facts":[object],"next":integer|null,
"through":integer}`. Facts are in permanent insertion order after the cursor;
`next` is the last returned sequence when another page remains, otherwise null.
`through` is the highest sequence in the read snapshot, or 0 for an empty feed.
Resume a fully drained feed from `through` to discover later facts.

Each fact contains `fact_id`, `supersedes`, `subject`, `alfonso` (the owning
agent id, or null when the owner is not an agent), `parent`,
`workload`, `task`, `project_id` (null), `effective_from_ms` and `recorded_at_ms`.
Bodies are under 4 KiB and contain ids and open names, not prompts, source text
or paths. `workload` is 1–64 bytes of lowercase ASCII letters, digits, `_`, `-`;
`task` additionally permits `.` and is at most 128 bytes. Facts cannot be updated
or deleted. Each insertion atomically queues `attribution.fact` for
`ck.{acct}.event.basal.attribution_fact.v1`, without a reader suffix, with the
fact body and `Nats-Msg-Id` equal to `fact_id`.

Flow facts begin at first approval, or instance creation. Their ids are
`basal:flow:<flow_id>:v<approval version>` or `basal:flow:<flow_id>:created` for
instances. After a restore, new flow facts append `:<store_id>` to these ids.
Existing facts keep their ids. New sequence numbers in a restored store start
at least at the recording time in milliseconds. Treat ids as opaque and allow
gaps in the sequence. A later approval changing owner appends a fact superseding the prior
flow fact; same-owner approvals do not. Session facts use
`basal:session:<exact session name>`, subject runner and harness `broca`, and never
supersede. A flow session names its parent flow; a program session names the
admitted bind's runner/harness/session only when basal holds all three. The
current bind holds only harness/session, so program parents are null; basal
never guesses a runner. Program ownership
uses the worker's attested `on_behalf_of_agent`, otherwise the agent's id.

Migration backfill uses current flow ownership, not reconstructed historical
owner changes. Never-approved flows and program sessions whose owner record
has already been pruned are excluded. A backfilled session's
`effective_from_ms` is a **lower bound**, not the exact send time: it uses a
retained intent/reservation time where available, otherwise the flow's first
approval/instance creation or the program's admission time. **Live session
facts use the prepare clock**. Samples and regeneration instructions are in
[attribution-facts-v1](../test-vectors/attribution-facts-v1/README.md).

## basal diagnostics.findings

Read-only management **query**, also listed in basal's `flow_operations` for
self-diagnosis flows. Request: `{"method":"diagnostics.findings","params":{"window_ms":21600000}}`.
Omitted/null params or window use six hours; integer windows must be in
1–604,800,000 ms. Unknown params and invalid windows are errors, never clamped.
The [v1 contract](../test-vectors/diagnostics-findings-v1/README.md) defines the
reply: `{"result":{"generated_at_ms":…, "window_ms":…, "findings":[…]}}`.
Every finding includes `check`, stable `key`, `severity`, positive `count`,
`first_seen_ms`, `last_seen_ms`, `summary`, `samples`, and `hint`.

Admission uses only daemon route stamps: unscoped `reserved:callosum` and
`reserved:prefrontal`; authorized core-owned agent Head scopes with no
flow/run identity; and authorized core-owned scopes carrying a nonempty
`flow_id`, except Worker scopes. Workers, foreign/unauthorized owners, direct
local callers and dev desktop apps are refused. No repair, delivery, reconcile
or enable operation is performed. A failed store read is an error frame.

| Check | Key | Severity | Threshold / evidence |
| --- | --- | --- | --- |
| `event_reader` | `bus` | error | Immediately while the configured reader is disconnected or reports an error/restart. |
| `flows_failing` | flow ID | warn / error | Enabled flow with at least 3 counted consecutive failures; any runtime auto-disable is error, even without 3 failed runs (rate saturation can disable a flow). Count is the failure streak, or 1 for an auto-disable without failures. |
| `runs_overdue` | `deadline`, `deferred` | warn | Unfinished run at least 1 minute past its deadline, which moves by the time the computer slept, or active deferred call at least 1 minute past `retry_not_before`; allows the normal engine sweep. |
| `reconcile_pending` | `runs`, `decisions` | warn | Reconcile run admitted at least 1 hour ago, or open decision card created at least 1 hour ago; avoids nagging during normal human response time. |
| `grant_lost` | `disabled` | warn | Immediately for flows disabled with reason `grant_lost`. Count is disabled flows. |
| `agent_move_frozen` | `freeze` | warn | An agent frozen for a move for at least 6 hours: its flows run nothing until the move is released or aborted. Samples name the agent and the cut. |
| `moved_flows_pending` | `approval` | warn | Flows that moved in from another computer approved there and have waited at least 24 hours to run here. `flow.list` says why each of them waits. A flow that was uninstalled, whose card was declined or ended without an answer, or whose agent is being moved or archived isn't counted. Count is waiting flows; samples name the flow, its agent and the `reason`, one of the codes under [Moving an agent's flows](#moving-an-agents-flows-agent-datav1). |
| `outbox_stuck` | `undelivered` | warn | Owner-notice, message about cards, late-result wake, attribution-fact or changed-copy bus publications pending for at least 1 hour, plus other undelivered outbox rows, excluding permanent secret-revocation failures. A bus-only event is never a pending call. |
| `outbox_stuck` | `secret_revocations` | error | Immediately for undelivered secret revocations with `failed_at`: grants may still be live. |
| `quarantined` | `schedules_and_fires`, `outcomes` | warn | Any `schedule.corrupt` audit events or quarantined call outcomes in the requested window. Counts are audit events or outcome rows. |
| `worker_pool` | `flows`, `codemode` | warn | Immediately while either pool records a spawn error or retry backoff. |

Standing conditions ignore the lookback, including old failure streaks and lost
grants. Only quarantine history is windowed. Basal does not record reader
outage start times, restart counts or typed provider cause codes, nor pool
failure start times: those findings use the report time and fixed safe category
codes (`reader_failed`, `reader_connecting`, `spawn_backoff`), not raw errors or
invented outage durations. Run reconcile state-entry time is also unavailable;
its admission-age proxy can include time spent running before reconciliation.
Pending runs without a recorded deadline cannot be diagnosed as past-deadline.
Scheduler quarantine is historical audit evidence, not proof that corruption
remains unrepaired; fire corruption does not reliably record a fire ID.

Samples contain only identifiers, counts, status flags, codes and times—never scripts,
arguments, event/card/outbox bodies, grant references or provider error text.
Store scans are not row-limited. Findings sort by severity, descending count,
check, then key. Each has at most 5 samples; `count` is before trimming. Basal
removes samples first, then tail findings, until the compact whole response
body is strictly below 65,536 bytes. Omission is not proof of health or complete
evidence; there is no continuation or truncation field. Hints are guidance,
not instructions to execute automatically.

## restore.here

Read-only management **query** for replacement-computer restore planning before
confirmation. Request: `{"method":"restore.here","params":{}}`. `params` must be
an empty JSON object: omitted or `null` params, non-object params, or any key are
refused with `invalid_params`. There is no fallback query, cache or store path.

Admission uses only the daemon's route stamp and is confined to this operation:
the route must target basal's management surface (not the tool or an internal
service surface), carry `principal` `direct` and no scope, classify as
`Caller::Local` (so an operator-app stamp that makes it `Caller::OperatorApp`
does not qualify), and carry no `fed-` or `fed:` harness prefix in its bind
identity. Every other caller or route — attested operator, core, modules,
agent/Fonso scopes, worker or flow scopes, federated scopes, phones (including
anything relayed by Callosum or a `fed-` harness), tool routes, unbound or closed
routes — is refused (`not_permitted`, or `flow_scope_not_supported` for a
flow-scoped route). `restore.here` is not in `phone_operations`, not in
`flow_operations`, has no operation title and is not a tool action. No meaning
of `Caller::Local` changes for other operations.

The reply body on the wire is the bare JSON object itself, **not** wrapped in a
`{"result":…}` envelope; every other management operation keeps its existing
`{"result":…}` wrapper. When local automations exist, the reply has this shape
(ids shortened here):

```json
{"here_now":[{"what":"automations","count":2,"ids":["flow-a","flow-b"]}]}
```

`count` includes every current local automation, including each Fonso's own
copies. The list of Fonsos alone would not cover every automation, for example
one belonging to an archived Fonso. Missing or conflicting owner evidence
refuses the query because the owner determines whether a copy is still local.

Each id is the lowercase hexadecimal SHA-256 of the UTF-8 bytes of
`basal/restore/automation/v1`, one zero byte, then the UTF-8 bytes of `flow_id`.
The running and offline readers use the same ids. They sort by byte value and
report at most the first 200. For more than 200, `count` still covers the full
set and `ids_sha256` is the lowercase hexadecimal SHA-256 of all sorted ids,
each followed by a line feed. A change outside the first 200 changes the digest.

Included are current enabled, disabled and pending/unapproved automations (a
flow row created by an install whose approval is still pending counts, and a
flow that moved in and waits for local approval counts). Left out are rows kept
only as history or no longer on this computer: `removed` rows (operator
uninstalls, ended instances, move tombstones), flows held as `moved` to another
computer, retired flows (including flows whose resolved Fonso owner is in
`retired_agent_confirmations`), and expired or revoked template instances.
Frozen or archived agents still have local flow rows and are kept for review.

When all checks pass and no automations are present, the reply is exactly
`{"here_now":[]}`. Failures never return a partial list:

- A request to revoke access to a saved key must reach the vault before
  Automations can replace the local store. A scheduled retry still counts as
  pending. The running module and the stopped command both check this queue,
  including a final check under the folder lock before placement:

  ```json
  {"here_now":[],"refused":{"code":"undelivered","values":{"module":{"id":"claustrum"}}}}
  ```

  A request in the backup belongs to the source vault. Automations keeps
  that request for inspection without sending it from the restored store.
  It refuses a backup that still uses the installation named by that request.
- `{"here_now":[],"refused":{"code":"here_unreadable"}}` (a bare success body,
  not an error frame) when the local database is damaged or from a newer
  version, the revocation queue cannot be read, or a current automation's
  owner is unknown or conflicts with pending installs. A confirmed `unreadable`
  row cannot override this refusal. Repeating a forgotten request could run a
  command or spend money.
- `{"here_now":[],"refused":{"code":"here_too_large"}}` (also a bare success
  body) when the complete encoded management line would exceed 64 KiB
  (65,536 bytes), counting the bare reply object's encoded bytes plus the
  trailing newline byte. A reply of exactly 65,536 bytes including that
  newline is allowed.
- Ordinary management **Error frame** with code `store_failure` and fixed
  message `restore.here could not read local automation records` (no SQLite
  error text, paths, ids or other private data) for other failures reading
  the inventory after the queue check. None raises the fatal store error, so a
  temporary busy does not stop the module; none of them authorizes replacement.

All `{"here_now":…}` bodies are bare objects on the wire (no `{"result":…}`
wrapper), including `here_unreadable`, `here_too_large` and
`undelivered`. `store_failure`, `invalid_params` and `not_permitted`
are standard error frames.
Refusals never carry partial `ids`.
The reply contains no automation names or titles, notes, parameters, paths,
actions, authors, scripts, run data, Fonso ids or raw flow ids.
`restore.here` logs nothing of its own. It only
reads basal's SQLite store and makes no service lookups or writes.

For the later offline command (run with the service stopped and an open
`&rusqlite::Connection`), basal-core exports the shared read-only function:

```rust
basal_core::restore_inventory::read_restore_loss_inventory(conn: &Connection, now_ms: i64)
    -> Result<RestoreLossInventory, RestoreInventoryError>
// RestoreLossInventory { ids: Vec<String> }
// RestoreInventoryError::Sqlite(rusqlite::Error) | RestoreInventoryError::IndeterminateOwnership
```

The function returns the full sorted set. The offline check uses it to
compare losses with the confirmed plan, without the online 1000-id limit.
`now_ms` is the caller's clock reading.


## flow tool

Use `flow` with an `action` and the fields for that action only:

- `install`: `script_path`, `manifest_path`. Submits your files for approval, including warnings and a capture dry run.
- `dry_run`: `flow_id`, optional `version`, and `window` (for example `"6h"`) or a sample event in `trigger`. Runs in capture mode, without live effects.
- `disable`: `flow_id`, optional `reason`.
- `enable`: `flow_id`. Resumes your flow only if you disabled it yourself, not if the operator or runtime disabled it.
- `list`: optional `flow_ids`, with ids of your flows or of templates. See [The list text](#the-list-text).
- `instantiate`: `template` (its short id is enough), `params`, optional `version` (defaults to the newest approved, not newest registered). Give `expires_in` for a dated template; omit it to start an `until_stopped` copy without an end or to edit a copy that came with your persona.
- `end`: `flow_id` of your template instance.

Each action invokes the corresponding management operation below as the agent identified by the daemon's stamp. The operation retains its existing authority checks, including flow ownership. Do not pass `agent_id`, `author`, inline code, or a live dry-run mode. Success is `tool-result/v1`: a model-facing text summary and the complete operation JSON in `structuredContent`. Refusals retain the management operation's or upstream provider's typed code, message and detail.

The text uses plain language, not embedded JSON. Install replies identify the flow version and full code hash, and report the approval-card status (including the card ID when available). Install and dry-run replies describe the replay window, schedule caps and partial traces, then group equivalent run outcomes into at most five lines with counts; any omitted outcomes are counted. Distinct warnings appear as individual lines when present. Per-run IDs, arguments, results and the complete report remain in `structuredContent` for programs.

### The list text

An agent pays for every word of the reply, so the text says only what it can act on:

```
Yours (times in Europe/Madrid):
- cortexkit--flow-remind-at_8df6a1b2c3d4e5f6: today at 21:30, "Order filters for the coffee machine…"
- shipment-digest: failed today at 12:10: TypeError: no items
- watch-orders: off: too many runs
Running well: Board reminders, Price watch, stock-check.
Off: old-report, price-test.
Also write to you: Shipment news (Mango).
Start with instantiate (* = needed):
- remind-at: wake once (at*, note*)
- watch-file: a file appears, or has or loses a text (condition*, every*, note*, path*, text*)
Details of one: flow_ids.
```

- **Yours** has a line for a flow with its only run ahead, one that needs somebody (it waits for approval or a decision, or is on hold), one whose last run failed or was cancelled, and one that somebody else switched off in the last 30 days.
- **Running well** names every other flow that is on. If two have the same name, the values that differ follow in brackets, or else the ids.
- **Off** has the ids of the flows that the agent switched off itself and of those that have been off for longer: the ten newest, then a count.
- **Also write to you** names enabled flows of others whose approved manifest lets them write to the agent's digest, status line or board or mention it in a room, or do so for every agent. Flows for a workspace are left out, and so are those for every agent that a module or persona keeps. An owner's name is missing if the agent registry doesn't answer within two seconds.
- **Start with instantiate** has the templates an agent can start. `*` marks a parameter without a default: a call without it is refused. Left out are templates with a successor, and templates outside CortexKit's own that a module registered or whose copies come by themselves. They can still be started.

A part without entries is left out. Without flows, the text starts with "No automations." Ended flows aren't mentioned.

With `flow_ids`, the text has one line with everything about each flow: state, next run, versions, params, last run with its id, and how to change the settings of a copy that Agent Coordination keeps. For the id of a template, it has the title, purpose, `expires_in` and every parameter with its type and limits.

**Short ids.** `flow.instantiate` and `flow_ids` take a template's id without `cortexkit--flow-`. A package with exactly the given id wins, unless it has a successor. The refusal for an unknown template names the ids in the list.

Install reads only the script and manifest through the AFT tool provider's `file.read_exact` operation. A direct call uses the caller's own `head` scope, which must name an agent and be owned by `reserved:prefrontal` with the daemon's `owner_authorized` stamp. A relayed call can still use prefrontal's short-lived `flow-read/…` scope. Basal opens the file-provider route with the invoking route's stamped scope owner, reference and epoch, and the same bind identity.

Relative paths resolve at your root in AFT, not basal's working directory. Basal verifies each returned SHA-256 digest and enforces 1 MiB for the script and 64 KiB for the manifest, then installs the exact UTF-8 bytes. A missing or incorrect read scope is `flow_read_scope_missing`, a changed digest is `flow_read_digest_mismatch`; there is no fallback to basal's own file access. AFT's `file_read_exact_*` refusals pass through unchanged.

If `instantiate.version` is absent, basal selects the newest approved, unheld version from its own records. If there is none, it refuses `version_not_approved`. The message and `detail.reason` say whether the template isn't on this computer at all (`not_installed`) or only lacks an approval (`not_approved`). Registration alone is not approval.

Operations that check an agent against core's `agent.list` registry tell an absent agent apart from a registry that could not be read. When the registry answers without the agent, the operation keeps its final refusal (`agent_unknown`, or for install an `install_refused` naming `UnknownAgent`). When the read fails (core restarting, a timeout, an unreadable or ambiguous reply), `flow.instantiate`, `flow.install`, template `flow.dry_run` and `flow.instance.ensure` refuse with `agent_registry_unavailable` and detail `{"retryable":true}`, write nothing, and can be repeated unchanged. It is never a verdict that the agent does not exist. Basal reads the registry before taking its SQLite write lock. The same holds for the folders of the registered projects: when a template setting is bound to [`"$projects"`](templates.md#project-folders) and they can't be read, `flow.instantiate` and template `flow.dry_run` refuse with `project_folders_unavailable` and the same detail.

An opaque top-level `call_key` deduplicates flow calls durably per carrier, bound to the stamped agent. Repeating it within 24 hours returns the recorded success or refusal without re-reading files or repeating effects. After that Basal keeps the key but not the reply: a repeat is refused with `outcome_unknown` and still has no effect. A key cannot be reused for another agent. If basal stops after admission but before recording a reply, the key returns `outcome_unknown`: inspect the flow before issuing a new key. A cancelled route does not undo an admitted management operation.

## flow.instantiate

Creates or updates a [template instance](templates.md) of an approved version. If an agent asks to bring back a watch the operator removed, the instance stays paused until the operator chooses Resume. Agents act for themselves. The CortexKit service supplies their identity. When the service verifies the caller as the operator or Agent Coordination, the caller must name the target `agent_id`. If the Catalog status of the requested version is stale, its runs wait until Agent Coordination confirms the status again.

`flow.instantiate` parameters:
```json
{"template":"string","version?":"integer","params":"object","expires_in?":"string","agent_id?":"string"}
```
Agents must not supply `agent_id`. Replies contain `flow_id`, `template`, `version`, `agent_id`, canonical `params`, `expires_at` (Unix milliseconds or `null` when there is no end) and `new`. Same-value calls reuse the id. A live finite copy keeps its end unless a successful repeat extends it. An instance whose schedule fires once ends no earlier than [7 days after that time](templates.md#flowinstantiate) if the template’s approved maximum lifetime allows it. `paused: true` is added while the instance is switched off. See the [lifetime outcomes](templates.md#flowinstantiate) for bounds, refusals and the Agent Coordination capability required to start a copy without end.

If the template allows one copy per agent and Agent Coordination already keeps one for the calling agent, the call [sets that copy's values](templates.md#values-of-an-ensured-copy) instead of creating an instance. The reply then has `expires_at: null`. The `flow` tool's `list` text shows such a copy's values, and how to change them, when `flow_ids` names it.

After `package.supersede`, `flow.instantiate` accepts both the old name (for
example, `remind-at`) and the catalog id (`cortexkit--flow-remind-at`). It
checks the replacement as if named directly and follows only one move. If it
follows a move, the reply's `template` is the catalog id and `moved_from` is
the old name.

Both explicit-version `flow.instantiate` and `flow.instance.ensure` refuse `not_found` for an unknown version, `version_revoked` for a revoked version, and `version_not_approved` for a declined or expired version. A pending version refuses `version_pending` with `{"retryable":true}` before any agent registry call. No instance, generation or schedule changes until the named version is approved.

If a template's `on_create` run cannot be admitted, `flow.instantiate` refuses with `on_create_not_admitted` and `detail.reason` (for example `persona_off`, `disabled`, `draining`, or `rate_limited`). The instance is not created or reopened, except after a stop by a person: see [Creation runs](templates.md#creation-runs). Try again after the condition clears.

## catalog_consumer.check

Entorhinal calls this read-only operation to review the flow packages in a
catalog install plan. Basal fetches and verifies each flow archive and
validates its manifest without registering a package, creating a runnable
copy, or filing a Basal approval card.

On success the reply includes `ok: true`, a plain-text `card_section` with the
install review, and `card_facts` keyed by catalog package name. Each facts
entry includes the `basal_id`, integer `version`, and `code_hash` of the
exact script and manifest bytes, plus `update` facts when applicable.

A caller that lists `"flow.growth_text"` in the request's `accepts` array also
gets an optional `text` in `update.growth` entries of the kinds `op_added`,
`op_mutate`, `op_model_spend` and `delegate_added`: the provider's name and the
first sentence of its own description of that operation, for example "Service
Connections: Read issues on GitHub." It has at most 200 characters, no control
characters and none that change the writing direction. It is the provider's
wording, so show the exact `item` beside it. It is absent when the provider
describes nothing or each copy chooses the module. Unknown names in `accepts`
are ignored.

A caller that lists both `"flow.growth_text"` and `"flow.template_text"` in
`accepts` can also get `text` on `template_changed` entries, whose `item` is
still `template` or `params`. This is Basal's own wording about what the new
version may allow, for example "A Fonso can have up to 100 copies, before 20."
A longer running time for new copies is not growth. The text has at most 200
characters. With `"flow.growth_text"` alone, template entries still contain only
`kind` and `item`.

A caller that also lists `"flow.template_words"` gets `words` beside that
unchanged `text`. `words` is an ordered array of phrases for translation, one
per template change. Each phrase names `"module": "basal"` and a code from
`causes-basal.json`. An author's setting title is a `quote` value to show as
written. The array can include changes omitted from the cut English text.
If there are more than 32 changes in an entry, it contains the first 31 phrases
followed by `template_rule_changed`. That code also stands in for a change
whose setting title cannot be sent as a phrase value. Without all three names
in `accepts`, there is no `words` member.

The reply also includes `flows`, an array of compact review views. Each entry
has the catalog `name` and `version`, and a `flow` object describing its grants
and behavior. An oversized compact view is omitted from `flows` without
removing its section or facts. Invalid content returns `ok: false` with
`refusals` instead of a review.

## package.register

Registers exact, immutable package or template bytes. The operator, core and
admitted reserved modules may register, subject to [package ownership](packages.md#packageregister).

Package registration and ordinary `flow.install` refuse `trigger.on_create` outside a template with `trigger_on_create_requires_template`. A template with `on_create` but neither events nor a schedule gets `trigger_kinds`.

```json
{"script":"string","manifest":"string","persona?":"object"}
```

The reply includes `package`, `version`, `code_hash`, `new`, and `outcome`:
`card_raised` (with `install_id`), `approved`, `declined`, or
`deferred_persona_off` (pending with `card_id:null`). A new version normally
asks for consent, even if policy would auto-approve a plain flow. An eligible
[persona approval](packages.md#persona-approval) instead reports
`approval:{kind:"persona"}` and `card_id:null`. Approval applies to that
version only and does not create instances or schedules. Several personas
can bind the same version without changing its approval kind.

The legacy `catalog` and `catalog_card` fields refuse with
`catalog_registration_moved`. Entorhinal uses
[`catalog_consumer.check`](#catalog_consumercheck) for review; catalog flows
come from the install target, not package registration.

A package cannot use an installed flow's id, and `flow.install` cannot use a
package's id; both refuse `flow_id_taken`.

On a repeat with the same bytes, Basal refuses `version_revoked` for a revoked version or returns `approved` or `declined` without filing another card. A filed card is returned unchanged; if the send was not confirmed, Basal resends the same attempt. An expired, refused, withdrawn or definitively unsent card can be refiled with the same registration id. If consent is unavailable, the version stays pending and the call refuses `consent_unavailable` with `{"retryable":true}`; repeat the registration to retry.

### Persona codes

The optional `persona` input to `package.register` and `flow.instance.ensure`
has the shape described in [Packages](packages.md#persona-approval), including
an optional display-only `title`. When the call supplies `persona`, the
version's persona result, when present in the reply or
refusal detail, is `{approved, reason, grew, card}`. `approved` identifies an
approval by persona (not a binding to an already card-approved version).
`reason` is a code or null, `grew` is an array, and `card` is `filed`,
`deferred_persona_off`, or `none`. `filed` means a card is pending for this
version, while an already-answered card reads `none` with the reply's
`outcome` giving the decision. Declined and revoked versions omit this
member.

Refusals:

| Code | Meaning |
|---|---|
| `package_owned_by_other_module` | Another caller owns the package; `detail.owner` names the owner. |
| `package_unregistered` | A reserved module tried to ensure or remove an unowned package. |
| `persona_source_mismatch` | The daemon-stamped caller cannot assert the supplied source. |
| `persona_catalog_unavailable` | Catalog observations could not be obtained or disagreed with validation; retryable. |
| `persona_unknown` | The switch pair has no persona record. |
| `persona_off` | The pair is off; the instance cannot be enabled. Also the reason recorded on a switch disable. |

Reasons a version takes the card path: `persona_source_unverified` (catalog
source), `persona_source_agent` (agent source), a bound violation,
`persona_grew` (wider grants), `persona_card_exists` (a card is being sent,
may already have been sent, or has been decided), or `persona_approval_off`
(`/flow_install/persona` is `ask` for a new approval decision). Registration
files the ordinary package card; ensure leaves the version pending and does not
file a card.

Growth entries are `{kind, item}`. The kinds are `op_added` (new operation),
`op_mutate` (operation not previously known to make changes), `sink_added`
(new delivery sink), `digest_louder` (a digest may interrupt the recipient more),
and `target_added` (new target).

Bound violations, in evaluation order:

| Code | Meaning |
|---|---|
| `bound_template` | A parameterized package or template. |
| `bound_op_unresolved` | A granted op does not resolve. |
| `bound_op_model_tool` | A granted op is a model tool. |
| `bound_model_cost` | A model cost cap is present. |
| `bound_op_for_target` | An op uses `for_target`. |
| `bound_net` | Network access. |
| `bound_fs_write` | Filesystem write access. |
| `bound_fs_read` | Filesystem or Git read access. |
| `bound_private_content_providers` | Private content providers. |
| `bound_claims` | Claims. |
| `bound_facts` | Facts. |
| `bound_sink_room` | A room sink. |
| `bound_sink_target` | A Digest recipient other than `$self`. |
| `bound_break_through` | `break_through: true`. |
| `bound_board_target` | A board entry other than `$self`. |
| `bound_status_target` | A status entry other than `$self`. |
| `bound_board_read_target` | A board read entry other than `$self`. |
| `bound_audience` | An audience is set. |
| `bound_max_targets` | A non-default target limit. |

On activation, losing a granted op closes the version's persona approval with
reason `bound_op_unresolved`. Runs pinned to it are cancelled with
`error_kind: "persona_bound_violation"`.

## package.catalog_status

Only the daemon-attested `reserved:prefrontal` caller may report the status of a package's catalog pin. Reports can apply to pending versions but never grant approval or request consent.

```json
{"package":"string","version":"integer","state":"fresh|stale|revoked","observed_at_ms":"integer","catalog?":"object"}
```

`observed_at_ms` is the reporter's observation time in Unix milliseconds. A `stale` report holds instance runs and stores the optional `catalog` status details (for example `{"state":"held","code":"catalog_status_stale","stale_since_ms":900100}`). A `fresh` report omits `catalog` and clears both the hold and the stored details. If the reporter goes quiet, the last applied state stands.

The reply is `{"applied":true}` if the report took effect, or `{"applied":false}` if the observation is no newer than the stored one or the version is already revoked. `revoked` applies even if its observation time is older than or equal to the stored one. It revokes the version and its instances and stops their schedules for that version. No later report can undo a revocation.

An unregistered version refuses `version_unregistered` with `{"retryable":true}`; retry after registering it. A version without `catalog` values or a recorded catalog card approval refuses `invalid_params`.

## flow.instance.end

Only the owning agent, the operator, or core may end a template instance. Params `{"flow_id":"string"}`. Reply `{"flow_id":"string","ended":"boolean"}`; `ended` is false on a repeat. Ending prevents all further admission and scheduling, but keeps state and history. Creating the same valid values later reopens that id. Non-template flows return `package_not_template`; an unknown id returns `not_found` to the operator or core. Other callers receive `not_permitted`.

## flow.install

Params:
```json
{"script":"string","manifest":"string","author?":"string|null","loop_override?":"boolean"}
```
`manifest` is the exact manifest text, not a JSON object; its bytes enter the code hash. `author` defaults to the caller (operator defaults to `operator`); agents can author only for themselves and local callers only as `local:unverified`. Local callers share the unverified author identity `local:unverified`, cannot replace another author's flow, and must declare at least one digest sink, which names an agent or audience that can receive the flow's digest messages. Only the operator can set `loop_override` true to bypass the check for mutations that can trigger the same flow.

Reply:
```json
{"flow_id":"string","version":"integer","code_hash":"string","card_id":"string|null","attempt":"integer|null","state":"pending|approved|declined","outcome":"card_raised|approved|declined","new":"boolean","warnings":"any","dry_run":"any","install_id?":"string","note?":"string","approval?":{"kind":"card|policy|import|unknown","rule?":"string"}}
```
`warnings` is an array of warning objects or null if unavailable. `dry_run` is the
capture summary described under `flow.dry_run`, `{error: string}` if the capture
failed, or null if unavailable.

Basal binds approval to the exact script and manifest bytes and files install
cards directly on Cingulate. `card_raised` returns the durable `install_id` and
attempt. `approved` returns the stored approval provenance; it does not raise
another card. `declined` is final for those bytes; a new version can ask again.
Repeating an approved install, including a superseded version that was never
revoked, returns `new: false`. A revoked version cannot be reinstalled, and a
never-approved version older than the approved version cannot raise a card.

`note` is present when the operator removed this flow before and its card is
waiting: "The operator removed this automation before, so it runs again only if
they approve this card. Don't install it under another id." The `flow` tool's
text repeats it. The card itself then says so in the first of its top-level
`warnings`, which the apps show openly below the question; see the
[wire sample](../test-vectors/basal-flow-install-cards-v1.17/).
A card filed before the removal stays as it was sent.

Installing a version that was already approved before the removal, by a card or
a policy, still replies `approved` and does not bring the flow back; `note` then
says "The operator removed this automation, and this version stays removed.
Install a new version to ask them for it again."

When the daemon's catalog advertises Cingulate's `card-presence/v1`, new Basal
flow install, package, template and flow decision cards ask the person to
"Verify it's you" on approval (Face ID, Touch ID, Windows Hello or a system
password). Basal does not apply an approval that skipped Verify it's you when it
asked for it. A decline never prompts. A card carrying vault statements uses the vault's batch
approval for that check instead, so one approval never prompts twice. Older
Cingulate versions keep the previous card behavior.

The `flow` tool's file reads remain bounded to 1 MiB of script and 64 KiB of
manifest. It verifies each returned digest before installing the exact bytes.
It does not fall back to reading local files when an exact read fails.

For a manifest with `secrets`, Basal calls `claustrum secret.request_flow_approval`
with `{name, flow:{flow_id,version,code_hash,install_id}, target, methods?}` once
per declaration, without holding the SQLite write lock. It checks each
statement's install identity and request id before filing and refuses
`secret_statement_mismatch` if they differ. The vault's statement bytes are
filed unchanged. Approving a version that declares secrets requires a card grant for those exact bytes; an install policy cannot approve it.

An unavailable vault or Cingulate returns `consent_unavailable` with
`detail.retryable: true`; install again to retry. If the card may have reached
Cingulate, retrying sends the exact same attempt and prepared statements until
those statements end. That retry is refused `consent_unavailable` too as long as
Basal hasn't read Cingulate's answers once since it started, because the person
may have answered the card already. A grant accepted on time still approves the matched version
if its answer arrives late. A definitely unsent, expired or refused attempt
ends, and so does an unconfirmed one whose statements have ended; the next flow
attempt uses a new `install_id`. Secret cleanup is pinned to the old id,
so it cannot affect a later attempt.

Basal does not retry a failed interactive filing in the background, but it asks
again by itself for an install with `secrets` whose card expired, or whose
unconfirmed card's statements have ended. In the same transaction it reserves the
next attempt, so the version stays `pending`, and then files a new card with fresh
statements and the author, warnings and trial of the install. It does so as long
as the version is wanted: not approved, declined or revoked, no newer version
installed, not uninstalled since, and the author not retired. The version that a
move brought and that still waits here is wanted although a newer one is stored,
because a move brings along every version. While the author is
archived or moving, the new card waits for the end of that. If the vault or
Cingulate can't be reached, Basal tries again with growing delays of up to 5
minutes. A final refusal of the vault, for example because the key no longer
exists, ends the attempt as `refused`; `diagnostics.findings` shows the code, and
only another install asks again. Any other refusal is tried again, because it can
pass: Cingulate has too many open cards, Cingulate or the vault isn't listed in
the catalog yet or can't carry this kind of approval yet, the vault is still being
set up or has changed its mode, or its statement doesn't match the request. An install of the same version while a new card
is reserved files that card. At its start, Basal also asks once for each wanted
version whose card expired in the last 7 days without a successor. Cingulate
keeps an answer for a day. If Basal reads it later, it can't tell an expired card
from an answered one and asks again as well.

An approved install whose keys are still missing waits until the vault reports
them granted. Only an answer of the vault can end that wait: `ended`, or
`pending` once the key approvals' deadline has passed. While the vault is locked
or can't be reached, Basal asks again with growing delays, also after the
deadline. A vault that runs here but doesn't provide
`secret-flow-install-status/v1` any more, such as an older version that was put back,
can never answer, so the wait ends at the deadline. After Basal's start or a long sleep, a `pending` is read again for
five more minutes, because a grant from another computer can still be on its way.

Secret cleanup is durable best-effort work in the outbox. A declined,
expired, rejected or stale pending install card enqueues a version-specific
`claustrum secret.revoke_flow_grants {flow_install_id,flow_version}` in the same
transaction that settles the card. Uninstall enqueues each secret install's id
without `flow_version`. Approval of a replacement enqueues retirement of the
old version, but does not send its revoke until its last run, durable call/model
obligation and executing dispatch have ended. The engine drains due rows outside
SQLite transactions; failures remain queued with bounded exponential backoff.
Successful `{"status":"revoked","grants":0}` is also final success. When the
consent provider definitively rejects a card after vault preparation, Basal
queues the same cleanup, including unconsumed approval requests. Uncertain
sends retain their original identity.
Transport failures, `store_error`, and typed readiness, resource-busy, scope and
vault-unavailable failures retry a revoke.
Other refusal codes persist `outbox.failed_at` and `failure_code`, stop future
drain/wake attempts and log one warning without provider prose. Failed rows are
retained as unresolved history, not marked delivered. Migration 45 preserves
populated journal/mailbox/Broca rows while adding the vault deferral CHECK value
and durable cleanup-failure columns. Historical manifest inspection first probes
for a secret declaration. Once the declaration is found, a stored decode failure
keeps the row secret-declaring, with one warning: cleanup remains queued and
policy cannot bypass explicit card provenance. Unrelated historical rows avoid
that full decode. Approval validates the candidate's stored manifest before
scheduling it; conservative secret inspection does not make an unreadable
candidate runnable.

Uninstall preserves card history. Repeating an already-approved version after
uninstall does not restore it or raise a fresh card: restoration requires a new
version with a fresh install id. Approving a still-pending version after
uninstall is a fresh approval decision, not revival of an old grant.

The card's `flowInstall.author` says who asked for the install, in one of four
forms:
- `{"scope":"string","agent_id":"string"}`: an agent. Both values come from the
  scope the daemon stamped on the agent's route, never from the request. Cards
  filed by Basal versions that did not send `agent_id` yet have only `scope`,
  and stay that way when Basal sends them again.
- `{"operator":true}`: you, the operator, including for a Fonso's copy of a
  Catalog package.
- `{"local":true}`: a local caller that nobody verified.
- `{"agent_id":"string"}`, without `scope`: an agent whose flow came with it from
  another computer. Basal files this card by itself (see
  [Moving an agent's flows](#moving-an-agents-flows-agent-datav1)), so no route
  gives it a scope. The id is the flow's stored owner.

A card for a version that came with a move says so in the first of its `warnings`.

Use `agent_id` only to place the card, for example in that agent's chat, and to
show the agent's name and picture. It decides nothing: approval binds to the
exact code and version, not to this member. Package and template cards have no
`author`.

When the consent provider advertises card text, the `flowInstall` body includes
`dry_run_text`, a plain-language summary of the capture. The shape is:
```json
{"summary":"string","would":["string"],"problems":["string"]}
```
- `summary`, at most 300 bytes, says when the flow runs. For a schedule that is how many runs the replayed window would have had and how often. For an event trigger it names the events and says that none were replayed. When runs stopped at a read the dry run captured, it adds "Each run stopped at its first read, because an automation that isn't approved yet doesn't read live data." (or "Some runs stopped at their first read, …" when only some did).
- `would` lists at most 8 lines of at most 200 bytes, one for each distinct thing the flow did, in the order it first did each: for example "Wake 'ag_x': 'Wait ended: deploy'", "Read every board in its audience" or "Store 3 values". When there are more, the eighth line is "and N more".
- `problems` lists at most 8 lines of at most 200 bytes, each naming a run by its due time and what went wrong. Only real failures count: a refused call (outside the manifest, or a size or validation refusal), a script error before the script saw any captured call, passing the deadline, or running out of a CPU, memory or stack budget. A captured call's rejection is the dry run's own doing and is never a problem, and neither is a script error that follows one. When there are more, the eighth line is "and N more". If the dry run itself could not run, the only problem says so.

All of it is UTF-8 with control and direction-changing characters removed, cut on a character boundary with "…". Text the script supplied (agent names, titles, error messages, paths) is always in single quotes and at most 80 bytes; a straight quote inside it becomes ’. Committed examples of real output, for `flows/board-hygiene` and the `remind-at` template, are in [`test-vectors/dry-run-text/`](../test-vectors/dry-run-text).

Any author may request a self, workspace or global audience. Workspace ids
must exist (`unknown_workspace`). Basal's managed install policy can approve
an install requested under the route identity of an agent's main session (its
head scope) for that agent, or for a workspace that contains a project it
currently leads. The policy checks the allowed network hosts. A global
audience, fixed recipients or secrets always require a
card grant. So do `fs` and `git` grants, `model_cost_usd`, and any op that its
module marks as `mutate`, because the settings are meant for a flow that only
reports; the card says so under "Why you're asked". So does a flow that the operator removed with `flow.uninstall`,
whatever the settings say, until its card is approved.

When the setting for the flow's audience is "Don't ask", the first of the card's
`warnings` starts with "Why you're asked:" and names each check that failed, as
far as 300 bytes hold them:

- `It reaches <host>, which isn't on your list of allowed websites.` names the
  first such website. The card's permissions list all of them.
- `It can act for other Fonsos.` is for a workspace flow with a
  `for_target: "delegate"` op.
- `Automations couldn't confirm that this Fonso belongs to the workspace.`
- `Automations couldn't read your approval settings.` stands alone, because the
  other checks need the settings.

A card that is filed anyway has none of these: one for a flow whose setting is
"Ask me first", or that has a global audience, fixed recipients or secrets, or
that the operator removed before. Policy approval commits
with the version at intake and includes
`approval: {kind: "policy", rule}`. Neither path reads an approval from prefrontal.

A manifest carrying `params` or `template` is refused with `params_require_package`, naming the field. Those fields belong to [templates](templates.md), registered as packages, rather than ordinary installs. Since 0.1.5, ordinary flows installed for a Fonso may use `$self` in the same manifest fields as [packages](packages.md). New runs and dry runs get `self.agent_id` from the recorded owner. Flows without an owning Fonso get `self: null` and cannot use `$self`.

While a restored automation awaits a local Resume, a caller otherwise allowed
to install its saved version or an older version with a copied approval gets
`not_permitted`. If the wait is from a restore to a replacement computer, the
message is “This automation came from another computer. The operator has to
resume it in Automations.” A wait from a restore to the original computer says
“This automation was restored from a backup. The operator has to resume it in
Automations.” No request is filed, resent, or renewed. An uninstalled version
instead keeps the existing removed-version refusal, and a revoked version
keeps its revocation refusal. An older version that was never approved gets
the ordinary stale-version refusal: it must be newer than the saved version.
A newer version follows the ordinary install rules; only its approval ends
the wait, not filing, declining, or expiring its card.

An agent-owned flow may name only its author in static `sinks[].agent`, `status[]`, `board_read[]`, `claims[].agent` and `facts.targets[]`, even if the operator installs it in that agent's name. Manifest agents resolve through the catalog from display names or stable ids; each must resolve to the author's stable `agent_id`. A foreign target is refused with code `foreign_agent_target` and a message naming the field, target agent and author; no version or card is recorded or raised. Operator-authored flows and local installs may name any known agent. Audience-based sinks use `$audience` instead of static recipients and may request broader reach regardless of author. Ids ending in `_` and exactly 16 lowercase hex characters are refused with `flow_id_reserved` before basal records a version or asks core to raise its install card, because that namespace is reserved for package instances.

## flow.install_status

Read-only; prefrontal, Cerebellum and the operator only. Params: `{flow_id, version?}`.
The id can be a flow, package, template or instance. Without `version`, Basal
selects the current approved flow or instance version (the newest approved
version for a package or template, even if held). If none is approved, it
selects the highest stored version. An instance cannot be queried for a
version it never materialized.

The result contains `state` and `code_hash`. A missing version returns
`{ "state": "unknown", "code_hash": null }`. Approved or superseded versions
that have not been revoked return `active`, or `held` while a catalog pin is
held, with `approval: {kind, rule?}`. A persona approval reports
`{kind:"persona"}`. Pending versions return `pending`,
`declined` or `expired` according to the card. A version whose expired card Basal
replaces by itself stays `pending`. A legacy rejection with a
provider refusal reason stays `pending`; one without a reason is `declined`.
Revoked versions return `revoked` without approval provenance.

While a restored automation awaits Resume, the default is its saved version
and hash, even if a newer version is recorded. Neither that version nor an
older version with a copied approval reports `approval`. A revoked version
still reports `revoked`. The saved version reports `pending` before a request,
while one is open, and after cancellation, an unsent request, or a provider
refusal. It reports `pending` with `waiting_on: "keys"` while awaiting grants,
`declined` (with the existing `reason` for a denied key), or `expired` for the
corresponding local outcome. Other older copied approvals report `pending`.
All other versions retain their ordinary results.

Outside the wait, `active` may describe a replaced version. It is not approval
to run that version; only the current approved version can serve.

An instance reflects its parent's version, except that its own revocation
also makes it `revoked`. Catalog versions include `catalog` if a report
supplied it. A fresh report clears `catalog`. See the
[wire samples](../test-vectors/flow-install-status-v1/). Basal advertises the
`flow-approvals/v1` capability in the daemon catalog.

### Flow version change events

Basal publishes `ck.<account>.event.basal.flow_version_changed.v1` when a
version is approved or first revoked. Template and package changes carry
`kind: "package"` and the parent's own install id. The parent's notice comes
before the `kind: "flow"` notices of instance versions newly runnable or
revoked by that change. A new instance version and a direct instance revoke
also carry `kind: "flow"`. An instance already revoked on its own is not
revoked again. Holds and supersession publish no notice.

The outbox commits with the version change. The notice has an empty payload,
`flow_id` and `seq` headers, and event key `<flow_id>:<version>:<seq>`, with
`seq` increasing for each version. After a restore, the next number is at
least the current time in milliseconds. Prefrontal can call
`events_get {event_name: "flow_version_changed", event_key, version?: 1}`
to retrieve the exact body bytes as a JSON string, with their SHA-256 digest,
event name, event key and `published_at` timestamp (null before the bus ack
is recorded). A wrong event name is indistinguishable from an unknown key.
The decoded body is:

```json
{"kind":"flow|package","flow_id":"string","version":1,"code_hash":"64 lowercase hex digits","install_id":"string","state":"active|revoked","at_ms":0,"seq":1}
```

## flow.revoked_install_ids

Prefrontal only. Params: `{after?, limit?}`; omit `after` for the first page.
The default and maximum `limit` are 200. The reply is `{install_ids, next}`
in revocation order, with `next: null` on the last page. A non-null `next`
is an opaque cursor to pass as `after`. A cursor not issued by basal or a
limit outside 1–200 returns `invalid_params`.

For a refill, first take a retained bus position (your cursor if it remains
valid, otherwise the current position), then page the listing to `next: null`,
then consume from that position. This replays revocations that landed during
the refill, including those that missed its last page. Start over if the bus
position expires before the refill finishes. A revocation enters the listing
in the same transaction that records it.

Pinned v1 samples for the notice, `events_get`, and refill are in
[`test-vectors/flow-version-changed-v1/`](../test-vectors/flow-version-changed-v1/).

## flow.dry_run

Params:
```json
{"flow_id":"string","version?":"integer|null","params?":"object","mode?":"capture|live|null","trigger?":"any","window?":"string|null"}
```
Absent mode means capture. Absent version selects the approved version, otherwise the newest installed version. Absent trigger replays schedule fires over the time window ending now; `window` is its duration, such as `6h`. Capture is available to the operator and owning agent; live only to the operator. Local callers are refused.

While a restored automation awaits Resume, capture defaults to the saved
version. It treats that version and older versions with copied approvals like
unapproved versions. Live mode for any of those versions returns
`not_permitted` before dispatch. Explicitly selecting any other version keeps
its ordinary behavior.

A registered template accepts `params`, validated and canonicalized exactly as `flow.instantiate` (`param_missing`, `param_unknown`, `param_out_of_bounds`, with the same detail). Omitting values returns `template_values_required`. Only an agent may dry-run a template package: activation `self` is its route-stamped identity and activation `params` contains the canonical values. Operators have no agent identity and cannot use this package-template request; no `agent_id` override is accepted. The template name defaults to the version installed from the catalog, otherwise to the newest registered version.

A template instance may be dry-run by its owning agent or the operator, without `params`. It uses its bound values and recorded grant boundaries, with `self` bound to its owner and version defaulting to its approved version. A copy without settings, such as one a persona or the catalog made, is dry-run the same way. Supplying `params` on an instance, including `null` or unchanged values, returns `params_not_allowed`. Both template and instance dry runs are capture-only; `mode: "live"` returns `not_permitted`. No instance is created and no instance quota is checked or consumed.

The effective manifest substitutes grant and timing placeholders before replaying the supplied `window` or synthetic `trigger`. With no synthetic trigger, a one-shot `at` template or instance runs once immediately, with `trigger.dry_run: true` and `trigger.due` set to now, rather than waiting for the timestamp. Supplied timestamps still must satisfy the instantiate rules; an existing instance's already-bound timestamp is not revalidated against now.

An ordinary-flow request carrying `params` returns `params_require_package`, with `{"field":"params"}`. The ordinary dry runner also refuses stored manifests carrying `params` or `template` with `params_require_package`, naming the field.

Dry run validates the stored manifest under its author with the same self-only rule and `foreign_agent_target` refusal as install, including versions recorded before the rule was enforced.

When a synthetic event trigger includes a `body`, Basal checks it against the publisher's declared schema for that module, event name, and version, if present. A mismatch returns `trigger_body_invalid` before the script runs and names the first failing path. If Basal cannot compile the schema, it skips the check and returns a `trigger_body_schema_unusable` warning. This check applies to synthetic samples in either dry-run mode, not to real event deliveries.

Reply:
```json
{"flow_id":"string","version":"integer","warnings":[{"kind":"string","text":"string"}],"summary":"any","state_reset":"boolean"}
```
`state_reset` is always present: true when the selected version's declared
`state_epoch` differs from the flow's recorded epoch, or from any retained
instance's epoch when naming a template. Otherwise it is false, including for
a template with no instances. This preview reads real state on one snapshot,
but never clears it. The optional manifest `state_epoch` is an integer from
1 to 2147483647, default 1, and is covered by the version's hash and approval.

The summary is the dry-run trace, including calls and sink writes. A flow that only events start replays nothing, so it is only checked. Any other dry run's journal uses an isolated scratch store; live mode dispatches eligible query ops to real hosts and is not a guarantee of no external effects. Its fields are:
```json
{"mode":"capture|live","window":"window shape below","partial":"boolean","runs":[{"run_id":"string","trigger_id":"string","trigger":"any","state":"string","result":"any|null","error":{"kind":"string","detail":"string|null"},"ending":"string|null","partial":"boolean","calls":[{"position":"integer","kind":"string","module":"string|null","op":"string|null","args":"any","outcome":"outcome shape below|null","action":"live|captured|local|refused","partial":"boolean","sink?":{"agent":"string","requested":"string|null","cap":"string|null","effective":"string|null","policy":"string"}}],"calls_total":"integer"}]}
```
`error` may be null. If a replayed trigger is refused before a run can be admitted (for example, by a concurrency limit), its runs-array entry instead contains `{trigger_id: string, trigger: any, admission: string}`. `sink` is present only for digest calls. Large `args` are represented as `{truncated: string, bytes: integer}`. Outcome is `{fulfilled: true}` or `{rejected: any}` (the rejection code extracted from the result, or null); null outcome means no outcome. `calls` is capped at the configured listing limit (default 200); `calls_total` counts all calls. `window` is one of these shapes (times here are RFC 3339 strings):
```json
{"kind":"synthetic"}
```
```json
{"kind":"events","covered":"null","note":"string"}
```
```json
{"kind":"schedule","requested":{"from":"string","to":"string"},"covered":{"from":"string","to":"string"},"due_times_in_window":"integer","due_times_is_lower_bound":"boolean","replayed":"integer","capped":"boolean"}
```
A one-shot template replay has window shape `{"kind":"at","at":"string","replayed":1,"dry_run":true}`. A schedule's `covered` may be null when no fires are replayed. `partial` marks traces affected by simulated calls: capture rejects external reads and mutations rather than executing them, so subsequent script branches may differ from a live run. It does not imply live effects.

## flow.private_content_providers

Read-only management query for broca's private-content model-call gate. Only
the daemon-attested module principal `reserved:broca` on a verified unscoped
route may call it. Every other caller receives `not_permitted`. Request
parameters cannot supply identity.

Params:
```json
{"flow_id":"string"}
```

Reply:
```json
{"flow_id":"string","version":"integer","code_hash":"string","providers":["string"]}
```

The list comes from the flow's currently approved version, in manifest order;
an absent field returns `providers: []` (base set only). `version` and
`code_hash` identify the approval for broca's per-version cache. Template
instances return their template version's manifest list, not instance parameters.
Unknown flows and flows without an approved version both receive
`flow_not_approved`, without revealing which flows exist. The query takes no
write lock and makes no network call. See the
[`private_content_providers` manifest field](manifest.md#private_content_providers).

## flow.audience

Only daemon-attested `reserved:plexus` may call this query with `call_service`
and no flow scope. Other routes receive `flow_audience_caller_refused`.
Unknown fields and malformed parameters receive `flow_audience_invalid_request`.

Params:
```json
{"flow_id":"string"}
```

Reply (machine-checked by `audience::audience_reply_matches_documented_shape`):
```json
{"flow_id":"string","audience":"audience shape below","revision":"sha256:<hex>"}
```
The audience shapes are:
```json
{"kind":"global"}
```
```json
{"kind":"workspace","workspace_id":"string","project_ids":["string"]}
```
```json
{"kind":"agent","agent_id":"string"}
```

The audience comes from the currently approved version's exact manifest, not a
newer pending install. An unknown flow receives `flow_unknown`; a known flow
without an approved version, or whose approved version declares no delivery
audience, receives `flow_not_approved`. Basal enforces one approved head per
flow, so it cannot return Prefrontal's `flow_audience_conflict`.

For a workspace audience, `project_ids` lists that workspace's registered
projects, sorted with duplicates removed. If membership cannot be read, the
query refuses with `flow_audience_unavailable`. The query does not rewrite a
stored audience ID. `revision` is `sha256:` followed by the lowercase SHA-256
of compact, key-sorted JSON containing only `audience` and `flow_id`. Approval
of another version with the same audience leaves the revision unchanged;
a change to the audience or its workspace project IDs changes the revision.

See [flow audience wire samples](../test-vectors/flow-audience-v1/).

## flow.disable

Params:
```json
{"flow_id":"string","reason?":"string|null"}
```
The operator, a daemon-stamped operator app or the owning agent may disable.
The route rules and refusals for the operator and the app are those of
[`flow.overview`](#flowoverview): an unstamped local caller receives
`operator_carrier_required`. Phones may call this operation. A disable from
Connected Devices is recorded as `operator:operator`, one from the desktop app
as `operator:local-direct`; both are the operator's, so the owning agent can't
undo either. Absent reason becomes `disabled by request`. Disabling a flow the
operator already disabled returns `changed:false`.
When an owning agent disables a flow that the persona switch paused, the
disable becomes the agent's own and survives switching the persona back on.

Reply:
```json
{"flow_id":"string","state":"disabled","changed":"boolean"}
```

## flow.enable

Params:
```json
{"flow_id":"string"}
```
The operator and a daemon-stamped operator app may enable a flow unless it involves a retired agent. Phones may call this operation. An owning agent may undo its own disable, or a `grant_lost` pause that Basal made and no longer checks; it cannot undo an operator or automatic disable. The answer `keep_disabled` on a `grant_lost` card is an operator disable. An unstamped local caller receives `operator_carrier_required`. Enabling an enabled flow returns `changed:false`. If a template instance still lacks its creation run because it came back while a person had it stopped, enabling it starts that run too: see [Creation runs](templates.md#creation-runs). A standing retirement returns the typed `agent_retired` refusal, including retirement evidence in `detail`, even to the operator.
An owning agent also can't enable a flow that came with it from another computer
and doesn't run here yet. The refusal is `not_permitted`, and its message says
why the flow waits and what helps.
If the flow's named persona pair is off, enabling is refused with
`persona_off`, even for the operator and even if the flow has a different
disable cause. A flow without a named persona is held only when its version
has bindings and all of them are off.

If an unfired one-shot `remind-at` reminder fell due while paused and the
instance has not ended, Resume makes it due immediately. It keeps its original
due time and can start at most one run for that time, even across restarts.
Future reminders keep their date. Repeating schedules and event triggers do
not catch up on work missed while paused. Other re-enables, such as a restore
or routine approval, do not catch up an overdue reminder.

While a restore review or the restart after release is pending, operations
such as Enable, Pause, Remove and Templates return `restore_pending`
(`detail.retryable: true`). The operator operations still available are
`flow.overview` (including its watch), `flow.details`, `flow.health`,
`restore.here`, and the two restore review operations. Held rows offer no
actions during the review.
See [Restore review](#flowrestore_status).

A restored automation with no approval on this computer stays paused. After
home confirmation, an operator's `flow.enable` asks for a fresh approval of
the saved version. There is no version parameter and no automatic request.
The owning agent is refused with `not_permitted`. The message says the
automation was brought back from a backup, naming another computer when
applicable, and asks the agent to tell the person to press Resume under
Automations. When the Fonso's home can't be confirmed, the automation stays
off. The row omits `resume` and carries the `restore_home_unconfirmed` cause.
Retirement, removal, an archive or move freeze, and revocation also prevent
Resume. Once the approval and any required keys are confirmed, the automation
resumes from that time or its saved restore cutoff, whichever is later.
Earlier reminders and events are not replayed.

| Outcome | Reply |
|---|---|
| Card confirmed | `waiting_for_card` with its cause (no `started` member) and `detail: {card_filed: true, elicitation_id}`. “The automation is still paused. Open Approvals to review it.” |
| Delivery unconfirmed | `approval_delivery_unknown`, with `started: "unknown"` on the cause, no provider id or filed claim, and no automatic retry hint. “The automation is still paused. Check Approvals before trying again.” |
| Waiting for keys | `waiting_for_key` with its cause, without an open-card claim. “The automation is still paused. It needs a saved key.” |
| Certainly unsent for a temporary reason | `consent_unavailable` or `agent_registry_unavailable` with `detail.retryable: true`. |
| Proven refusal | The ordinary typed failure. |
| Decision before reply | `state: "enabled", changed: true` if enabled; otherwise `state: "disabled", changed: false`. |

A repeated press on a confirmed card returns the same provider id, and a key
wait returns the same wait. Neither calls the provider. A press after uncertain
delivery can resend only the same stored request, after Basal has read the
provider's answers at least once since startup. A press after a terminal
outcome can start a new attempt.

Reply:
```json
{"flow_id":"string","state":"enabled","changed":"boolean"}
```

## flow.persona.switch

The operator and a daemon-stamped operator app can switch a bound package and
persona pair on or off. An unstamped local caller is refused with
`operator_carrier_required`, as on the Flows screens. Use `package` and `id` from a row's `persona` object
as `package` and `persona_id`, respectively.
A row shows the instance's named persona, or the version's sole persona if
the instance has none. It omits `persona` when there is no named persona and
the version has no bindings or has several.

```json
{"package":"string","persona_id":"string","on":"boolean"}
```

The reply is `{package, persona_id, on, changed, instances, cards}`.
`changed` says whether the pair's setting changed; `instances` counts flows
whose enabled state changed. Switching on saves the setting even when some
copies stay off: a copy whose Fonso's home is unconfirmed or whose restore
pause still stands keeps its pause. A named instance follows only its own
pair. A version's unsent card and instances without a named persona are held only
while all of that version's bindings are off. `cards` is empty for off. Every on call checks
pending versions, even if `changed` is false. The sweep reports each visited
version in ascending order as `{version, outcome}`: `filed` (sent by this
sweep), `card_raised` (already sent), `stale` (superseded), `declined` (a card
was declined), `deferred_persona_off` (switched off again), or the version's
error code. When there are no pending versions to visit, `cards` is empty.
An unbound pair is refused with `persona_unknown`.

## flow.list

For operator-facing summaries and bounded history, use `flow.overview` and
`flow.details` below. `flow.list` retains its existing agent-facing contract.

Params:
```json
{"flow_ids?":"array of string|null"}
```
Only an object is accepted, with no other keys. Omitted or null `flow_ids` means all visible flows; an empty array selects none. The operator sees all flows; an agent whose core-owned scope is vouched for by the daemon sees only its own; a local caller sees only flows authored as `local:unverified`. Core and other callers are refused. Requested invisible and nonexistent ids are both silently absent. Entries are ordered by flow id.

The reply shape below is validated by `crates/basal-module/tests/list_contract.rs`.

Reply (machine-checked by `list_contract`):
```json
{"as_of":"integer","flows":[{"flow_id":"string","state_epoch":"integer","state":"enabled|disabled|unapproved","approved_version":"integer|null","approval":"approval|null","install_checks":[{"version":"integer","error":"string"}],"install_cards":[{"version":"integer","attempt":"integer|null","state":"pending|approved|declined|expired|rejected|stale","rejected_reason":"string|null","disposition":"string|null"}],"pending_version":"integer|null","disabled":{"by":"operator|owner|auto|core|persona|move|restore","reason":"string","at":"integer"},"last_run":{"run_id":"string","state":"string","ended_at":"integer","error_kind":"string|null","error":"string|null"},"needs_reconcile":"boolean","grant_losses":[{"flow_id":"string","provider":"string","grant":"string","grant_label":"string","echoable":"boolean","run_id":"string","version":"integer","revision":"integer","state":"polling|stopped","failures":"integer","next_poll_at_ms":"integer","lost_at_ms":"integer"}],"agent_retirement":{"agent_id":"string|null","agent_reference":"string|null","provider":"string","action":"string","at_ms":"integer"},"over":"string|null"}]}
```
`over` says why a flow no longer runs, whatever its `state`: `ended` (its owner ended the template instance), `expired`, `revoked` (the instance's approval was revoked) or `removed`; it is null while the flow can run. The `flow` tool's `list` leaves such flows out, in its text and in its structured reply, unless they are asked for in `flow_ids`. `disabled` and `last_run` may each be null, but their keys must be present. All times are Unix epoch milliseconds. `pending_version` is the newest undecided installed version (with a card or awaiting policy confirmation), or null; `approved_version` is null until approval. `state` uses the same approval-first computation as `flow.health`. `last_run` is the most recent finished run, not an in-flight run. For a run that did not succeed, `last_run.error_kind` is the run's stored error kind (such as `script`) and `last_run.error` is its error detail flattened to one plain line and cut to 200 characters, ending in `…` when cut; both are null for a successful run. The `flow` tool's `list` text gives the finish time and error line of a failed run. `needs_reconcile` is true if any run awaits reconciliation. The disable's actor kind, reason and time are the recorded disable, or null after enabling. `by` is `operator`, `owner` (the owning agent), `auto` (the runtime's loop protection), `core`, `persona` (the persona switch), `move` (a move of its agent to or from another computer; earlier builds said `owner` there), or `restore` (a backup restore hold). A `core` disable may mean core revoked the version, holds no install of that version, or approved a different code hash for it; it may also mean `grant_lost` or `agent_retired`. Losing core's approval also clears the approved version, so the flow lists as `unapproved`; approval of a newer version clears that stop, but does not override an operator or owner stop.

For a flow that came with its agent from another computer and doesn't run here yet, `disabled.reason` is a sentence that says why and what helps. The `flow` tool's text repeats it.

A backup restore hold has `disabled.by: "restore"`, `disabled.code: "restored"`, and a reason explaining that it stays off until resumed. A person-paused automation keeps its own actor and reason.

A pause because this computer was replaced has `disabled.by: "operator"`.
Its reason in `flow.list` and `flow.health` is “This automation paused because
this computer was replaced.” Operator overview and details identify this pause
with the `computer_replaced` cause.

A one-time template instance that Undo skipped still has `over: "ended"`.
Those instances also have `over_reason`, a sentence explaining that the
reminder or automation came due while a restored copy was in use and wasn't
sent or run again because it might already have been. A reminder ended as
missed by a restore also has `over: "ended"` and its own `over_reason`.
The `flow` tool's list text shows the sentence when the instance is requested.

Template instance entries additionally contain `template`, `version`, canonical `params` and `expires_at` in Unix milliseconds. Persona and ordinary entries omit those keys. Expired and ended instances remain visible to their owner and the operator. The enable state is independent of ending and expiry; enabling cannot reopen an ended or expired instance.

`install_cards` is always an array of `{version, attempt, state, rejected_reason, disposition}` records, including declined, expired and rejected requests; `rejected_reason` and `disposition` are null unless core reported a rejected status, and each is limited to 256 bytes. An attempt is null when no core card key was received. Both `flow.list` and `flow.health` also report `approval` for the current approved version: null when none is approved, `{kind: card}`, `{kind: policy, rule: string}`, or `{kind: unknown}` for approval whose provenance core did not supply. `install_checks` is always an array of `{version: integer, error: string}` records for pending versions whose last confirmation failed; a successful card raise or approval clears that version's error.

## flow.overview

The route must be unscoped and either attested as `reserved:callosum` or `direct` with the daemon's `operator_app` stamp (`operator-app/v1`). That stamp admits recognized release desktop apps and trusted development builds, not federated harnesses (with a `fed-` prefix) or the OpenCode plugin's shared channel (`alfonso` with session `prefrontal` or `prefrontal-core`). An unstamped or excluded local route still lists locally authored flows and can request an install with an unverified-local card, but receives `operator_carrier_required` here. Prefrontal, Occipital and Magic Context use the same code for an unstamped local app, so the desktop can show one "trust this build" notice. Core, agents and other modules receive `not_permitted`. The same admissions and refusals apply to `flow.overview_watch`, `flow.details` and `flow.uninstall`, before parameter decoding. `flow.disable` and `flow.enable` admit the same operator and app routes, and also the owning agent; they decode their parameters first.

Params (an object with no other keys, or null for defaults):
```json
{"agent_id?":"agent_…","workspace_id?":"string","include_removed?":false,"only_removed?":false,"removed_limit?":50,"removed_cursor?":"string"}
```

Reply: `{as_of_ms, flows: [...], removed_count, removed_next_cursor}`. Live
rows are always sent in full, ordered by `flow_id`, except with `only_removed`. Times in the phone flow
reads are integer Unix epoch milliseconds, with `*_at_ms` names
(the snapshot time is `as_of_ms`). Each flow contains:

- `flow_id`, `title`, `purpose`, `version`, `owner`.
  The approved manifest supplies purpose and version; otherwise the newest
  installed request supplies them, including a declined or expired request
  when no version was ever approved. Title prefers the approved title, then
  the newest pending request's title, then the flow id. `owner` is that
  version's author agent id, or null for an operator or unverified local
  install. A row without any stored manifest has null purpose and trigger.
- `audience`: `{kind:"global"}`, `{kind:"workspace", id, name}`,
  `{kind:"agent", id}`, or null. The workspace display name is
  `entorhinal.enumerate {workspaceId:id}`'s matching `workspaces[].name`.
  An absent name or failed registry read becomes `name:null`, never a lost
  flow or a failed list. Repeated workspace ids share one name lookup.
- `state`: precedence is **removed** (also a template instance whose time is
  up, see `removed_count` below), **pending_approval** (no approved
  version), **disabled**, **needs_reconcile** (any run needs reconciliation),
  then **enabled**. A newer pending request does not hide a working approved
  version. Declined/expired-only flows remain `pending_approval`; their
  individual decisions appear in details, not as new overview states.
- `disabled`: `{by, reason}` or null. The actor kinds are `operator`, `owner`,
  `auto`, `core`, `persona`, `move`, and `restore`. `restore` means a backup
  restore held the automation off; its `code` is `restored`. `move` means that
  a move of its agent stopped the flow; earlier builds said `owner` there. For a flow that came with
  its agent from another computer and doesn't run here yet, `reason` is the code
  `moved_pending_approval` while the person's answer to its card, or a key after
  it, is all that is missing. For any other reason it is a sentence to the person
  that says why and what helps. `flow.list` has a sentence in every case, worded
  for the Fonso as well. Such a flow also has `code` here, for an app that uses
  words of its own: `waits_for_card`, `waits_for_key`, `key_missing`, `declined`,
  `card_ended`, `not_ready`, `cant_run_here`, `settings_dont_fit`, `other_code`,
  `package_missing` or `not_checked`. More codes can be added; show `reason` for
  one that you don't know. `persona` means the persona switch disabled
  the flow; the owning agent's own disable remains `owner` while the pair is
  off. A disable can coexist with `removed`.
- `allowed_actions`: what an app may offer for the row, any of `pause`,
  `resume` and `uninstall`, in that order. Always present, `[]` when there is
  nothing to offer. Ignore a word you don't know. A row without the member comes
  from an older version: offer neither pause nor resume for it. The list
  describes the row at `as_of_ms`, and the operation still decides:

  | Action | Operation | Listed when |
  |---|---|---|
  | `pause` | `flow.disable` | The flow is enabled, has an approved version, and is neither removed, ended nor expired. |
  | `resume` | `flow.enable` | The flow is disabled, has an approved version, is neither removed, ended nor expired, and the operator's `flow.enable` would enable it: the persona switch doesn't hold it and its agent isn't retired. A copy that moved here from another computer and still waits for approval isn't resumed either. |
  | `uninstall` | `flow.uninstall` | The flow isn't removed, and it isn't a package copy that another module keeps in place (`managed_by_core`). |

  The list is empty for an archived agent's flows, whose changes are all
  refused with `agent_archived`. A move in progress doesn't shorten the list:
  the operations then refuse with the retryable `agent_moving`.
- `projected`: true for a Catalog copy that doesn't run yet although its card was
  approved, because it waits for a key (`waiting_on: "keys"`) or because the key
  was declined (`install_decline_reason`). This includes a copy that moved here
  from another computer. `allowed_actions` is empty then, and `flow.details`
  answers `not_found`.
- A restored automation awaiting Resume appears as `disabled` in overview,
  its watch, and details, with the saved version and title rather than a
  newer pending version. `disabled` keeps its own `by` and `reason`, and has
  `code: "restored"` when a backup restore paused it; the row has no
  `projected`. The phase determines the
  location of the cause and which actions are offered:

  | Phase | Cause | Actions |
  |---|---|---|
  | No request, cancelled, unsent, or finally refused | The pause's own cause in `disabled`, if any | `resume`, `uninstall` |
  | Delivery unconfirmed | The pause's own cause in `disabled`, if any | `resume`, `uninstall` |
  | Card confirmed | `waiting_for_card` on the row | `uninstall` |
  | Waiting for keys | `waiting_for_key` on the row | `uninstall` |
  | Declined | `approval_declined`, or `key_not_granted`, on the row | `resume`, `uninstall` |
  | Expired | `approval_expired` on the row | `resume`, `uninstall` |

  A row cause replaces any cause in `disabled`. Key waits include
  `waiting_on: "keys"` and `connect_needed` when cached connection targets are
  available; a denied key includes
  `install_decline_reason`. Only a request created on this computer counts.
  Other standing refusals suppress `resume`; ordinary uninstall rules still
  apply. Removal and revocation take precedence over these phases. For these
  rows `flow.list` and `flow.health` report `unapproved`, with
  `approved_version: null`. Old approvals are history in `flow.details`, not
  current approval. `flow.display` without a version uses the saved title;
  an explicit version uses its own title.
- `trigger`: one plain line. Intervals render as `every 5 minutes`, cron as
  `cron */5 * * * *, Europe/Madrid` (UTC when no zone is given), one-shot
  template times as `at 2026-10-24 09:00:00 UTC`, and events as
  `on plexus github_ci_job_failed (repo cortexkit/*)`. The line shows each
  distinct event description once, in declaration order, even when the
  automation accepts multiple versions. `when.events` keeps every entry.
  Descriptions are joined with `; ` and header filters with `, `. Basal supports one schedule
  per manifest, not a schedule array. Template timestamps are parameter-resolved.
- `last_run`: `{at_ms, outcome}` for the latest finished run by finish time,
  or null. No run output appears here.
- `next_run_at_ms`: the stored next due time of an active schedule, even if it
  is already due. Omitted when there's no next due time, or when the automation
  is paused, waiting for approval, held, or removed.
- `summary`: the first sentence of `purpose`, cleaned to one plain line and at
  most 80 characters, ending in `…` if shortened. A dot, `!` or `?` ends the
  sentence when followed by a space and a capital letter or the end of the line;
  dots in versions, file names and common abbreviations such as `e.g.` do not
  split the sentence.
- `kind`: `{id, title?, summary?}` for a packaged automation. Use `id` to group
  copies, including those still running under a superseded package name. The
  kind's words come from the newest approved package version. For Catalog
  packages they come from the installed version, or the newest version still
  used by a live copy if no version is installed. If no such version is
  available, the row's manifest supplies the words. An unpackaged automation
  has no `kind`; the existing `template`, `persona` and `title` keep their meanings.
- Template instances additionally have `template` and `expires_at_ms`.
- Template and package instances have `params`, the values they run with, also
  the defaults of an ensured copy (`{}` for a package without parameters).
  `trigger` and `when` have these values filled in. They also have `made_by`
  when the recorded maker differs from `owner`: `{kind:"agent", agent_id}`,
  `{kind:"module", module}`, or `{kind:"operator"}` for a copy the operator
  created through Connected Devices on a daemon-attested `reserved:callosum`
  route. An absent `made_by` means the maker is the owner or was not recorded.
  A NULL maker in the store means "not recorded", as for instances that predate
  creator tracking. Extending or re-ensuring an existing instance does not
  change its recorded maker.
- An ensured template or package copy has `managed_by` in both overview and
  details while the current `flow.instance.ensure` record names that copy.
  `{kind:"persona", persona_id, title?}` names the persona that keeps the
  copy in place; `title` is omitted if not recorded for the copy's version.
  `{kind:"module", module}` names the reconciling module when the ensure is
  not tied to a persona. A copy made with `flow.instantiate` omits `managed_by`,
  even if it runs a persona-bound version or the same agent also has an
  ensured copy of that package. Plain flows omit it too.
- Copies also have `icon` when declared and `name: {text, parts}` when a
  display pattern fits. Both come from the newest approved template or package
  version, even if the copy runs an older version. A copy from the Catalog
  takes them from the version approved for it. The patterns use the values
  the copy runs with.
  A card and the `flow` tool's list use the same name. `{agent}` uses the owner's display name, or the stable id
  for a known agent with no display name. If the owner can't be looked up,
  patterns needing `{agent}` are skipped; the read still succeeds. The `text`
  writes times in UTC. The `parts` array contains `{"text": ...}` and
  `{"time_ms": ...}` pieces, so clients can show times in their own zone.
  When `name` is absent, show the existing `title`.
- An instance with a persona record for its current version additionally has
  `persona: {package, id, source_kind, off, reason}`. `source_kind` is `module`,
  `person`, `catalog`, or `agent`. A `module` source also includes `persona.module`,
  the name of the module that shipped the persona. `off` is the switch state
  for that package and persona, not the instance's disable cause. `reason`
  is the persona record's reason code or null. `persona.title` is present
  only when the binding has a stored display title.
  Unbound flows omit `persona`. The same member appears in `flow.details`.

Optional filters combine with AND. `include_removed` defaults to false.
A template instance whose `expires_at` has passed counts as removed, like one that
ended by itself: it leaves the live rows, `removed_count` counts it, and the
removed pages show it at the time of its end. While a run of it is under way or
waits for the person's answer, its row stays live. Once `flow.instantiate` starts
it again, it is live again. `flow.details` answers for it as for any other flow.
`removed_count` always counts all matching removed flows, regardless of the
page. `include_removed:true` appends a page of removed rows to the live ones,
and `only_removed:true` sends just that page and reads no live row, with or
without `include_removed`. The page is ordered by
removal time, or for an instance whose time is up by its end, newest first and by descending `flow_id` for ties. Older rows
whose removal time was not recorded come last. `removed_limit` is an integer
from 1 through 200, default 50. To read more, pass the previous reply's opaque
`removed_next_cursor` as `removed_cursor` with the same filters. New removals
that sort before the cursor don't shift later pages; start without a cursor to
see them. `removed_next_cursor` is null when no more removed rows follow or
when they were not requested. An out-of-range limit or malformed cursor is
`invalid_params`.

If Undo skipped a one-time template instance, its removed row and
`flow.details` both keep `state: "removed"` and include the same `over_reason`
as `flow.list`, plus a `causes` entry with code `reminder_skipped_by_undo` or
`automation_skipped_by_undo`.
A reminder ended as missed by a restore also has `state: "removed"` and
the same `over_reason` as `flow.list`, with the `reminder_missed_by_restore`
cause on the removed row and in details.

`workspace_id` selects only that workspace audience, not global reach.
`agent_id` must be a stable `agent_…` id, not a display name; it selects global
audiences, that agent's workspace audience, that agent audience, flows owned
by the agent, and audience-less flows with a static digest sink reaching it.
Static display-name targets resolve through Core's paginated `agent.list`,
as at install; failed target registry reads return the existing retryable
`agent_registry_unavailable` refusal rather than guessing a match.

Workspace membership comes only from Entorhinal's live placement:
`agent.fleet_identity {}` on its management query surface. Its raw wire reply
is `{result:{agents:[{agentId,workspace?:{id,name},...}],...}}`; the transport
unwraps `result` once. Only the exact `agentId` matches, and an absent agent
or absent workspace means no membership. An agent belongs to at most one
workspace. For an agent-filtered overview, this registry is read exactly once,
before the store snapshot; Core's stored `workspace_id` is not used. If the
read fails, the reply additionally contains `workspace_membership:"unavailable"`:
workspace reach cannot match, but owner, static target, agent and global
matches still work. The key is absent on success and on unfiltered overviews.
Store reads take no write transaction; all registry calls happen outside the
store snapshot and outside any write transaction.

## flow.overview_watch

A management query with `watch` delivery, replacing polls of `flow.overview`.
Like `flow.overview`, it is available to paired phones and separately paired
Alfonso desktop apps. Connected Devices checks each app's own pairing and
permissions. Pairing its computer alone does not give the app access.
The same rule applies to `flow.details`, `flow.templates`, `flow.disable`,
`flow.enable`, `flow.uninstall`, `flow.restore_status` and `flow.restore_resume`.
It accepts the params of `flow.overview` and `changes`, and validates them under
the same caller admission, including the admitted desktop app. Its snapshots
carry `removed_count` and, by default, omit removed rows. A request can still
opt into a removed page with `include_removed:true`.

With `changes:true`, frames after the first carry only what changed (see
"Changes" below). An older Automations refuses this param with
`invalid_params`; an app then opens the watch without it. Together with
`include_removed:true` it is refused with `invalid_params`, because a page of
removed rows moves with every removal.

The first StreamData frame contains the current answer. After that, basal
wakes the watch on relevant committed flow, install, card, package, template
and finished-run changes. The end of a template instance's time is such a change,
because basal then notes that it announced the end. For an archived or moving
agent it notes that only once the agent is back, so an open watch drops the
row with the next change of anything else. Approving a new package or template version can
change a copy's name, icon or kind without changing its running version.
Superseding a package can also change its copies' kind. Schedule advances do
not wake the watch by themselves; the watch picks up the new due time when a
run finishes. The watch also wakes when core starts, updates or clears a
temporary install hold
(for example, because [catalog status is stale](#packagecatalog_status)),
when a live run starts or stops needing operator reconciliation of an
unknown call outcome, or when an agent is archived or brought back. No timer
reads the store while nothing changes. Watches with the same params share their
evaluations: there is at most one per 3 seconds for each distinct set of params,
however many watches there are, and each watch gets at most one frame per 3
seconds. A change inside the window is retained until its end. A watch opened
within 3 seconds of an evaluation starts with that state, and gets any later
change like the others. A watch whose client reads slowly skips the states in
between and gets the newest one. Reads of Entorhinal and
prefrontal happen outside write transactions. A change only in Entorhinal's
membership or workspace names, or in prefrontal's agent names, appears on
the next basal change or on reconnect, not through a separate registry watch.

Frames follow `app-read-watch-v1`:

```json
{"frame":"snapshot","digest":"<sha256>","body":{"as_of_ms":0,"flows":[],"removed_count":0,"removed_next_cursor":null}}
```

`body` is the unmodified current `flow.overview` answer, and `digest` is the
SHA-256 of its encoded bytes. Change detection ignores only `as_of_ms`, since
snapshot time alone is not a content change. An unchanged answer sends no
frame, except after a hint (see below). If the encoded snapshot exceeds 196,608 bytes, the frame is instead
`{"frame":"hint","digest":"<sha256>"}` and the app reads `flow.overview`.

### Changes

A watch opened with `changes:true` starts with the same snapshot. Later frames
turn that state into the current one:

```json
{"frame":"changes","base":"<sha256>","digest":"<sha256>","as_of_ms":0,"flows":[],"gone":["<flow_id>"],"removed_count":0,"removed_next_cursor":null}
```

`flows` has every row that is new or differs, in full, ordered by `flow_id`.
`gone` lists the ids that were in the last state and aren't in this one.
`base` is the digest of the state that this watch sent last, and `digest` is
the digest that a snapshot of the current state would carry. An app compares
`base` with the digest it got last. If they differ, it missed a frame, and it
opens the watch anew. Reading `flow.overview` alone isn't enough to go on with
the changes, because that answer carries no digest.

basal sends a snapshot instead when more than half of the current rows are new
or differ, when the changes wouldn't be smaller than the snapshot, or when
`workspace_membership` came or went. A snapshot has that member while basal
can't read an agent's workspaces, and a `changes` frame has no place for it.
If that snapshot is too large, a hint is sent. A hint carries no rows, so no
changes follow it, only a snapshot or another hint. After a hint, a change that
was undone within the interval sends another hint with the same content: the
app's own read of `flow.overview` may have fallen between the two.

An initial read failure ends with the read's SDK Error frame. Later transient
read failures retry after 5 seconds without emitting; a refusal ends with the
read's own Error. Cancellation, route loss or module stop ends with an empty
SDK StreamEnd, not a JSON end notice. At most 32 overview watches are open
across basal. One more receives `watch_limit_reached` with the plain message
`basal already serves 32 overview watches; close one first`. Cancel or route
close releases capacity immediately. Open watches never take a place from
other requests.

## flow.templates

Uses the same admission and refusals as `flow.overview`, and also admits Agent Coordination (`reserved:prefrontal`) with the same reply as the operator. Pass `{}` or `null`.
The reply is `{templates: [...]}`, ordered by `name`, one row per template
or package that has an approved version. There is no paging. Each row gives
the newest approved `version`, `name`, `title` (null if not declared), `purpose`,
its one-line `summary` (as in `flow.overview`),
and `params` in the order declared in that version's manifest. The row also
has `icon` when declared. Each parameter
has `name`, `type`, `required` (true for all current declarations), and its
declared bounds or enum values. The type determines how to read `min` and
`max`: numbers for `integer`, strings such as `"5m"` and `"1d"` for `duration`.
A parameter includes `title` and an enum
includes a `labels` map from values to display text when declared. Packages
without parameters have `params: []`.

`requires.modules` is the sorted, de-duplicated list of external module IDs
explicitly named in the newest approved manifest's op grants (`ops[].module`)
and event triggers (`trigger.events[].module`). It is `[]` when there are no
fixed external requirements. Module settings written as `$params.*` are left
out because they are chosen per instance. The list omits Basal itself and
Prefrontal (including its legacy name `prefrontal-core`) because both are
always present. It also excludes sinks, which describe output delivery, and
`private_content_providers`, which are for Model Runner routing rather than
module calls made by the template. Clients compare these IDs with the daemon
catalog themselves; `flow.templates` does not report module availability.

`copies` counts live instances across all versions of that name. Removed and
expired copies do not count; disabled copies do. `made_by.agents: true` means
the approved version has a template parameter declaration and is eligible for
agents to call `flow.instantiate`. `made_by.personas` lists persona ids
registered to that approved version, sorted by id. `made_by.persona_titles`
maps those ids with a stored title to their display text and is omitted if
none have a title. Each key is omitted when it does not apply; an ordinary
package without either maker type has `made_by: {}`.

## flow.details

Params:
```json
{"flow_id":"string","runs?":20}
```
`runs` is an integer from 1 through 50, default 20. Unknown flow ids return
`not_found`. The reply is the overview entry (including removed flows), plus:

- `manifest`: the approved manifest JSON, or the newest installed request
  when nothing is approved. For package/template instances this is the
  registered manifest, not script bytes or the parameter-resolved grant copy.
- `installs`: newest version first, with `version`, `code_hash` (hex),
  `requested_by` (author agent id, `operator` or `local`), `requested_at_ms`,
  `approval:{kind:"card"|"policy"|"unknown",rule?}`, and
  `state:"pending"|"approved"|"declined"|"expired"|"rejected"|"stale"`.
  `decided_at_ms` is present only when stored on the card or install.
  Superseded approvals remain `approved` history. A recorded card identifies
  the card approval path even while pending; absent provenance is `unknown`.
   Policy approval includes its stored rule. Package/template instances have
   no per-instance install/card request records, so their `installs` is empty:
   requester, request time and approval provenance are not fabricated from
   package registration.
- For a copy approved on the catalog install card, the top-level `approval`
   is `{kind:"catalog_card",card_id:"string"}`. This is the approval for the
   copy's version, not a Basal install history entry.
- `runs`: newest admission first, bounded by `runs`, with `run_id`, `trigger`
  (`schedule`, the event name, or `manual`), `admitted_at_ms`, `ended_at_ms`,
  `outcome` (stored run state), `error_kind`, and `error`. Nullable values are
  null for unfinished runs or absent failures. **Admission time is not script
  start time**: it can be earlier when a run waits for its slot. Basal does not
  store a script start timestamp, so no `started_at_ms` is claimed. Failure
  detail is rendered as one plain line of at most 200 UTF-8 bytes, removing
  terminal escape sequences and control characters. No script, run output,
  result payload or call journal is returned.

## flow.restore_status

This management query is for the same operator routes as `flow.overview`:
Callosum on an attested, unscoped route, or a daemon-stamped operator app.
Fonsos, flows, code programs, other modules, untrusted `direct` routes and
scoped routes cannot call it or `flow.restore_resume`. The manifest offers
both ops to phones and desktop apps, never to flows or programs. The app must
also have `flow.overview` and `flow.details` to use `flow.restore_status`.

Pass `{}` for the current review, or `{"run":"restore-run"}` for a named
run. A pending review returns the number of automations that would resume and
the number of missed reminders:

```json
{"restore":{"run":"restore-run","review_id":"opaque-review-id","count":1,"missed":2}}
```

When no review or restart is pending, `{}` returns `{"restore":null}`. After
release but before Automations restarts, `{}` returns `restore_pending` with
`retryable: true`. The flow tool and held management operations say
“Automations wait for a restart after the restore. Try again in a moment.”
A named run that already released still returns its saved
receipt (see below). A page request
passes `{"run":"restore-run","review_id":"opaque-review-id","offset":0}`.
The page repeats `restore` and adds `reminders` and `next_offset`:

```json
{
  "restore":{"run":"restore-run","review_id":"opaque-review-id","count":1,"missed":2},
  "reminders":[
    {"flow_id":"reminder-a","at_ms":100,"outcome":"not_started"},
    {"flow_id":"reminder-b","at_ms":105,"outcome":"started_unknown"}
  ],
  "next_offset":null
}
```

Reminder rows may also have `agent_id`, `title` and `note`. A page has up to
100 reminders and its compact result is at most 64 KiB. Start at offset zero;
follow `next_offset` until it is `null`. Each page uses the saved review after
checking its local inputs, without contacting other modules. If the run or
review id no longer matches, the local inputs changed, or no review is saved
after a restart, the page returns `restore_changed`. Open the review again
before requesting its pages. Offsets outside the current list are
`invalid_params` (offset zero is valid for an empty list).

The operator's unfiltered `flow.overview` and `flow.details` can show the
held row's `restore` alongside its state and `allowed_actions`:

```json
{"run":"restore-run","review_id":"opaque-review-id","would_resume":false,"causes":[{"code":"restore_not_verified","group":"other"}]}
```

Rows that would resume omit `causes`. An unreadable schedule, manifest, or
saved date is shown with unknown timing and `restore_not_verified`; that
automation stays off and does not block the rest of the review. A copy's
schedule is read using its effective settings, as when it runs. The `restore`
member is absent before a review has been computed, when its local inputs no
longer match, and after release or restart. The list and details don't gather
restore evidence from other modules:
call `flow.restore_status` to refresh it. An open `flow.overview_watch` is
woken when a stored review appears, changes revision, or ends, not when the
same review is read again. See `test-vectors/restore-rows-v1-pretag` for full
replies and `test-vectors/restore-review-v1-pretag3` for the other row causes.

After restart, a restore-paused automation with an unreadable saved schedule
shows neither the schedule nor Resume. Its pause and `flow.enable` give the
`restore_schedule_unreadable` settings cause: “This automation's saved schedule
can't be read, so it stays off. Remove it and set it up again.”

## flow.restore_resume

This management mutation requires `flow.restore_status` and `flow.enable` in
the app's operation permissions. Submit the exact run, review id and choice:

```json
{"run":"restore-run","review_id":"opaque-review-id","choice":"switch_back_on"}
```

`switch_back_on` resumes only the reviewed eligible automations; `keep_all_off`
resumes none and rechecks the saved review locally without asking its evidence
providers again. A changed review refuses the choice with `restore_changed`;
read the current review and show it to the operator again. On the computer
that made the backup, a timed-out or refused vault lookup counts as asked.
`restore_pending` asks the app to retry key checks only when the request asked
at least one new row and more remain. Progress is kept for up to two minutes;
then the review completes even if not all rows have been asked. Rows without
confirmation stay off. Vault answers are reused for 60 seconds from completion
of the batch, including for `switch_back_on`; after that, lookups start again.
If the vault ends a saved key before restart, it still refuses the key when
used and the ordinary failed-run notice applies, just as without a restore.
If the restore service cannot verify the run is finished and no restore is
active, the op returns `restore_pending`. Both operations require object
params and refuse duplicate keys in them.

A pause for a lost permission, a persona that was off, or a move that had
replaced the automation becomes a restore pause. These automations stay off
by either choice, even if the permission becomes available or somebody switches
the persona on. A person can Resume them, but not while their persona is off.
The same applies when the backup contains no enabled automations and needs no
review.

On a different computer, previously approved registered package versions need
local approval. The review does not open cards for them. Registering or asking
for a copy of a version starts its normal approval process here, using this
computer's settings. Until approved, `flow.instance.ensure` returns
`version_pending` and a restored copy cannot be resumed. Approval does not
end its restore pause. A new approval can finish an interrupted move, but its
repeating schedule starts from the release boundary or now, whichever is later,
without catching up. A reminder due at or before the restore boundary is
missed. A reminder due after that boundary follows the ordinary move and Resume
rules, including delivery on Resume when its date passed during the pause.

The review does not catch up scheduled runs or events. A watch switched back
on does not look at what happened while it was off. If its original setup
never ran, it runs once; to check the present state again, end the watch and
set it up again. A one-time reminder ended as missed has `over_reason` on its
ended row, not a message saying its owner ended it.

If the placement clock was ahead, a reminder that is still in the future can
be switched back on. A deadline the review already recorded as crossed stays
crossed. Correcting the clock after release does not reopen ended reminders.

The durable receipt records the accepted choice, not whether the automations
are running yet. Automations retries a failed restart request until the service
schedules one or the module stops. This also applies when the backup needed
no review. The Automations page still shows automations as off until restart.
Sending the exact same request after restart returns the same receipt without
applying the choice again:

```json
{"restore":null,"released":true,"run":"restore-run","review_id":"opaque-review-id","choice":"switch_back_on"}
```

Successful management replies wrap the result in `{"result":…}`.

## flow.display

Title lookup for Callosum's incoming call cards. Only daemon-attested
`reserved:callosum` may call it, using `call_management` with no scope
selector and a 2-second client timeout. Other callers receive `not_permitted`.
It is for display only, not for admitting or rejecting a flow-scoped call.

Params:
```json
{"flow_id":"string","flow_version?":"integer|null"}
```

Reply:
```json
{"title":"string"}
```

Omit `flow_version` or send `null` to get the same title as `flow.overview`
and `flow.details`. With a version, the title comes only from that flow
version's stored manifest, falling back to the flow ID if it has no title.
An unknown flow or a version not stored for that flow receives `flow_unknown`.
See [flow display wire samples](../test-vectors/flow-display-v1/).

## flow.uninstall

Params: `{"flow_id":"string"}`. Reply:
```json
{"flow_id":"string","removed":true,"changed":true}
```
An already removed flow returns `changed:false`. Unknown flows return
`not_found`. Core-managed persona/package instances return `managed_by_core`;
the operator must change the persona configuration instead of racing Core's
reconciler. Template instances are ended just as by `flow.instance.end`,
including their lifecycle event.

Uninstall keeps all history, records operator removal (`operator` for the operator, `operator:local-direct` for the admitted desktop app), uses the normal disable
path to stop schedules and subsequent calls from runs in flight, and refuses
queued event receipts so they cannot replay even after a reinstall. New
notices are not admitted. `flow.enable` returns `flow_removed` for an
operator-uninstalled flow. Core-removed packages and owner-ended templates
retain their existing independent enable switch; enabling them never reopens
their removed instance. A new installed version remains removed until its card is
approved, and no install policy can approve it instead;
approval clears removal and the uninstall's disable, but not a pre-existing
operator pause whose reason was preserved. Like an operator disable, uninstall
takes over owner/runtime pauses. Reapproving or reinstalling the
same already approved version does not restore the flow.

Migration **39** reuses the existing `flows.removed` bit and adds nullable
`flows.removed_by` and `flows.removed_at` columns for the removal audit. Existing
ordinary flows remain unremoved; existing removed instances keep their bit,
with unknown audit fields left null. No history tables are rebuilt or deleted.
Approval of a fresh ordinary version clears those audit fields with removal.

Synthetic, handler-generated examples (including refusals and SHA-256 hashes)
are in [`test-vectors/flows-phone-v1`](../test-vectors/flows-phone-v1/), and those
for moved flows and instances whose time is up in
[`test-vectors/flows-phone-v1-moved`](../test-vectors/flows-phone-v1-moved/).
`phone_vectors_match_real_dispatch_and_sha256sums` checks every byte against
real dispatch. Set `BASAL_PRINT_PHONE_VECTORS=1` for that test with `--nocapture`
to print the generated file map when intentionally updating the contract.

[`flows-phone-v1-kind-summary-pretag`](../test-vectors/flows-phone-v1-kind-summary-pretag/)
shows three Catalog reminder copies for two Fonsos and an old copy that shares
their new kind. Its overview also has a persona copy, an automation managed by
a module, and a Fonso's own unpackaged automation with a long purpose. The
overview and old reminder details show one-time due times; the Fonso's own
automation has a recurring schedule. The templates reply shows how the
Catalog reminder's purpose is shortened in the listing.

## Health and owner notices

`flow.health.consecutive_failures` counts finished failed and engine-mismatch
runs in admission order since the latest success. Cancelled runs neither count
nor reset it. Readiness rejections, `agent_retired`, `version_revoked`, and
deadlines backed by recognized typed scope rejections are exempt. Event-body
fetch refusals such as `event_not_visible` count, even though no script started.
The flow stays enabled: failure counting is not a new auto-disable policy.

Basal enqueues `failing` once per streak, then `recovered` on the first
succeeded run after that alert was enqueued. Recovery re-arms the latch; a
success before the alert produces no notice. `consecutive_failures` is the real
count when the alert is enqueued:

- 1, when nothing repeats the failed run by itself: the version runs on a
  one-time schedule (`at`), or the flow is a template instance that starts on
  events only, because its event is used up. Such a run is told even if it ended
  because something it needs wasn't ready, which doesn't count otherwise, or if it
  was cancelled before it started because its instance reached its end. It isn't
  told if it passed its deadline after prefrontal had stored a digest of it with
  `wake`: then the owner has the message, and only something after it didn't settle;
- 2, when the first failure of the streak is at least 12 hours old, as in a flow
  that runs once a day;
- 3 in all other cases.

A failed run in which the vault refused a declared key with `not_found` or
`credential_replaced` is told at once, whatever the count. `not_found` means the
automation could not use the saved key for that request; check the request and its
permission. It does not show that the key was deleted or replaced.
`credential_replaced` means the saved key was replaced. The notice's `error_kind`
is the vault's code, not the `script` that the run itself ended with. The notice
opens the same episode as any other failure, so the owner hears of it once until
a run succeeds. A run that succeeds because its script caught the refusal gives
no notice. Basal logs a warning with the flow, its version and the code instead.

If the run failed because the script passed on the refusal of one of its calls to
a module, the notice's `error_kind` is `script:<module>.<code>`, for example
`script:plexus.sign_in_needed`: the script may be right, and what it asked for is
missing. The provider's message is never sent. If the code or the module has other
characters than `[a-z0-9_]` (a module may also have `-`), or the whole is longer
than 128 bytes, it stays `script`, as for a script's own error and for the refusal
of a call that names no module, such as `net.fetch`. The stored run, the apps,
`flow.list` and `diagnostics.findings` keep `script`.

The one-time instance ends in the same transaction, after the notice is enqueued.
The notice still names its owner and is published as usual. The independent rate breaker
enqueues `auto_disabled` and still raises its operator re-enable decision card.
When the flow is enabled another way, uninstalled, or paused by the operator,
basal closes that card as `stale` and withdraws it. The owner's own pause doesn't
replace an automatic stop, so the card then stays open.
The run finish (or rate disable), episode latch and notice enqueue commit in
one transaction. Episodes use a persistent, per-flow increasing integer;
auto-disable gets its own episode without clearing an outstanding failing latch.

A run in `needs_reconcile` ends when nobody decides about it. Once the card of
one of its unknown calls has expired, or was answered with "Leave it unresolved",
and a day has passed since that card was created, basal cancels the run with
`error_kind` `undecided` and never sends the call again. An open card keeps the
run waiting. The end is audited as `reconcile.undecided` by `basal`, and settles
the run's other unknown calls and withdraws their cards. It is no failure for the
streak. In the same transaction, basal enqueues `undecided`, once per ended run
and with its own episode, without touching the failing latch. It does so only
when prefrontal provides `flow-owner-notice-undecided/v1`; otherwise the run ends
the same way, and the log says that its owner isn't told.

The outbox publisher sends notices to prefrontal over the bus on
`ck.<account>.event.basal.flow_owner_notice.v1`, without a reader token.
The payload contains exactly `notice_id` (`<flow_id>:<episode>:<kind>`, where the
episode rises but isn't a count: it is the time the episode began in Unix
milliseconds, or one more than the flow's last episode if that is higher), `flow_id`,
`owner`, `version`, `kind` (`failing|auto_disabled|recovered|undecided`), `consecutive_failures`,
`error_kind`, `phase`, `failing_since_ms`, `run_id` and `at_ms`. `owner` names the
flow's owner from basal's own record when the notice is enqueued: `{"kind":"agent","agent_id":"<id>"}`
for an agent-owned flow, `{"kind":"operator"}` for an operator install, and
`{"kind":"local"}` for an unverified local install. A template or package instance
names the agent the instance runs for. When basal has no stored owner, the
notice omits `owner` (never null) so prefrontal falls back to its own install-table
lookup as before.
Rows already in the outbox keep their old
body. Times are Unix
milliseconds. Error kinds contain only an error **code**, never failure
detail text: it is truncated to 128 bytes and bytes outside `[a-z0-9_.:-]` become
`_`. `phase` is `preamble` before script activation or `script` afterward; it is
null for recovery, auto-disable and `undecided`. Recovery has null `error_kind` and zero
failures, and retains the episode's first-failure time. `undecided` has zero
failures, `error_kind` `undecided`, a null `failing_since_ms`, and the id and
version of the ended run. If prefrontal provides `flow-owner-cards/v1`, a `failing`
notice also has `repeats`: true if the flow runs again by itself, false if the
version runs on a one-time schedule or the flow is a template instance that starts
on events only. It is left out for a flow that would run again but is disabled,
removed or past its end, and for any other flow that starts on events only, because its next event may be
about something else. The other kinds never have it. An older prefrontal refuses a
member that it doesn't know, so without that capability, or while basal doesn't
know what prefrontal provides, the member is left out. Auto-disable uses the
most recently admitted run's id and version, even when that run is not a counted
failure; without any admitted run, basal warns and skips the notice instead of
sending an invalid id. Exact JSON payload vectors live in
[`test-vectors/owner-notice/vectors.json`](../test-vectors/owner-notice/vectors.json).

Only the oldest unpublished notice per flow is eligible, even during backoff.
Failed publishes retry durably from 250 ms up to 30 s. A retry preserves the
payload and `Nats-Msg-Id` (`notice_id`) so JetStream can deduplicate a publish
whose acknowledgement was lost. A broker acknowledgement completes the row
for basal; it does not mean an owner has read the notice. Unpublished notices
at least one hour old are reported under `outbox_stuck`.

`bus_published_at` is the only completion marker used for owner notices.
Notices already marked as published are not sent again, including historical
notices marked that way when bus delivery was introduced to prevent replay.
Unpublished notices stay queued and use the bus retry deadline only.

Obsolete install/disable owner-outbox rows without a consumer are discarded;
install card status and operator decision cards remain authoritative.

### Messages about cards (`flow.owner_cards`)

A second kind of message tells an agent about the approvals of its own automations.
It leaves through the same outbox, on
`ck.<account>.event.basal.flow_owner_cards.v1`, without a reader token, with
`notice_id` as `Nats-Msg-Id` and the same retries. It is sent only if prefrontal
provides `flow-owner-cards/v1`. The body is canonical JSON of at most 4,096 bytes,
which is all that prefrontal reads, with these members:

- `notice_id`: `<agent_id>:<occasion>:<kind>`. The same occasion always gives the
  same id.
- `agent_id`, `kind`, and `at_ms` in Unix milliseconds.
- `flows`: at most 20 automations, each with `flow_id`, `title` (the name that the
  apps show; for an instance whose package isn't here, worded from the version it
  last ran) and, if there is one, `reason`, a code without its detail. More codes
  can be added. With `package_missing` and `other_code`, `package` is the name in the
  Catalog of the package that has to be installed or updated here, such as
  `@cortexkit/flow-watch-file`. It is left out for a package that isn't from there.
  `paused` comes only with `approved`.
  A `title` is cut after 80 characters.
- `more`: how many automations are not named: those beyond 20, and those that don't
  fit into the 4,096 bytes.

With the `kind` `waiting_after_move`, the occasion is the move's
`cutId`: see [Moving an agent's flows](#moving-an-agents-flows-agent-datav1) for
when it is sent and for the codes. The other three kinds say what became of one
approval card. `flows` then has only that automation, and the occasion is the
`install_id` of the card's attempt, so a later card of the same version has a
message of its own:

- `approved`: the person approved the card, and the version serves. If the flow is
  disabled at that moment, `reason` is `paused`: the version runs once the flow is
  resumed. If the vault still has to grant keys, the message comes only once it has.
- `declined`: the person declined the card. `reason` is `key_missing` if the person
  approved it but the vault didn't grant a key.
- `card_ended`: the card ended without an answer, and basal doesn't ask again by
  itself. While a card with `secrets` is being renewed, nothing is sent. If the
  renewal ends because the vault refuses the key for good, the message comes then,
  except for a version that came along with a move: basal submits that one again.

**Whether a message wakes the agent is decided by the reader, by `kind`. These three
don't wake: they ride along the next time the agent is awake for something else,** and
the reader drops them after a week.

They are sent only about a version that the agent installed with `flow.install`, or
that came along with a move and was asked for again here. Packages, Catalog copies and
template instances have none, and neither has a version that the operator installed,
also if it was in the agent's name. Nothing is sent about an approval by the settings,
which the reply to the install already reports, or about a card that was withdrawn or that
a newer version replaced. The message is queued in the transaction that ends the
card, so there is at most one for each card. If prefrontal doesn't provide
the capability at that moment, the agent isn't told about this card later either.

While a move is being prepared, messages to its agent wait. If the move is given up,
or if the agent is archived, they go out then. If the agent moves away, they aren't
sent any more, because the next computer asks for its own approvals.

When the broker has a message, its row gets
`delivered_at` besides `bus_published_at`, because an earlier build that opens this
store goes by the first. Samples are in
[`test-vectors/flow-owner-cards-v1-pretag`](../test-vectors/flow-owner-cards-v1-pretag/README.md).

## Stored-value epochs in management replies

Each `flow.list.flows[]` and `flow.health.flows[]` entry includes integer
`state_epoch`: the epoch of that flow id's current stored values, not necessarily
its approved version's declared epoch. Existing flows start at 1. Health also
includes `last_state_reset_at`, an RFC 3339 UTC timestamp or null if never reset.
It timestamps the epoch-reset admission even if there were zero keys to clear.
Both fields apply independently to package and template instances.

Core-only `package.get` returns the exact registered bytes plus integer
`state_epoch` (that version's declaration, default 1) and, when instances exist,
`instance_state_epochs`, an object mapping each retained instance flow id to its
recorded integer epoch. Removed, ended and expired instances are included because
they can still own stored values. No instances means the map is omitted. Core
compares its values with the declared epoch and renders
"Before you update: This update clears what copies of the old version have
stored." when they differ.
See [packages](packages.md#package.get).

The version's approval is approval of the reset, not a separate card. Only
`kv` is cleared, at the first admitted run with a differing epoch, atomically
with the admission and epoch update. Earlier admitted runs must finish first;
events follow normal bounded-backlog and eligibility rules, and planned schedule
fires wait for retry during that boundary. Rollback to a different
epoch resets again. An epoch-busy flow does not stop other flows' planned fires
from being admitted in the same scheduler pass. Approval or dry run alone resets
nothing. Token/rate windows,
schedule positions, event receipts/backlog, deduplication records, journals and
decision cards are preserved. The durable `state_resets` log records flow id,
old/new epoch, keys cleared and reset time.

## Target flow scopes

For an audience flow's targeted module call, basal uses its reserved carrier
route to prefrontal for `flow.target_scope`:

```json
{"flow_id":"flow-id","version":1,"agent":"stable-agent-id","expires_at_ms":123456789}
```

`expires_at_ms` is the asking run's absolute deadline, moved by the time the
computer slept since the run started. A call that is sent again carries the
deadline of that moment. Core checks that the
version is approved and not revoked and that the agent belongs to its audience.
It replies with `{ref, epoch, delegates, expires_at_ms}`, where the reply's
expiry is the scope's actual lifetime. The scope is owned by core, carried by
basal, and stamped with `{flow_id, agent_id}`. Its `delegates` attribute is true
only when an approved op grant declares `for_target: "delegate"`.

Basal caches the live refs for each flow and target agent, and a run keeps
using the first ref it got for each target. It asks core only when no cached
ref covers the run's deadline, on replay, or after that ref's scope ends or
changes. For a later deadline, core registers a new ref and leaves older ones
valid until they expire, so a run already using one is never cut off. There is no target
scope close op: expiry and install revocation clean up all such scopes. Revoking
an install ends every target scope for the flow. Provider route opens use these
selectors exactly as they use the flow's own selector. A scope close during a
call is a lost reply, never evidence that a mutation was unsent.

## Core carrier operations: `board.read` and `work.unsettled`

Deploy a prefrontal build that accepts the flow identity and board audience
fields before deploying a basal build that sends them. Older prefrontal builds
decode these requests strictly and reject unknown fields. `reserved:basal`
opens a flow-scoped management route for both sink writes and carrier reads.
Basal uses unscoped management only if the request has no flow version or the
transport lacks flow authority. Basal replays previously journaled requests
without changing their bodies. See the
[flow sink identity samples](../test-vectors/flow-sink-identity-v1/) for the new
fields and where each operation carries them.

The explicit core carrier-op list contains `prefrontal` / `board.read` and
`prefrontal` / `work.unsettled`. Both are queries with the approved install's
stamp in the request body.

Declare `{"module":"prefrontal","op":"board.read"}` in `ops` and a
nonempty `board_read` string array in the manifest, for example
`"board_read": ["$audience"]` with `"audience": {"kind":"global"}`. Basal
refuses either declaration without the other, naming `board_read`. With an
audience every board-read reference must be exactly `$audience`; without one,
use known static agents (or `$self` with an owning Fonso), following the same self-only
rules as sinks and status. Core checks each entry's separate live, revocable
grant as well as audience membership. See [the manifest](manifest.md).
Call it with `ops.call('prefrontal', 'board.read', args)`. Core carrier ops are
exempt from the flow-service declaration check at install. The normal grant,
catalog and shell checks remain in force.

Basal adds the approved run's install stamp and audience to the request and
journals both before dispatch. Scripts cannot supply `audience`, `stamp`,
`flow_id`, `flow_version`, `flow_install_id`, `code_hash`, or `agent_id`, even
as `null`: basal refuses those arguments with `invalid_arguments`. The
targeted-call `for` option is not supported for carrier ops. Within the
approved audience, scripts can select boards using the read arguments.
Core rechecks installation, the code hash, board-read authorization and the
audience; the carrier route is not a grant bypass.

An approved global audience becomes `{"all":true}`. Other audiences become
`{"agents":[...]}`, a nonempty, sorted list of unique stable IDs: the approved
agent, the workspace's live agents from Entorhinal, or (with no explicit
audience) the approved `board_read` targets. `$self` resolves to the flow's
owner. An empty or unreadable workspace audience is refused without sending,
with retryable `sink_audience_unavailable`.

```json
{
  "stamp": {"flow_id":"board-hygiene","flow_version":3,"flow_install_id":"<approved install id>","code_hash":"<approved code hash>"},
  "audience": {"all":true},
  "limit": 16,
  "cursor": "<previous next_cursor>"
}
```

`stamp` and `audience` are required on the wire. The stamp includes `agent_id`
when the flow scope names an agent. `flow_id` is 1–128 characters with no
control characters; `flow_version` must be positive. Requests reject unknown
fields. The optional read arguments are `agent`, `agents`, `limit`, and `cursor`:

- With `agent`, core reads one board. This form cannot include `agents`,
  `limit`, or `cursor` and returns the board object directly.
- Without `agent`, core pages boards in sorted agent-ID order. `agents` may
  explicitly select at most 64 IDs; if omitted, core enumerates board agents
  and filters them by the installed audience. An explicit out-of-audience ID
  is refused rather than silently filtered.
- `limit` defaults to 16 and must be between 1 and 16. `cursor` is the exclusive
  after-agent ID: use the previous reply's `next_cursor`, or omit it for the
  first page. It must be nonempty, at most 256 bytes, and contain no control
  characters. A paged read requires an audience on the approved install.

The paged reply is
`{"boards":[{"agent_id":"...","board":{...}}],"next_cursor":null,"page_cap":16}`.
`next_cursor` is the last returned agent ID if another item exists, otherwise
`null`. A board is core's `BoardState` JSON object, with fields `roomId`,
`sessionId`, `vocabulary`, `servedSeq`, `lanes`, `laneBlocks`, `blocks`,
`servedBlocks`, `totalBlocks`, and `health`.

Core's refusal codes are:

| Code | Meaning |
|---|---|
| `sink_principal_refused` | Caller is not `reserved:basal`. |
| `sink_item_invalid` | Strict request decoding or validation failed, including incompatible single/paged arguments, invalid limit/cursor, or more than 64 explicit agents. The message identifies the invalid field and reason. |
| `sink_flow_not_installed` | No active approved install for the stamp. |
| `sink_flow_hash_mismatch` | Stamp hash differs from the installed code hash. |
| `sink_audience_check_required` | Paged read has no installed audience (also used when the lower-level single-board dispatcher is called without an agent). |
| `sink_audience_unavailable` | Audience membership cannot be checked. |
| `sink_target_not_in_audience` | Explicit target is outside the approved audience. |
| `board_read_target_not_granted` | Target is unresolved/ungranted, board-read manifest authorization or a separate live grant is missing, owner restriction fails, or the board room is absent. Audience membership alone does not grant a read. |

Core normally sets the refusal message to the refusal code identifier itself.
`sink_item_invalid` instead identifies the invalid field and decoding or
validation reason. `sink_target_not_in_audience` names the flow, target and
audience; `sink_audience_unavailable` may include those names and the lookup
failure detail. Basal exposes core refusals to the script as ordinary query
rejections and journals them like other replies.

### `work.unsettled`

`work.unsettled` lists every delivered work item whose owning head has not
settled it yet. Declare `{"module":"prefrontal","op":"work.unsettled"}` in
`ops`; there is no separate manifest field. Call it with
`ops.call('prefrontal', 'work.unsettled', {})`, or `{cursor}` for a later
page. Basal routes it like `board.read` and journals the approved install
stamp before dispatch. Scripts cannot supply stamp fields or use the `for`
option. The request has the same `stamp` fields as `board.read`, no `audience`
member, and an optional `cursor`; core refuses unknown fields.

Core admits the call only for an active install whose approved audience is
`{"kind":"global"}` (the reply spans every head's work) and whose approved
manifest lists the op. The reply is `{"items":[…],"next_cursor":…}` with at
most 200 items; pass `next_cursor` back as `cursor`. A page cut short by core's
time budget also carries `next_cursor`, so read until it is absent rather than
counting items. Each item has `agent_id` (the live head owning the delivering
session, or `null` when no single live head holds it), `item_id`, `title`,
`delivery` (`unmerged`, `merged`, `none` or `unknown`; accept `error` too),
`merged_ref` (only when merged), `delivered_at_ms`, `campaign_id` (campaign
items only) and `blocks`, the open campaign items that depend on it, as
`{item_id, title}`. `merged_at_ms` is never sent: core does not record when a
delivery was first seen merged.

Refusals are `{code, message}`: `sink_principal_refused`, `sink_item_invalid`
(malformed body, or a cursor `work.unsettled` did not return),
`sink_flow_not_installed`, `sink_flow_hash_mismatch`,
`work_unsettled_audience_not_global` and `work_unsettled_not_granted`. Basal
passes them to the script unchanged as query rejections. Core's captured
request, reply and refusal vectors, copied from prefrontal revision
`0c5d9069cfdb5097a765d0f934b6b44c4e7c29f9`, are in
[`test-vectors/work-unsettled-v1/`](../test-vectors/work-unsettled-v1).

## Codemode

Basal provides `codemode` over `tool-provider/v1`. Core grants access and owns each ephemeral run scope; it does not carry the tool or provide its input schemas. The daemon verifies the caller's principal and stamps the incoming route with scope owner, ref, epoch and authoritative attributes including `agent_id`; basal takes its agent and invoking scope only from that stamp. Arguments cannot override either. Each child provider route carries the invoking route's harness and session in its `BindIdentity`, configuring the provider's client and session context, never authority. Bind identities carry no project fields: project attribution comes from the admitted run scope's stamped `workdir` and `project_id`. Basal declares `bind-no-project/v1` and identifies the agent and scope only from the daemon's recorded principal and scope.

The named tool request uses the daemon wire protocol's [`ToolCallRequest`](https://docs.rs/subc-protocol/0.36.3/subc_protocol/tool_call/struct.ToolCallRequest.html):
```json
{"name":"codemode","arguments":{"code":"string","description?":"string","limits?":{"wall_ms?":"integer","tool_calls?":"integer","output_bytes?":"integer"}},"call_key?":"string","schema_pin?":"string"}
```
A second form reads on in the result of an earlier program instead of running one, as described in [large results](codemode.md#large-results):
```json
{"name":"codemode","arguments":{"run_id":"string","offset?":"integer"},"call_key?":"string","schema_pin?":"string"}
```

The JavaScript function body sees only `tools.<name>(input)`, `console.log(...)`, and frozen intrinsics. Each tool has the same input and provider permission rules as the agent's direct calls, including writes and shell. Only codemode itself is excluded. A program can use a tool only if its provider declares `call-modes/v1` and the tool's own `tool.catalog` entry lists `codemode` in its `modes` (an absent `modes` means classic only), or if the provider declares the legacy `agent-run-scopes/v1`, which admits all its tools. When the run starts, Basal reads each provider's tool catalog (`role.describe`, then `tool.catalog`, neither with an envelope `call_key`), on a route opened under the run's own scope and bound with the harness `runner` and the session `basal:codemode:<run_id>`. These reads never carry an envelope preset. The first `tool.catalog` read also omits the preset from its arguments; a second read can name a listed preset (see below). The daemon derives a bind's call mode from its scope, so every route basal opens on the run scope (these reads, the program's tool calls, late-result and withdraw requests, and Broca model calls) reaches its provider as `codemode`; basal has no other way to set it. A catalog read failure's warning suggests retrying the run only when the failure may clear: a timeout, a lost connection, or a transient refusal such as `scope_not_synced`; a permanent refusal such as `principal_denied` carries no such hint. AFT accepts only host harness names in a bind (`opencode`, `pi`, `runner`, `mcp:<client>`, `fed:<fingerprint>`), and `runner` is its label for headless executors; the harness is configuration, not authority. An entry its provider does not serve in codemode is dropped from the run, not the whole run: `provider_not_opted_in` and `call_mode_unsupported` drop that tool, while `catalog_unreadable` and `invalid_answer` drop every entry from that provider, since basal never guesses a result format. Each dropped group is a run warning `{code:"tools_unavailable", module, reason, tools, message}`, shown in the result's warnings and its text. The program still sees each dropped name; calling it rejects with `tool_unavailable`, `detail: {reason, module}`, and sends nothing. The run starts even if only basal's own tools remain. Core's catalog still fails the whole run when an entry names codemode itself, a provider or tool absent from the daemon catalog, or a tool declared ambiguously. A tool bind refused before anything was sent (`scope_changed`, `scope_not_synced`, or a stale route) is re-opened once; a call the provider may have received is never resent. Basal adds its own `model` and `classify` tools, which call Broca on the run's scope.

Basal's `tool.catalog` lists `codemode` and `flow` when no preset is named or
when the `head` preset is named. The `worker` and `reader` presets list only
`codemode`. `role.describe` advertises `tool-catalog-tools/v1` and
`tool-catalog-direct/v1` for these optional parameters:

- `params.tools` is a nonempty array of distinct, nonempty tool names the
  requested preset serves. It narrows the catalog in Basal's order, regardless
  of the order of the request.
- `params.direct` requires `params.tools` and is an array of distinct,
  nonempty names from that list. When present, only the direct tools appear
  in the reply and in the tool list covered by `catalog_digest`. An empty
  array returns no direct tools. Requested system text still includes the
  codemode guidance if `params.tools` includes `codemode`, even when
  `params.direct` excludes it. Otherwise, when `params.tools` excludes
  `codemode`, the requested text is empty. `system_text.tool_names` lists the
  tools returned in the reply, sorted by name.

With `params.tools`, the reply includes Programs and Automations `capability_guides` only for the tools it returns.

Basal refuses malformed selectors with `invalid_request`. `detail.field` is
`params.tools` or `params.direct` for an invalid list, and names the first
offending position (for example `params.tools[0]`) for an invalid element,
including an unserved tool name. With neither selector, the catalog and
requested guidance are unchanged.

Basal does not advertise `tool-catalog-capability-filter/v1` and refuses
`params.capabilities` with `invalid_request` and
`detail: {"field":"params.capabilities"}`. The `role.describe`
`tool_capabilities` index still lists `basal:codemode/v1` and
`basal:flow.manage/v1` for discovery. Prefrontal uses `basal:codemode/v1` to find
the head codemode provider.

- A keyed run's ID is domain-separated BLAKE3 over length-framed `(agent_id, call_key)`. A repeated key attaches to its running run or returns its finished result, never starting another worker or dispatching another call.
- Without a key, a fresh OS-random run ID executes once, with no deduplication, withdrawal or late result. Its result warns that a lost reply cannot be recovered.
- `description` is optional, at most 1,024 UTF-8 bytes, and has no line breaks.
- `limits` may only lower wall time (1–1,800,000 ms), tool calls (1–200), and captured output (1–65,536 bytes).
- The parent enforces 30 minutes of wall time, excluding intervals when the worker is blocked and every in-flight call is held on a person. Person wait has one cumulative 10-minute cap per run. Both are measured on the wall clock and go on while the computer sleeps; a program whose time ran out meanwhile ends within 30 seconds after the computer wakes. The confined worker enforces 10 seconds of JavaScript CPU, 64 MiB heap and 1 MiB stack.
- Windows runs codemode under the launcher's full worker confinement, with the codemode job commit limit rather than the larger flow limit.

Basal records the run before calling core's `codemode.run_scope.open` over its own route stamped `reserved:basal` (the daemon-verified basal module principal), never by borrowing a program's agent authority:
```json
{"agent_id":"string","invoking_scope":{"ref":"string","epoch":"integer"},"run_id":"string","expires_at_ms":"integer"}
```
For a worker session's call (a [worker run](codemode.md#worker-runs)) the request has no `agent_id` member, and `invoking_scope` is the worker's own scope; core derives the head the run works for from it.
Core replies:
```json
{"scope":{"ref":"string","epoch":"integer"},"expires_at_ms":"integer","catalog":[{"tool":"string","module":"string","op":"string"}],"preset?":"head | worker | reader"}
```
Expiry is fixed at admission time + 41 minutes. Basal checks the returned scope's daemon stamp for matching agent and run, and reads input schemas only from the daemon's declarations for the returned module/op. The optional preset is core's selection for the invoking agent's tool catalog: basal saves it with the opened scope reply and sends it on a program's tool call, in `ToolCallRequest.preset`, exactly when that provider's preset-less admission-time `tool.catalog` answer lists the run's preset in `presets` (tool-provider contract §4.3, `CatalogAnswer::lists_preset`). A provider that lists no presets, or lists other presets, gets no preset on its calls: the call then runs the provider's default variant, since an absent `preset` means exactly that. Basal first reads `tool.catalog` without a preset. It uses that answer for admission unless the answer is empty and lists the run's preset. Only then does Basal read again with that preset in the catalog arguments and use the second answer. A reply from core without a preset uses only the first answer. Late-result and withdraw requests do not carry a preset. The opened reply is already stored in the run-scope record, so no schema migration is needed. Core refusal codes, messages and optional details are preserved unchanged. No worker starts after a refused open or mismatched stamp.

Every terminal path calls core's `codemode.run_scope.close` with `{run_id, epoch}` before exposing the result. Close replies `{closed, already_closed}`. Cancellation closes the scope before killing the worker. Startup interrupts unfinished runs, closing the scope of each first, and never resends a call. Scopes that programs of an earlier process left open after they had ended are closed once Basal serves, at most four at a time and each once per start. If close fails, the result carries a warning, and the scope ends at its fixed expiry at the latest. Once that expiry has passed, core has ended the scope by itself: basal then sends neither a close nor an open for it, also when a program ends late or was still running at the last stop. Basal deletes its record of a scope together with the run, 24 hours after the run ended, if the scope was closed, refused or has expired. A record whose expiry isn't known stays until core confirms the close.

### Tool availability at dispatch

An admitted tool is checked against the live daemon catalog when its call
reaches dispatch, including calls that waited in the supervisor's queue. If
its provider module is absent, or the daemon catalog cannot be read, basal
holds the call for at most 15 seconds for the provider to reconnect. Catalog
change notifications trigger a recheck; a fallback timer rechecks at most
once per second. The hold occupies an in-flight slot and spends the run's
wall budget, not its person-wait allowance. Cancellation or run termination
releases the call without sending it.

If the provider returns with the operation still declared, basal dispatches
the call normally. If the hold expires first, the call rejects with outcome
and code `tool_unavailable`, an explanatory message naming the module, and
detail `{"reason":"provider_unavailable","module":"<id>","retryable":true}`.
A provider that is still listed but stopping for a restart
or an update refuses the call before it receives it. Basal then opens the route
again, which waits for the provider, and sends the call once more; if the
provider still isn't back, the call rejects in the same way.
The run's wall budget can end the hold sooner; the run retains its normal
wall-budget outcome and the unsent call is recorded as `tool_unavailable`.
The fixed run deadline also bounds the hold. A module that is present but no
longer declares the operation rejects immediately with the same outcome and
code, a message naming the tool and module, and detail
`{"reason":"tool_removed","module":"<id>","retryable":false}`. Neither
case records permission to send or a timestamp for entering the provider.
Other pre-dispatch refusal codes, such as `unknown_tool`, `invalid_input` and
`queue_full`, are unchanged and carry readable messages rather than the bare
code.

### Onward held calls

Run tool routes declare `tool-result/v1` and `held-reply/v1` as consumer capabilities, but declarations alone do not select a result format. Admission freezes each tool's own catalog `result_format`. Only `tool-result/v1` tools use the shared tool-provider decoder, for direct replies and late `result` entries alike: `structuredContent` is the program value when present, otherwise text parts joined with newlines; `isError: true` rejects with the provider's `errorCode` and text. Legacy and unknown formats remain opaque JSON, even for a body such as `{"path":"a.txt","content":"hello"}`. An unreadable provider catalog, including a legacy provider's catalog, drops that provider's tools from the run with a `catalog_unreadable` warning whose message says retrying the run may succeed; the run's other tools still work. Basal never guesses a format.

Tool-provider 0.13.0's `ToolResult::held()` marks interim content, not an answer; the call's answer arrives later through `late_results`. The person-wait reasons are `consent`, `login_handoff` and `login_capture` (`result::is_person_wait`). `running` means the provider's own work continues and no person needs to act; any other well-formed snake_case reason also remains held and is not a person wait. The shared validation rejects malformed reasons, non-object `detail`, and held replies with `isError: true`. Basal keeps the await pending for every held call and pulls its late result whatever the reason. Only a person-wait hold sets `waited_on_person`, is named in the running reply's text, and counts as person time: person time accrues only while the worker is blocked and every in-flight call is held on a person, against the cumulative ten-minute budget. A `running` hold spends ordinary wall time, so the run's 30-minute wall budget still ends it. A final entry that races ahead of the initial held reply leaves basal without the reason, so it conservatively records `waited_on_person` because a person wait cannot be ruled out, and stops the person interval before budget checks or withdrawal.

Basal is the onward carrier and custodian. One persistent, sleeping worker per provider shares a cursor across all runs, starts at `since: null`, and follows the returned cursor. There is no result push; empty pages use bounded backoff (25 ms to two seconds) without needless acknowledgements. No held calls means no background reads, apart from completing acknowledgement of a page already consumed. Each live target commits before the page is acknowledged, and successful program completion keeps its route open until that acknowledgement succeeds. If a run ends before confirming that it stored an entry, the shared reader treats that run as gone; other runs on the provider continue. Malformed entries are logged and skipped. Result, `not_started` and expired entries with a foreign custodian or a scope mismatch against a live target are logged, skipped and acknowledged past without delivery. Progress and future non-result entry kinds are skipped at debug level, not treated as malformed or terminal; the cursor advances past them without settling the call. Pull timeouts, transient refusals and failed provider acknowledgements retry with bounded backoff while the run's budgets still permit waiting.

A transient provider/carrier/daemon reconnect does not change the run's scope epoch. Basal may reopen the same scoped route for `late_results`, `late_results.ack` and `tool.withdraw`, never to replay a tool action. Incarnation changes reset the cursor to null, including a restart during the final page's acknowledgement; already settled calls are not delivered twice. Only a definitive scope end, including a parent ending, ends held custody as unknown. Restarting basal still interrupts unfinished runs with no retry. When basal is told to stop, it ends each program as `interrupted` with code `basal_restarted` and stores that before its connection closes, so a program never sees a failure that only the restart produced; the scope is closed afterwards or at the next start. Call-key correlation and provider cursors are memory-only and are discarded on restart.

Termination removes the run's custody targets before network cleanup. Cancel, budget exhaustion and deadlines withdraw held calls in parallel before closing the scope. Withdrawal cleanup has a two-second bound per call and retries transient refusals within that bound. A guaranteed not-started answer records `withdrawn`; a completed answer with a retained result records that known outcome. A model call's charge is stored together with that outcome: nothing if it never started, the reported cost if it completed. Started or uncertain answers remain `outcome_unknown`. Received final answers are never withdrawn. The call journal accepts `withdrawn` only when it has both send-intent and provider-call entry timestamps, plus a provider hold (`held`, any reason). These record permission to send, entry into the provider RPC, and the provider holding the call; no dispatch history is erased. `waited_on_person` is set only for a person-wait hold, and the journal refuses it on a call that was not held. Store schema 38 adds the `held` column by rebuilding `codemode_calls`; earlier holds were all counted as person waits, so existing rows start with `held` equal to `waited_on_person`. `cancelled` still means the call was never sent.

A late `not_started` entry records `withdrawn` and rejects with `code: "not_started"` and the provider's `detail`. Cerebellum consent approval uses this to return `detail.consent: "approved"` without executing a potentially stale action; denial is a terminal refusal. Login handoff/capture return their real final result. The program may deliberately make a fresh call after approval, preferably after refreshing its screenshot or other state. That is a new journal position and call key, not an automatic retry by basal. See [the consent example](codemode.md#consent-then-a-fresh-call). Expired and reduced results settle as unknown outcomes, never guessed successes. Unknown entry kinds leave the call pending for its final result.

### Results and long calls

The tool declares `result_format: "tool-result/v1"` and returns an ordered `content` array with one text part containing the status line (status, duration, call count and person-wait time), the error as plain text, return value (strings shown verbatim, objects and arrays pretty-printed), captured output when there is any, a per-call outcome/person-wait/duration table when there were calls, and warnings. The reply carries the machine fields in `structuredContent`, which never enters model input. See [the result contract](codemode.md) for errors and size handling. Budget termination preserves partial output and known call outcomes; sent calls without a recorded answer are `outcome_unknown`, never retried. Queued calls proven unsent are `cancelled`.

A result that doesn't fit in one reply is `completed`: the text shows its start and how to read on with `run_id` and `offset`, and `structuredContent` keeps the complete value and adds `partial: true`. See [large results](codemode.md#large-results) for the limits, the readable text and who may read it. A return value over 1 MiB isn't kept; that run is `completed` too, with a `result_not_kept` warning. Oversized arguments still fail with `arguments_too_large`.

Runs stored by earlier builds, which failed a return value over 16 KiB with `result_too_large` and kept its head in the `value_head` column, are shown as before until they expire: the text leads with `completed, return value cut`, `structuredContent` keeps `status`, `error` and `value_head`, and `isError` is unset. No new run writes that column.

Keyed calls that outlive the 25-second foreground wait reply with `status: "running"` and `run_id` in `structuredContent`, and a text part naming each call held on a person (tool, call number and what the person must do) and saying that basal retains the final result for the call; see [the result contract](codemode.md#results). Basal declares the `late_results` session capability. When the route declared both `tool-result/v1` and `held-reply/v1`, the interim reply carries `held: {reason}`: the first available provider reason in call order when person-held calls have reasons, or `running` if none has a reason. `running` asks neither the person nor the agent to act. Routes missing either declaration retain the plain running reply; keyless calls wait for the final answer and are never held. The final late entry carries exactly the final content result a foreground reply would have returned, without the interim held marker. The custodian pulls `late_results {since: null | cursor, limit?}` and acknowledges with `late_results.ack {through: cursor}`; replies use the tool-provider contract's entries/cursor/more shapes. Only the custodian principal verified by the daemon on its route receives entries: the scope owner for a direct call, or the carrier for an onward call. A changed incarnation or future cursor refuses `cursor_incarnation_changed`. Unacked results survive scope closure and remain for 24 hours, then become identity-preserving `expired` entries; retention is bounded to 1,000 results per session and 1,000 expired entries per owner.

`tool.withdraw {call_key, carrier?, scope?, reason?}` follows the tool-provider contract's carrier/owner/scope checks. It cancels the run. A call proven not to have started replies `withdrawn`; an already started call replies `already_started` with an outcome, or `unknown`; a completed call returns its retained result. Basal stores the first withdrawal answer and returns identical bytes to every permitted caller and repeat. Role ops (`role.describe`, `tool.catalog`, `tool.withdraw`, `late_results`, `late_results.ack`) are named requests on the tool route, never model tools.

Basal forwards a valid `reason` (a snake_case word of up to 64 characters) to in-flight providers before closing the run scope, even if they have not replied `held` yet; supporting providers use `person_stopped` to close approval cards. Deadlines, the person-wait limit, restarts, connection cuts alone and `tool.stop_session` do not supply a reason.

## Catalog digest vectors

`catalog_digest` is the lowercase hex BLAKE3-256 of the catalog array's RFC 8785 (JCS) canonical JSON, with its entries sorted by `name`. For a `codemode` tool run the catalog is the resolved one the program can call: core's usable entries plus basal's own tools, without the tools dropped at admission. Canonical JSON sorts object members by name, has no whitespace, writes numbers the way JavaScript does (`1.0` is `1`, `1e21` is `1e+21`), writes non-ASCII text as itself and escapes control characters. basal computes this digest for its run records; these vectors pin it. Each shows a catalog as sent, its canonical JSON, and its digest. `crates/basal-core/tests/codemode_digest_vectors.rs` reproduces every vector with its own canonical JSON and BLAKE3 code and checks basal's digest against them.

### Vector `base`

```json
[{"name":"find","module":"search","op":"search.find","input_schema":{"type":"object","properties":{"q":{"type":"string","maxLength":200}},"required":["q"]}},{"name":"read","module":"notes","op":"notes.read","input_schema":{"type":"object","properties":{"id":{"type":"integer","minimum":1}}}}]
```
```text
[{"input_schema":{"properties":{"q":{"maxLength":200,"type":"string"}},"required":["q"],"type":"object"},"module":"search","name":"find","op":"search.find"},{"input_schema":{"properties":{"id":{"minimum":1,"type":"integer"}},"type":"object"},"module":"notes","name":"read","op":"notes.read"}]
```
Digest: `aa6c1832de7397efb328c47d6c9d3dbfc15f09294ba77d84424fae2ed8537697`

### Vector `keys-reordered`

The `base` catalog with the members of every object in another order; the digest is the same.

```json
[{"op":"search.find","input_schema":{"required":["q"],"properties":{"q":{"maxLength":200,"type":"string"}},"type":"object"},"name":"find","module":"search"},{"module":"notes","input_schema":{"properties":{"id":{"minimum":1,"type":"integer"}},"type":"object"},"op":"notes.read","name":"read"}]
```
```text
[{"input_schema":{"properties":{"q":{"maxLength":200,"type":"string"}},"required":["q"],"type":"object"},"module":"search","name":"find","op":"search.find"},{"input_schema":{"properties":{"id":{"minimum":1,"type":"integer"}},"type":"object"},"module":"notes","name":"read","op":"notes.read"}]
```
Digest: `aa6c1832de7397efb328c47d6c9d3dbfc15f09294ba77d84424fae2ed8537697`

### Vector `entries-reordered`

The `base` catalog with its entries in the other order; the digest is the same.

```json
[{"name":"read","module":"notes","op":"notes.read","input_schema":{"type":"object","properties":{"id":{"type":"integer","minimum":1}}}},{"name":"find","module":"search","op":"search.find","input_schema":{"type":"object","properties":{"q":{"type":"string","maxLength":200}},"required":["q"]}}]
```
```text
[{"input_schema":{"properties":{"q":{"maxLength":200,"type":"string"}},"required":["q"],"type":"object"},"module":"search","name":"find","op":"search.find"},{"input_schema":{"properties":{"id":{"minimum":1,"type":"integer"}},"type":"object"},"module":"notes","name":"read","op":"notes.read"}]
```
Digest: `aa6c1832de7397efb328c47d6c9d3dbfc15f09294ba77d84424fae2ed8537697`

### Vector `trailing-zero`

`1.0` is written `1`.

```json
[{"name":"scale","module":"math","op":"math.scale","input_schema":{"type":"number","multipleOf":0.5,"maximum":1.0}}]
```
```text
[{"input_schema":{"maximum":1,"multipleOf":0.5,"type":"number"},"module":"math","name":"scale","op":"math.scale"}]
```
Digest: `b3f666837a0021f0cdb2fb3815d50858d69577993c4ee657ab2cdbee99eba9a0`

### Vector `exponent`

Numbers at or above 1e21, and below 1e-6, take the exponent form with a lowercase `e` and an explicit sign.

```json
[{"name":"measure","module":"lab","op":"lab.measure","input_schema":{"type":"number","minimum":2.5E-7,"maximum":1e21}}]
```
```text
[{"input_schema":{"maximum":1e+21,"minimum":2.5e-7,"type":"number"},"module":"lab","name":"measure","op":"lab.measure"}]
```
Digest: `c57fc8b429409c4fbd9ba5d30f9c13561a7a6a3a4c2011d85791d2a67a2a8cda`

### Vector `string`

Non-ASCII text is written as itself, whether it was sent raw or escaped; the control character U+0007 is written `\u0007`.

```json
[{"name":"greet","module":"cafe","op":"cafe.greet","input_schema":{"type":"string","description":"Grüße, \u6771\u4eac\u0007!"}}]
```
```text
[{"input_schema":{"description":"Grüße, 東京\u0007!","type":"string"},"module":"cafe","name":"greet","op":"cafe.greet"}]
```
Digest: `dceff93392fb8a334efca1083e5503e335d450e2ad80be38a55291d7941f0eb6`

### Vector `empty`

```json
[]
```
```text
[]
```
Digest: `d53d18c23212ea7b6300594bb89bce60218f6eff2b9d628b8cc42d3e79bbd5ab`

## Operator decision cards

Basal raises `flow_decision` cards for reconciliation, re-enabling an
auto-disabled flow, and lost grants. Each initial raise reads the daemon
catalog: a provider advertising `consent/v1` receives `consent.request` on
basal's attested `reserved:basal` route. If no provider advertises that
capability, selection returns `Unavailable` naming `consent/v1`; no path is
committed and the card stays pending for retry. prefrontal holds no
decision cards (its `elicitation.*` ops are gone), so there is no other
endpoint to fall back to. Install cards use the same provider directly.

The selected path is committed before sending, including requests whose replies
may be lost. A card never changes paths. Updates use its original provider and
`dedup_key`. Withdrawals use the original provider and current card id. If a slow reply
brings an install card's id only after Basal has ended that attempt, Basal
withdraws the card then. If the attempt got its answer under another id meanwhile,
Basal withdraws the second card and keeps the answer. Cingulate refreshes identical content in place,
but changed content replaces the pending card with a new id. Basal records that
replacement id and rejects answers to older bodies or known superseded ids. If a
replacement request reply is lost, an answer can supply the new id only for an
outstanding cingulate grant-loss card whose answer body exactly matches the
current revision. This prevents an answer to older or unrelated content from
claiming the replacement id.

Each provider's answer feed is read only while basal has an open card on it,
or while a failed poll on that provider still needs a retry. If no card is open
when basal starts, no poller is started: no thread, no timer and no page read.
The first card raised starts it. Once every card is closed, the poller waits
without a timer and reads nothing until the next card is raised. A start with
an open card, and each new card, reads the feed once right away. Until basal sees
a valid Cingulate `card_settled.v1.basal` bus pointer in this process, it then
reads again after 5 seconds, and twice as long after each read that leaves a card
open, up to one minute. After the first pointer, the timer is a 10-minute
backstop instead, also for new cards. When Basal's event reader loses the
message bus, the short intervals start again and last until the next pointer
arrives. A failed read is retried after 250 ms, up
to 5 seconds. Each pointer wakes an
immediate reread from basal's own cursor; pointers in a batch coalesce into one
wake. The pointer carries no answer and does not advance the saved cursor.
Basal applies each answer durably and idempotently before
acknowledging it on its own provider. An answer to an install card counts only
if it names the card's id at the provider. While that id isn't known here, because
the reply to the last send got lost, the card's `dedup_key` is enough.

A card may already be with its provider although Basal has no reply: the reply got
lost, Basal stopped while it was sending, or an older copy of Basal's store was
put back. The provider finds such a card by its `dedup_key` only while the card is
open. So Basal sends it again, or replaces it, only after it has read that
provider's answers to their end once since it started. An answer that was already
given then settles the card, and the person isn't asked twice. A new card doesn't
wait for that.

The feed uses `consent.answers`
continuations and a durable cursor, then `consent.ack` through the fully
processed page, including empty final pages that cover withdrawals. A failed
apply keeps the page unacknowledged; a failed ack is retried even after the
last card closes. After a restart, a failed ack is sent again from the durable
cursor before the next page is applied on that provider, which happens once a
card is open there again. If a provider answers with a lower cursor than the
one stored here, its store has gone back, for example after an update was
undone. Basal then stores the start of the feed as its cursor, logs one warning
and reads from there, so an answer it hasn't applied before isn't missed even if
that read fails or Basal stops. The provider's older store may also lack cards
that Basal has filed since. So the same write marks every card of that provider
that is still open in Basal's store, and once the answers have been read to their
end again, Basal sends each of them once more. The provider keeps a card that it still has. An ack of the higher cursor is not sent, because
the provider would take it for answers that Basal hasn't read. Retention tombstones close only their matching owned card
and never apply a choice.

Adding or removing a `consent/v1` provider does not require changing the daemon
catalog and basal's card state at the same time. If the provider is absent, new
cards wait for retry; adding one later lets basal select it on a later pass.
Previously recorded cards keep using their provider when it is reachable. A
listed but unreachable consent provider delays its cards rather than raising
them on another provider. Catalog read failures also delay selection rather
than guessing a path.

Store schema 37 removes the legacy path. Cards that older builds recorded on
core's `legacy` path go back to unselected: an open one also drops its core id
and accepted revision, so the next pass raises it on a `consent/v1` provider;
a closed one keeps its id as history. Withdrawals and answer cursors on the
legacy path are dropped. The store then refuses any path other than
`consent:<provider>` on decision cards, withdrawals and answer cursors.

A card's title, prompt and facts show times in the computer's time zone, with the
zone's short name or its offset (`2026-12-26 18:00 CET`), found as for a `tz`
setting's `local` default; without one they are in UTC and say `UTC`. The times in
the typed body stay milliseconds since the Unix epoch. The `no_answer` line of a
reconciliation card says that the run ends after a day and that the automation's
next run may do the same step again. For a run that comes only once it says only
that the run ends: a run at one set time, and one of a template instance that
starts on events alone, because it may wait for a single event such as a merge.

A `reenable` card can also ask whether an agent may start an automation like one that
the person removed. The new copy is held back until then. Its body then has `disabled_reason: "removed_by_person"` with
`disabled_at_ms`, `agent_id`, `template`, `incarnation`, `params`, `expires_at`
(`null` if it runs until someone stops it) and `code_hash`, and no limit or window
fields. Its options are `reenable` ("Resume") and `keep` ("Keep it off", the
default). `disabled_at_ms` is when the new copy was held back, not when the person
removed the earlier one, so the card shows no such time. The question names the
requesting agent (Fonso) and the kind of automation, never the note
or another setting, because an agent wrote those. The facts show every setting in
full, then the end, and the note last, with the titles from the manifests of Basal's
own templates. A setting of another template has only its type and name as its label.
A card may have 24 facts of 24,576 bytes each instead of 4 of 200, which is enough for
the longest text setting with every byte escaped. These are Basal's own limits. It
refuses to send a card with a value that doesn't fit or can't be shown, rather than
cutting it. Hidden and
directional characters appear as `\u{…}`. An answer counts only if it repeats the
card's version and whole context and identifies this card by its id or key.
Approval resumes only the copy shown. An answer after a change, end, or
manual Resume cannot start anything. The
sample requests are in `test-vectors/flow-decision-phone-v1.6-pretag/`.

The decision body remains core's validated v2 body;
cingulate checks the envelope but stores that body opaquely. Flow decisions
cannot use `consent.report_execution` under the requester contract, so basal
acknowledges settlements without reporting execution. The byte-pinned requester
corpus is copied from cingulate tag `consent-requester-v1`, commit
`c650e9db6e87dbb28fe20dd5fc2815db5deb41e9`, into
`crates/basal-module/tests/vectors/consent-requester-v1/`. Its `SHA256SUMS` digest
is `e4eb488651dbd1e3c3164644a4e4bc0ba3d39f81cb4f3e1f09cc7913564a3248`.
The copied corpus README describes reproduction in its owning repository.

## Lost grants and retirement in health and listing

Both `flow.list` and operator/core `flow.health` include `grant_losses` (an array,
empty when no grant-loss cause remains) and `agent_retirement` (an object or null).
They retain this evidence even when an operator or owner takes over the disable,
so automatic restoration cannot hide a manual stop.

A `module_grant_absent` or `agent_grant_absent` refusal records `grant_lost` and
pauses the flow, if the refused run's version is the one now serving. A run that an
update left on a replaced version gets the refusal as its call's result instead: it
doesn't wait for the permission, and the flow stays as it is. Each `(flow_id, provider, grant)` has one durable subject:
`flow_id`, `provider`, `grant`, `grant_label`, `echoable`, `run_id`, `version`,
`revision`, `state`, `failures`, `next_poll_at_ms`, and `lost_at_ms`. Repeated loss
updates the subject and revision. `state` in visible evidence is `polling` or
`stopped`. String grant references are preserved verbatim; structured references
use compact JSON with recursively sorted object keys. References over 4 KiB use
a BLAKE3 hex key with `echoable:false`: the key is neither sent to the provider
nor suitable for a card to echo. The flow still stays disabled.

Basal performs only the read-only `grants.would_ask` diagnostic on the locally
approved version's configured flow route, never on a route acting only as the
Basal module. Unanswered or negative checks back off from one second to a
one-minute cap on the runtime clock; `yes`
clears the lost-grant cause. The flow runs again only if no other lost grant,
stopped restoration, retirement, or operator/owner disable remains. Removal or
revocation stops polling, and so does a new version. When an instance of a
template or a copy of a package starts to run another version, the pause ends
under the same conditions, without a check. Earlier builds could leave a flow
paused by a version that had been replaced. Basal turns it on again at the next
start, when it ends the checks for that version, or when the move or archive of its
agent ends, unless a person keeps it off.
Explicit enable clears the pause and permits the
deferred call to retry; a fresh grant refusal can pause it again. Restoring
access is an operator action outside basal, currently `ck-plexus-admin grant …`.
Basal does not grant or offer provider access. It raises one open `flow_decision`
card of kind `grant_lost` per `(flow_id, provider, grant)`, updating that card on
repeat loss. Its typed body is `{flow_id, provider, grant, grant_label,
refused_at_ms}`; the run and version remain in basal's durable record, not in
this body's closed schema. The `grant_lost` card prompt includes the refusal's
full UTC date and time, so refusals on different days are distinguishable.
`check_now` schedules an immediate scoped diagnostic; `keep_disabled` stops
polling for that grant, and the flow counts as switched off by the operator from then
on: the stop moves with the agent, an update or an ensure keeps it, and only the
operator's `flow.enable` lifts it. An answer that an earlier build took counts in the
same way from the next start on, and for an agent that is being moved or is
archived then, once that ends. Expiry or silence applies neither choice and keeps
background polling. Once the grant returns, basal marks the card stale and
durably queues withdrawal on the card's raising provider (`consent.withdraw`),
retrying while that provider is unavailable. An
oversized hash fallback raises no card.

An `agent_retired` refusal fails the run and disables the flow without a
retirement or permission card. If an earlier mutation may already have been
sent, its call remains unknown and the run still needs reconciliation: retirement
does not settle whether that mutation happened. Its existing reconcile card
remains available. A "not applied" answer permits the established re-issue path;
a subsequent retirement refusal fails the run without another reconcile card.
`agent_retirement` records `agent_id`,
`agent_reference`, `provider`, `action`, and `at_ms`. Unknown identity is retained
as null and cannot be assumed restored. Explicit enable is refused while that
evidence stands. A newly approved reinstall clears retirement only when its
owner differs from the retired agent and its manifest no longer names that
agent. For an operator-installed flow, removal of the retired target from all
manifest agent fields is sufficient. Changing code while retaining the retired
owner or target does not clear retirement.

When Entorhinal confirms that an agent was retired or merged, basal also ends
every copy and template instance the agent has from the Catalog, in the same
transaction. Core sends no `flow.instance.remove` for them. Each flow is removed,
its schedule and waiting events are dropped, its live runs end with `error_kind`
`removed`, its open card is superseded, a vault grant is retired, and the
package's use is cleared. `flow_copy_changed` reports `not_installed`. For an
agent that is being moved or is archived, this waits until the move or archive is
settled. Copies that an earlier version missed are ended after the next start.

## Moving an agent's flows (`agent-data/v1`)

When Entorhinal moves an agent to another computer, the agent's flows go with
it: every flow whose owner is the agent (or, before any approval, whose
versions it alone wrote), with all stored versions, schedules, template and
package instances, `kv` state and run history (summaries and call metadata).
Install cards, secret grants, rate windows and token and dollar ledgers stay
behind, and so do events queued but not yet admitted: the receiver reports
them as `dropped: {"queued_event": n}`, so the move reads as completed with
losses. A Catalog copy whose package isn't installed on the receiver ends there
and its `kv` state isn't kept; the same reply counts each one as
`"catalog_copy": n`. If the package is uninstalled only between `import` and
`activate`, basal logs a warning that names the flow. Operator flows with no owner agent never move.

Basal serves the contract (`cortexkit-role-agent-data` 0.5.1) on
the internal service `agent-data`, declared in the manifest with
`agent-data/v1` in `capabilities.provides`. Only `reserved:entorhinal` on an
unscoped route is served; every other caller is refused `caller_forbidden`
before its request is read. `describe` declares ref kind `agent` and one store,
`basal-flows`, with `sync_class: "agent"`; one ref `{ref_kind: "agent", ref:
<agent_id>}` covers all of the agent's flows. It also declares `archive: true`
(basal accepts a release to an archive file) and `formats: {writes: {agent:
"basal-flows/2"}, reads: ["basal-flows/1", "basal-flows/2"]}`. `prepare`
names `basal-flows/2` on every item. Update Automations on the receiving
computer before a move, even if every copy has an end date.

The second format permits `expires_at: null` on an instance without an end
date. If a move or archive contains one, `agent_data.import` checks that
Agent Coordination on the receiving computer provides
`flow-instances-without-end/v1`. If support is missing or cannot be verified,
the import returns `incompatible_version` before staging the installation.

An instance that still needs its `on_create` run carries `creation_missing`
in `basal-flows/2`. This positive integer is the original lifetime number
of the setup run. It cannot exceed the instance's `incarnation`. Otherwise
the field is absent. The receiving computer keeps the original trigger ID
even if it must raise the local lifetime number. Restoring the same archive
again cannot then repeat a setup run that this computer already admitted.
A paused watch does not start setup until it is resumed. Missing history
alone is never a reason to run setup again.

- **Source.** `busy` reports `run_active` for a live run or a planned run that
  hasn't started yet, `reconcile_open`
  for an unsettled call outcome or open decision card, and `approval_open` for
  an install card still waiting for an answer (a version's approval can't
  follow the move), unless the version itself came with an earlier move. A card
  with `secrets` that expires is replaced and keeps waiting, so it has to be
  answered, or the automation uninstalled, as the `reason` says. A replacement
  that hasn't reached Approvals yet, for example because the vault is locked,
  holds nothing up: there is no card to answer. It goes on when the move is given
  up or the archived agent comes back. The operator settles these on this computer first. A planned
  run starts by itself within moments, unless basal is being drained: then the
  move waits until the drain ends. A planned run left behind by a flow that is
  disabled, removed, expired or unapproved doesn't count.
  `prepare` rechecks that and freezes the agent in one store transaction: its flows admit nothing, due schedule times pass
  unplanned (the schedule's `missed` policy settles them if the move is
  aborted), and matching events wait in the flow's backlog. The flows are
  encoded as a `basal-flows/2` stream (capped at 64 MiB; a larger agent is
  refused `not_exportable`, and so is one whose stream basal can't read back:
  both lift the freeze) and admitted through Engram's session door (the
  `session-door` internal service of the `engram` module, the only path an
  agent's data takes between computers).
  An agent with nothing here to carry (no flow, instance, `kv` entry, run
  history or instance generation) gets no item: `prepare` replies
  `items: []` and admits no stream, and `export` replies `{"items":[]}`, so
  the move can go to a computer that doesn't run basal. The freeze and the
  tombstone apply all the same.
  `release` leaves a tombstone naming the new holder and discards the flows'
  backlogged events, including any queued during the freeze, which the
  receiver's `dropped` count can't include: basal logs the number at INFO and
  records it in the cut's checkpoint (`discarded_at_release`, beside the
  `queued_event` count the cut carried). `abort` lifts the freeze. A Catalog
  copy whose card ended meanwhile then gets a new one, as after a restore on
  this computer.
- **Receiver.** `import` reads the sealed cut through the door, checks its
  digest and every carried code hash, and stages it without writing a live
  row. A flow id that belongs to another owner here is refused
  `local_advanced`, naming the flow and its owner: rename or remove one and
  move again. A cut with no basal item is an empty set: `import` replies
  `items: []` and stages nothing, and `activate` writes no flow, only
  replacing a tombstone of the agent here. A template instance that was
  replaced and isn't in the cut can be started again with the same values. It
  then begins a new lifetime at once, or paused if a person had switched it
  off. In the same way `flow.instance.ensure` brings back a copy of a package,
  and a copy from the Catalog once it is approved again. A copy that an earlier
  build brought back switched off runs again from the next start on.
  Against live flows of the agent
  here, such a cut is a fork: `diverged` answers `advanced` (it reads the
  cut only in that case, and answers `cut_not_ready` while it can't), and
  `import` refuses `local_advanced`. `activate` writes the flows in one transaction. A flow that was
  approved on the source arrives disabled with `disabled_by: "move"` and waits
  until this computer approves it. Basal then restores the source's enable state,
  so a person's own stop stays, and the schedule's `missed` policy covers the
  time the move took. A pause for a lost permission (`grant_lost`) doesn't move,
  because the permission belongs to one computer: the flow goes on from now, and
  the first refused call here pauses it again. An Automations version that stored
  `keep_disabled` like such a pause can't tell the two apart in what it sends, so
  a flow kept disabled there goes on here too. A flow that waited here for more than 7 days goes on from now
  instead, without a run for the times before. An instance that runs only once is
  treated as after a computer was off: a time at most 7 days past still runs, and an
  instance whose time is further past expires at once
  (`flow_instance_expired`), also while it still waits. Basal looks at the
  waiting flows after activation, at startup, when local approval or the installed packages change, and when a
  freeze or archive ends. It also looks at a flow again when a card that the flow
  waited for ends, for example the declined card of a newer version. No approval
  lookup goes to prefrontal.
  - **A flow that the agent wrote.** Basal submits the stored script and
    manifest as an install by the owning agent: the same checks against this
    computer, the same approval settings, and the same card where one is
    needed. A version for which the operator overrode the loop rule on the
    source keeps that override, but always needs a card. Basal asks once per
    version. A card that was declined, or that ended without an answer, isn't
    followed by another one, except that a card with `secrets` is renewed when it
    expires, as after any install. An install of the same version by the agent before
    anybody was asked has the same effect.
  - **An instance of a template.** If the exact version it ran is still served
    here, it goes on with that. Otherwise it goes on with the version that
    `flow.instantiate` would use, if its values fit, and keeps its id, its state
    and its end, except that an end which is too early for its one-time schedule is
    raised as by `flow.instantiate`. A time in its values may have passed during the move. If a value
    doesn't fit, or a new setting would give the instance another id, it waits.
    `path` and `repo` values are full paths, so a file or Git watch goes on only
    if the same path is within the template's bounds here. For such a template Basal
    checks the values also where the exact version is served: first with that
    version, then with the one that `flow.instantiate` would use. Until its project is
    registered here, the watch waits with `settings_dont_fit` and is tried again.
  - **A copy of a package that core keeps** waits for its version to be approved
    here or for the next `flow.instance.ensure`.
  - **What couldn't be tried,** because another module gave no answer, or can't
    be installed here, because a program or folder is missing, is tried again
    with growing pauses of at most an hour. A module that the daemon doesn't list,
    or that has never registered, is no answer about its operations and events. The
    flow is then `not_ready`, and the sentence names the module.

  `disabled.reason` of `flow.list` says in a sentence why a flow waits. The apps'
  reads do the same, except [while it waits for its approval](#flowoverview).
  Internally each has a short code: `not_checked`, `waits_for_card`, `waits_for_key`,
  `key_missing`, `declined`, `card_ended`, `not_ready`, `cant_run_here`,
  `settings_dont_fit`, `other_code` or `package_missing`.

  The agent gets one [message](#messages-about-cards-flowowner_cards) for each
  arrival, with everything that still waits, once each of its flows has been
  looked at. If everything runs by then, it hears nothing. The message is held back
  for up to ten minutes unless every reason comes from a card (`waits_for_card`,
  `waits_for_key`, `key_missing`, `declined`, `card_ended`): right after a move,
  modules, packages and projects appear one after another, and the other reasons
  often pass by themselves. It is also held back while prefrontal doesn't provide
  `flow-owner-cards/v1`. A start of
  basal begins these ten minutes anew. After that, basal sends what still waits.
  If prefrontal still can't read it, the arrival stays untold for up to 7 days: basal
  looks again at each start, whenever the daemon's list of modules changes and at
  least once an hour, so an update of prefrontal in that time brings the message. After them the agent
  isn't told about this arrival any more, and the log says so. Basal notes in the
  waiting rows, in the transaction that queues the message, that the agent was
  told, so a restart neither loses nor repeats it. Nothing more is sent about the
  arrival, whatever changes later. An agent that is frozen or archived isn't told
  before that ends. A message that the bus doesn't have yet when `release` comes
  isn't sent any more. Flows that already waited before basal was updated to a version
  with this message count as an arrival that the agent hasn't been told about.

  An open card that Basal
  filed for a moved flow doesn't keep the agent from moving on: `release`
  withdraws it, and the next computer asks itself. A
  moved flow still waiting after a day shows in `diagnostics.findings` as
  `moved_flows_pending`. Moved runs keep their admission order, and runs
  admitted here afterwards come after them. A flow of the agent here that the
  incoming copy doesn't carry ends removed (`removed_by: "moved:replaced"`).
  One case is different: the agent moved away while basal was off here, so basal
  recorded no departure. Then `activate` leaves each flow of the agent that was
  installed here from its own script and manifest and that the cut doesn't
  carry: its versions, approval, schedule and enable state stay as they are, and
  the next move takes it along. This holds for a cut with no basal item too. The
  agent's unused instances and copies of templates and packages are replaced. If
  one of its flows ran, stored data or waits on a card since, the cut is refused
  `local_advanced`.
- **Archive.** When Entorhinal saves the agent to an archive file, the source
  runs `busy`, `prepare` and `export` as for a move, then the archive form of
  `release` (`{refs, cutId, archive}`). Unlike a move's release, the flows'
  rows stay exactly as they were: enable state, approvals, schedules,
  instances, `kv` and run history. Only the open card of a flow that came with a
  move and still waits here is withdrawn, as by a move's release. Basal asks again
  when the agent is back. The agent stays held and marked archived
  under the archive id, so its flows admit nothing and due schedule times
  pass unplanned. The flows' backlogged events are discarded and counted as
  on a move. The cut's checkpoint keeps the stream's `sessionRef`, end and
  digest. A repeat of the same release gets the same reply, and another
  archive id or a release to a computer is refused `id_reused`. The flows keep
  their routes while archived.
- **Restore.** A restore from the archive file is a receiver's
  `diverged`, `import` and `activate` under the restore's own `cutId`.
  `import`, `activate` and `abort` carry `sourceCutId`, the cut the archive was
  sealed under, which names basal's stream in the file. Any other op refuses
  `sourceCutId` as `invalid_request`. On the computer that wrote the archive,
  `diverged` answers `at_cut` when the restore's cut carries the archived
  stream at the end and digest kept here; otherwise the usual rule applies.
  `import` stages as on a move. `activate` with the matching `sourceCutId`
  reopens the retained flows exactly as they were before the archive, with
  approvals intact and nothing waiting for approval, and clears the archived
  mark. An instance made by an earlier build whose end is too early for its
  one-time schedule gets a [later end](templates.md#flowinstantiate) then. A Catalog copy whose card expired or was answered in the meantime gets
  one new card, unless the person declined it. So does an install with `secrets`
  whose card expired. If they changed since the archive, it refuses `local_advanced`. A
  Catalog copy whose package was uninstalled during the archive ends at that
  point with its `kv` state, even if the package was installed again. The import
  reply counts it as `"catalog_copy": n`, or basal logs the warning if the
  uninstall came after `import`. On a
  computer without that retained copy, `activate` writes the cut as on a move:
  approved flows arrive disabled by `move`, and Basal asks for this computer's
  approval as after a move. `abort` after `import` drops the staging only; the archived rows
  and their mark stay exactly as they were.

While an agent is frozen, changes to its flows are refused `agent_moving`
(detail `{agent_id, retryable: true}`): `flow.install`, `flow.instantiate`,
`flow.enable`, `flow.disable`, `flow.uninstall`, `flow.instance.end`,
`flow.instance.ensure`, and `flow.instance.remove`. Retry after the move is
released or aborted; a frozen flow admits nothing meanwhile. If the end of a template
instance passes while its agent is frozen or archived, the instance runs nothing more, but
its stored rows stay as they are: `flow_instance_expired` is sent once the agent is
active again, with the original `expires_at`. A flow belongs to
an agent by the rule a move uses: its owner, or before any approval the single
author of its versions. Once the agent has moved away the same ops are refused
`agent_moved` (detail `{agent_id, holder_box}`, where `holder_box` is the
receiving computer's box id, present only when the release named one) until a
move back replaces the tombstone. While the agent is archived the same ops are
refused `agent_archived`, with detail `{agent_id, archive_id}`. Its message calls
the agent a Fonso (a long-lived AI partner): "agent <agent_id> is archived
(<archive_id>); bring the Fonso back to change its flows". The refusal lasts
until a restore reopens or replaces its flows. Bringing the Fonso back means
restoring it from the archive file. A freeze
held for 6 hours shows in `diagnostics.findings` as `agent_move_frozen`; an archived
agent does not.

## Run-log recovery and cutover

Live flow execution uses an append-only `run-log/` beside the SQLite store.
SQLite retains admission, accounting, control-plane state and finished-run
summaries. A remote dispatch always has durable intent. Anything leaving basal,
including a host acknowledgement or a terminal result, is backed by a durable
log prefix or a committed SQLite transaction containing the values it depended
on. Outcomes and delivery order need not be synced before the worker sees them:
after a crash, execution resumes from the durable prefix, and clock, random and
kv values beyond that prefix may differ on re-execution.

Successful runs retain a summary and result only. Failed, engine-mismatch and
cancelled runs retain their call detail with the history row. Open obligations
protect history from retention. Settled host receipts are removed 24 hours after
a run ends, once nothing in it is unsettled. A later answer for one of its calls
is still ignored as a duplicate, and a redelivery never causes another send.

Runtime maintenance reclaims eligible sealed run-log segments on its first pass and then on the retention cadence (hourly by default), preserving every live run's replay start. A backlog of deletions in the tables goes on every second without repeating this. A live run older than ten minutes is written to the log again only when it changed since the last time, or when its replay start keeps a segment that could otherwise go.

### Backup and restore

**If Undo has put the earlier database back but cannot finish,** Automations
refuses to start with `restore_undo_pending` until the same Undo run completes.
The data from the restore stays in the undo folder. For `no_room` (`disk_full`),
free disk space before retrying. For `store_unavailable` (`database_newer`), update
Automations, then run Undo again. For `store_damaged` (`database_damaged`), the
earlier database needs repair before Undo can finish.

Before a retry puts the saved database back, Undo checks it again if the data
from the restore has not been moved away yet. If the saved database is damaged,
Undo leaves both copies where they are.

If the parent of the data folder isn't writable and has no restore lock file,
Automations checks for unfinished Undo records and can start with just the
database's writer lease. It logs that restore is unavailable there. Restore
refuses before moving any data. An existing lock file that can't be opened
still prevents startup.

**If Automations cannot open its database,** it stays registered with health `failing`. Management calls, watches, and tool calls (including withdrawals) refuse with `store_damaged` for database damage and `store_unavailable` otherwise. Do not retry `store_damaged` until the database has been replaced. `agent-data/v1` keeps its own `unavailable` refusal. The refusal message matches the health summary. Temporary failures retry without a restart; damage or a database from a newer release waits until the database or its WAL changes. Basal does not repair or discard damaged files. Run `ck doctor` for diagnosis, then stop Basal, keep the damaged files, and restore a known-good SQLite backup before starting it again.

**Do not back up or restore `run-log/`.** Restoring that directory by any tool is
unsupported. Exclude it from OS-level backups and the ENGRAM backup catalog.
Back up the SQLite store using its supported backup procedure instead. A SQLite
restore can leave the log missing, foreign, older or newer than the store. Basal
then reinitializes the log once and ends the runs that were live (see below).
It sees that the log is newer by a file the store doesn't know, or by a run whose
number the store has yet to give out.
It also sends every approval and decision card that is open in the restored store
to Approvals once more, because the person can have answered it since the backup:
a card that is still open there stays the same card, and any other is asked again.
The vault prepares the card of an automation with saved secrets for 24 hours
only. If they are over, Basal files a new card with fresh statements instead.
A repeated boot must not advance the epoch again. A corrupt retained segment or
broken link chain is a startup failure, not permission to discard evidence:
preserve the files and investigate the operator diagnostic. `ck doctor` reports
it as `run_log.damaged` and names the folder and the file. With basal stopped
(`ck module stop basal`), move `run-log/` aside and keep it; the next start
treats the log as missing.

**Approvals can go back to an older store too**, by `ck upgrade --undo` or a
restore. It then lacks the cards that were filed since its copy was made. If
somebody had answered a card in between, basal sees from the position of the
answers that the store went back, and sends every open card again. If nobody had,
the position doesn't show it. So basal also looks up each open card at Approvals
by its id, after it has read the answers there: once when basal starts, and once
each time Approvals is started again. It sends only the cards again that Approvals
no longer has. If Approvals doesn't answer that question, basal asks again when
Approvals is next started. A card that the person has approved and that waits
only for saved keys is left alone in every case.

**After restoring SQLite outside `ck restore`, automations may do again what they did since the backup.** The
restored store doesn't know which scheduled times and events were already handled
after the backup was made, and basal can't work it out from the log. Such a run
is a new one with new idempotency keys, so a service or file it writes to sees a
second write, which can also overwrite a change made in between. Before you start
basal on a restored store, consider what each automation has done since the
backup.

With `ck restore`, notices dated at or before the restore event boundary usually
do not start restored automations. If the clock goes back, release, startup,
Resume, or the next matching dated notice can lower an event boundary in the
future to the current time. When a notice triggers the correction, one older
event may get through; later notices must pass the new boundary. A notice cannot
change the boundary for reminders or run times. Copied receipts still rule out
known repeats. Automations does not reject a notice just because its publisher's
clock is ahead: an unseen notice published on the wrong clock before the restore
can get through once.

When a module asks for a copy of a restored package version that still needs
local approval, Automations files a new card if the previous card expired at
least 24 hours ago. Repeated requests reuse the open card and get
`version_pending` until approval. A declined version does not get another card
from these requests. Approving the version does not resume a restored copy.

### Runs that lost their log

After `ck upgrade --undo` or a restore, the store can name a run whose log is
gone. Nobody can tell how far such a run got, so it can't go on, and while it
was live no other run of its flow could start. Every start therefore ends these
runs before it admits anything: `cancelled` with `error_kind: "history_lost"`.
Nothing is sent again. The next trigger starts a new run as usual.

If the run came only once, for example a reminder, no later run makes up for it.
Its owner then gets a `failing` notice with that `error_kind`. The history row
has no call detail, and accounting that was only in the log can under-count once.
Calls to Broca that were saved in the store stay as obligations, so a late answer
isn't lost.

If a damaged row keeps a run from being ended, the start goes on, logs an error
and `diagnostics.findings` reports `history_lost`. `flow.reconcile` with the run
id and `resolution: "cancel"` or `"retrigger"` tries again.

### Cutover hold point

Cutover is a stop-the-world deploy under the store lease. A committed
`migration_phase` makes restart resume migration rather than start traffic. Each
phase is idempotent. Admission and activation remain held until the migration's
post-checks. Before any production-shaped rehearsal or production migration,
the release operator must obtain the project maintainer's recorded approval and
a pre-migration backup and rollback plan, retained with the deployment's change
record. The supervising release operator owns the live-store-copy crash
rehearsal and production deploy; synthetic-fixture tests do not authorize them.
Startup serves only after all persisted post-checks pass. A failed post-check
refuses startup and names the check; there is no separate runtime release CLI.

Compare finished/live and identity counts, first-segment snapshots, failed call
detail, broken/activation counts, accounting windows and reservations, late-work
obligations, Broca waits/wakes and tombstones. Audit retained foreign keys and
`sqlite_schema` views and triggers for references to removed tables. Rollback
using the backup and previous binaries is valid only before new traffic starts;
after traffic begins, rollback requires a reverse migration. Keep the hold if
any check fails.
