---
name: Write and install a flow (basal)
description: "Wake me every few hours: use a repeated or recurring reminder. Use a basal flow to schedule other jobs or watch for events instead of polling. Covers templates, manifests, scripts, approval and digest delivery."
keywords: flow, flows, basal, automation, watcher, poll, polling, cron, schedule, recurring, event, trigger, plexus, github, ci, workflow, run, failure, notify, digest, status, replace_key, template, instantiate, remind, reminder, watch, install, manifest, dry run
---

# Write and install a flow

## Repeated reminders

To be woken again and again, use the template, don't write an automation.
For “wake me every 4 hours,” `flow(action="instantiate", template="cortexkit--flow-remind-every", params={"at":"0 */4 * * *","note":"Check in"})`
wakes you every four hours in local time. It runs until you end it; an end
date is optional. This template is available since 0.1.5.

Use a flow whenever you would otherwise leave something running to watch or
repeat: a bash loop, `sleep` polling, a cron job, a script that checks
`gh run list`, a reminder. A flow is a small JavaScript script plus a JSON
manifest. basal runs it in a confined worker on a schedule or when a module
event arrives, and checks every call against the approved manifest. It survives
restarts and can deliver to your digest, which can wake you without a terminal
you have to watch.

Check first whether a **template** already does the job (end of this page).

## The flow tool

| Action | Arguments | What it does |
|---|---|---|
| `install` | `script_path`, `manifest_path` | Submits a new version. Both files must be inside your project's folder; a temporary folder is refused, even if you can read it yourself. Re-installing identical files reuses the recorded version. |
| `dry_run` | `flow_id`, `version?`, `window?` (e.g. `"6h"`) or `trigger` | Previews an installed version in capture mode. External calls are recorded but not sent; the script can stop when it needs a captured reply. Schedule replay covers 24 hours by default, up to 7 days and 10 fires. |
| `list` | `flow_ids?` | Lists your flows, their versions, why they're off or what last failed, and templates with their settings. |
| `disable` | `flow_id`, `reason?` | Stops a flow. |
| `enable` | `flow_id` | Resumes a flow you disabled, subject to any other disables. |
| `instantiate` | `template`, `version?`, `params`, `expires_in?` (e.g. `"7d"`) | Start a copy. Default: newest approved version. Omit `expires_in` only for **Until stopped** or to edit a persona copy. |
| `end` | `flow_id` | Ends your template instance. |

Use `flow(action="events")` to list every module's declared events. Check the
module, event name and version before writing a trigger.

## Approval: what gets a card

- **Self install**: eligible for automatic approval, with a notice to the
  operator, when the manifest declares
  `"audience": {"kind": "agent", "id": "$self"}` or names your own stable
  agent id (not your display name). Without an audience, even a flow whose
  only sink is you needs a card. Fixed recipients, secret grants, `fs`
  and `git` grants, `model_cost_usd` and any op that changes something also
  need a card. For automatic approval, each `net.fetch` host must be on the
  operator's allowlist, which is empty by default.
- **Workspace audience**: a card by default.
- **Global audience**: always a card. Only the operator's answer approves it.

With an audience, use `"agent": "$audience"` in digest and board lane grants,
and `"$audience"` in `status` and `board_read` entries. `$audience` is
manifest-only: in the script, pass the recipient's concrete agent id to
`sink.digest`, `sink.digest.withdraw`, `sink.status` and `sink.board` methods.
Passing `$audience` as a recipient is refused with `sink_target_placeholder`.
Notice calls take no recipient argument; they require a notice grant and the
author as the agent audience.

Approval binds to the exact bytes of script and manifest. **Any edit,
whitespace included, needs a higher `version` and a new approval.** When a
card is needed, `list` shows the version as pending until it is approved.
Don't ask for the answer and don't poll `list`: when the person has approved or
declined the card, or it ended without an answer, you're told the next time you're
awake. This message doesn't wake you.

## Minimal working flow

`manifest.json`:

```json
{
  "format": 1,
  "id": "weekday-standup",
  "version": 1,
  "purpose": "Remind me to post the standup summary at 09:30 on weekdays.",
  "explanation": "I forget the standup summary on busy mornings. This wakes me at 09:30 on weekdays so the team gets it on time.",
  "trigger": { "schedule": { "cron": "30 9 * * 1-5", "tz": "Europe/Madrid", "missed": "once" } },
  "audience": { "kind": "agent", "id": "$self" },
  "sinks": [ { "agent": "$audience", "digest_max": "wake" } ]
}
```

`flow.js` (the body of an async function, so `await` works at top level):

```js
await sink.digest(self.agent_id, {
  title: 'Standup summary due',
  body: 'Post yesterday\'s summary in the team room.',
}, 'wake');
```

Since 0.1.5, `$self` in your manifest and `self.agent_id` in your script mean
you, the Fonso that installed it. Template and package copies also have `self`.
An automation with no owning Fonso has `self: null` and cannot use `$self`.
The `audience` lets this example start without a card: it says that only you hear
from it. Next to an audience, a sink names `$audience`, not `$self`.

Then: `flow(action="install", script_path="flow.js", manifest_path="manifest.json")`,
`flow(action="dry_run", flow_id="weekday-standup", version=1, window="7d")`,
and `flow(action="list")` to check approval.

## Manifest rules that trip people up

- Unknown or misspelt fields are refused, never ignored. Use one JSON object
  (at most 64 KiB); the UTF-8 script may be at most 1 MiB.
- `explanation` is required on every new version: 1 to 1,500 Unicode scalar
  values saying why the flow exists. If basal already stores an earlier
  version of the same id in any state, `changes` is also required: 1 to 600
  scalars and at most 1,200 UTF-8 bytes, saying what changed and why. Without
  an earlier stored version, `changes` is optional regardless of `version`.
  Both notes must be nonblank plain text; newline is the only allowed control
  character. Approval cards show the explanation and, on updates, the change note.
- `id`: 1 to 63 of `a-z 0-9 - _`. Don't end it in `_` plus 16 lowercase hex
  characters (reserved for package instances).
- `trigger` needs a `schedule`, nonempty `events`, or both. Each starts its own
  run; a schedule combined with events is not an inactivity timer.
- Every module op the script calls must be listed in `ops` as `{module, op}`.
  The grant is for the whole op, so use a provider's read-only op when one exists.
- `fs.read`, `fs.write` and `git.read` roots must be absolute after `~`
  expansion and exist at install. `net.fetch` allows lowercase DNS host names
  over HTTPS on port 443 only, with no wildcards or IP literals.
- `deadline` defaults to 10 minutes (`"1s"` to `"24h"`, or at most `"12h"`
  with an audience). Runs of one flow never overlap.
- Without an audience, an agent-owned flow may name only its own agent in
  `sinks`, `status`, `board`, `board_read`, `claims` and `facts.targets`.
  Use `$self` or your stable agent id there, not your display name: a name can change.
  With an audience, `sinks`, `status`, `board` and `board_read` take
  `$audience`; packages and templates use `$self`.
  To deliver to others, request a workspace or global audience; claims and
  named facts targets stay owner-only. Only a global audience can use
  `facts: {"targets": ["$audience"]}` for public facts, without `text: true`.

## Schedules versus events

**Prefer events** when a module publishes what you're waiting for. Polling
spends runs and lags; an event run starts when it happens.

- Schedule: `{"cron": "*/15 * * * *", "tz": "UTC"}` (five fields, minute
  granularity), or `{"interval": "15m"}` (60 s to 365 d). `missed` is `"once"`
  (default: one catch-up after downtime), `"skip"` or `"each"` (one per missed
  fire, up to the catch-up cap). Use `interval` for exact spacing across
  daylight-saving changes.
- Events: e.g. `{"events": [{"module": "plexus", "name": "github_pr_changed", "version": 2}]}`
  inside `trigger`. If the event declares a body resolver, grant that query in
  `ops`: for Plexus, `{"module": "plexus", "op": "events_get"}`. basal fetches
  and verifies the event body before your script starts. Plexus also publishes
  `github_issue_changed`, `github_release_published`, `github_ci_job_completed`
  and `github_ci_job_failed`. Don't wait for a job that GitHub skips: it may never be
  announced. Install refuses an event or version the module
  doesn't declare. Plexus v2 bodies include every field defined for the event
  kind, using `null` for unknown values.
- The script sees `trigger`: `{kind: "schedule", due}` for a fire, or
  `{kind: "event", event: {module, name, version, event_key, headers, body}}`
  for an event with a resolved body. `headers` (such as `repo`, `branch`, `pr`,
  `conclusion`) are hints; check the verified `body` before acting.
- An event flow only receives events published **after its first approval**.
  There is no backfill. Dry-run an event flow by passing a complete synthetic
  `{event: {...}}` as `trigger`, including the sample `body`; this does not
  test live notice admission or fetch a body.

## Delivering: digest and status

- `sink.digest(agent, item, action, options)`: `action` is `silent`,
  `piggyback` or `wake`, capped by the sink's `digest_max`. `item` is
  `{title, body, data?, links?}`: title up to 200 characters, body up to
  4,096 bytes (not both empty), `data` an object up to 8 KiB, at most 8 links
  (`{kind: "url", url: "https://..."}` or `{kind: "work", id: "wi_…"}`), and
  16 KiB in total as canonical JSON. Extra fields are refused.
- `options.replace_key` (1 to 200 UTF-8 bytes, no control characters): a later
  write with the same key replaces that agent's earlier undelivered item from
  this flow. Requires core's `flow-digest-replace-key/v1` capability.
- `await sink.digest.withdraw(agent, { replace_key })` removes that agent's
  undelivered item with that key, for example when an alert clears. Requires
  core's `flow-digest-withdraw/v1` capability.
- `sink.status(agent, value)` sets the agent's status line. Grant the target in
  `status` (a concrete agent without an audience, `"$audience"` with one).

## Other script calls

- `kv.get(key)`, `kv.set(key, value)` and `kv.delete(key)`: small per-flow
  state that persists across runs, for example the last run you reported.
- `ops.call(module, op, args)`: a granted module op.
- `facts(agent, {fields: [...]})`: needs a `facts` grant. `include: ["text"]`
  opts into private text and requires a grant that permits it.
- For model calls, grant the Broca op (for example `broca/llm_complete`) in
  `ops` and set `model_cost_usd` to per-run and rolling dollar caps, e.g.
  `{"per_run": 0.1, "usd": 1, "window": "1d"}`. Call it with `ops.call`,
  not `llm` or `classify` globals.
- `fs.read`, `fs.list`, `fs.stat`, `fs.write`, `git.*`, `net.fetch`: only under
  their declared roots and hosts. `fs.write` replaces a whole file; it cannot
  append or delete. A `net.fetch` grant defaults to `GET` and `HEAD`.
- `Date.now()` and `Math.random()` work, and recorded values replay.
- A refused host call throws; its code is in `e.data.code`. A flow run allows
  at most 10,000 calls, 256 KiB for one call's arguments, 512 KiB for its result,
  and 16 MiB for its call journal.

## Templates

The operator approves each template version once. If they removed a watch,
asking for the same target again can return `paused: true`, even with new
settings. Wait for them to press **Resume**. Don't create another copy.
Each instance runs as its creator and has an id tied to
the template, agent and validated values. Use `expires_in` up to the lifetime cap
for a dated template. If the approved template says **Until stopped**, omit
`expires_in` to start without an end (requires up-to-date Agent Coordination),
or give a duration to start with a deadline. An omitted duration never removes
a live copy's deadline. End a copy without a deadline before restarting it with
one. Instantiating again with the same values returns the same id.
A template that allows one copy per agent works differently if your persona or an
ability already brought that copy, like the daily check-in: instantiating it with
other values, such as another time, changes your copy.
Extending a `watch-github` instance doesn't extend what Service Connections does
for it: a repository outside your projects is watched only until the expiry you
gave at the start, at most 30 days. So don't extend it: instantiate it again when
its time is up.

| Template | Params | Use |
|---|---|---|
| `cortexkit--flow-remind-at` | `note`, `at` (RFC 3339 UTC, up to 365 d ahead) | One-shot reminder. It lives on for 7 days after its time, so that a computer that was off can still deliver it. A shorter `expires_in` is raised to that; the reply has the real end. |
| `cortexkit--flow-watch-file` | `note`, `path` in a project on this computer, `condition` (`exists`, `contains`, `lacks`), `text`, `every` (`5m` to `1d`) | Wake once when a file matches. |
| `cortexkit--flow-watch-git` | `note`, `repo` in a project on this computer, `condition` (`ref_exists`, `commit_matching`), `ref`, `pattern`, `every` (`5m` to `1d`) | Wake once when a ref exists or a commit after the watch began has the pattern in its subject. |
| `cortexkit--flow-watch-github` | `note`, `repo`, `kind` (`pr`, `issue`, `release`), `number`, `state` (`merged`, `closed`, `any_change`) | Wake once for a matching PR, issue or release. For `kind: "release"`, pass `number: 1` and `state: "any_change"`. Both are required but neither filters releases. For a repository outside your projects, set `expires_in` to at most `30d`. |
| `cortexkit--flow-github-ci-watch` | `repo`, `branch`, `main_branch`, `note` | Watch GitHub CI failures, updating one digest item per run attempt. |
| `cortexkit--flow-github-repo-events` | `repo` | Standing digest of GitHub issues, pull requests and releases for a repository of your project or your GitHub bot. If no notices will come for it, you're told when it starts. |
| `cortexkit--flow-review-findings` | `repo` | Standing watch for review feedback on pull requests in one repository. |
| `docs-proposals` | `project_id` | Wake when edits are proposed to the project's architecture or structure docs. |

`flow(action="list")` shows the current ids and every template's settings. An older name without `cortexkit--flow-` still works; the reply names the new id. Use that one next time.

`board-tidy` comes with the persona. Don't start it with `instantiate`.

Example (choose a future UTC time within the next day):

```
flow(action="instantiate", template="cortexkit--flow-remind-at",
     params={"note": "Check the deploy rehearsal results.", "at": "<future UTC timestamp>"},
     expires_in="2d")
```

One-shot watches end themselves; standing watches stay until expiry or until
ended. Use `flow(action="dry_run", flow_id="<instance-id>", trigger=...)` to
preview an existing instance with its bound parameters. Previewing a template
before instantiation requires the `flow.dry_run` management op with `params`;
the `flow` tool's `dry_run` action does not accept `params`.

## When something is refused

The refusal names a code and usually the field. Common ones:
`foreign_agent_target` (the flow may not name another agent in that field),
an undeclared event or version, a new `version` not above the approved one,
`params_require_package` (`params` only belong in templates), and
`sink_target_not_in_audience` (recipient outside your approved audience,
reported at delivery). If a `net.fetch` with a `secret`, or the failure notice
for that request, says `not_found`, the automation could not use the saved key
for that request. Check the target, method and permission. A missing key or
permission (including manual revocation) can also give this code; do not tell
the user that the key was deleted or replaced. `credential_replaced` means the
saved key was replaced. If the user wants access restored for a flow you wrote,
submit a higher `version` for approval, not the same version. For a
Catalog-managed flow, do not offer to change its version: the Catalog sets it.
The full contracts are at
https://github.com/cortexkit/basal/tree/main/docs: `manifest.md`, `script.md`,
`templates.md` and `ops.md`.
