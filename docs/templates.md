# Flow templates and agent-created instances

A template lets an agent say "tell me when X happens" without asking the operator each time. The operator approves a template version once, together with the bounds of what agents may ask it to watch. Agents can then start copies within those bounds. Bringing back a watch the operator removed requires a separate decision.

Typical templates:
- a file appears, or contains or lacks some text;
- a git commit, tag or branch moves;
- a URL's content changes;
- a pull request or issue changes state;
- a repository gets new issues, pull requests, comments or releases;
- review findings arrive on a repository's pull requests;
- a time is reached, once or on a repeating schedule.

A template is a flow package ([packages.md](packages.md)) whose manifest declares parameters. Package rules still apply: the registry preserves each version's exact script and manifest bytes, the operator approves each version once, `$self` names the creating agent, and each instance keeps its own flow state. This document adds parameters, the bounds that check them, the operations agents and core call, and the lifecycle synchronization contract.

Template manifests also accept the optional install-card `title` with the [manifest limits](manifest.md#fields); it is literal, not a `$params` substitution slot.
New template versions require the literal `explanation` (1–1500 Unicode scalar
values), shown as **What it does** on the approval card. They also require
`changes` (1–600 scalars), shown as **What changed**, if an earlier version of
the same template name is stored in any state. Without stored history, the note
is optional and the card has no **What changed** section. Both fields are
nonblank plain text, allow newlines but no other controls, and follow the
[manifest intake rules](manifest.md#approval-explanations).

## Repository activity: `github-repo-events`

The [`github-repo-events`](../templates/github-repo-events/manifest.json)
template is a standing digest for one GitHub repository. After its version is
registered and approved, the agent creates an instance:

```json
{
  "template": "github-repo-events",
  "version": 10,
  "params": { "repo": "owner/name" }
}
```

`repo` is an exact `owner/name` string of at most 200 UTF-8 bytes, matched
case-insensitively. The repository must belong to one of the creating
agent's projects, or be bound to its GitHub bot; otherwise Plexus refuses event
body fetches with `event_not_visible`. When the instance is created, it asks
Plexus once (`github_read` action `github.repository.coverage`) and wakes the
agent if no notices will come for the repository, with the reason. If GitHub has
the repository under another name now, the message names it (`current_name`) and
says to start the watch again with it, because notices carry the present name. A
refusal of that question is ignored, and the watch stays live either way.

The watch uses Plexus v2 issue, pull request and release notices. It wakes the
agent for newly opened issues and pull requests and comments by people. Pushes,
bot comments and releases go into the digest without waking the agent. News
from a time when the computer was off still arrives, up to seven days late.
The watch reads event bodies but does not write to GitHub. From version 9,
omit `expires_in` to start a watch that runs until stopped, or supply a duration
to set an end date. Updating a watch does not remove its existing end date.

## Review feedback: `review-findings`

The [`review-findings`](../templates/review-findings/manifest.json)
template is a standing, event-only watch for one repository. After its version
is registered and approved, an agent creates an instance for its repository:

```json
{
  "template": "review-findings",
  "version": 7,
  "params": { "repo": "owner/name" }
}
```

`repo` is the only parameter: a required string of at most 200 bytes, without
control characters. Creation also validates it as an event-header pattern; the
script ignores values that are not an `owner/name` pair. Each creating agent
may have up to 100 instances. From version 6, `expires_in` is optional for
new watches. Earlier versions require a duration of at most 365 days.

Inline review comments wake the creating agent with the PR number, file, line
(or an outdated-line marker), finding and comment link. Submitted reviews wake
for people and for bots requesting changes; other bot summaries are skipped to
avoid repeating their inline findings. The repository's own bot is skipped using
Plexus's `github_read` action `github.bindings.list`, cached for ten minutes.
If bindings cannot be read or no bot is bound, delivery continues, skipping only
logins ending in `-alfonso[bot]`. Both review event subscriptions discard notices
that were announced more than seven days ago. The instance stays live after
delivery until stopped or until its end date, if set.

## Parameters in the manifest

A template manifest adds a `params` object, mapping a parameter name to its declaration. Names are 1 to 32 bytes of `a-z`, `0-9` and `_`, with at most 16 parameters. Each declaration has a `type` and the bounds for that type. Every bound shown is required unless marked optional.

| `type` | Value | Bounds |
|---|---|---|
| `path` | an absolute path, after `~` expansion | `under`: a list of roots. The value must resolve inside one of them. A root is an absolute path or [`"$projects"`](#project-folders). |
| `repo` | an absolute path with a Git repository layout | `under`: a list of roots, as for `path`. Creation recognizes ordinary, bare and worktree layouts without running Git; Git itself validates the repository on every read. A malformed layout inside the bounds can therefore be created, but its reads fail with the git built-in's normal error. Layout pointer files inspected at creation are capped at 1 MiB to bound validation memory. |
| `url` | an `https` URL | `hosts`: allowed hosts. The URL's host must be one of them. No wildcards and no IP literals, as for `net.fetch`. |
| `duration` | a duration string, such as `"15m"` | `min` and `max`. |
| `integer` | an integer in JavaScript's exact range, `-(2^53-1)` to `2^53-1` | `min` and `max`, both in that range. |
| `string` | a string | `max_bytes`, from 1 to 4096. No control characters. |
| `enum` | one of the listed strings | `values`: 1 to 32 strings. |
| `timestamp` | RFC 3339 with `Z` or a numeric offset, with at most three fractional digits, such as `"2026-11-01T09:00:00Z"` or `"2026-11-01T10:00:00+01:00"` | `max_ahead`: how far in the future it may be. Finer precision and `-00:00` are refused. Valid values normalize to UTC `Z`, with exactly `.mmm` when milliseconds are nonzero and no fraction otherwise. |
| `cron` | a [five-field cron pattern](manifest.md#trigger) that can fire on at least one date, such as `"0 9 * * 1-5"` | `max_per_day`: an integer from 1 to 24. Basal multiplies the number of matching hours by the number of matching minutes, ignoring date fields. The minute field must be a single number, so the pattern cannot fire more than once an hour. |
| `tz` | an exactly spelled canonical IANA zone name, such as `"America/New_York"` | `values` (optional): a list of allowed zones. If omitted, any canonical zone is allowed. |

Any parameter can declare an optional `default`. Registration and catalog
intake check it against the same bounds as a supplied value and refuse an
invalid default with `template_bound_invalid`, naming `params.<name>`. When a
caller leaves out the parameter, Basal uses its default, validates it again and
stores it in the same canonical form as an explicit value.

A `tz` parameter can use `"default": "local"` to choose this computer's time
zone when creating the copy. Basal looks up its canonical IANA name in the
scheduler's time zone database. If the name can't be resolved or is outside
`values`, Basal uses `UTC` if allowed; otherwise it returns `param_missing`.
`"local"` is only a default marker for `tz`, not an explicit time zone value.

The manifest also gains a `template` object, required whenever `params` is present:
- `max_per_agent`: 1 to 100. The most live instances of this template one agent may have.
- `max_live` (optional): 1 to 10,000. The most live instances of this template across all agents.
- `max_lifetime` (required): a duration or `"until_stopped"`. With a duration, no copy may outlive that limit. For a one-shot schedule, allow at least 7 days more than its time can lie ahead so a computer that was off can catch up. `"until_stopped"` explicitly permits a regular copy with no end. It is refused with a one-shot `at` schedule or `fire_is_due: true`. Changing a duration to `"until_stopped"` requires approval and does not change any running copy.

A catalog template that uses `"until_stopped"` requires `cap/basal.ongoing@1`.
Basal builds that support it advertise `cap-basal-ongoing/v1`.

A `duration` parameter's `min` must be at least basal's minimum schedule interval (60 seconds), including a script-only duration. A template whose `min` is lower is refused at registration with `template_bound_invalid`. A duration used as `trigger.schedule.interval` must also have `max` at most `365d`, the scheduler's ceiling. A script-only duration may have a larger positive maximum. Minimums must not exceed maximums; path/repo roots must be absolute after `~` expansion, or `"$projects"`; host, root and enum lists contain distinct entries. Host and root lists are nonempty, with at most 64 entries.

A path/repo root need not exist at registration: a package must install on a computer that doesn't have the folder yet. While none of a parameter's roots exists, `flow.instantiate` refuses every value with `param_out_of_bounds` and names the missing folders. Creating a folder later is enough; no new registration or approval is needed.

### Project folders

`"$projects"` in a `path` or `repo` parameter's `under` stands for every folder
of a project registered on this computer. It can be the only root or stand
beside literal roots:

```json
"path": { "type": "path", "under": ["$projects"], "title": "File" }
```

It is allowed only there. In `fs`, `git` or any other list it is refused, because
a script must not reach every project without a chosen path.

Basal asks Agents and Projects for the registered folders. A folder counts only
if its registration is approved and it exists. A drive, network share or file
system root never counts, nor does the home folder, a folder above it, or a
folder that contains or is inside CortexKit's own data, state or settings folders.

- **Creating an instance** always asks again, so a project registered a moment
  ago counts. If the folders can't be read, `flow.instantiate` and `flow.dry_run`
  return `project_folders_unavailable` and nothing is created. The instance
  records only the project folders its path is in.
- **Every run** compares the recorded folders with the registered ones, from a
  list at most 60 seconds old. A folder must be in both to bound the path. If the
  project was removed, or its folder was moved or replaced by a symlink, file and
  Git calls are refused as `denied`; `fs.stat` doesn't report the path as missing.
- **If the folders can't be read during a run**, the call waits up to 60 seconds
  and continues when they can. After that it is rejected with
  `project_folders_unavailable`. Neither counts as a failure of the flow.

A `path` or `repo` default must be under a literal root, because which projects
exist depends on the computer.

Older versions of Automations refuse a manifest with `"$projects"`. Automations
that support it declare `cap-basal-projects/v1`, so a catalog flow that
uses it lists `cap/basal.projects@1` in its package's
`requires.capabilities`. Older computers then skip that version.

### Parameters only narrow

A parameter may appear in a grant only where it narrows what the template's own grants already allow. A placeholder is the whole string `"$params.<name>"`, and is allowed only in these positions:

| Position | Parameter types allowed | Meaning for the instance |
|---|---|---|
| `fs.read[]`, `fs.write[]` | `path` | The instance may read or write under exactly that path. |
| `git.read[]` | `repo` | The instance may read exactly that repository. |
| `net.fetch[].host` | `url` | The instance may fetch from that URL's host. |
| `trigger.schedule.interval` | `duration` | The instance's cadence. |
| `trigger.schedule.at` | `timestamp` | A one-shot fire (see below). |
| `trigger.schedule.cron` | `cron` | The times and days the instance runs. |
| `trigger.schedule.tz` | `tz` | The zone in which its cron times are interpreted. Requires `trigger.schedule.cron`. |
| `trigger.events[].match.<header>` | `string`, `enum` | A cost-only notice-header pattern bound before admission. |
| `trigger.events[].module` | `enum` | Listen to the selected module's declared event. |
| `ops[].module` | `enum` | Grant the operation on exactly the selected module. |

At registration, basal checks every placeholder: it names a declared parameter; that parameter's type fits the position; a `path` or `repo` placeholder sits in a grant list, and its `under` roots are absolute or `"$projects"`; and a `url` parameter's `hosts` meet `net.fetch`'s host rules. Anything else is refused with `template_placeholder_invalid`, naming the field. Grants without placeholders apply to every instance as written.

**Module choices are approved alternatives.** At registration, every enum value in a module slot must be a valid module id and pass the same catalog checks as a literal module. Each event choice must declare the named event and version, with any `resolve_op` a query granted in `ops`. Every operation choice must exist and be served to flows, including management `flow_operations`, tool `modes`, and `flow-scopes/v1` or `call-modes/v1` support. One bad value refuses registration with `template_placeholder_invalid`, naming the field and value. Only `enum` is allowed in module slots, not `string` or other parameter types.

An event on `"$params.source"` requires a resolver grant on the same `"$params.source"`, or static resolver grants covering every source choice. A grant on a different parameter, such as `"$params.reader"`, does not cover it even when both parameters list the same modules: an instance can select different values. Other module grants are checked independently against all their own choices. Instantiation substitutes the chosen literal module in the effective trigger and grants; authorization uses those literal grants, not the enum's union. The enum list appears in the approval bounds; adding a choice requires a new template version. A template may combine these event choices with an interval or cron backstop, but not with the one-shot `at`.

**Paths are canonical.** A `path` or `repo` value is canonicalized, with symlinks resolved, before the `under` check, and the instance's effective grant is the resolved path; otherwise a symlink under a root could point outside it. If the path doesn't exist yet, basal resolves its deepest existing ancestor and checks that. At creation, the parameter's `under` roots are also canonicalized and recorded with the instance. On every file or git access, a parameter-derived grant is resolved again and must remain inside those recorded bounds. If the path existed at creation, it must also still resolve to the creation-time path. Replacing the root or an ancestor with a symlink therefore cannot move authority outside the approved bounds. Ordinary static grants keep their existing behavior. A template's `fs.stat` on a missing parameter-derived target returns `{"exists": false}` after checking the resolved deepest existing ancestor and the recorded boundaries. Once the target appears, normal stat metadata is returned. A missing target behind an ancestor moved outside the bounds is refused, not reported absent. Reads and writes keep their existing behavior, including missing-root refusals. Parameters not used in any grant or header filter (`string`, `integer`, `enum`, or a `url` or `path` the script only reads) are passed to the script and limit nothing.

The code hash covers the manifest's exact bytes, placeholders and bounds included, so one approval covers exactly the bounds the approval card shows.

Header-filter placeholders must occupy the whole pattern string; interpolation
and non-string parameter types are refused at registration. At instantiate,
values used as patterns must also satisfy the ordinary **1–256 UTF-8 byte**
pattern limit, even if the parameter's string bound or enum permits more;
otherwise the refusal is `param_out_of_bounds`. The effective instance manifest
carries the bound pattern, and the instance id already covers its parameter
values. `*` crosses `/`; `repo` is ASCII-case-insensitive and other headers are
exact. These filters narrow admission cost, not authority: scripts must check
the verified body, since publisher headers can be wrong.

### What the approval card shows

Core renders the card from the manifest bytes the code hash covers, as for every install card. For a template it shows, besides the usual grants:

- A `Setting: <name>` row for each parameter, with its type, bounds and default, if any.
- `Copies per Fonso`, `Copies on this computer` and `How long a copy lives` for `max_per_agent`, `max_live` and `max_lifetime`.
- A `Set for each copy` row for each placeholder in `fs.read`, `fs.write`, `git.read` or `net.fetch[].host`. It says which one file or Git repository the copy may read or write, or which website it may load from. For a website, any page there may be loaded.

Schedule settings (`interval`, `at`, `cron` and `tz`) get no `Set for each copy` row. The **Runs** row says that each Fonso sets them. One card covers one template version. Catalog reviews also show defaults next to the bounds.

### Wording for the apps

A parameter declaration may also carry wording, beside its type and bounds:

- `title` (optional, any type): what the parameter is, such as `"Repository"`
  or `"When"`. The apps' list of templates shows it.
- `labels` (optional, `enum` only): an object from enum values to readable
  words, such as `{"pull_request": "pull request"}`. Each key must be one of
  the declared `values`; values without a label are shown as written.

```json
"kind": { "type": "enum", "values": ["pr", "issue"], "title": "Kind", "labels": { "pr": "PR" } }
```

Titles and labels are 1 to 64 Unicode scalar values, with no control
characters and no leading or trailing whitespace. Together with the manifest's
[`display`](manifest.md#display) block, which names an icon and the patterns
that word each instance, they grant nothing and narrow nothing: they change
only the words the apps show. Titles and labels do not change the stored values
or the bounds and defaults described on the approval card.

### One-shot schedules

`trigger.schedule.at` takes one timestamp and fires once, at that time (or once after downtime). A template may use it only through a `timestamp` parameter. Its schedule permits only default or explicit `missed: "once"`: `tz`, `each_cap`, `missed: "skip"` and `missed: "each"` are refused at registration with `template_placeholder_invalid`, naming the field. After the run for that fire ends, whatever its outcome, the instance ends: no more fires, as if its owner had ended it. If the run failed, its owner gets a [notice](ops.md#health-and-owner-notices) at once. A timestamp already in the past is refused with `param_out_of_bounds` on every `flow.instantiate`, including a same-value repeat or reopen. Watching again after that time needs a new future timestamp, and therefore a new id. Sub-millisecond timestamps are refused rather than rounded.

For a new or reopened instance, the scheduled time must be strictly before
the end of its lifetime. If even the longest permitted lifetime ends at or
before the scheduled time, `flow.instantiate` returns `invalid_params`.
Choose an earlier time.

### Daily time and days

This template lets each instance choose when to run, up to once a day:

```json
{
  "id": "daily-check-in",
  "version": 2,
  "explanation": "Runs a check-in at the chosen local time and days.",
  "changes": "Runs at 09:00 on weekdays in this computer's time zone unless set otherwise.",
  "trigger": { "schedule": { "cron": "$params.at", "tz": "$params.zone" } },
  "params": {
    "at": { "type": "cron", "max_per_day": 1, "title": "Daily time and days", "default": "0 9 * * 1-5" },
    "zone": { "type": "tz", "title": "Time zone", "default": "local" }
  },
  "template": { "max_per_agent": 2, "max_lifetime": "30d" }
}
```

For example, `{"at":"0 9 * * 1-5","zone":"America/New_York"}` runs at
9 a.m. on weekdays in New York. Either field can instead be a literal: the
template can fix the time and days while letting each instance choose the zone,
or fix the zone while letting each instance choose when to run. A `tz`
placeholder without either a literal `cron` or a `cron` placeholder is refused
with `template_placeholder_invalid`. Cron whitespace is collapsed to single
spaces before values are stored and used to identify the instance.

### Repeated reminders

Use `flow.instantiate` with `cortexkit--flow-remind-every` from the Catalog
(or `remind-every` if registered locally). For example, pass
`{"note":"Check the rollout","at":"0 */4 * * *"}` to be woken every four
hours. `at` is a five-field cron expression that selects a single minute and at
most 24 runs a day. `zone` defaults to this computer's local time zone; set it
to an IANA time zone such as `America/New_York` to use that zone instead.

Each run wakes only the Fonso that created the reminder, with its own note
(at most 4096 UTF-8 bytes). After downtime, the reminder catches up once, not
once for every missed time. A new reminder replaces the same copy's previous
undelivered reminder; once it was delivered, the next run sends a new one.
It reads nothing, changes nothing on any board or repository, and never ends
a board wait. A Fonso may have up to 20 live copies. Each runs until stopped
unless `expires_in` sets an end date.

### Creation runs

Add `"on_create": true` to a template's `trigger` alongside its events or schedule. The creation run has the instance's own `self`, `params`, flow scope and approved grants. Its script sees `trigger` as `{ "kind": "created", "expires_at_ms": 1795883081502 }`: the expiry recorded when this creation was admitted, in Unix milliseconds.

For a copy with no end, the trigger is `{ "kind": "created", "expires_at_ms": null }`. Use a finite `max_lifetime` if setup needs an expiry to register with another service. The watch for a single GitHub item still has a 30-day limit for repositories outside the Fonso's projects.

Basal admits this run in the same transaction as the new or reopened instance and its lifecycle event. Instantiating an expired or ended instance again reopens it. Events that still waited for the old lifetime are discarded, a run that is left from it is cancelled with `error_kind` `removed`, and the reopened instance starts a creation run with the new expiry. Its event is `flow_instance_extended` after an expiry and `flow_instance_created` after an end. If an admission gate refuses it, the instance is not created or reopened and `flow.instantiate` returns `on_create_not_admitted` with the reason. There is one exception: an instance that a person paused or uninstalled is reopened, because nobody can resume an instance that is removed or over. It comes back paused, with `paused: true` in the reply and without its creation run. When the person resumes it, `flow.enable` starts that run in the same transaction, before anything that the schedule starts, and once for this lifetime. If the run can't be admitted then, for example during a drain, the instance is resumed all the same, and the next `flow.instantiate` with the same values or the next start of basal starts the run. If the agent is being moved or is archived at that start, the end of the move or archive starts it. Repeating or extending a live instance does not start another creation run; the `flow` tool then adds "Its setup ran at the start and isn't repeated." to its text. A creation run does not consume a one-shot schedule or end its instance by itself.

For example, `watch-github` v9 uses the creation run to ask Plexus to watch one public GitHub item outside the fleet. A successful registration is silent; a failed registration wakes the creating agent, resolves the wait as failed, and ends the instance. If Plexus answers `grant_missing`, the message says that this computer needs a GitHub key; for `repository_renamed` it gives the repository's present name if Plexus sent it. Outside watches can start with at most 30 days to expiry. Extending a live template instance does not extend its existing watch in Plexus. The operator must [approve the v9 package version](packages.md#packageregister) separately before agents can create v9 instances.

`watch-git` v8 combines a creation run with a schedule: the creation run records the commit the watch begins at, and the schedule compares with it. A Fonso that sets a watch while its creation run can't be admitted reads, for example, "Could not start the instance because Basal is draining runs. Try again when that changes." An instance that can start waits for a free worker like any other run, and that isn't a refusal.

## Instances

An instance's flow id covers its template, its agent and its parameter values, so asking twice for the same watch returns the same instance:

```
instance flow id = <template> "_" <first 16 lowercase hex characters of h>
h = BLAKE3("basal-template-instance-v1\0" || u64_le(len template) || template
           || u64_le(len agent_id) || agent_id || u64_le(len P) || P)
```

`P` is the canonical JSON of the validated parameter values: object keys sorted by their UTF-8 bytes, no whitespace, strings escaped as JSON escapes them, integers without a fraction, and durations exactly as given. Paths and repositories use resolved absolute paths; timestamps use the normalized UTC spelling above. Thus `09:00:00Z` and `09:00:00.000+00:00` on the same date represent the same value and id; `15m` and `900s` remain different duration values. The domain tag differs from persona instances, so the two kinds of id can't collide, and `flow.install` refuses ids of this shape.

An instance:
- **runs as its creator:** every `$self` is the creator's `agent_id`;
- **gets its grants with placeholders replaced** by the validated values, and is authorized against that effective manifest, so a file-watch instance reads its own path and nothing else under the template's roots;
- **receives its values** as the activation input `params`, recorded with the run;
- **expires** at `expires_at`: after that, no run is admitted, a run that hasn't started yet is cancelled with `error_kind` `removed`, its schedule stops, and planned runs and events that still wait for it are discarded; core refuses its writes after `expires_at` too; an expired instance is kept, not deleted. An instance whose stored data can't be read ends in the same way, but without its `flow_instance_expired` event: Basal logs it and writes an `instance.corrupt` audit entry, and every other instance goes on. If the computer's clock ran ahead past `expires_at` and is put right, the instance goes on until `expires_at`, unless it is switched off, and Basal sends `flow_instance_extended`; the end is then announced again when it is reached;
- **stays on the version it was created from.** If core revokes that version, the instance stops. Creating it again with the same values on a newer approved version moves it there and keeps its state, as long as the values fit the newer version's bounds. If they don't, the call is refused with `param_out_of_bounds` and the instance stays as it was. One exception: when the agent [moves to another computer](ops.md#moving-an-agents-flows-agent-datav1) that no longer has the instance's version, the instance goes on by itself with the version installed there, under the same condition.

A persona supplies no values itself. `flow.instance.ensure` can turn on a template
only when every setting has a default and placeholders are used only in the
schedule; otherwise it returns `package_has_params`. The persona copy keeps
one id per package and agent. It stores the resolved settings and returns them
as `params`; re-ensuring the same version keeps them, even if the computer's
time zone changes. On a version change the copy keeps each setting that still
meets the new bounds. A setting that doesn't, or that the copy didn't have, gets
the new version's default, and the log names each one that was dropped. These
copies follow the persona lifecycle, not template instance expiry or lifecycle
events.
An ensured copy occupies one of the agent's `max_per_agent` slots when they
later call `flow.instantiate`. Existing template instances do not stop the
persona from ensuring its own copy. If the template allows one copy per agent,
the agent can [give the ensured copy other values](#values-of-an-ensured-copy).
`flow.instantiate` still refuses a package without `params` (`package_not_template`).

## Operations

### `flow.instantiate`

Caller: an agent, with the agent taken from its route's daemon stamp, or the operator, naming `agent_id`.

Request:

```json
{"template": "string", "version": 1, "params": {}, "expires_in": "7d"}
```

Omit `version` to use the newest approved version. For a dated version, give an `expires_in` duration no greater than `max_lifetime`. An instance whose schedule fires once (`at`) ends no earlier than 7 days after that time, or as late as `max_lifetime` allows. A shorter `expires_in` is raised to that end so a computer that was off can catch up. For an `until_stopped` version, omit `expires_in` to start a copy with no end, or give a duration whose end can be represented as a timestamp. `null`, non-strings and invalid durations are not omission. An omitted `params` is the same as `{}`. Missing values use their defaults, if declared, or return `param_missing`.

A new or restarted copy without an end requires Agent Coordination on this computer to advertise `flow-instances-without-end/v1`. If that capability is missing or can't be checked, Basal refuses with `version_not_approved`; update Agent Coordination before trying again. Basal does not start a dated substitute. This check does not apply to dated copies or edits to an existing ensured copy.

When a built-in template has moved to the catalog, either its old name or the
catalog id works for instantiation. For example, `remind-at` and
`cortexkit--flow-remind-at` both start the catalog reminder after the move.
Basal validates the parameters against the replacement version and follows
only one move. If the replacement has also moved or has no approved version,
the call is refused.

Reply:

```json
{"flow_id": "string", "template": "string", "version": 1, "agent_id": "string",
 "params": {}, "expires_at": 1793001600000, "new": true}
```

`params` is echoed in canonical form. `expires_at` is Unix milliseconds or `null` for a copy without an end. The same template, agent and canonical values identify the same copy. For a live copy, a successful repeat answers `new: false` and does not switch on a paused copy (the reply has `paused: true`). The `flow` tool says why it is paused and what starts it again.

| Existing copy | Selected version | `expires_in` omitted | `expires_in` given |
|---|---|---|---|
| None, ended or expired | `until_stopped` | Start without an end | Start with the requested end, ignoring any old end |
| None, ended or expired | Dated | `invalid_params` for `expires_in` | Start with a dated end; keep a later old end only if it fits within the selected limit |
| Live, finite | `until_stopped` | Keep its end, even on a version change | Use the later end |
| Live, finite | Dated | `invalid_params` for `expires_in` | Use the later end, unless changing versions would place the existing end beyond the selected limit (`lifetime_too_long`) |
| Live, without end | `until_stopped` | Keep it without end | `invalid_params` for `expires_in`; end the copy first |
| Live, without end | Dated | `lifetime_too_long`; end the copy first | `lifetime_too_long`; end the copy first |

Refusals do not change the copy. A repeat never drops a finite end. Pausing an ongoing copy does not free its slot; ending or removing it does.

After a person uninstalls a watch, a new or reopened instance for the same
owning agent, template family, and target also comes back with `paused: true`,
even if its settings produce a different flow ID. It has no scheduled fires or
creation run until the person presses **Resume** on that instance. A card shows
the requesting Fonso and all the new settings. It applies only to this copy,
version and end date. Declining or not answering leaves the copy paused. A
repeat request doesn't ask again after a decline. If the end date or version
changes while the card is open, it replaces the old question. Resuming
one copy doesn't resume another. The uninstall puts matching requests on hold
until the original instance itself is resumed. A copy already paused stays
paused even if it ends and is requested again. If its card has closed and
the original removal no longer applies, the person can still press **Resume**
on that copy in **Automations**. Extending an existing live copy neither pauses
it nor lifts a pause. An ordinary pause, expiry, or end does not put other
copies on hold.

Basal compares the validated settings for the target, not the spelling of the
request. `watch-file` compares the resolved path; `watch-git` compares the
resolved repository, not the ref. `watch-github` compares the repository
without regard to ASCII case and the kind and number of the issue or pull
request; for releases the number is ignored. `github-ci-watch`,
`github-repo-events`, and `review-findings` compare repositories without regard
to ASCII case or branch. Two repository filters overlap if a repository could
match both; `*` matches any sequence, including `/`. Pausing an overlapping
request does not put additional repositories on hold. `remind-at` compares
both the normalized instant and the exact note. Other templates continue to
compare all settings. The built-in and Catalog forms of each listed template
are one family. Replacing the built-in template does not forget a removal.
If the saved settings of a removed watch cannot identify its target and no
other removal matches, `removed_target_unreadable` stops the request.

A default and the same explicitly supplied canonical value identify the same
instance. When a local zone default falls back to `UTC`, the reply includes
`"warnings": [{"code": "local_zone_unresolved", "param": "zone", "used": "UTC"}]`
(with the name of the affected parameter).

#### Values of an ensured copy

If a template has `max_per_agent: 1` and Agent Coordination already keeps a copy
of it for the agent, a call by that agent creates nothing. It sets the values of
that copy, for example the time of the daily check-in. No card is needed: the
values are checked against the bounds of the approved version that the copy runs,
and that version doesn't change, whatever `version` the call names. A value that
is left out gets its default. The reply is the usual one with the copy's
`flow_id`, `new: false`, and `expires_at: null`, because such a copy has no end;
omit `expires_in` for this edit. A duration supplied for this edit has no effect.
The schedule counts from the call, so
`next_fire_at_ms` follows the new values, and a run that is under way keeps the
old ones. Later `flow.instance.ensure` calls, also with a generation that was
sent before, keep the values and return them.

- A copy that is switched off stays off. It takes the values, and the reply has
  `paused: true` and `next_fire_at_ms: null`.
- A copy that doesn't run yet, because its first card isn't answered or because
  it came with a move and isn't approved here or Agent Coordination hasn't asked
  for it here yet, takes no values. The call is
  refused with `instance_limit_reached`, and the message says why.
- While the agent is archived or moving, the call is refused like any other
  change.
- An instance that the agent itself started before is still extended by a call
  with exactly its values.
- For the operator and core, the copy only counts towards the limit.

When an old name is resolved, `template` is the replacement package id and
`moved_from` is the name supplied in the request.

### `flow.instance.end`

Request `{"flow_id": "string"}`, from the owning agent or the operator. Reply `{"flow_id": "string", "ended": true}`; a repeat returns `ended: false`. Ending stops the schedule and further runs. The instance is kept for history. Creating the same valid values again reopens the same id. Its new end follows the rules for ended copies in the `flow.instantiate` table above.

Anyone else is refused with `not_permitted`. An existing ordinary flow or persona instance returns `package_not_template`; persona instances belong to the persona reconciler. An unknown id returns `not_found` to the operator, consistently with `flow.disable`; nonowners are refused before looking up template metadata.

### Script self-ending: `instance.end()`

A template run may call `await instance.end()` with no arguments. It returns `true` and records the request as a local journaled host call. The current run continues, and its instance ends when that run finishes, whether it succeeds, fails or is cancelled. Replay after a crash preserves the request without duplicating the effect. Only the calling run's own instance can end; ordinary flows and persona instances receive `not_a_template_instance`. A run from a previous, ended incarnation cannot end the instance if its owner has since reopened it. This supports event watches that report a condition once and then stop.

### Dry runs

An agent can test a registered template before creating an instance:

```json
{"flow_id": "watch", "version": 1, "params": {"path": "/workspace/project"}, "trigger": {}}
```

`version` is optional: a template name selects the newest registered version by default; an instance selects its approved version. Supply a synthetic `trigger`, or a schedule replay `window` such as `"6h"`. Basal validates supplied `params` through the same path as `flow.instantiate`, including defaults for missing members, canonical paths and repositories, timestamp rules and integer bounds. Supply `"params": {}` to use only defaults. The script receives the canonical values as activation input `params`, and `self` is the calling agent. Grant and timing placeholders are replaced by those values.

Template dry runs are capture-only: authorized host calls, including reads, receive `captured` without execution; calls outside the effective grants are refused. `instance.end()` is also recorded as captured, both for a template with supplied values and for an existing template instance. It does not end an instance or request a local lifecycle change. An ordinary-flow dry run still refuses it with `not_a_template_instance`. No instance is created, no lifetime is needed, and neither `max_per_agent` nor `max_live` is consumed or checked. All run state is disposable, and the only result is the dry-run trace. A one-shot `at` template replays once immediately, not at its future timestamp; its schedule trigger carries `dry_run: true` and `due` is the request time.

Naming an existing template instance without `params` uses its bound values, recorded path boundaries and effective manifest. Its owning agent or the operator may do this; `self` remains the bound owner. Supplying `params`, even the same values or `null`, returns `params_not_allowed`. A registered template without `params` still returns `template_values_required`; basal never guesses sample values. Operators cannot dry-run a template package directly because they have no calling agent identity. `mode: "live"` is refused for both templates and instances.

Ordinary `flow.install` manifests carrying `params` or `template`, and ordinary-flow dry-run requests carrying `params`, return `params_require_package`, naming the field. The ordinary dry runner also refuses stored manifests carrying package-only fields.

### `flow.instance.live`

Caller: prefrontal only; anyone else is refused with `not_permitted`. Request `{}`. Reply:

```json
{"instances": [{"flow_id": "string", "template": "string", "version": 1,
                "agent_id": "string", "params": {},
                "expires_at": 1793001600000, "seq": 1792998000000}]}
```

It lists every template instance that hasn't ended, including expired ones that haven't been ended, with each instance's current `seq` (see the events below). One whose stored data can't be read is left out and logged.

Each entry includes `params`, the instance's canonical, validated bound parameter
object, including for expired instances. Core uses these values to resolve
parameterized grants when rebuilding its instance scopes after a restart.
Lifecycle event bodies are unchanged: only `flow_instance_expired` includes
`params`.

### Stored-value compatibility and listing

A template version may declare optional `state_epoch`, an integer from 1 to
2147483647, default 1. It is in the hashed manifest and on the approval card;
instances share that declaration but record their epochs independently per flow
id. Existing state starts at epoch 1. At each instance's first admitted run of a
version with a different epoch, only that instance's `kv` is cleared and its
recorded epoch changes in the same transaction as admission. Earlier admitted
runs finish on their own version first. Approval is approval of the reset; there
is no separate card, and approval alone resets nothing. Rolling back to a
different epoch resets again. Token/rate windows, schedule positions, event
receipts/backlog, deduplication, journals and decision cards survive the reset.

`flow.list` and `flow.health` include each instance's recorded integer
`state_epoch`. Health adds `last_state_reset_at` (RFC 3339 UTC or null when never
reset). Core-only `package.get` includes declared `state_epoch` and, if instances
exist, `instance_state_epochs`, a map of retained instance flow id to recorded
integer epoch (including ended and expired instances). Without instances the
map is omitted. Core uses differing epochs to render "Before you update: This
update clears what copies of the old version have stored." on the version's card.

`flow.dry_run` always returns boolean `state_reset` alongside `summary`: true
when any retained instance differs from the selected template version's epoch,
or when the named instance differs; otherwise false, including templates with
no instances. This is a preview only and never resets real state.

### Listing, disabling and enabling

`flow.list` (scoped to the caller as for every flow) shows instances with `template`, `version`, `params` and `expires_at`. A copy without end has `expires_at: null`; app rows omit `expires_at_ms` for such a copy. An instance that ended, expired or was revoked has `over` set to that word; the `flow` tool lists it only when asked for its id. `flow.disable` and `flow.enable` work on an agent's own instances as on any of its flows.

### Refusals

| Code | When | Detail |
|---|---|---|
| `package_unknown` | that template version isn't registered | |
| `package_not_template` | the package has no `params` | |
| `agent_unknown` | core's agent registry answered, and no agent has the creating agent's stable id | |
| `agent_registry_unavailable` | core's agent registry could not be read (core restarting, a timeout, an unreadable reply); nothing is created, and the same call can be repeated | `{"retryable": true}` |
| `param_missing`, `param_unknown`, `param_out_of_bounds` | one parameter is missing, undeclared, or outside its bounds | `{"param": name, "bound": ...}`; parameters are checked in name order and the first failure is reported |
| `project_folders_unavailable` | a parameter is bound to [the registered projects](#project-folders), and their folders can't be read; nothing is created, and the same call can be repeated | `{"retryable": true}` |
| `invalid_params` | `expires_in` is the wrong type or not a valid, representable duration; an ordinary dated request omits it; or a live copy with no end is given a finite duration on an `until_stopped` version | `{"field":"expires_in"}` for lifetime refusals after decoding |
| `lifetime_too_long` | `expires_in` exceeds the signed limit; a different dated version cannot accommodate the existing live end; or a live copy without end is asked to use a dated version | |
| `version_not_approved` | among other approval refusals, Agent Coordination's capability for starting a copy without end is absent or unknown | message says to update Agent Coordination |
| `instance_limit_reached` | the agent already has `max_per_agent` live instances of this template, or the template has `max_live` across all agents | `{"limit": n, "scope": "agent" \| "template"}`; expired and ended instances don't count. An agent that has the one ensured copy [sets its values](#values-of-an-ensured-copy) instead, unless that copy doesn't run yet |
| `template_placeholder_invalid` | at registration: a placeholder is in a position or of a type this document doesn't allow | names the field |
| `template_bound_invalid` | at registration: a bound breaks its rules | names the field |
| `package_has_params` | `flow.instance.ensure` names a template that needs values or uses a placeholder outside the schedule | |
| `params_require_package` | ordinary install or ordinary-flow dry run carries `params` or `template` | `{"field": "params" \| "template"}` |
| `template_values_required` | dry run names a registered template without `params` | |
| `params_not_allowed` | dry run of a template instance supplies `params` | |
| `not_a_template_instance` | a non-template run calls `instance.end()` | |
| `sink_instance_expired` | core receives a digest write at or after a finite `expires_at` on its own clock | `{"flow_id": id, "expires_at_ms": ms}` |
| `sink_flow_not_installed` | core receives a write from an ended or revoked instance | |
| `not_found` | the operator ends an unknown flow id | |
| `not_permitted` | unauthorized caller or ending another agent's instance | |

When core refuses a sink write with `sink_instance_expired` or `sink_flow_not_installed`, basal rejects the script's sink call with that code unchanged. Basal does not retry: these are lifecycle refusals, not temporary bus or service failures.

`bound` is the full declaration (including `type`) for a missing or invalid declared value, and `null` for an unknown name. Bounds and unknown names are checked in one UTF-8 name order. A live instance for quota purposes is neither ended nor expired; a disable or revocation does not free its slot.

## Lifecycle events

These events continue to use `template_event_outbox`, independently of the
shared `outbox` used for owner notices and codemode late-result wakes. All three
use basal's existing bus connection and publisher loop; lifecycle payloads
remain off the bus.

An instance can end, expire or advance its schedule without any reply passing through the component that tracks it. So basal publishes a module event of module `basal` on each change below, and declares all five in its daemon manifest:

| Event | Published when |
|---|---|
| `flow_instance_created` | an instance is created, or an ended one is reopened |
| `flow_instance_extended` | a repeat `flow.instantiate` moves its version or extends its expiry, basal raises the end of an instance that an earlier build let end too early for its one-time schedule (at a start, after a move, or when its agent is back from the archive), or it goes on after a clock that ran ahead had ended it |
| `flow_instance_ended` | it is ended, or its one-shot fire has run |
| `flow_instance_expired` | its `expires_at` passes, or it waited for more than 7 days after a move and the time of its only run is more than 7 days past; `expires_at` is then that moment |
| `flow_instance_rescheduled` | the schedule advances or Resume restores a reminder's due time, for an instance whose approved manifest grants the `wait` sink; a consumed one-shot uses its ended event instead |

Resume announces the date even if the last event showed that same date.
A reader may have fetched `flow.instance.live` during the pause and seen no
date. Repeating Resume on an enabled reminder produces no second event.

Each is published on `ck.<account>.event.basal.<event>.v1`, version 1, as a notice with an empty payload. The `Nats-Msg-Id` is `<flow_id>:<seq>`; `Ck-Content-Digest` is bare lowercase SHA-256 hex over the body's canonical JSON bytes. Notice headers `flow_id`, `agent` (the instance's `agent_id`) and `seq` let core discard stale notices without fetching a body. Lifecycle event bodies stay off the NATS bus because parameters can contain an agent's private note text.

The retrievable body is the JSON object:

```json
{"flow_id": "string", "template": "string", "version": 1, "agent_id": "string",
 "expires_at": 1793001600000, "seq": 1792998000000}
```

`flow_instance_expired` also includes `params`, the instance's canonical parameter object, so core can tell the instance's owning agent which watch parameters have expired.

`expires_at` is always present in lifecycle bodies and `flow.instance.live` entries. It is `null` for a copy without an end; `flow_instance_expired` always carries an integer timestamp. `flow.instantiate` replies, lifecycle bodies and `flow.instance.live` snapshots also include `next_fire_at_ms`: the schedule's next due time in integer epoch milliseconds, or `null` when the instance has no active schedule, is disabled, revoked, ended or expired, or its one-shot has already fired.

The optional boolean `template.fire_is_due` declares that the fire time is the awaited date (absent means `false`); replies, lifecycle bodies and live snapshots report it from the instance's approved version beside `next_fire_at_ms`, and core uses that time as the due date for waiting board items only when it is `true`, as in `remind-at`, not polling watches.

### Body retrieval: `events_get`

Caller: prefrontal only. Request `{"event_key":"<flow_id>:<seq>","event_name":"flow_instance_expired","version":1}`. The integer `version` may be omitted for v1; lifecycle bodies have no other representation, so any other version receives `event_not_visible`. Reply `{"body":"<exact canonical JSON bytes>","digest":"<bare lowercase SHA-256 hex>","event_key":"<flow_id>:<seq>","event_name":"flow_instance_expired","published_at":1793001600000}`. `body` is a JSON string, not a parsed object. `published_at` is Unix milliseconds when basal recorded the publish acknowledgement; it is `null` while that local acknowledgement is pending, including after a crash between the server acknowledgement and its local recording. A notice's body is retrievable in that gap too. An unknown key and any non-core caller receive the same `event_not_visible` refusal with message `event not visible`. For core, an existing key with a different `event_name` is refused as `event_name_mismatch`, with message `event_name mismatch: expected <stored>, got <given>`. Non-core callers receive `event_not_visible` even when the name mismatches, so they learn nothing about the stored event.

Changes, sequence increments and immutable event bodies commit together in a durable outbox. Basal retries bus failures with exponential backoff and marks rows published only after a fresh or duplicate receipt. Published bodies remain retrievable for at least seven days after acknowledgement, then maintenance prunes them. Unpublished rows never expire.

### Ordering and recovery

`seq` strictly increases with every change to that instance, across all five events, though not by one: it is the time of the change in Unix milliseconds, or one more than the last `seq` if that is higher. It is an order, not a count, and a gap says nothing about lost events. Because of the time of day it goes on rising after an older copy of basal's database was put back. So a reader drops any event whose `seq` is at or below the last one it applied for that `flow_id`. That makes redelivery and reordering harmless: the bus delivers at least once and can reorder across a reconnect. The message id (`Nats-Msg-Id`) is `<flow_id>:<seq>`, so the bus deduplicates a republished change.

The events don't enforce expiry; they confirm it:
- **A reader enforces a finite `expires_at` itself, on its own clock,** refusing an instance's writes at the deadline whether or not `flow_instance_expired` has arrived, so a lagging bus can never extend a write window. A null end has no deadline; it does not bypass pause, revoke or end.
- **After a restart, a reader rebuilds from basal, not from the stream:** it subscribes to the five events first, then calls `flow.instance.live`, then applies buffered and later events whose `seq` is above the snapshot's. Subscribing first closes the gap where a change between the two would be missed. An instance the reader still tracks that is absent from the snapshot is treated as ended. The stream's retention therefore never matters.

## Test vectors

Instance id vectors are pinned in [`test-vectors/templates/instance-ids.json`](../test-vectors/templates/instance-ids.json), including canonical parameter JSON and full BLAKE3 hashes. [`generate.py`](../test-vectors/templates/generate.py) independently reproduces them with Python and the `blake3` package. `basal-core` tests every vector byte-for-byte. Lengths in the id formula count UTF-8 bytes, not characters.

| Template | Agent | Canonical `P` | Instance flow id |
|---|---|---|---|
| `watch` | `agent_47120287c700722b` | `{}` | `watch_78b36aaf3802c776` |
| `watch` | `agent_47120287c700722b` | `{"interval":"15m","path":"/work/notes/todo"}` | `watch_bab31709f57dda03` |
| `watch` | `agent_d1e7002e2c9b9f43` | `{"interval":"15m","path":"/work/notes/todo"}` | `watch_d5475a5580c9b252` |
| `watch` | `agent_47120287c700722b` | `{"interval":"900s","path":"/work/notes/todo"}` | `watch_9ab76103d538a9e1` |

The JSON corpus also pins quotes, backslashes and non-ASCII UTF-8 text, and equivalent UTC timestamp spellings. Captured lifecycle notice subjects, headers and digests, `events_get` request/reply bytes, and a `flow.instance.live` request and reply are pinned in [`lifecycle.json`](../test-vectors/templates/lifecycle.json); the module tests produce them through the real NATS publisher and dispatcher. [Ongoing lifecycle samples](../test-vectors/template-instance-ongoing-v1-pretag/) show the null end.

### Upgrade and undo

Basal writes a v78 schema marker to `store.db` on upgrade, even if no ongoing copies are started. Older builds refuse that store. Upgrade Basal and Agent Coordination together; to undo the upgrade, restore the pre-update store backup and both pre-update binaries. Putting back the binaries alone is not an undo.
