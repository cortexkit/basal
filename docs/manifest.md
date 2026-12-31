# The flow manifest

A flow is a script plus a manifest. The manifest says everything the flow may do: what triggers it, which agents it may write to, which module ops it may call, whose facts it may read, and how much it may spend on model tools. basal checks every call the script makes against the approved manifest in the parent process before anything is dispatched, never in the confined worker that runs the script. This note is the schema; the code is `crates/basal-core/src/manifest.rs` (decoding and the checks that need nothing else) and `crates/basal-core/src/install.rs` (the checks against the catalog).

## Rules that apply everywhere

- The manifest is one JSON object, at most 64 KiB, checked before it is parsed.
- **Unknown fields are refused** at every level, and so are duplicate keys. A misspelt grant is an error, never a silently missing permission.
- Lists hold at most 64 entries and no entry twice.
- Approval binds to the **code hash**: BLAKE3 over the domain tag `basal-code-hash-v1` followed by a NUL byte, then the script's length as a little-endian u64, the script's exact bytes, the manifest's length as a little-endian u64 and the manifest's exact bytes, written as lowercase hex. Bytes cannot move between script and manifest without changing the hash. prefrontal recomputes the same hash for the consent card, and both sides pin the same test vectors (`ids::tests::code_hash_matches_the_shared_vectors`). Any edit, whitespace included, is a new version and needs a new approval.

## Fields

| Field | Type | Required | Default | Limits and meaning |
|---|---|---|---|---|
| `format` | integer | no | `1` | The manifest format. Only `1` is read. |
| `id` | string | yes | | The flow id: 1 to 63 bytes of `a-z`, `0-9`, `-`, `_`. Stable across versions; `kv`, the rate limits and the owner are per flow id. `flow.install` refuses ids ending in `_` followed by exactly 16 lowercase hex characters (`_[0-9a-f]{16}$`) with `flow_id_reserved`: this namespace belongs to [package instances](packages.md). |
| `version` | integer | yes | | At least 1. A new install must be above the approved version. |
| `state_epoch` | integer | no | `1` | From 1 to 2147483647. Declares which stored-value layout this version reads; valid for ordinary flows, packages and templates. Part of the hashed manifest and approval card. |
| `title` | string | no | absent | Short, literal name for the install card, e.g. `"Build server health check"`. 1 to 80 Unicode scalar values, no control characters (including newline), not only whitespace, and no leading or trailing whitespace; refused rather than trimmed. |
| `purpose` | string | yes | | 1 to 1024 bytes, no control characters except newline. Shown on the card. |
| `explanation` | string | for new intake | absent in older stored versions | 1 to 1500 Unicode scalar values, plain text, not blank or whitespace-only; no control characters except newline. The author's explanation, shown as **What it does** on the approval card. |
| `changes` | string | if an earlier version is stored | omitted | 1 to 600 Unicode scalar values, with the same character rules as `explanation`. What changed from the previous version and why, shown as **What changed** on update cards. |
| `trigger` | object | yes | | At least one of `events` and `schedule`; both are allowed (below). |
| `audience` | `{kind, id?}` | no | none | Approved delivery reach: global, workspace or agent. See below. |
| `private_content_providers` | list of provider ids (strings) | no | `[]` | Extra model providers approved to receive private content, beyond local models and Anthropic. At most 16 distinct ids; see below. |
| `max_targets` | integer | no | `64` | Maximum distinct agents a run may make `for:` module calls for; 1 to 1024. Shown on the card. Repeated calls for the same stable id use one slot. |
| `sinks` | list of sink grants | no | `[]` | Agents whose digest the flow may write. |
| `status` | list of agent names | no | `[]` | Agents whose status line the flow may set. |
| `board_read` | list of agent references (strings) | no | `[]` | Agents whose boards the flow may read. Requires `prefrontal` / `board.read` in `ops`, and that op requires a nonempty `board_read`. |
| `board` | list of board lane grants | no | `[]` | Agents whose boards the flow may write, each with an approved lane title. Independent of `board_read`. |
| `claims` | list of claims | no | `[]` | Source kinds the flow asks to take over for an agent. Agent Coordination doesn't act on claims today. |
| `ops` | list of op references | no | `[]` | Every module op the flow may call. Anything else is refused at run time. |
| `facts` | facts grant | no | none | Whose facts the flow may read. Without it, `facts()` is refused. |
| `model_cost_usd` | `{per_run, usd, window}` | for tagged model tool ops | none | Dollar caps for `llm.classify/v1`, `llm.complete/v1`, and `llm.extract/v1` op grants; see [model dollar caps](#model-dollar-caps). |
| `fs` | `{read?, write?}` lists of roots | no | none | Directories the file built-ins may read under (`fs.read`, `fs.list`, `fs.stat`) or write under (`fs.write`). Each root is absolute after `~` expansion and must exist at install. See `docs/builtins.md`. |
| `git` | `{read}` list of repositories | no | none | Repositories the git built-ins may read. Each is absolute after `~` expansion and must exist at install. |
| `net` | `{fetch}` list of `{host, methods?}` | no | none | Hosts `net.fetch` may reach over HTTPS on port 443 only, including redirect hops. `methods` defaults to `GET` and `HEAD`; others must be listed. Wildcard and IP-literal hosts are refused. |
| `secrets` | list of [secret declarations](#secrets) | no | absent | 1–16 distinct secret keys, approved with this exact flow version and install. No secret values belong in the manifest. |
| `params` | object of bounded parameter declarations | packages only | absent | Declares a [template](templates.md): at most 16 typed parameters with required bounds. Whole-string placeholders may only narrow the documented grants and timing slots. |
| `template` | `{max_per_agent, max_live?, max_lifetime, fire_is_due?}` | with `params` | absent | Instance quotas and mandatory expiry ceiling; part of the approved exact bytes. Ordinary install and dry run refuse either field with `params_require_package`. |
| `ends` | `"first_match"` | no, templates only | absent | The author declares that the flow ends its own copy on the first matching run. This does not end a copy automatically or grant any authority. Intake refuses any other value with `invalid_ends` and refuses the declaration on non-templates with `ends_requires_template`. |
| `display` | `{icon?, name?}` | packages only | absent | An icon and name patterns the apps use to word a template or package and each copy of it. Grants nothing. Ordinary install and dry run refuse it with `params_require_package`. See [`display`](#display). |

The optional boolean `template.fire_is_due` is permitted only in a template package's `template` block, defaults to `false` when absent, and declares whether its next fire time is the awaited due date rather than a poll; ordinary flow intake refuses the block with `params_require_package`.
| `placement` | string | no | none | Where the flow runs, such as `"machine:studio"`. 1 to 128 bytes, no control characters. Shown on the card. |
| `concurrency` | integer | no | `1` | Only `1`: runs of a flow run one at a time, in trigger order. |
| `deadline` | duration | no | the runtime's default (10 minutes) | How long a run may take from its first start, from `"1s"` to `"24h"`; an audience limits it to `"12h"`. Waiting counts, but the time the computer sleeps doesn't: a run that a closed laptop interrupts goes on after the wake with the time it had left. After a restart of Automations, the end is the time of day it was given at the start. A run fails earlier, with kind `worker`, when it gets no further for about four minutes because one call or the script's own work takes that long. |

Names: module ids use `a-z`, `0-9`, `-`, `_`; op names add `A-Z` and `.` (`browser.read_page`; the module id and complete op name identify the op, without splitting the op name at dots); event names are 1–4 nonempty dot-separated NATS subject tokens (for example, `run.started`), each using `a-z`, `0-9`, `_`, with no token consisting of `v` followed only by digits (`v2`); source kinds are one token using `a-z`, `0-9`, `_`; agent names use letters, digits, `-` and `_`. Every name is 1 to 128 bytes, including the dots in an event name.

A duration is a positive whole number followed by one unit: `s`, `m`, `h` or `d` (`"90s"`, `"10m"`, `"6h"`, `"1d"`).

### Approval explanations

Every new flow, template or package version must include `explanation`: one to a
few sentences in the operator's terms saying what it watches, who it wakes and
when, what it reads or writes, and why it exists. The approval card labels this
text **What it does**. Missing text is refused with `explanation_required`.

When basal already stores an earlier version of the same flow id, template name
or package name, in any state, the new version must also include `changes`:
what this version changes from the previous one, and why. The card labels it
**What changed**. Missing text is refused with `changes_required`. A computer
can first see a flow, template or package at any version, so `changes` is
allowed without stored history but is not shown as **What changed** on its new
approval card.
These rules also apply to dry runs. Both fields count Unicode scalar values,
not bytes, allow newlines, and reject other control characters and whitespace-only
text.

These are intake rules, not a migration of approved manifests. Stored versions
without either field keep decoding and running unchanged. Add the texts on the
next real change; do not submit a text-only version of an already approved flow.

### `display`

A template or package may add a `display` block that the apps use to word it.
It grants nothing: it changes only the words and the icon the apps show, never
what a flow may do. A plain flow can't declare it; `flow.install` and dry runs
refuse it with `params_require_package`.

```json
"display": {
  "icon": "bell",
  "name": ["Remind {agent} at {at}: {note}", "Remind {agent} at {at}"]
}
```

- `icon` (optional): the name of a [Lucide](https://lucide.dev/icons/) icon, 1
  to 64 bytes of `a-z`, `0-9` and `-`. basal checks only the shape; an app that
  doesn't know the name draws a plain icon.
- `name` (optional): 1 to 4 name patterns, each 1 to 200 bytes with no control
  characters. A pattern is literal text with placeholders: `{<param>}` puts in
  that parameter's value, and `{agent}` puts in the owning agent's name. Write
  `{{` and `}}` for literal braces; any other brace is refused. Every
  placeholder other than `{agent}` must name a declared parameter, and a
  template that declares a parameter named `agent` can't use `{agent}`.

basal names a copy with the first pattern whose placeholders all have a value:
present, not null and not an empty string. `{agent}` has no value when the
owner's name isn't known. When no pattern fits, the apps show the title.
Values are placed as follows:

- A `timestamp` becomes a time that each app shows in the person's own zone;
  the name's plain text writes it in UTC as `YYYY-MM-DD HH:MMZ`.
- An `enum` value becomes its label (see [parameter wording](templates.md#wording-for-the-apps)),
  or stays as written without one.
- An `integer` is written in decimal.
- Any other value is placed as stored, on one line, cut to 120 characters with
  `…`.

The whole name is cut to 300 bytes, ending with `…`. A rendered name has two
forms: `text`, the whole name with times in UTC, and `parts`, the same words
split into `{"text": …}` and `{"time_ms": …}` pieces so an app can show each
time locally.

These limits are intake rules. A stored version's `display` is read as it was
written; a pattern that no longer fits its parameters is simply never used.
The approval card doesn't show `display`, parameter titles or enum labels.
Changing any of them still changes the manifest's bytes, so it is a new version
that needs its own approval.

### `secrets`

An authenticated fetch names a manifest entry, never a secret value. For
example, an ordinary flow can declare a vault `name`:

```json
"secrets": [{
  "name": "github-key",
  "target": {"scheme": "https", "host": "api.github.com", "path": "/repos/example/project"},
  "methods": ["GET"]
}]
```

Each entry must use one of these forms:

- `name` alone (ordinary flows only) selects a vault entry by its name. Use
  that name in `net.fetch`'s `secret` option.
- `provider` alone (ordinary and catalog flows) selects a provider id, such
  as `github`, matching `[a-z0-9][a-z0-9_.-]{0,63}`. Use the provider id in
  `net.fetch`'s `secret` option.
- `name` and `credential` together (ordinary flows only) select an exact
  Sign-ins & keys entry id. The `credential` id is 1–128 bytes of
  `[A-Za-z0-9:._-]`. Use the entry's `name`, not its `credential` id, in
  `net.fetch`'s `secret` option. At run time, basal asks the vault to release
  the exact approved credential by id. If the vault doesn't advertise
  `secret-use-credential/v1`, the fetch is refused before contacting it.

`name` is 1–64 ASCII bytes matching `[A-Za-z0-9][A-Za-z0-9._-]*`.
If present, `secrets` contains 1–16 entries. The keys passed to `net.fetch`
must be distinct across entries.

An API-key target has exactly `scheme`, `host`, optional `port`, and `path`.
HTTPS and port 443 (the default) are required, with a lowercase DNS host, not
an IP literal or wildcard. `methods` is required: 1–16 distinct strings, each
1–16 uppercase ASCII letters. The ordinary `net.fetch` host and method grant
is independently required; declaring a secret does not grant network access.

A saved key may be allowed only for another port or an IP address in the
person's network. Automations can't reach those. If the vault answers with such
a key, the install is refused with `secret_statement_mismatch`, the message
names the host and port, and no card is filed.

`path` is a raw path prefix of at most 1024 bytes, with no query or fragment.
It matches a whole segment (`/repos/a` matches itself and `/repos/a/issues`,
not `/repos/ab`); `/` covers all paths. Repeated separators, dot segments,
backslashes, controls, non-ASCII bytes and ambiguous escapes are refused.
Percent escapes may not decode to `/`, `.`, `%`, `\\`, `;`, controls or non-ASCII.
No normalization broadens the grant.

A login target is exactly `{"origin":"https://host"}` (explicit `:443` is
equivalent), with no trailing slash, path, query, fragment or userinfo.
It forbids `methods`. Login approval can be included in an install card, but
`net.fetch` cannot use a login or release its username/password to a script.
Unknown entry/target fields are refused. These semantic checks apply only at
intake; stored manifests remain readable without applying new intake policy.

The exact manifest bytes, including `secrets`, enter the code hash. A grant is
bound to that flow version and install, not to the entry key alone. Ordinary
secret installs require their own card answer, including during recovery;
policy approval is refused. Vault `secret.*` operations are parent-only, not
ordinary script op grants.

For an ordinary install, the vault must return an approval statement before
basal files the flow card. The ordinary card does not connect a provider or
let the approver choose an entry. If the vault cannot return a statement,
the install is refused without filing a card.

The [catalog install review](ops.md#catalog_consumercheck) refuses flows that
declare secrets by default. To install such a flow, use the ordinary flow
install path and its approval card. Secret declarations are not supported on
templates.

### Stored-value compatibility

Each flow id records the `state_epoch` its `kv` belongs to, initially 1 for existing
and new flows. Template instances inherit their version's epoch declaration,
but their recorded epoch starts at 1 and changes independently on admission.
If the declared and recorded epochs
differ, the first admitted run clears only that flow id's `kv` and records the
new epoch in the same transaction. Equality is the only rule: rolling back from
epoch 2 to epoch 1 clears values again. Approving the version approves this reset;
there is no separate reset card. Approval alone, or a version never admitted,
clears nothing.

Previously admitted runs retain their own version and finish before an
incompatible version can be admitted (`state_busy` internally while waiting).
Events follow normal bounded-backlog and eligibility rules; planned schedule
fires stay queued for retry.
An epoch-busy flow is skipped for the rest of that scheduler admission pass;
other flows' planned fires continue, and the next pass rechecks the waiting flow.
Token/rate windows, schedule positions, event receipts/backlog, deduplication
records, journals and decision cards are never cleared by the reset. Durable
`state_resets` history logs flow id, old/new epoch, keys cleared and time.

Management fields are described in [ops](ops.md): `flow.list` and `flow.health`
report recorded `state_epoch`; health adds `last_state_reset_at`; `package.get`
reports declared `state_epoch` and `instance_state_epochs`; `flow.dry_run` always
reports boolean `state_reset` without changing stored values.

### Agent fields

Agent fields accept the literal `$self` in [package manifests](packages.md) and, since 0.1.5, in ordinary flows that have an owning Fonso. It resolves to the recorded owner's stable agent id; it does not change the stored or approved manifest bytes. Package registration still permits only `$self`. An ordinary install without an owning Fonso cannot use `$self`.

Every agent named by `sinks[].agent`, `status[]`, `board_read[]`, `board[].agent`, `claims[].agent` and `facts.targets[]` must be known to the catalog. Fields may use a display name or a stable `agent_id`; the catalog resolves both to that id. For an agent-owned flow, every resolved id must equal its author's stable id: the flow acts only for its owner. Install and dry run refuse a foreign target with `foreign_agent_target`, naming the field and agent, before recording an install or raising a consent card. The author's id comes from the daemon-stamped caller scope for an agent install, not the manifest. An operator installing in an agent's name uses that agent's stable id as the author and follows the same rule. Global flows authored as `operator` and local-caller installs authored as `local:unverified` may still name any known agent.

In an agent-owned flow without an audience, every name that the install accepted
therefore means the owner. The script may pass the name that stands in the
manifest, but basal sends the owner's stable id. So the flow still reaches its
owner after a rename, and never another agent that got the old name. A name that
isn't in the manifest is refused as before. In a flow of the operator or a local
caller, and for a recipient that a script picks under a workspace or global
audience, core looks up a display name anew for each call. Use stable ids there.

### `private_content_providers`

Private content includes pages from the operator's Chrome, desktop-app content,
and logged-in sites. Local models and Anthropic form the base set of providers
that may receive it. An absent `private_content_providers` field and an empty
array both mean base set only. A nonempty list grants the named extra providers
when the operator approves the install card. The install-card contract requires
core to show the list as **“May send private content to: …”**. Basal sends core
the exact manifest; core owns that presentation, and broca enforces the grant
at model-call time.

Each id is a broca provider id such as `openai`, `cloudflare-workers-ai` or
`typesafe`: 1–64 bytes of lowercase ASCII `a-z`, `0-9` and `-`, starting with a
letter. There may be at most 16 entries, with no duplicates. The list must be an
array of strings. Order is kept as written, and the exact manifest bytes are
hashed: changing the list requires a new version and approval. This field is
literal even in templates; `$params` placeholders are not allowed or substituted.
Basal exposes the approved list to broca through
[`flow.private_content_providers`](ops.md#flowprivate_content_providers).

### `audience`

The audience is part of the manifest bytes, so changing or widening it changes
the code hash and requires a new version and approval. Core renders this reach
on the approval card. The only shapes are `{ "kind": "global" }`,
`{ "kind": "workspace", "id": "workspace-id" }` and
`{ "kind": "agent", "id": "agent_…" }`. Global forbids `id`;
the others require it. Unknown fields are refused. Workspace ids are nonblank
strings of at most 512 bytes; agent ids follow the agent-name rules above.

At install and dry run, an agent audience's `id` must be the stable `agent_…`
id returned by core's `agent.list` registry. A name is refused with
`audience_id_not_stable`: the message names the stable id to use, and the detail
contains `{"written":"CLOUD","stable":"agent_0123456789abcdef"}`. Basal never
rewrites the manifest bytes, since approval binds to exactly what the author wrote.
Stored versions with a name still decode and list, but dry runs refuse the name.
Agent-owned flows may use `$self` instead of a named agent; package and template manifests always do.
An unreadable registry fails closed with the retryable
`agent_registry_unavailable`, never `UnknownAgent`. Workspace ids must exactly
match a workspace returned by Entorhinal's management query `enumerate` with
`{ "workspaceId": "workspace-id" }`; a missing workspace returns
`unknown_workspace`, and an unavailable or unreadable registry returns
`workspace_registry_unavailable`.

An agent-authored agent audience must resolve to that author, or installation
and dry run return `foreign_agent_target`. Any author may request a workspace or
global audience. By default, eligible self installs and workspace installs by
a verified project lead can proceed without a card. Global installs always
require a card answer: basal refuses global policy approvals, including
during startup recovery. Installing in an agent's name still applies that agent's
static target authorship rules. An agent-authored flow may claim sources or read named facts
targets only for its own stable agent id; operator-authored flows may name other agents.

With an audience, every digest sink and board lane grant must declare
`agent: "$audience"`, and every status or `board_read` entry must be
`"$audience"`. A named sink, status, board lane or board-read target returns
`audience_sink_named`; static and audience targets cannot mix. Without an
audience, `$audience` is refused with `audience_placeholder_without_audience`.
It is not valid in claims or an agent audience id. Facts may use it only with a
global audience, exclusively as `facts: {"targets": ["$audience"]}` with `text`
absent or false. Workspace and agent audiences return `audience_facts_requires_global`
until core supports checking facts membership. Mixing named facts targets returns
`audience_facts_mixed_targets`; granting private text returns `audience_facts_private_text`.
Without any audience the placeholder returns `audience_placeholder_without_audience`.
`board_read` is a plain array of strings, for example `["$audience"]`, not
objects with an `agent` field. Without an audience it may name static agents,
or `$self` in a flow with an owning agent, under the same owner restrictions as sinks and status.
Duplicates and empty references are refused. Core also requires a separate live,
revocable `board_read` grant for each entry; audience membership alone is not
authority to read a board. A declaration grants only
its own kind, not another kind. Scripts still pass a recipient on each write;
core checks current audience membership at delivery time and refuses an outside
recipient with `sink_target_not_in_audience`. Basal passes that code through
unchanged. An omitted audience keeps all existing static-target behavior.

An audience also permits `ops.call(module, op, args, {for: "agent"})` to use
that target agent's core-owned daemon scope. Names resolve to stable ids before
the request is journaled. If core's `agent.list` cannot be read while resolving
the name, basal defers the provably unsent call as `sink_audience_unavailable`,
with the same backoff and run-deadline bound as core's transient refusal below;
a registry that answers without the target refuses the call finally with that
code. Without an audience, the option returns `for_requires_audience`; without `for`, the call keeps using the flow's own
scope. A targeted query reads as the agent. A targeted mutation requires that
op's own `for_target: "delegate"` grant, or returns
`for_target_requires_delegate` before dispatch, even if another op delegates.
The distinct-target limit returns `too_many_targets` before sending a new
target's call. Core checks current approved audience membership when registering
the scope. Its permanent refusals are `sink_target_not_in_audience`,
`flow_not_approved`, `flow_has_no_audience` and `scope_expiry_too_far`.
`sink_audience_unavailable` is transient and defers the call for retry until the
run's deadline. These refusals retain their codes. A
`flow_target_scope_principal_refused` refusal fails the call and logs a carrier
route bug rather than retrying it.
Replay asks core again, so it cannot reuse authority from an old audience.
If revalidation fails, catching the refusal does not permit subsequent calls
to fall back to that run's old cached authority.

For a global or workspace audience, install and dry run warn once for each
granted op whose catalog kind is not `query` (including an unmarked kind): the
flow's own scope has no agent identity, so a write through an agent's bot
account will be refused. Existing install validation may still refuse an
unmarked op. An op with `for_target: "delegate"` is exempt because a targeted call using `for:`
runs on the target agent's delegated scope. Sinks and status writes use their
own audience grants, and the core carrier ops `prefrontal.board.read` and
`prefrontal.work.unsettled` are routed by basal itself,
so those routes do not produce this warning.

Audience manifests with a run deadline above 12 hours are refused at install
and dry run with `run_bound_exceeds_audience_limit`. Core registers target scopes
for twice the maximum run duration, which must fit the daemon's 24-hour scope
limit. When a later run needs a scope that lasts longer, core registers a new
one (a new ref) instead of extending the old one, and the old one stays valid
until it expires, so no run loses its scope because another run asked. Basal
reuses a scope only if its expiry covers the asking run's deadline, and a run
keeps using the first scope it got for each target. A computer that sleeps
longer than a scope lasts moves the run's deadline but not the scope's end: the
next call after the wake gets a new scope. A scope that ends is never
reused; if it ends while a call is in flight, a mutation needs reconciliation
and only queries may retry.

### `trigger`

- `{ "events": [ { "module": "plexus", "name": "github_pr_changed", "version": 1, "match": { "repo": "cortexkit/*" }, "max_age": "6h" }, ... ] }`: at least one event. Each entry has `module`, `name`, `version`, an optional `match` object, and an optional `max_age` duration. Install refuses an event or version the catalog does not declare, an event whose `resolve_op` is not a query, or a resolver absent from `ops`. For Plexus notices grant `{ "module": "plexus", "op": "events_get" }`, its separate read-only body tool. The broader `events` tool can change subscriptions, so it is not a safe body resolver. Matching uses the module, name and version, the optional header and age filters, and the flow-targeting rule below.
- `{ "schedule": { ... } }`: the scheduler's `ScheduleSpec` (`crates/basal-core/src/schedule/spec.rs`), decoded with unknown fields refused and compiled by `schedule::validate` when the manifest is checked. Exactly one of `cron`, `interval`, or a template-only `at`:

  A template's `at` is the whole-string placeholder `"$params.<name>"` for a `timestamp` parameter. It fires once, including one catch-up after downtime, and ends the instance after that run regardless of outcome. Only default or explicit `missed: "once"` is permitted; `tz`, `each_cap`, `skip` and `each` are refused with `template_placeholder_invalid`, naming the field. A literal timestamp is not permitted in the registered manifest. [Templates](templates.md#one-shot-schedules) specifies creation-time timestamp validation and normalization.


  | Field | Type | Default | Limits and meaning |
  |---|---|---|---|
  | `cron` | string | | A five-field pattern (minute granularity; no seconds or years field) that matches at least one date. |
  | `tz` | string | `UTC` | With `cron` only: a canonical IANA zone name, spelt exactly (`Europe/Madrid`). A time in a spring-forward gap fires once at the transition; a time in a fall-back overlap fires once, at its first occurrence. The zone rules are part of Automations. When an update changes them, the next due time is worked out again at the start; one that passed while Automations was stopped still fires once. |
  | `interval` | duration | | `"60s"` to `"365d"`; due times are the approval instant (to the second) plus whole periods. |
  | `missed` | `"once"`, `"skip"` or `"each"` | `"once"` | What happens to due times that passed while basal was not ticking (asleep, stopped, or more than the grace period late): one catch-up fire, none, or one each. |
  | `each_cap` | integer | 3 | With `each` only: 1 to 10; the newest missed due times are kept. |

  The newest due time is on time when it is at most the grace period (60 s by default) old; every older due time in the window is missed and follows `missed`. `once` fires one catch-up identified by the last missed due time; `each` keeps the newest `each_cap` missed due times and fires them oldest first. An on-time due time always fires, after any catch-up. A fire's trigger id is `schedule:<due time, RFC 3339 UTC>` (`schedule:2026-03-29T01:00:00Z`), and admission deduplicates on flow and trigger id, so one due time starts at most one run. The script sees `trigger` as `{ "kind": "schedule", "due": "..." }`; a catch-up fire adds `"catch_up": { "policy", "missed_count", "missed_window": { "first", "last" } }`, counting every missed due time, including those `each_cap` dropped. A scheduled fire, like every trigger, runs the flow's version approved and enabled when it is admitted.

  After the `missed` policy selects which due times produce fires, a recurring fire is coalesced if the flow has reached its limit on recurring scheduled runs waiting or running. The limit is two for `once` and `skip`, or `each_cap + 1` for `each`, enough for the catch-ups and one on-time fire when no runs are already waiting or running. Basal consumes the fire and advances the schedule without queuing another run. Event-triggered runs do not count toward this limit, and one-shot `at` fires are not coalesced.
- Both `events` and `schedule` may be present. Each admits runs independently for the same flow, and runs still execute one at a time. A schedule is a plain backstop: it fires on its interval or cron even when events arrived; events do not postpone it. A combined trigger cannot use `schedule.at`, because the one-shot fire ends the instance; intake refuses it with `trigger_combined_at`. Neither part present is refused with `trigger_kinds`.
- Templates may add `"on_create": true` alongside `events` or `schedule` to start one run when an instance is created or reopened. Omission or `false` starts no creation run. The key is refused outside templates with `trigger_on_create_requires_template`, and alone it does not satisfy `trigger_kinds`. See [creation runs](templates.md#creation-runs) for the script payload and admission rules.

The **Runs** text on install cards and compact reviews uses the catalog's
`summary` for each event's exact module, name and version. If that declaration
has no summary, it shows the module and event names instead.
A module therefore writes a `summary` that reads well after "When": a whole
clause in the present tense, such as "A GitHub test job fails.", and not a name
such as "The daily list".

`match` has at most **8** keys. Keys are header names: **1–64 bytes** of
`a-z`, `0-9`, or `_`, and must appear in that event version's catalog `headers`
declaration. An unknown key (including when headers are absent or empty) is
refused at install and dry run with `event_header_not_declared`, naming the key.
Values are string patterns of **1–256 UTF-8 bytes**. Only `*` is special: it
matches any run of characters, including zero characters and `/`. Everything
else is literal: no `?`, character classes, regex, or escape syntax. `repo`
values compare case-insensitively for ASCII letters; all other values compare
exactly. Every key must be present with a **non-empty** matching value. An
absent or empty `match` imposes no filters. Templates may bind whole-string
`$params.<name>` values of type `string` or `enum` (see [templates](templates.md)).
Flows with an owning Fonso may also use `$self` as a whole value, for example
`"match": {"agent": "$self"}`. It resolves to the owner's stable agent id
before matching.

Filters run before admission, receipts, rate accounting and backlog insertion.
A filtered notice is acknowledged without any of that work and increments the
flow's cumulative `filtered_out` health counter (and the reader's delivery
counter). Like `skipped_before_install`, redelivery after a lost acknowledgment
may count a skip again. Filters and their placeholders are part of the exact
hashed manifest bytes shown on the approval card.

`max_age` is a literal duration string: a positive whole number followed by
`s`, `m`, `h` or `d`, from **1 minute** through **7 days** inclusive (the event
deduplication and retention horizon). For example, `"6h"` ignores notices whose
JetStream publish time is more than six hours before admission; exactly six
hours old is still eligible, as is a future publish time. Omit the field for
no age limit. Templates accept literal limits too, but `$params` substitution
is never allowed. Intake validates the bounds without imposing new intake
policy on stored manifests.

The age check runs after the first-approval cutoff and header matching, before
any run, receipt, backlog insertion, quota charge or rate-window accounting.
It also rechecks waiting notices when draining the backlog. Stale notices
increment the durable, cumulative `stale_dropped` health counter alongside
`filtered_out`, and the reader's delivery counter, without changing failure
health or triggering the rate breaker. Redeliveries may count a drop again.
An absent publish timestamp (stored as zero) is unknown, not proof of age, so
`max_age` itself does not reject it; the existing first-approval cutoff still
rejects it and increments `skipped_before_install`, not `stale_dropped`.
Approval cards and dry-run text show the declared age limits. These limits use
transport publish time, not body timestamps; keep body-age checks where needed
as defense in depth.

**Headers remain hints, not authority.** A publisher can mislabel a notice.
Filters can only skip work to reduce cost; they never establish authorization,
repository identity or a condition worth acting on. Scripts must still check
the verified body before making decisions. Body retrieval uses the flow's own
scope regardless of the filter.

Module notices fan out to the flows approved and enabled at admission, but only
when JetStream's stored publish time is at or after the flow's **first approval**.
Publisher headers never establish that time. A newer version's approval does
not move the cutoff: eligible events published between approvals run the code
approved at admission. The same rule applies to package instances and to
backlog draining. Older matching deliveries are acknowledged without a run or
receipt and increment the flow's cumulative `skipped_before_install` health
counter; an acknowledgment lost after commit can count a delivery again.
There is no catch-up opt-in yet.

To receive Plexus's v2 envelope, declare the same event name with `"version": 2`
in `trigger.events`, provided the source's `catalog-events/v1` declaration lists
that version. Notices on `ck.<acct>.event.plexus.<event_name>.v2` match only v2
triggers; `.v1` matches only v1. A missing version suffix is malformed, and so
is any other suffix that isn't canonical, or that a module in the catalog does
not declare. While the module is missing from the catalog, or the catalog can't
be read, the version is unknown: the notice is admitted for the flows that
subscribe to it, and their runs wait for the module before they start.
The same event key on v1 and v2 subjects represents two distinct deliveries;
deduplication within each subject is unchanged. The v2 `event_key` header,
transport id, explicit fetch version and always-present body fields are
described in [the script contract](script.md#module-event-triggers). Every
declared version beyond v1 uses the bare `event_key` header and an exact
`<event_key>.v<N>` transport id, where `N` is the subject version.

Flow-targeted events are admitted only to the flow named by the notice's
`flow_id` header. Currently the known flow-targeted contract is
`prefrontal`'s `digest_delivered` event, declared in `trigger.events`
with version `1` and an `ops` grant for `prefrontal.events_get`.
Other flows declaring that event are no-match; a missing or empty `flow_id`
header is malformed. Both are acknowledged without a run for those flows.
After fetching the body, basal also requires its `flow_id` to equal the run's
flow, including on replay, or fails the run with `event_body_mismatch`.

A `(flow_id, subject, event_key)` is admitted once, including after redelivery
or restart. Basal commits the fan-out before acknowledging the notice; an
unmatched notice is acknowledged without a receipt. Receipt history is kept
eight days (seven days plus maintenance slack), then pruned by age. Existing
run inbox keys and permanent trigger tombstones continue preventing duplicate
effects after receipt history expires.

The reader binds ck-bus's existing `m_basal` durable and never creates or
changes it. Its deliver-all policy starts at the oldest retained notice.
Pulls hold at most 32 notices and use progress acknowledgments during a slow
commit. History older than first approval cannot flood a newly installed flow.
For eligible history, the normal per-flow rate limit bounds initial admissions;
excess work waits oldest-first in a durable backlog of at most 120 notices
per flow, equivalent to two default 60-run rate windows. Overflow is refused,
counted in `flow.health` (`event_backlog`, `event_overflow`, `overflowed`), and
duplicates of a refused notice do not retry admission during its retention.
By default, three consecutive one-minute windows in which an admission or
dispatch is refused at its rate limit automatically disable the flow. An event
that waits in the backlog is not such a refusal, so working off a burst never
disables a flow: an event counts only when it arrives while the backlog is full
and the minute's runs are used up. Module
health exposes reader connection/backoff and first-batch age, size and elapsed
time; those measurements let operators distinguish historical catch-up from
current traffic.

Production lookup reads each module's declared `events` from the daemon catalog.
It requires the daemon-wide `catalog-events/v1` capability, supplied in basal's
registration acknowledgement and refreshed on reconnect (the same list as
`server.describe`). Before that acknowledgement, or without the capability,
event installs are refused. Missing or empty event declarations admit no events;
only an exact declared name and version is accepted at install and dry run.
Declared filter headers are retained as hints, not authority. No alternative
wire field is inferred.

### Sink grant

| Field | Type | Required | Default | Meaning |
|---|---|---|---|---|
| `agent` | agent name or `$audience` | yes | | A known static agent without an audience; exactly `$audience` with one. |
| `digest_max` | `"silent"`, `"piggyback"` or `"wake"` | yes | | The most intrusive action approved for the sink. An omitted action uses this cap, in both live dispatch and dry runs. Basal refuses static writes above the cap; audience writes go to core for delivery admission. |
| `status_group` | string matching `[A-Z]{1,4}` | no | absent | Names the group core uses when composing the agent's status line. Part of the hashed manifest shown on the approval card; checked at install and dry run. |
| `break_through` | boolean | no | `false` | Shown on the card as requested. Only the operator grants it, through policy. |

The same `sinks` array may contain a targetless wait grant:
`{"kind":"wait"}`. This exact shape authorizes
[`sink.wait.resolve`](script.md#resolving-board-waits) to mark the install owner's board waits on
this flow as met or failed. No other fields are allowed, including `targets`,
even an empty array. Duplicate wait grants are refused. The grant is independent
of digest sinks, board lanes and audience targets; it grants none of those
permissions. A manifest listing `prefrontal/sink.wait_resolve` in `ops`
without the wait grant is invalid. JavaScript is not statically inspected;
calling the sink without the grant is refused unsent at runtime.

A room grant lets the flow post to one room through
[`sink.room.post`](script.md#posting-to-a-room):

```json
{ "sinks": [
    { "kind": "room", "room_id": "rm_fleet", "mentions": ["ag_other", "ag_test"] }
] }
```

`room_id` is core's room id (it starts with `rm_`), never the room's title.
`mentions` lists the stable agent ids the flow may mention in that room; it is
optional, and an empty list is the same as leaving it out. Both are stable ids,
the same rule as `audience.id`: a display name is refused at install and dry
run with a message naming the id to use. One flow may grant several rooms, each
once. The grant is independent of digest sinks, status, board lanes, waits and
audience targets; it grants none of those permissions. Duplicate rooms, a room
id that is not a core room id, a mention that is not an agent id or starts with
`$` (placeholders belong in grants, not in mentions) are refused at install and
dry run.

A room post appears in the room as the flow's own agent, so the grant needs an
audience of exactly one agent: `{"kind": "agent", "id": "ag_…"}`. A manifest
with a room grant and no audience, a global one or a workspace one is refused at
install and dry run, because core would refuse every post the flow makes. A
manifest listing `prefrontal/sink.room.post` in `ops` without a room grant
is invalid; a room grant needs no `ops` line, like the wait and board grants.
Core also checks that the agent is still a member of the room, and posts carry
core's per-flow, per-room rate limit. JavaScript is not statically inspected;
calling the sink for a room without a grant is refused unsent at runtime.

A notice grant authorizes [`sink.notice.send` and `sink.notice.resolve`](script.md#sending-notices-to-the-user):

```json
{ "sinks": [{ "kind": "notice", "severity_max": "attention" }] }
```

`severity_max` is required and must be `info` or `attention`; `urgent` is refused
with `notice_urgent_refused`, and unknown values or malformed grants with
`notice_grant_invalid`, before approval. Only one notice grant is allowed, with
no other fields. The flow must be authored by the same agent its
`{"kind":"agent","id":"ag_…"}` audience names; operator-owned, global,
workspace and foreign-agent flows are refused with `notice_requires_agent_flow`.
The grant is independent of other sinks and needs no `ops` line. Packages and
templates cannot carry a notice grant in v1: registration and instance creation
refuse it because they have no per-instance notice approval.

### Board lane grant

`"board": [{"agent": "SYNAPSE", "title": "Build work"}]` authorizes the flow to
maintain its own lane on each named board through `sink.board`; it does not
grant `board.read`. `agent` is a concrete name (or `$self` when the flow has an
owning Fonso, as for digest sinks) without an audience,
and must be exactly `$audience` with an audience. `$audience` without an
audience is invalid. Agent-authored flows are self-only, as for digest sinks.
Duplicate agents are refused. Every
entry needs a nonblank title of at most 56 characters, with no control
characters; a missing or blank title is `missing board lane title`. The title
is part of the hashed, approved manifest. Core creates one lane per flow per
agent board (`virtual:flow:<flow_id>`); scripts cannot pick a lane. See
[Board lanes](script.md#board-lanes) for operations, limits and refusals.

### Claim

`{ "agent": "BASAL", "source_kind": "idleness" }`. The agent must be known. Basal checks the shape, shows the claim on the card and counts a new claim as wider access on update. Agent Coordination currently ignores claims: a digest item from a claiming flow is delivered as an ordinary flow item, and no built-in handling is taken over.

### Op reference

`{ "module": "cerebellum", "op": "browser.read_page" }`. Install refuses an op that:

- is not in the catalog;
- has no `query` or `mutate` marker;
- is shell-capable: marked so in the catalog, or on basal's denylist (`ShellDenylist`, by default AFT's `bash` and basal's `codemode`, matched without regard to ASCII case);
- is a management op excluded by its module's `flow_operations` in the daemon catalog. A present list allows only the named management ops; an empty list allows none. An absent list (including on older daemons that do not relay it) is unknown, not an empty list;
- is a tool whose entry in the provider's own `tool.catalog` does not include `flow` in `modes`. Omitted `modes` means classic-only, so it does not admit flow calls;
- is a `mutate` op on a module whose events trigger the flow, unless the op cannot loop back into a trigger (the loop install rule). An op satisfies the rule when it is a management op that declares `cause_echo`, or a tool whose entry in its module's own `tool.catalog` answer declares `emits_events: false`: the module's promise that no call to the tool, with any arguments, makes it emit an event, directly or by relaying an upstream notification the call caused. Only an explicit `false` exempts; an absent field, `true`, or a tool missing from the answer is refused as before. Install reads that declaration live from the module, and only for an op this rule would otherwise refuse. If the read fails or the answer does not decode, the op is refused too, and the refusal's detail carries `"emits_events": "unreadable"` and `"retryable": true`. An op admitted by its `emits_events` declaration shows `"emits_events": false` among the card's ops, with a `loop_exempt_no_events` warning; `emits_events` is null for every other op. Otherwise the operator may override the rule (`InstallRequest::loop_override`), and the card then states that loop protection for the flow is rate limiting only.

Both per-op exclusions return `flow_op_not_served`, naming the module, op and
`surface` (`management` or `tool`) in `detail`. A management refusal also lists
the known `allowed` ops, even when the list is empty. Install, dry run (including
template replay), and package registration apply these checks. Provider metadata
is read through basal's own unscoped tool-provider route before taking a SQLite
write lock; each `role.describe` and `tool.catalog` request has a bounded timeout.
An unreadable provider catalog fails closed with `tool_contract_unreadable` and
a readable reason. These are intake checks; stored manifest bytes still parse.

Every module called through a flow-scoped route must also advertise either
`flow-scopes/v1` or `call-modes/v1`, matching the daemon's admission rule. This
module-wide check still applies when `flow_operations` is absent. Core's
The core carrier ops `board.read` and `work.unsettled` are exempt from the
flow-service declaration checks at install. Basal dispatches them with the
flow scope and the approved install stamp when flow authority is available.
Sink built-ins use their separate sink grants and never enter the manifest
`ops` check.

At run time the denylist and the catalog's shell marker are checked again before each dispatch, so an op marked shell-capable after the flow was approved is still refused.

An op reference may add `"for_target": "delegate"`, for example
`{ "module": "cerebellum", "op": "browser.click", "for_target": "delegate" }`.
The only value is `"delegate"`; absence grants a targeted read, not a targeted
mutation. Delegation is valid only with an audience, or installation returns
`for_target_requires_audience`. Core shows the marker on the approval card and
marks target scopes as delegating when any approved op has it. Basal still
enforces delegation per op. Providers must explicitly support delegation;
`flow_delegation_unsupported` is a typed, unsent refusal with no retry and no
flow-health penalty, as is `for_target_requires_delegate`.

### Facts grant

| Field | Type | Required | Default | Meaning |
|---|---|---|---|---|
| `targets` | list of agent names | yes | | Agents whose `facts()` the flow may read. Named targets must be known. A global audience may instead declare only `"$audience"`, permitting public facts of any agent id; core's unknown-agent error code and message reach the script unchanged. |
| `text` | boolean | no | `false` | Whether `private-text` fields may be read (`include: ["text"]`). |

### Model dollar caps

Grant Broca’s `llm_complete`, `llm_classify` or `llm_extract` through `ops`.
For example, grant `{"module":"broca","op":"llm_complete"}` and call it with
`ops.call("broca", "llm_complete", {demand, prompt, max_output_tokens, max_cost_usd})`.
New versions with a legacy `llm` grant are refused with `llm_grant_removed`.
Stored approvals still load, and the original manifest remains visible, but Basal ignores the retired `llm` grant and does not track its token cap.
An op tagged `llm.classify/v1`, `llm.complete/v1`, or `llm.extract/v1`
additionally requires:

```json
"model_cost_usd": {"per_run": 0.50, "usd": 5.00, "window": "1d"}
```

Both amounts are finite non-negative US dollars. `per_run` bounds each run;
`usd` bounds the flow across all versions in a **rolling** lookback of `window`
(`"1m"` through `"31d"`). These caps are shared by all tagged model tool ops.
The install card shows a dollar line with both caps. A tagged model tool grant
without these caps is refused with `model_cost_cap_required`. While providers
are enabling tags, an untagged tool whose input schema requires `max_cost_usd`
is refused at install with `model_tool_untagged`; flows cannot install an
unbudgeted model call during that transition.

The provider's tool classification is captured during version validation and
stored with the install or package version, including dry-run scratch versions.
Calls use the run's approved version's saved policy; they do not fetch
`tool.catalog` on the execution path. A new version is needed to change that
classification. Migration 42 explicitly preserves pre-existing grants as
`legacy_ordinary`, matching their previous behavior without dollar handling or
new approval cards. A genuinely missing saved policy refuses with
`tool_policy_missing`; it is never guessed or fetched during a call.

Basal journals the call and reserves dollars atomically before sending. An
omitted `max_cost_usd` becomes the smaller remaining run/window budget; a supplied
ceiling is clamped to it. Exhaustion refuses before sending with
`budget_exhausted`, identifying `model_cost_usd`. Success charges the actual
`cost_usd` (even zero). A refusal marked `no_spend` is free, and a measured
refusal charges its `cost_usd`. `cost_unknown`, `cost_unmeasured` and malformed
spend markers charge the reserved ceiling. Without a marker, known pre-model
refusals are still free.
A reported overrun can exceed the caps: Broca bounds its estimate,
not the actual bill. Unknown calls keep their reservations and are not
automatically resent. Broca does not bill twice if the same call is retried
with its durable call key.
Calls use the flow-stamped scope, and spend belongs to the flow, not its owner.
For `llm_complete`, Broca uses the stamped flow scope to select the routing
profile for flow completions, `broca.complete.basal.flow`. Set `demand: {iq, eq?}`
on routing’s 0–100 scale. Broca enforces the approved
[private-content provider grant](#private_content_providers) on that scope.

## Card fields not in the manifest

The authoring agent comes from the install request, not the manifest, so a flow cannot claim another author. Basal computes the code hash and warnings (private text together with a `mutate` op; an operator override allowing a flow to trigger itself).

## Complete example

This example is parsed, round-tripped and installed by `dispatch_manifest::documented_example_round_trips_and_installs`, so it cannot drift from the code.

<!-- manifest-example -->
```json
{
  "format": 1,
  "id": "synapse-xcom-inference-news",
  "version": 3,
  "state_epoch": 1,
  "purpose": "Walk the operator's x.com feed for inference news and send hits to Synapse.",
  "explanation": "Reads the operator's x.com feed on schedule and sends inference-news hits to Synapse, so the operator can keep up without checking the feed manually.",
  "trigger": { "schedule": { "cron": "*/30 * * * *", "tz": "Europe/Madrid", "missed": "once" } },
  "sinks": [ { "agent": "SYNAPSE", "digest_max": "piggyback", "break_through": false } ],
  "status": [ "SYNAPSE" ],
  "claims": [],
  "ops": [ { "module": "cerebellum", "op": "browser.read_page" } ],
  "facts": { "targets": [ "SYNAPSE" ], "text": false },
  "placement": "machine:studio",
  "concurrency": 1,
  "deadline": "10m"
}
```

An events trigger instead of the schedule:

```json
{ "events": [ { "module": "plexus", "name": "pull_request_review", "version": 1 } ] }
```
