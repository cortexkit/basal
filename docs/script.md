# How a flow script runs

## Authenticated HTTP without exposing a key

```js
const response = await net.fetch('https://api.github.com/repos/example/project/issues', {
  method: 'GET',
  secret: 'github-key'
});
```

`secret` is the entry's `name` in the approved manifest's `secrets`, or its
`provider` if the entry declares one. For example, use `secret: 'github'` for
`"provider": "github"`. A `credential` entry uses its `name` in the script and
keeps its Sign-ins & keys id in the manifest. Catalog flows use `provider` only.
The script never receives the key. Basal checks the declaration, URL (scheme,
host, port and whole-segment path prefix) and method before contacting claustrum.
An undeclared reference gives `secret_not_declared`; a target or method outside
the declaration gives `secret_out_of_scope`. Ordinary network grants still apply.
A script cannot set `Authorization`, cookies or other protected headers itself.

Basal calls `claustrum secret.use` as the flow's host, forwarding the daemon's
complete live scope stamp unchanged. When the
request has a nonempty query, basal passes it to the vault as `target.query`,
exactly as sent and without the `?`, for the token scope. For an empty or absent
query, basal omits `target.query`. The query is not part of the manifest's
`target.path` match. A scope that is not ready gives `no_flow_scope`, just like
ordinary operations: basal retries a not-ready scope for up to 60 s before
refusing. The call remains provably
unsent, and the run's deadline also bounds the wait.
An epoch change gives `scope_changed` and follows ordinary scope-change retry
handling. An otherwise ready stamp with missing identity attributes gives
`secret_scope_missing`; a version/hash/flow or owner mismatch gives
`secret_scope_mismatch`, before any vault call. Basal injects only a
released API key into `Authorization: Bearer …` or a safe `header:<Name>`.
Body/query locations give `secret_location_unsupported`; logins cannot be used
through fetch. Authenticated fetches return redirects without following them:
a redirect is a new authorization decision and never receives the released key.

If the vault is still applying queued grant revocations, it returns
`grant_revocations_pending` without releasing a key. Basal waits and retries
with the same bounded backoff as `store_error`. If the run's deadline expires
while the fetch is waiting to retry, Basal stops the run and records the fetch
as rejected without sending it, keeping the vault's code. Apart from
`grant_revocations_pending` and `store_error`, vault refusal codes are final
and reach `error.code` and `error.data.code` without provider detail or retries,
even if the vault labels them `transient`. For a catalog flow, `needs_connect`
means the provider must be connected and `approval_required` means the vault
grant still needs approval.
Both reject the fetch; Basal does not file an approval card for them.

`not_found` means the automation could not use the saved key for this request.
It can mean a missing permission (including one that was manually revoked), a
missing key, or a target or method the permission does not cover. Check the
request and its permission; the code does not establish that the key was deleted
or replaced. `credential_replaced` is distinct: the saved key was replaced.
If access is wanted again for a Fonso-written automation, submit a higher version
for approval rather than resubmitting the same version. For a Catalog-managed
automation, the version comes from the Catalog, not the Fonso. If the run fails
with either code, its owner gets a [notice](ops.md#health-and-owner-notices) at the
first failure.
Vault store/transport failures defer with bounded backoff; route readiness
follows the ordinary scope rules. No error text
contains released material. The journal freezes the public request and a
`[secret]` credential placeholder, not the injected header. Completed replay
serves its recorded response without a vault call. An unresolved request follows
the usual query-versus-mutation recovery rules and must pass authorization again.

Before delivery or journaling, response header names, values and body are
scrubbed for exact key bytes, standard/base64url (padded or unpadded), and
fully or selectively percent-encoded forms. A key inside a larger base64-encoded
payload causes the whole encoded run to be replaced. Matches become
`{{ck-secret:github-key}}`. This is a backstop, not permission to send a key to
another target. Both capture and live dry runs capture the fetch with its secret
name and never call `secret.use` or send authenticated HTTP.

Secret fetches accept only these script headers: `Accept`, `Content-Type`,
`If-None-Match` and `If-Modified-Since` (case-insensitive). Other headers,
PHP-normalized query/form `_method` names, top-level JSON `_method` keys in any
letter case, and every `multipart/*` body give `secret_request_unsafe` before the
vault is contacted. JSON media types require valid JSON bodies. Parameter-name
normalization percent-decodes, turns `+` into a space, and maps spaces, dots and
unmatched `[` characters to underscores.

An HTTP 206 query reply gives `secret_partial_response`. If an effect may have
occurred, the reply keeps its status and safe headers with `body: null` and
`body_error: "secret_partial_response"` instead of a refusal. `Content-Range` on
a 200 reply is ordinary metadata, not a partial-response refusal.
Response `Content-Length`, `ETag`, `Digest`, `Content-MD5` and `Content-Range`
are never delivered on secret fetches. Ordinary fetches are unchanged.

After exact substitution, a bounded residual-echo check decodes JSON escapes,
ASCII-bearing HTML entities/numeric references, repeated percent/form encodings and
base64 at every alignment (including ASCII whitespace and literal `\n` wraps), comparing
complete keys case-insensitively in ASCII. An unsafe or unscannable body becomes
`body: null` with `body_error: "secret_echoed"`. Unsafe headers are dropped,
whether their name or value carries the echo, with a generic
`headers_error: "secret_echoed"`; header names are never included in that error.
Partial key substrings are not matched. Only maximal printable-ASCII runs from
decoded base64 are considered for further normalization. The normalization
depth cap, response-wide 8 MiB work budget and separate limits on branches/states
in the selective escape search fail closed rather than returning unscanned data.

Basal best-effort zero-fills the decoded vault key, the injected header value
and owned vault reply string values after use. This does not clear every copy:
HTTP/TLS transport buffers, allocator copies and redaction/normalization workspaces are
not guaranteed to be zeroed.

A flow script runs in `ck-basal-worker`, a separate process that confines
itself before it reads anything from basal. The script reaches the world only
through host calls: `sink.*`, `facts`, `ops.call`, `kv` and
the built-ins. basal checks each one against the approved manifest, in the
parent process, and journals it there. This page documents install and dry-run
warnings, module-event triggers, module calls for a target agent and the digest
item shape, then two deliberate limits of the script runtime and public facts
across a global audience.

For model work, call Broca through `ops.call` after granting the op and a
[`model_cost_usd` cap](manifest.md#model-dollar-caps). For example:

```js
const answer = await ops.call("broca", "llm_complete", {
  demand: {iq: 50}, prompt, max_output_tokens: 200, max_cost_usd: 0.10,
});
```

## Size limits for one run

Active runs record calls in an append-only run log. Remote intent is durable
before dispatch; acknowledgements and terminal results are backed by a durable
log prefix or a committed SQLite transaction. After a crash, execution resumes
from that prefix. Clock values, random values and kv reads beyond it may differ
when re-executed; no external effect depended on those unsynced values. The log
sets the limits:

- **One call's arguments:** at most 256 KiB. A larger argument is refused as
  a journaled rejection before it is parsed.
- **One call's result:** at most 512 KiB. A larger result is recorded as a
  rejection with code `result_too_large` before anything parses it. Page reads
  that can grow, and keep each page well under the cap.
- **One run's journal:** at most 16 MiB across all its calls. A call that would
  pass it fails the run.
- **Calls:** at most 10,000 per run.

Run summaries are kept for 90 days. Successful runs keep a summary and result
only, not call arguments, prepared requests, replies or cached event bodies.
Failed, engine-mismatch and cancelled runs keep full call detail until the run
itself ages out. Runs still in progress or awaiting reconciliation are never
pruned. Any open call, reservation, decision or unacknowledged completion also
protects its run from pruning. After those obligations clear, terminal runs can
age out normally. Code snapshots are shared across runs and freed with their
last retained run. These limits apply to every flow and template on this basal;
codemode keeps its separate 24-hour run retention.

## Install and dry-run warnings

Flow installs and dry runs report `protected_root` when an `fs.read`,
`fs.write`, `git.read` or template parameter `under` root lies in a folder an
operating system protects. The warning does not refuse the flow. It carries the
manifest `field`, the original `path`, and `protections`: one entry per
operating system whose protection covers the path, each with `os`, the
protected `folder` and its `effect`. Its `text` gives one plain line per entry.
A flow can run on any operating system, so both rules below are checked on
every host:

- **macOS** (`"os": "macos"`): `~/Desktop`, `~/Documents`, `~/Downloads` and
  each volume under `/Volumes/` (removable and network volumes; a root at
  `/Volumes` itself is reported as `/Volumes/*`, every volume). The first
  access asks the operator for permission.
- **Windows** (`"os": "windows"`): `~/Documents`, `~/Favorites`, `~/Music`,
  `~/Pictures` and `~/Videos`, in any letter case, the profile folders that
  Controlled Folder Access protects by default. Writes under them are blocked
  while the operator has Controlled Folder Access on.
- **Linux** has no general per-folder protection, so no entry names it.

A root written with `~` gets the same warning on every host; an absolute root
matches when it lies in the home folder of the host running basal, so its
warning can differ between hosts. Paths are compared lexically (`.` is dropped
and `..` collapsed): symlinks are not resolved and the folders need not exist.

## Revocation during a run

Core pushes `flow.install_revoked` when it revokes an approved version. Basal
verifies the hint with one status read before recording it. After that record,
every later host-call attempt on the run's pinned version is refused with typed
`version_revoked`, and the run ends even if the script would catch the rejection.
This includes ops (including model tools), sinks, facts, built-ins, clock/random reads and
local `kv`: local effects are still effects of the revoked code.

Calls authorized before the revocation was recorded may still be sent and settle;
none is authorized after. Retries are checked again, and an earlier mutation
whose outcome is unknown follows the normal reconciliation rules. Health reports
the failed run's `version_revoked` kind without counting it towards auto-disable.
Template and package instances retain their enable switches. The existing
per-activation status check catches missed pushes; basal never polls for
revocations while idle.

## Module-event triggers

The bus subject is `ck.<account>.event.<module>.<name>.v<N>`. The naming
contract also permits one trailing reader token, for example
`ck.<account>.event.aft.late_result_ready.v1.basal`. A subject with any reader
token never triggers a flow. Basal acknowledges notices addressed to other
modules without decoding their bodies; its own control notices are handled
separately from flow event-body fetching.

A flow may declare both module events and a schedule. They admit separate runs of the same flow, still one at a time. Each run sees its own `trigger.kind`: `"event"` for an event and `"schedule"` for a timer fire. The schedule fires normally even if events arrived; it is not an inactivity timer.

An event-triggered script receives `trigger` in this shape:

```json
{
  "kind": "event",
  "event": {
    "module": "plexus",
    "name": "github_pr_changed",
    "version": 1,
    "event_key": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "headers": { "kind": "github_pr_changed", "repo": "owner/repo", "pr": "42" },
    "body": { "action": "opened" }
  }
}
```

Before sending any script to the worker, basal calls the source's `events_get`
query on **that flow's scoped route**, with `{event_key, event_name, version}`.
Basal always sends the integer version from the notice (`1` or `2` for Plexus),
although Plexus defaults to v1 when callers omit it. It hashes
the exact UTF-8 bytes of the returned body string with SHA-256 and requires
that hash and the reply's bare lowercase-hex digest to equal the notice's
digest. Only a notice's `sha256:` prefix is normalized; uppercase and other
spellings are refused. The verified body bytes are journaled before the body
is parsed as JSON and passed to the script. Replay reads those bytes and
never calls the source again.

An invisible or unknown body fails the run as `event_not_visible`; changed
bytes or inconsistent digests fail it as `event_body_mismatch`. Other source
refusals retain their code as the failure kind. An unavailable source defers
the preamble with durable exponential backoff until the run's deadline. No
script instruction runs before a body has been verified.

Plexus v2 notices use `ck.<acct>.event.plexus.<event_name>.v2`. Their
`Nats-Msg-Id` is `<event_key>.v2`, while the required `event_key` header carries
the bare fetch key. Basal refuses a missing header or mismatched transport id
as malformed; it never fetches using the suffixed transport id. An event that
belongs to several projects is announced once for each, with the same subject,
body, digest and `event_key` header but another `project` header. The further
notices have the ids `<event_key>.v2.<project>`. A flow that accepts more than one of
them runs once. Version 1 is announced for one project only, so a trigger that filters
by `project` needs version 2. The v2 digest
covers exactly the stored JCS body string, which `events_get` returns unchanged.
An old row without a v2 envelope fails a v2 fetch as `event_not_visible`, with
no fallback to v1.

The v2 body has `kind` (`issue`, `pull_request`, `ci_job`, `ci_run` or `release`),
`event_key`, lowercase `repo`, `action`, `actor_logins` and `actor_unknown`, plus
the fields defined for that kind. Every defined field is always present;
unknown values are JSON `null`, never omitted. Scripts can therefore distinguish
unknown values without testing for absent properties. V1 bodies keep their
existing shape.

For a capture-mode dry run, supply the complete synthetic `{event: {...}}`
value above as the `flow.dry_run` request's `trigger`. The supplied `body` is
already a JSON value, not stored text; it is delivered without a live body
lookup or any other live call. When a synthetic event payload omits `kind`, basal adds `"kind": "event"`, matching a live event run.
If the publisher declares a body schema for that module, event name, and version, Basal checks the sample body before running. A mismatch returns `trigger_body_invalid` with the first failing path as a JSON Pointer. Basal uses JSON Schema draft 2020-12 with same-document fragment references only, and does not assert formats such as `email`. If Basal cannot compile the schema, the dry run continues with a warning that names the event and explains why validation was skipped. Real event deliveries are not checked against the schema.

Synthetic dry-run triggers exercise script logic, not live notice admission. Optional `trigger.events[].match` filters skip
non-matching notices before any run, body lookup, receipt or backlog entry, and
count skips in `filtered_out` health. Patterns use only `*` (including across
`/`); `repo` compares ASCII-case-insensitively, other headers exactly, and every
filtered header must be present and non-empty. See [manifest filters](manifest.md#trigger).
Optional literal `trigger.events[].max_age` limits (1 minute to 7 days) skip
stale notices before admission or rate accounting and count `stale_dropped`
alongside `filtered_out` in health. They use the transport publish time, not a
body timestamp; scripts may retain their own body-age checks. Missing publish
times remain subject to the first-approval cutoff (`skipped_before_install`),
not the age filter.
Headers are publisher hints, **not authority**: a publisher may label wrongly.
A filter only reduces cost; scripts must still check the verified body before
deciding what to do. It never grants access to an otherwise invisible body.

## Module catalog readiness

Before each `ops.call(module, op, args)`, basal checks the live catalog. An op
missing from a catalogued provider is a final `denied`, as is a shell-capable
op. A provider missing from the current catalog is different: the module may
be restarting, so basal journals a provably unsent deferral with
`provider_not_catalogued`. If the catalog cannot be read or decoded, the
deferral reason is `catalog_unavailable` instead.

Both readiness reasons retry authorization with durable exponential backoff
until the provider returns or the run deadline expires. Waiting does not spend
the flow's dispatch budget or advance its failing-run count. At the deadline,
the call settles as a typed unsent rejection with its last readiness code; the
expired run counts as one deadline failure, like other deferred calls. These
rules also apply to targeted calls made with `{for: "agent"}` as the fourth
argument. Install intake and ordinary dry runs still refuse an op they cannot
resolve. They report catalog unavailability rather than claiming that an
uncatalogued provider removed the op. An install treats an event the same way:
while its module isn't listed or has never registered, the refusal is
`install_refused` and asks to try again once the module is there, not
`event_not_declared`. The check of a Catalog package is then repeated later instead
of refusing the package.

## Module calls for a target agent

`ops.call(module, op, args)` uses the flow's own daemon scope. A manifest with
an audience may instead call `ops.call(module, op, args, {for: "agent"})`.
The options object contains only `for`, a nonempty agent name or stable id.
The target is journaled separately from the provider's arguments; the provider
receives `args` unchanged on that agent's core-owned scope. Targeted queries
read as the agent; mutations require the op's own `for_target: "delegate"`
grant. See [the manifest rules](manifest.md#audience) for limits and refusals.

Call tools installed in Cerebellum with `ops.call("cerebellum", "<tool>", args)`
and declare each tool in the manifest's `ops` grants.

There is no script-triggered lazy fetch of `trigger.event.body`: basal resolves
it before the script starts, on the flow scope. A script that explicitly calls
a granted body resolver such as `events_get` can use the same fourth argument
as any other module query.

## Resolving board waits

`sink.wait.resolve(outcome, note?)` resolves open waits on the install owner's
board whose `wait.ref` names this flow (`flow:<flow_id>`). It requires the exact
targetless manifest grant `"sinks": [{"kind":"wait"}]`; it grants no digest or
board-lane writes. `outcome` is `"met"` or `"failed"`. The optional note is at most
500 UTF-8 bytes with no control characters. Scripts cannot supply an agent,
flow identity, version, code hash, or receipt key.

```js
return await sink.wait.resolve('met', 'CI is green');
// => { resolved: 2, replayed: false }
```

Basal journals the approved install stamp and outcome before sending
`sink.wait_resolve` through its daemon-attested core carrier. A retry reuses the
receipt key and frozen request; core returns the original count with
`replayed: true`. Resolving no open waits succeeds with `resolved: 0`. Core must
advertise `flow-wait-resolve/v1`; otherwise the call is refused unsent with
`wait_resolve_unsupported`. No `flow-scopes/v1` capability is needed. Missing
grants are refused unsent with `sink_wait_not_granted` at runtime; manifest ops
listing `prefrontal/sink.wait_resolve` without the grant fail install.

Core's `sink_store_failed` refusal is retryable with the same receipt until the
run deadline. Invalid input, receipt conflicts, principal/installation/hash or
grant refusals, and expired instances are terminal rejections visible to the
script. Capture and live dry runs only record that the flow would resolve its
waits; neither sends a resolution. Resolving a wait does not unblock the board
item: its owner must update the item. Core owns the consent card's `Waits` fact
(“Can mark your board waits on this flow as met or failed”) and the terminal wait
markers, including `ended_without_resolving` when a flow ends without resolving.

## Posting to a room

`sink.room.post(room_id, text, {mentions})` posts one message to a room the
manifest grants. The room is named by core's room id, and `mentions` is an
optional array of at most 32 stable agent ids the grant approves for that room:

```js
const { room_id, seq, replayed } = await sink.room.post(
  'rm_fleet', 'Boat spend: $12\nDaily total', { mentions: ['ag_other'] });
```

The post appears in the room as the flow's own agent, attributed to the flow.
`text` is 1 to 2000 UTF-8 bytes with no control characters other than newline.
A post may never mention all members: text containing `@all` (in any case) is
refused unsent, and there is no way to ask for an urgent post. Scripts cannot
supply the author, the flow identity, version or code hash, or the receipt key.
The reply is core's `{room_id, seq, replayed}`, where `seq` is the sequence
number of the room event the post created.

Grant rooms with `"sinks": [{"kind":"room","room_id":"rm_fleet","mentions":["ag_other"]}]`,
and only in a flow whose audience is exactly one agent, as
[the manifest rules](manifest.md#sink-grant) describe. Basal journals the
approved install stamp, room, text and mentions before sending
`sink.room.post` through its daemon-attested core carrier, and uses the
journal's `bk1-…` idempotency key as `receipt_key`. A retry, including one after
a crash before the reply was recorded, reuses the frozen request and that key;
core answers a recorded key with `replayed: true` and the original `seq`
instead of posting twice. Core must advertise `flow-room-post/v1`; without it,
a post is refused unsent with `room_post_unsupported`.

Refusals reach the script as `error.data.code`:

- `sink_flow_not_installed`, `sink_flow_hash_mismatch` and `sink_principal_refused`:
  the install or the carrier is not what core approved.
- `room_post_requires_agent_flow`, `room_author_not_member`, `room_not_granted`
  and `room_mention_not_granted`: core's own checks of the audience, membership
  and grant, which basal also makes before sending.
- `room_not_found` and `room_closed`: the room is gone or adjourned.
- `text_invalid`, `room_all_mention_refused`, `receipt_mismatch` and
  `sink_item_invalid`: the post itself is not something core accepts.
- `room_post_rate_limited`: core allows 4 posts per rolling hour and 24 per day
  for each flow and room. It is a final refusal, not a queue: the call fails
  with `error.data.detail.retry_after_ms`, and a refused post is never sent
  again automatically. A flow that wants to post again after the window must
  make a new call, in a later run.

For every sink, basal defers `sink_store_failed` with bounded backoff under the
same receipt, up to the run deadline, because core refused the call before
recording the receipt. A lost grant or an expired call records the typed unsent
refusal. Capture and live dry runs record that the flow would post, with the
room and any mentions, and never send the post.

## Sending notices to the user

An approved flow with a notice grant can send, update and resolve its own keyed
notices. The audience must be the flow's author agent. Grant
`{"kind":"notice","severity_max":"attention"}` (or `"info"`) in `sinks`:

```js
const sent = await sink.notice.send({
  title: 'Nightly build failed on main',
  body: 'The release build stopped at the link step.',
  severity: 'attention',
  key: 'build:main',
});
await sink.notice.resolve({ key: 'build:main', resolution: 'The next build passed.' });
```

`key` is required for both operations: 1–128 ASCII letters, digits or `._:-`.
It belongs to this flow, not to its author or any other flow. Sending again with
the same key updates or reopens that notice. `title` is a non-empty string;
`severity` is `info` or `attention`, no higher than the approved cap. Flows can
never send `urgent`. `body` and `resolution` are optional; omitted fields stay
omitted on the wire. Only the fields shown for each operation are accepted.
Core validates all other content and target rules, and applies the author's
shared notice budget and severity demotion. Results return unchanged from core.

Basal freezes the approved install stamp and arguments before dispatching over
its attested `reserved:basal` carrier. It supplies the call's journaled receipt
as `clientId`, which scripts cannot choose. A retry reuses that receipt; core
returns the first successful reply rather than sending another notice or
charging the budget again. Send and resolve calls have distinct receipts.

Refusals expose core's code as `error.code` (also `error.data.code`), including
`notice_not_granted`, `notice_urgent_refused`, `notice_severity_above_grant`,
`sink_flow_not_installed` and `sink_flow_hash_mismatch`. Malformed script
arguments are refused unsent with `sink_item_invalid`. Only `sink_store_failed`
is deferred with bounded backoff; all other core refusals are final. If core's
live catalog lacks `flow-notice/v1`, the call is refused unsent with
`notice_unsupported`. Capture and live dry runs read that same capability and
capture the notice calls, never sending them.

## Board lanes

`sink.board` writes only the flow's own lane on an agent's board:

```js
const { lane_id, item_id } = await sink.board.append('SYNAPSE', 'Review the build');
await sink.board.setState('SYNAPSE', item_id, 'active');
await sink.board.setState('SYNAPSE', item_id, 'done');
await sink.board.retire('SYNAPSE');
```

Grant boards in the hashed manifest with
`"board": [{"agent": "SYNAPSE", "title": "Build work"}]`. Without an audience,
`agent` is a concrete agent name. Core also accepts `$self`, but basal admits
it only in templates and packages, as for every sink; it resolves to the
instance owner's stable id. An ordinary agent-authored flow may name only its
own agent, and that name keeps [meaning the owner](manifest.md#agent-fields) after a rename. With an audience, the grant must use
`$audience`, and each call supplies a concrete recipient; core checks current
audience membership. Duplicate agents, missing or blank titles, titles over 56
characters, and control characters in titles are refused at install and dry run.

There is one lane per flow per agent board, `virtual:flow:<flow_id>`, titled
from the approved manifest. Scripts cannot choose a lane or edit another flow's
items. `append` returns `{lane_id, item_id}`. `setState` accepts `pending`,
`active`, `done`, or `blocked`. Its optional `wait` is allowed only for `blocked`
and follows the board's wait rules (`{on, ref?}`), enforced by core: `pm:`
references are refused, and `item:` and `peer:` references must name something
that exists. Core refuses an invalid wait with `sink_board_wait_invalid`.
`retire` removes the flow's lane. Update and retire replies pass core's JSON
object through. Core enforces text, item and lane caps and returns the typed
refusals below when a cap is reached.

Basal checks the target grant before dispatch; an ungranted target is provably
unsent and rejected with `sink_board_target_not_granted`. Board writes use the
stamped receipt-key contract: `{stamp:{flow_id,flow_version,code_hash}, agent,
receipt_key, operation}`. Basal resolves the recipient and its grant names to
stable agent ids in one registry traversal, freezes the
stamp and operation before sending, and uses the journal's `bk1-…` idempotency
key as `receipt_key` (nonempty, at most 256 bytes, no control characters). Core
dedupes by sink, flow and receipt key, so a replay returns the original result.
Digest and status still use their older envelopes, not this board contract.
Dry runs capture board calls without sending, including in live-read mode.

Final rejections retain their core code: `sink_board_target_not_granted`,
`sink_board_item_not_owned`, `sink_board_wait_invalid`, `sink_board_text_cap`,
`sink_board_item_cap`, `sink_board_lane_cap`, `sink_board_lane_missing`,
`sink_item_invalid`, `sink_input_conflict`, `sink_flow_not_installed`,
`sink_flow_hash_mismatch`, `sink_principal_refused`, and
`sink_target_not_in_audience`. Catch them as `error.data.code`, like digest
refusals. `sink_store_failed` and `sink_audience_unavailable` defer the call
with bounded backoff and the same receipt key, up to the run deadline; expiry
records the typed unsent refusal. `sink_audience_check_required` is logged as a
core wiring error and rejected finally, never retried as a readiness problem.

A failed `agent.list` read is not evidence that the target is ungranted. Basal
defers that provably unsent call as `sink_board_target_unavailable`, using the
same durable backoff and run-deadline bound as the retryable core refusals.
An answered registry read without the target or its grant remains the final
`sink_board_target_not_granted` refusal. After resolving successfully, basal
journals the stable target id before sending and does not resolve it again on
replay.

## Digest items

Sink signatures are unchanged by an install audience:
`sink.digest(agent, item, action, options)` and `sink.status(agent, value)`. With no
audience, the recipient must be listed statically in `sinks[].agent` or
`status[]`. With an audience, the corresponding manifest entry is `$audience`,
and the script supplies a concrete recipient on every write. For example:

```json
{"audience":{"kind":"workspace","id":"my-workspace"},"sinks":[{"agent":"$audience","digest_max":"piggyback"}],"status":["$audience"]}
```

These are manifest fields, not a complete manifest. Basal checks the requested
sink kind is declared; prefrontal checks whether the recipient is inside
the approved audience at delivery time. A refusal such as
`sink_target_not_in_audience` reaches the script unchanged, so it can catch the
rejection. Membership is not cached at install or decided by the script.

`self` holds `{agent_id}` only in a template or package instance. In every other
flow it is null, so a script that reads `self.agent_id` ends with a `TypeError`,
and only in a run that has something to send. Name the recipient's agent id
there. The `flow` tool's install reply points out such a script.

A placeholder is never a recipient. When a digest, digest withdrawal, status,
board or facts call names `$audience`, or any other `$`-prefixed name that basal
did not resolve (`$self` outside a template or package instance), basal refuses
it before sending with `sink_target_placeholder` and the message `"<name>" is a
manifest placeholder; pass the recipient's agent id`, where `<name>` is the name
the script passed (for example `$audience`); for an agent audience the message
also names the approved agent id. The refusal is journaled as an
unsent local rejection like other manifest refusals, and capture dry runs
refuse the call the same way, so a preview catches the mistake.

Any author may request a workspace or global audience through `flow.install`;
the requester does not grant that reach. Core allows self installs by default,
asks for workspace installs by default (configurable), and always asks for
global installs. Basal never accepts a policy approval for global reach, even
at startup recovery: that audience needs core's card answer.

`sink.digest(agent, item, action, options)` delivers `item` to the agent's digest
through prefrontal, which validates it strictly. `action` is `silent`,
`piggyback` or `wake`; the manifest's `digest_max` is the approved cap. The item has
these four fields. `data` and `links` may be omitted, and then default to
empty. Core refuses a missing `title` or `body`, or any field not listed
here, with `sink_item_invalid`, and the refusal names the field.

The options object may contain `replace_key`. It must be a string of 1 to
200 UTF-8 bytes with no control characters; otherwise basal refuses the call
before dispatch with `invalid_arguments`. Basal sends it as the top-level
`replace_key` field beside `item`, and journals it with the core request. Basal
only sends the field when the current prefrontal catalog advertises
`flow-digest-replace-key/v1`. If it does not, basal refuses the call before
dispatch with `digest_replace_key_unsupported`, which a script may catch and
then retry without the key. Basal never silently drops a supplied key. The
replacement behavior belongs to core: within one flow, a write with the same
key replaces that agent's earlier undelivered item; after delivery, the next
write starts fresh.

Basal adds the flow's title to a digest as `flow_title` when prefrontal's
catalog advertises `flow-digest-title/v1`, so the reader sees a name instead of
the flow's id. A shipped reminder or watch can use its instance title for a
digest addressed privately to its owner. Broadcasts use only the manifest's
title, if present. A flow without a title sends no such field.

A flow may withdraw that pending item without replacing it with a placeholder:
`await sink.digest.withdraw(agent, { replace_key })`. It uses the same digest
sink grant and the same 1-to-200-byte, no-control-character key validation as a
write. Basal journals the request before sending it and requires core's
`flow-digest-withdraw/v1` catalog capability; without it, the call is refused
unsent with `digest_withdraw_unsupported`, which a script may catch and handle
with a silent empty replacement. The core reply's `disposition` is `withdrawn`,
`already_delivered` or `not_found`; all three are successful outcomes.
A withdrawal has no item or action. It uses the same `sink.digest` wire
operation and digest grant as a write.

```js
try {
  await sink.digest.withdraw('BASAL', { replace_key: 'nightly-ci:123' });
} catch (e) {
  if (e.data.code !== 'digest_withdraw_unsupported') throw e;
  await sink.digest('BASAL', { title: '0 items', body: 'Nothing is outstanding.' }, 'silent', {
    replace_key: 'nightly-ci:123',
  });
}
```

The item fields are:

| Field | Type | Limit |
| --- | --- | --- |
| `title` | string | at most 200 characters |
| `body` | string | at most 4,096 bytes |
| `data` | object, optional, default `{}` | 8,192 bytes as canonical JSON |
| `links` | array, optional, default `[]` | 8 entries |

Title and body must not both be empty.

A link is either `{ kind: 'url', url: 'https://…' }`, an HTTPS URL with a
host, or `{ kind: 'work', id: 'wi_…' }`. The whole item may be at most 16,384
bytes as canonical JSON.

```js
const item = {
  title: 'basal nightly CI: failure',
  body: 'Commit 0123abc, started 2026-10-09T03:17:00Z.',
  data: { run_id: 123 },
  links: [{ kind: 'url', url: 'https://github.com/cortexkit/basal/actions/runs/123' }],
};
try {
  await sink.digest('BASAL', item, 'wake', { replace_key: 'nightly-ci:123' });
} catch (e) {
  if (e.data.code !== 'digest_replace_key_unsupported') throw e;
  await sink.digest('BASAL', item, 'wake');
}
```

## The script body is not a syntactic boundary

basal places the script text inside an async function before evaluating it
(`crates/basal-worker/src/engine.rs`, the `(async function () { ... })`
wrapper). That wrapper is built by joining text. A script can close the
function early and put statements outside it. Those statements run when the
source is evaluated, just before the flow function starts.

They gain nothing. They run in the same confined worker, under the same
lockdown, memory budget and JavaScript CPU budget as the rest of the script.
Any host call they make is checked and journaled like any other. The code
hash, and so the consent card, covers the script's exact text, so the
approved code is exactly what runs. Treat the wrapper as a convenience for
`await` and `return`, not as a sandbox boundary.

## A script can make its failure look like a stack overflow

QuickJS reports call-stack exhaustion as a plain `RangeError` with the message
`Maximum call stack size exceeded`. It has no flag that says the engine raised
it. So when a run ends with an uncaught `RangeError` carrying exactly that
message, basal reports the run as having exhausted its stack budget, whether
the engine raised it or the script threw it itself.

Only that label is affected. The memory and CPU budgets are detected from
signals inside the worker that no script can produce: the allocator refusing
an allocation, and the thread's CPU clock. A script therefore can't fake
either of those. A script that throws the stack message only misreports why
its own run failed.

## Public facts across a global audience

A global flow may declare `facts: {"targets": ["$audience"]}` to call
`facts(agent, {fields: ['activity']})` for board owners discovered at run time.
Core selects fact groups by `fields`; `include` accepts only `text`, which opts
into private-text fields and is refused under this grant.
Activity values such as `activity.last_activity_at` are Fact envelopes: inspect
`status` before using `value`. An `unknown` status is not evidence of activity.

This facts form is global-only and cannot grant private text (`text: true`) or
mix named targets with `$audience`. Workspace and agent audiences cannot use it
until core can check facts membership. Named facts targets retain their existing
static grants. Basal permits a global public-facts call for any agent id to be
sent to core; core's refusal for an unknown agent reaches the script unchanged.
