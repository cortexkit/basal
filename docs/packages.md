# Flow packages and instances

A flow package is a flow version that is registered once, approved once, and run as one instance per agent. prefrontal decides which agents run which packages: a persona pins packages by exact version, and core reconciles each agent's instances when its persona changes. basal stores packages, validates them, and runs instances. Flows installed with `flow.install`, including global flows that reach several agents, are unchanged.

This document is the contract between basal and prefrontal. Its test vectors (fixed inputs with the exact outputs they must produce) are pinned in basal's tests, and core may pin them too.

Shapes use the notation of [`ops.md`](ops.md).

## `board-tidy`

The [`board-tidy` package](../templates/board-tidy/manifest.json) is pinned by
an agent's persona. It reads that agent's board and unsettled deliveries
every five minutes, with one catch-up run after downtime. It reminds the
agent about stale work, overdue ETAs, ended waits, user waits with no filed
ask, completed lanes, and deliveries awaiting review or settlement. It also
reports overdue waits on the agent through `board.waits_on_me`, without reading
the waiting agents' boards. It never writes to a board. Each instance keeps
its own reminder state, so a new instance may remind the agent once about
work that is already overdue.

## Package manifests

A package manifest is a flow manifest ([`manifest.md`](manifest.md)) with three additional rules:

- `id` is the package id. It must be at most 46 bytes, so that the instance flow id below fits the 63-byte flow id limit. `version` is the package version.
- Every agent field names `$self` and nothing else: `sinks[].agent`, `status[]`, `claims[].agent` and `facts.targets[]`. `$self` stands for the agent an instance runs as. `$` is outside the agent-name alphabet, so `$self` can never be a real agent's name.
- A package reaches only its own agent. Since 0.1.5, an ordinary flow with an owning Fonso may also use `$self`; an install without one is refused. An ordinary flow that must reach other agents may request a workspace or global audience regardless of its author; global reach requires approval on core's card.

New package versions require `explanation` (1–1500 Unicode scalar values), shown
as **What it does** on the approval card. They also require `changes` (1–600
scalars), shown as **What changed**, if an earlier version of the same package
name is stored in any state. Without stored history, the note is optional and
the card has no **What changed** section. Both fields are
nonblank plain text, allow newlines but no other controls, and follow the
[manifest intake rules](manifest.md#approval-explanations). Stored versions
without these fields remain readable; the code-hash vector below retains its
original bytes.

The code hash is the ordinary code hash ([`manifest.md`](manifest.md)), taken over the exact manifest bytes, `$self` included. So one hash, and one approval, covers every instance of a package version.

Code-hash test vector: the script `"// package script bytes\n"` and the manifest

```json
{"format":1,"id":"dark-wake","version":4,"purpose":"Nudge this agent when its session goes quiet.","trigger":{"schedule":{"interval":"15m"}},"sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"],"facts":{"targets":["$self"]}}
```

(exactly those bytes, with no trailing newline) have the code hash `443a9c90ca55ba548bfb2fc5b496916ac46e96605be0b2be9469de40bd09743c`.

## Instances

An instance is a flow whose id is derived from its package and its agent's stable `agent_id` (the `agent_…` id core assigns), never the agent's name, which can change:

```
instance flow id = <package> "_" <first 16 lowercase hex characters of h>
h = BLAKE3("basal-instance-id-v1\0" || u64_le(len package) || package || u64_le(len agent_id) || agent_id)
```

Both lengths are byte lengths. Renaming an agent leaves its instances, and their state, where they are.

| Package | `agent_id` | Instance flow id |
|---|---|---|
| `dark-wake` | `agent_47120287c700722b` | `dark-wake_d04794834aa77fe7` |
| `dark-wake` | `agent_d1e7002e2c9b9f43` | `dark-wake_4dc17caa47226d32` |
| `ci-watch` | `agent_47120287c700722b` | `ci-watch_461d8a6c652aa677` |

`flow.install` refuses any flow id that ends in `_` followed by exactly 16 lowercase hex characters (`flow_id_reserved`), so an ordinary flow can never take an instance's id.

The id doesn't depend on the package version. So an instance keeps its `kv`, rate windows and schedule across upgrades, the same way a flow keeps them across versions. Each agent's instance has its own state, so one agent's instance can't read or exhaust another's.

An instance's owner is its agent's `agent_id`. It acts only as that agent:
- The manifest's `$self` resolves to that `agent_id` when matching event headers or authorizing calls, and sink calls carry that id.
- The script receives the agent in its activation input as `self: {"agent_id": "<agent_id>"}`, recorded in the journal like `trigger`.
- Core registers the instance's flow scope under the instance flow id, with that agent as owner, as for any agent-owned flow.

## package.register

Caller: the operator, prefrontal, or an admitted reserved module
(`reserved:magic-context` or `reserved:plexus`). The first registration records the caller as the
package owner. A reserved caller cannot register, ensure, or remove another
module's package. The operator can register a new version without taking over
ownership, and prefrontal can ensure or remove operator-owned packages.

Params:
```json
{"script":"string","manifest":"string","persona?":"object"}
```

Reply:
```json
{"package":"string","version":"integer","code_hash":"string","new":"boolean","persona?":"object"}
```

The package id and version come from the manifest. The manifest is validated as for `flow.install`, plus the package rules above. The one exception is the known-agent check, which runs when an instance is created. Registering the same bytes again answers `new: false`. A registered package version never changes.

Refusals, beyond `flow.install`'s manifest refusals:
- `package_names_agent`: an agent field names something other than `$self`.
- `package_id_too_long`: the id is over 46 bytes.
- `package_version_conflict`: the id and version are already registered with a different code hash.

Basal owns approval of package versions. Registration normally files a card;
an eligible [persona version](#persona-approval) is approved without one. See
[`package.register` in ops.md](ops.md#packageregister) for the approval and card
fields in the reply.

### Catalog install card

Entorhinal obtains Basal's [install review](ops.md#catalog_consumercheck) for
the catalog's approval card. Reviewing a package does not register it or
approve any runnable copies. Basal reads the approved catalog install target
to learn which flows are installed; `package.register` does not accept catalog
metadata or proof.

Basal reads the install target at startup and when the account bus KV marker
`catalog.install` in `entorhinal.changes` changes or the watch reconnects. The
marker only prompts a fresh read from Entorhinal. One extra read 30 seconds
after startup covers rebuilds that follow Basal's registration if the watch
isn't available yet. The separate `catalog.status_watch` feed reports changes
to pinned-version status, not new install generations.

A ready generation is a proposal. Basal installs or updates the flow packages
it includes, including dependencies, before acknowledging it. A ready omission
by itself does not uninstall a package or detach its running copies and template
instances.

An active generation was acknowledged before, so Basal has normally committed
it. If Basal's store went back to an earlier copy since, for example after an
update was undone, the active generation can name packages or versions that the
store lacks. When no generation is ready and the active one's `consumers` list
includes `basal`, Basal installs them from it, without acknowledging it a second
time.

An active generation can omit Basal's flow packages if it was built while
Basal was down. If the generation's recorded `consumers` list does not include
`basal`, Basal ignores omissions from that generation, even after the startup
hold. An empty list means no consumer was required and also prevents detach.
This does not block a valid ready proposal or delay revocation of a pinned
version.

If the active generation required `basal`, or its consumer list is unknown
(missing or malformed), Basal checks the active and ready flow packages
against its local installs on each refresh. It detaches a package only if
neither the active generation nor any listed ready generation includes it.
An omission in the first 120 seconds after the catalog consumer starts is held
until a fresh read at the end of that window. If a newer generation restores
the package before the recheck, Basal leaves it installed.

Detach ends live template instances and detaches parameterless copies,
deferring copy detach for frozen or archived agents. An eligible active
generation with an empty closure can remove all installed flow packages not
protected by a ready generation. A missing active generation or an unreadable
active or ready closure prevents detaching on that refresh. The same omission
rules apply to degraded active generations; revoked pins take effect
immediately.

### Persona approval

`package.register` and `flow.instance.ensure` accept an optional `persona`
object. It names the persona that pins the version and the provenance of its
pinned files:

```json
{"id":"docs","digest":"<64 lowercase hex digits>","source":{"kind":"module","module":"magic-context"},"title":"Docs Helper"}
```

`id` is 1–64 bytes of `[a-z0-9_.-]`. A `module` source must match the reserved
caller stamped by the daemon (for example, `reserved:magic-context`); a
`{"kind":"person"}` source is accepted only from prefrontal. A
`{"kind":"catalog","catalog_install_id":"…","publisher":"…"}` source cannot
yet be verified, and a `{"kind":"agent","agent_id":"agent_…"}` source requires
a card per version. The module, install id, and publisher strings are 1–64
bytes of `[A-Za-z0-9_.:-]`.

`title` is optional display text from the persona declaration: 1–64 Unicode
characters, without control characters or leading or trailing whitespace.
An invalid title is refused with `invalid_params`. The title is not part of
persona identity or approval. Each register or ensure that applies the binding
sets its current title; omitting `title` from a supplied persona clears the
stored title. Replaying an ensure generation does not update it.

A version can be approved without a card when its source is accepted, the
manifest is within the bound, its grants have not grown, and no card for the
version is being sent, may already have been sent, or has been decided. A
version can be bound to several personas, but approval is per version. Basal
reports approval kind `persona` for a persona-approved version. Adding a
binding to an already approved version does not change its approval kind or
file another card. Re-presenting the same persona id keeps the stored binding,
including its digest and source. A title-only change updates the display text
without changing approval, widening grants, or advancing instance generations.
A declined or revoked version is not reopened.
Ensure never files a card; if the version still needs approval, use
registration to file it.

#### The persona bound

Ordinary manifest validation still applies. To qualify for persona approval:

- The package is not parameterized or a template. Template packages take the
  card path.
- Every granted op resolves. No op is a model tool, and there is no
  `model_cost_usd` or op with `for_target`.
- There are no `net`, `fs.write`, `fs.read`, `git.read`, `private_content_providers`,
  `claims`, `destinations`, or `facts` grants. Empty grant objects and lists
  count as absent.
- There is no room sink and no `break_through: true`. Every Digest recipient
  and every `board`, `status`, and `board_read` target is `$self`. A Wait sink
  has no recipient.
- There is no `audience`, and `max_targets` stays at its default.

On activation, the only bound rule Basal re-checks is whether every granted op
still resolves. If the catalog cannot be read, the run waits. If an op no
longer resolves, Basal closes approval for that version and cancels runs
pinned to it with `persona_bound_violation`; this does not disable the
instances or file a card. Restoring the op does not reopen the approval;
register a new version. **The model-tool restriction is not re-checked on
activation.** Runs use the version's stored tool policy, as with card
approval, so adding a model-tool tag later does not hold the version.

#### Growth asks for approval again

Basal compares a version with the newest earlier approved version, regardless
of approval kind. Adding an op, changing an existing op from Query to Mutate,
adding a sink kind, raising an existing Digest cap (`silent` < `piggyback` <
`wake`), or adding entries to `board`, `status`, or `board_read` requires a
card. Adding the first Digest sink counts only as adding a sink. If the earlier
approval has no recorded op kinds, a retained op that is Mutate now counts as
growth. If no earlier version is approved, there is no growth baseline.

#### Turning off a persona's package

The operator can call [`flow.persona.switch`](ops.md#flowpersonaswitch) for a
bound `(package, persona_id)` pair. The off setting survives restarts and
version changes under the same pair. An instance with a persona named by
`flow.instance.ensure` follows only that pair. An ensure without a persona
keeps the instance's stored persona only if it pins the requested version.
Instances without a named persona follow all bindings for their version: they
are paused only if the version has at least one binding and all are off. A
switch pause also pauses the schedule and prevents enabling the instance. It
does not overwrite an existing disable. An agent can
still record its own disable while off; switching back on does not lift that
disable or reopen removed instances.

Registration defers an unsent card only while every persona that pins the
version is off. Switching on restores instances disabled solely by the switch
that are no longer held and sweeps the pair's pending versions for deferred
cards. Repeating on also runs the sweep,
so it can resume after a restart without creating a second card for a version.

## package.get

Caller: prefrontal only.

Params:
```json
{"package":"string","version":"integer"}
```

Reply:
```json
{"package":"string","version":"integer","script":"string","manifest":"string","code_hash":"string","state_epoch":"integer","instance_state_epochs?":{"instance-flow-id":"integer"}}
```

This returns the exact registered bytes, so core can render the package card from them and check the code hash itself. Refusal: `package_unknown`.

`state_epoch` is the requested version's declared stored-value layout: an optional
manifest integer from 1 to 2147483647, default 1, included in the hashed bytes.
`instance_state_epochs` maps every retained instance flow id to the epoch its
`kv` currently belongs to. It includes removed/ended/expired instances with
retained state, and is omitted when there are no instances. Core compares this
map to the declaration and renders "Before you update: This update clears what
copies of the old version have stored." when they differ. Approving the version approves the reset;
there is no separate reset card.

Each instance resets independently at its first admitted run with a differing
epoch: only its `kv` is cleared, and the new epoch and run admission commit in
one transaction after older runs finish. Approval alone resets nothing. A
rollback to a different epoch resets again; equality, not ordering, is the rule.
Token/rate windows, schedule positions, event receipts/backlog, deduplication,
journals and decision cards are never reset. Existing state records epoch 1.
`flow.list` and `flow.health` expose each instance's recorded `state_epoch`;
health also reports `last_state_reset_at` (RFC 3339 UTC or null). A flow or
template `flow.dry_run` always returns boolean `state_reset`, true when that
flow or any template instance has a recorded epoch different from the selected
version, false otherwise. Dry run changes no real state. See [ops](ops.md).

## Ordering: the generation

Core can lose a route while a call is still running inside basal, then send a newer call for the same package and agent on a new route. The two calls may then finish in either order. So every `flow.instance.ensure` and `flow.instance.remove` carries a `generation`: an integer that core assigns, that strictly increases for each (package, `agent_id`) pair, and that survives core restarts. basal stores the generation of the last call it applied to the pair, in the same transaction as the call's change, and decides each call by it:

- **Higher than stored:** the call applies.
- **Equal:** the call is a resend. Nothing changes, and basal answers the same reply as the first time. An equal generation that arrives with a different operation or version is a caller error, and is refused with `generation_conflict`.
- **Lower:** the call is stale. Nothing changes, and basal refuses it with `generation_stale`, with the stored generation in the refusal detail as `current`. Core treats that as superseded, not as failure.

For catalog packages, `generation_conflict` compares only the operation. A
first-use decline is the exception to replay and stale-generation handling:
see [Catalog packages](#catalog-packages) below.

A `flow.instance.remove` for a pair with no instance still records its generation, so a stale `flow.instance.ensure` arriving after it can't create the instance.

## flow.instance.ensure

Caller: prefrontal or an admitted reserved module. The daemon must attest the
caller as that module, not as an agent or a flow.
[Package ownership](#packageregister) still applies.

Params:
```json
{"package":"string","version":"integer","agent_id":"string","generation":"integer","persona?":"object"}
```

Reply:
```json
{"flow_id":"string","generation":"integer","new":"boolean","previous_version":"integer|null","persona?":"object"}
```

The call makes the agent's instance of the package run the given version:
- **Absent:** it creates the instance. `new` is true and `previous_version` is null.
- **Present:** it points the instance at the given version and returns the version it replaced.
- **Removed:** it clears the removed mark, so the instance runs again with the state it kept.
- **Enable state:** disables by the operator, owning agent or runtime stay as
  they are. An instance moving under an off persona is paused; moving out from
  under an off persona lifts only a disable caused by that switch. An instance
  that moved in from another computer and still waits for approval here returns
  to the enable state it had there, whichever approved version the call names.

A newer generation with the same version returns `new: false` and
`previous_version` equal to that version. A newly attached persona can still
pause the instance if the pair is off.

Basal checks that the version is approved before creating or updating an
instance. Runs already admitted stay pinned to the version they were admitted
with, so an upgrade needs no drain.

Refusals:
- `generation_stale` and `generation_conflict`: see above.
- `not_found`: that version isn't registered.
- `version_pending`, `version_not_approved`, and `version_revoked`: the version
  isn't currently approved. See [ops.md](ops.md#flowinstantiate).
- `agent_unknown`: core's agent list answered and has no agent with that `agent_id`.
- `agent_registry_unavailable`, with detail `{"retryable":true}`: core's agent list could not be read (core restarting, a timeout, an unreadable reply). It says nothing about the agent; resend the same generation.

A refused call records no generation.

### Catalog packages

Only prefrontal, the agent-management module, may ensure catalog copies. The
daemon must attest that caller. Use the Basal package id and omit both `version`
and `persona`. `require_covered` is an optional boolean for catalog copies
only; sending it on a non-catalog ensure returns `invalid_request`.

```json
{"package":"string","agent_id":"string","generation":"integer","require_covered?":"boolean"}
```

The reply always has the copy's derived `flow_id`, the request's `generation`,
and a `state`. The other fields are flat and omitted when absent:

| State | Other field | Meaning |
| --- | --- | --- |
| `pending` | `card_id` | A first-use card is reserved for the agent named by `agent_id`. No copy can run yet. |
| `ensured` | `version`, `approval` when covered, `params` when applicable | The copy is authorized at this version. |
| `declined` | `card_id` | The first-use card was declined. No copy can run. |
| `not_installed` | — | The flow is not in the local catalog install closure. |

Every state records the generation of a new ensure. If an ensure answered
`not_installed`, use a higher generation after the flow is installed. Approval
does not change a cached `pending` reply: use a higher generation to see
`ensured`. A first-use decline is returned for the generation that reserved
the card and for lower ensure generations. A higher generation after the
decline requests a fresh card. When the catalog install approval covers the
copy, it serves without a separate card and the reply includes
`"approval":{"kind":"catalog_install"}`. The approval covers a copy whose grants
stay within [the persona bound](#the-persona-bound), and whose only ops that
change something (declared `mutate`) belong to `prefrontal`. A changing op of any
other module needs the copy's own card. If an
earlier version of Basal served such a copy without a card, the copy keeps the
version that it runs, and the next version asks. Otherwise, omitting `require_covered`
or sending `false` keeps the normal first-use card behavior.

If a first-use attempt can no longer be approved, Basal ends it, revokes what
the vault may have prepared for it, and files a new one by itself. This happens
when Basal stopped while it was asking the vault, when the vault's reply got
lost, or when Approvals didn't confirm the card before the vault's prepared
statements expired.
`flow_copy_changed` then reports `pending` with the new `card_id`. Repeating the
old generation still returns its stored reply with the old card id. While the
vault can't be reached at all, the same attempt waits and asks it again.

A card that carries statements of the vault ends with them, after a day. While the copy still
wants the version, Basal reserves the next attempt in the same commit, for a
first use and for an update. So there is always exactly one open card, and the
copy stays `pending`, with the new card id. No attempts pile up while the
computer is off.

While the agent is being moved or is archived, a card that ends gets no
successor, and an approval has no effect. When the move is aborted or the agent
is restored on this computer, Basal files one new card for each copy that still
wants the installed version, unless the person declined the last one. A first use
that Basal had to refuse gets a new card then only if another version was
installed meanwhile. After a decline, Basal
announces the decline of a first use, which it held back until now:
`flow_copy_changed` reports `declined`, and so does a repeat of the ensure. It
also looks for such copies at each start.
If the Catalog has gone back to the version that the copy runs, Basal withdraws
the open card for the update instead.

With `require_covered: true`, a covered or already serving copy returns the
same `ensured` reply it normally would, including its `seq` and any resolved
settings in `params`. A previously consumed generation replays an `ensured`
reply unchanged; a generation that would replay another state instead returns
`generation_conflict`. With a new generation, if the copy needs to be served
but is not covered, Basal refuses with `catalog_copy_not_covered`. Its `detail`
includes `package` (the Basal package id), `version` (when installed), and the
first applicable `reason` in this order:

| Reason | Meaning |
| --- | --- |
| `not_installed` | No catalog version is installed. |
| `revoked` | The installed or previously approved version has been revoked. |
| `secrets` | The installed manifest declares secrets. |
| `connect_ref` | The install carries a connection reference selected at install time. |
| `bound` | The flow is not limited to the agent's own scope, or it has an op outside `prefrontal` that its module declares as `mutate`. |
| `template` | The template settings cannot be resolved by ensure (`package_has_params` without the flag). |

This refusal creates no intent, card, event, or catalog-use report. It leaves
any already pending card and intent in place. The same generation can be
retried, with or without the flag.

Catalog ensure refuses `invalid_params` naming `version` or `persona` when
either is sent. A registered non-catalog package still requires `version`.
Without the flag, while the package is installed, revocation of the installed
or approved version is refused with `version_revoked` on a new ensure. A first-use copy
that needs a provider secret is refused with `connect_ref_required` until the
install target can supply the connection reference. `instance_id_conflict`
means the derived id is occupied by an unrelated flow or package. Basal checks
agent resolution first. Refusals record no generation or card.

## flow.instance.remove

Caller: prefrontal or an admitted reserved module. The daemon must attest the
caller as that module, not as an agent or a flow.
[Package ownership](#packageregister) still applies.

Params:
```json
{"package":"string","agent_id":"string","generation":"integer"}
```

Reply:
```json
{"flow_id":"string","generation":"integer","removed":"boolean"}
```

The call marks the instance removed. No new run of a removed instance is admitted, and a run already admitted ends at its next activation. The instance's enable state is left as it is. Nothing is deleted: its `kv`, journal and audit stay, and a later `flow.instance.ensure` clears the mark and the same instance runs again with its state. `removed` is false when the instance doesn't exist or is already removed. Refusals: `generation_stale` and `generation_conflict`.

### Revoking an instance version

For a revoked package or template version, core sends `flow.install_revoked` once
per instance flow id, with its version and code hash. Basal verifies each hint
with a single status read. Once recorded, revocation blocks every later
host-call attempt on that instance/version, including built-ins and local `kv`.
The next call is refused with `version_revoked` and ends the run; health reports
that kind without counting it towards auto-disable. Calls authorized before the
revocation was recorded may still be sent and settle; none is authorized after.
Retries pass the fence again, and unknown mutation outcomes still require
reconciliation. The instance's enable switch, state and history remain unchanged.
The existing per-activation check covers instances core did not notify, without
idle revocation polling.

## flow.instantiate

The agent-facing [`flow.instantiate`](templates.md#flowinstantiate) creates
instances of packages with bounded parameters. One agent may run several
instances with different values, so those instance ids include the canonical
values and use a different prefix in the hash input. A persona copy keeps the
persona instance id above even when `flow.instance.ensure` uses
[default template settings](templates.md#instances) to set its schedule, or its
agent [gave it other values](templates.md#values-of-an-ensured-copy).
