# Basal contract rig

`script/flows-rig.sh` builds and runs this test-only stack on an isolated macOS
daemon. It never deploys the fixture binaries. The contract driver hires a
project head with `agent.hire` through the rig's Callosum operator stub. The
script verifies that Entorhinal reports bound approval for the exact project
folder before the driver attempts the hire. The rig enables Entorhinal's root
records so Prefrontal's live `resolve` reply includes that approval; enabling
the records does not approve any root.

**The rig must never open a real operator confirmation.** Its `ckdev-subc`
is built from Subconscious's `ck-subc-under-test` target with `test-support`,
not copied from production. `start` checks the placed file before starting it:
the offline `--build-info` probe must respond to the test target's
`SUBC_TEST_UPGRADE_FORMAT_3` switch. A daemon that fails this check must be
rebuilt and placed again.

Standalone `start` and the temporary daemon used by `config` load an empty
`runtime/operator-script`. `test` requires a stopped rig and starts a fresh
daemon with one `approve` line for the new project's registration and one for
each presence-required approval in the selected suite. Assigning the new,
agentless project to its first workspace does not prompt. SUBC reads the script
at startup and answers `unavailable` once its lines are used; it does not fall
back to Touch ID. The launcher checks the exact folder prompt before the driver
starts. Afterwards it checks that the only additional entries in
`results/<stamp>/operator-events.jsonl` are the expected card prompts and
approved results. Declines do not prompt or consume a script line.

The Cingulate pin serves `consent/v1` with `card-presence/v1` and
`card-no-answer/v1` and admits the reserved Basal and Prefrontal requesters.
The Callosum stub still lists and reads cards and forwards declines. An approval
that requires presence instead uses the direct route stamped by the test daemon's
`SUBC_TEST_OPERATOR_APP_HARNESS`. Cingulate invokes local confirmation on that
route; no device is paired, and the driver never reports user presence itself.
Local confirmation uses Cingulate's fixed prompt rather than per-card titles.
The checker pairs each prompt in order with the evidence of the exact card ID,
choice and verified presence in the contract report.

The test daemon takes `--config-store-root` inside the rig's `config/` directory
and runs with `SUBC_TEST_CONFIG_GATE=1`. This gives its config store a disposable
key instead of using a native keychain. Basal reads its default install policy
from this daemon without a settings override. The rig build of ck-basal also
opts into retained run journal evidence; a staged production ck-basal cannot
enable it, so the board.read evidence and crash cases are reported as not run.
The generated rig daemon config matches production by listing Basal in
`flow_scope_authority_owners`, which permits installed-flow scopes but does not
grant authority to publish agent run scopes.

## Isolated message bus

The rig builds `ck-bus`, `ck-nats-server` and the patched Go `ck-nats-engine`
from Subconscious `22ef7ec20620073b8118971508b42c4d3d07460e`, then places all
three under `ckdev-` names. The supervised module IDs remain `ckbus` and
`nats-server`, as production requires. The wrapper receives the renamed engine
explicitly. NATS listens only on `127.0.0.1:8792`; its unauthenticated
monitoring listener is also loopback-only, on port 8793. Its configuration,
operator JWT, resolver and JetStream files live under
`data/cortexkit/nats-server/`; ck-bus's own store is under
`data/cortexkit/ckbus/`. Neither production's bus nor its ports are used.

`config` first starts a temporary daemon with a bus-free config. Inside that
same live-vault window it reads or mints exactly three bus signing roots:
`signing:ck-bus-operator-signer:1`, `signing:ck-bus-sysaccount:1` and
`signing:ck-bus-account:1`. Existing keys on a reused rig root are read and
left unchanged. It grants only `reserved:ckbus` read and sign on those exact
records, then generates trust and writes the final config with both bus
modules. `ckdev-bus-trust` generates the operator root in memory, drives the
pinned ck-bus `install-plan`/`install-apply` ceremony, and discards the root
without writing or printing its private half. No real account credential,
native keychain, paired device or external hub is needed or consulted. The rig
has no federation configuration.

ck-bus creates its shipped streams and the `m_basal` and `m_prefrontal`
consumers automatically. Basal and Prefrontal attach with their existing
reserved module identities and call `ckbus.credential` over daemon-attested
routes; there is no module credential file to copy. Startup waits for healthy
`nats-server` and `ckbus` before returning so Prefrontal can load its
revoked-install snapshot through the event consumer before the contract begins.
Run `config` again after placing a rig built before the bus was added.

At pinned Prefrontal `167cb3be4a`, `commit_flow_sink_inner` files flow digests as
inbox items and explicitly mints no wake fire. The legacy `fire_id` reply field
now names that inbox item. The sinks and crash cases therefore check the exact
digest receipt and journal entry, not `wake.fires_list`; the old two fire-list
assertions were removed rather than treating an empty list as a defect.

The board.read case first attempts one `board.post` on the hired head's own
scope through the carrier. If Prefrontal accepts it, a separate case requires
the returned page to contain that head's populated board. If Prefrontal refuses
the write, only that populated-board case is not run, with the refusal as its
reason. The main case still requires a well-formed page (including an empty
one), its exact approved stamp and audience, and a fulfilled journal entry.

`ckdev-broca-carrier` is supervised as `broca` **only in the rig**. It accepts
Prefrontal's first plan-bearing note and records a terminal fixture receipt;
it does not run a model. From the daemon-stamped head bind on that send it
gets the session, scope reference and epoch. The carrier, not the driver,
opens the real scoped routes to exercise Basal and Prefrontal. Its supervisor
launch nonce and the head selector stay inside the carrier. Codemode still
asks real Prefrontal to open and close its own run scope.

The first flow list must contain only automatic copies for `swe-head`, the
built-in software engineering persona used for the rig hire. This includes
`board-tidy`. The rig does not test mismatched residence via
`agent.create`: Prefrontal refuses that operation under a Broca-carried head
scope before it can check the residence. The case that checks whether a
flow is refused when it writes another agent's digest or status is reported as
**not run** if Prefrontal refuses its second recipient's setup with
`session_scope_required`: the existing head's scope cannot register a different
session as that recipient. Other recipient setup failures still fail the case.

Package approval uses the local card ID returned by Basal to find the provider
ID in Basal's store. The rig reads and answers that exact Cingulate card and
waits for the committed decision in Basal. Pinning, activation, unpinning, and
revocation are reported as **not run** if Prefrontal returns
`carrier_op_not_permitted` on the primary board or persona flush prerequisite.
The rig does not invent a primary board scope to get past that admission check.

The carrier's `rig.head_call` operation accepts only the contract driver's
unscoped Direct bind with a matching test-only fixture token. The macOS launcher
creates a fresh owner-only token file in the isolated runtime for each test
invocation and removes it on exit or rig teardown. It is not a production
credential and is never printed. The full rig launcher is macOS-only; Windows
must not use a mode-bit-only imitation of this launcher.

The runner discovery fixture is Prefrontal's exact
`test-vectors/broca-one-harness-1203/role-describe-serves.json` from revision
`167cb3be4abd96a3417f6905755dc265e40b0ce5`. With `head_selection` advertised,
Prefrontal's creating `session.send` carries the model in `plan.model`, not a
top-level `model`, as in `test-vectors/broca-head-import-v1/session.send.first_owner.request.json`.
The carrier returns a terminal `result` with `state: finished`, a `run_id`,
`reason: completed`, and the first send's baseline, following the recorded
`test-vectors/broca-head-send-v1/serve-path/05-status-a-completed.reply.json`.
Prefrontal accepts this completed receipt as admission of the note without
requiring a model turn.

`ckdev-routing-standin` is the rig daemon's only `routing/v1` capability
provider. Prefrontal discovers it by capability, not by module ID or vault
grant. It answers only `route.head_choices` for the Broca hire with the rig's
fixed `openai/gpt-6-luna` offer, without variants. It does not read a catalog,
credentials or prices, and it does not select or run models. Ordinary head
sends in this rig have no scenario routing pool, and the Broca carrier records
the send without consulting routing.

The request and required reply fields come from Prefrontal's pinned
`crates/prefrontal-base/src/agent_hire/head_choices.rs` (the
`head_choices_pins_harness_filter_and_model_variant_wire` test). The same
revision's `crates/prefrontal-base/src/routing_target.rs` defines provider
discovery, and `crates/prefrontal-core-module/src/scenario_routing.rs` defines
when a head send needs `route.select`.

`ckdev-repo-standin` is a separate `tool-provider/v1` fixture. Prefrontal needs
a catalog with `code.read/v1` to compose the head's plan before sending the
first note; the optional compaction warning does not prevent composition.
The provider offers only `read` in its default and `head` catalogs. It returns
the embedded text of `fixture.txt` and refuses all other paths without opening
any file. It has no shell, edits, or access to the project checkout.

The fixture follows Prefrontal's pinned
`crates/prefrontal-core-module/tests/e2e/common/host_rig.rs`: the `role.describe`
and `tool.catalog` dispatch at lines 2340–2358, the catalog and digest replies
at lines 2101–2189, and the text response at lines 2395–2401. The pinned
`tests/e2e/broca_fetch_plan_e2e.rs` uses a separate repository fixture alongside
its Broca stand-in.
