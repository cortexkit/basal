# Basal contract rig

`script/flows-rig.sh` builds and runs this test-only stack on an isolated macOS
daemon. It never deploys the fixture binaries. The contract driver hires a
project head with `agent.hire` through the rig's Callosum operator stub. The
script verifies that Entorhinal reports bound approval for the exact project
folder before the driver attempts the hire. The rig enables Entorhinal's root
records so Prefrontal's live `resolve` reply includes that approval; enabling
the records does not approve any root.

`ckdev-broca-carrier` is supervised as `broca` **only in the rig**. It accepts
Prefrontal's first plan-bearing note and records a terminal fixture receipt;
it does not run a model. From the daemon-stamped head bind on that send it
gets the session, scope reference and epoch. The carrier, not the driver,
opens the real scoped routes to exercise Basal and Prefrontal. Its supervisor
launch nonce and the head selector stay inside the carrier. Codemode still
asks real Prefrontal to open and close its own run scope.

The mismatched-residence check calls `agent.create` from the hired head's
scope. An unscoped call stops at Prefrontal's session-scope check and cannot
test the separate `identity_conflict` refusal. The case that checks whether a
flow is refused when it writes another agent's digest or status is reported as
**not run** if Prefrontal refuses its second recipient's setup with
`session_scope_required`: the existing head's scope cannot register a different
session as that recipient. Other recipient setup failures still fail the case.

The carrier's `rig.head_call` operation accepts only the contract driver's
unscoped Direct bind with a matching test-only fixture token. The macOS launcher
creates a fresh owner-only token file in the isolated runtime for each test
invocation and removes it on exit or rig teardown. It is not a production
credential and is never printed. The full rig launcher is macOS-only; Windows
must not use a mode-bit-only imitation of this launcher.

The runner discovery fixture is Prefrontal's exact
`test-vectors/broca-one-harness-1203/role-describe-serves.json` from revision
`167cb3be4abd96a3417f6905755dc265e40b0ce5`. The first-note and baseline
responses follow its stand-in in
`crates/prefrontal-core-module/tests/e2e/common/host_rig.rs` and the recorded
`test-vectors/broca-head-send-v1/serve-path` receipts.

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
