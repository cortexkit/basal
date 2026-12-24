//! Which caller the production handler assigns to a route. Each test binds a
//! route through `BasalHandler::on_bind` with the admission facts a real
//! daemon would put in the bind request, reads back the caller the
//! handler will use for every request on that route, and runs `flow.*` ops
//! as that caller.

mod common;

use basal_module::caller::{CORE_MODULE, Caller, OPERATOR_MODULE};
use basal_module::ops::LOCAL_AUTHOR;
use basal_module::serve::BasalHandler;
use common::{Fixture, Options, events_manifest, fixture, install, install_approved};
use serde_json::{Value, json};
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::peer::{OperatorApp, RouteBindPeer};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

const SCRIPT: &str = "const r = await ops.call('mock', 'echo', { n: 1 }); return r.n;";
const OWNER: &str = "SYNAPSE";
const FLOW: &str = "flow-own";
/// A declared session, not evidence of an agent's identity.
const SESSION: &str = "ses-synapse-1";

/// A handler that never reaches HELLO_ACK: binding routes and deciding
/// callers need no store.
fn handler() -> BasalHandler {
    BasalHandler::new(
        Box::new(|_| unreachable!("these tests never start the module's store")),
        Box::new(|| unreachable!("these tests never start the module's hosts")),
    )
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
        .block_on(future)
}

/// A bind of `handle` to basal's management surface, from a harness whose
/// bind identity names `session`, with no principal and no scope yet.
fn bind_request(handle: RouteHandle, session: &str) -> RouteBindRequest {
    bind_with(handle, "opencode", session)
}

/// A bind like [`bind_request`], but from the named harness. The harness and
/// session can exclude a stamped app but cannot identify one.
fn bind_with(handle: RouteHandle, harness: &str, session: &str) -> RouteBindRequest {
    RouteBindRequest::new(
        handle,
        RouteTarget::ManagementSurface {
            module_id: "basal".into(),
        },
        BindIdentity::new(harness, session),
    )
}

fn app_stamp() -> RouteBindPeer {
    RouteBindPeer::new().with_operator_app(Some(OperatorApp::new("alfonso-desktop", 4242)))
}

/// The `scope_ref` core would mint for the scope a route on `channel` is
/// admitted under: a different ref for every route in these tests.
fn scope_ref_of(channel: u16) -> String {
    format!("0f3c9a7d2b1e4c6a8d5f7e9b1a3c{channel:04x}")
}

/// A session scope owned by `reserved:<owner>`, naming `agent`.
fn scope(owner: &str, agent: &str, owner_authorized: bool, scope_ref: String) -> ScopeStamp {
    ScopeStamp::new(
        Principal::Reserved {
            module_id: owner.to_owned(),
        },
        scope_ref,
        1,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.to_owned())))
    .with_owner_authorized(owner_authorized)
}

/// Binds the route through the handler and returns the caller it decides.
fn caller_of(handler: &BasalHandler, request: RouteBindRequest) -> Caller {
    let handle = request.handle;
    block_on(handler.on_bind(&request));
    handler.caller(&handle)
}

/// Binds a route the way an agent's harness gets one: principal `direct`
/// (the harness holds a daemon key), under a session scope owned by core,
/// marked owner-authorized by the daemon and naming `agent`, whose ref is
/// [`scope_ref_of`]`(channel)`. The bind identity names `session`.
fn agent_route(handler: &BasalHandler, channel: u16, agent: &str, session: &str) -> Caller {
    caller_of(
        handler,
        bind_request(RouteHandle::detached(channel, 1), session)
            .with_principal(Principal::Direct)
            .with_scope(scope(CORE_MODULE, agent, true, scope_ref_of(channel))),
    )
}

use common::{call, refused};

fn v2() -> Value {
    common::events_v2(FLOW)
}

/// Every op a flow's owning agent may call on it, refused for `caller`.
fn assert_refused_on_the_flow(f: &Fixture, caller: &Caller) {
    let cases = [
        (
            "flow.install",
            json!({ "script": SCRIPT, "manifest": v2().to_string() }),
        ),
        (
            "flow.dry_run",
            json!({ "flow_id": FLOW, "trigger": { "kind": "synthetic" } }),
        ),
        ("flow.disable", json!({ "flow_id": FLOW })),
        ("flow.enable", json!({ "flow_id": FLOW })),
    ];
    for (method, params) in cases {
        let r = call(f, caller, method, params.clone());
        assert!(
            refused(&r),
            "{method} {params} as {}: {r:?}",
            caller.label()
        );
    }
}

/// subc-protocol 0.29 added `flow_id` to a scope's attributes: core sets it
/// when a route is opened on behalf of a flow rather than the agent itself.
/// The daemon can deliver flow stamps to basal because it declares
/// `call-modes/v1`. General flow management keeps its existing agent identity;
/// diagnostics.findings separately admits the original route stamp.
#[test]
fn a_flow_id_in_the_bind_stamp_decodes_without_changing_agent_identity() {
    let stamp: ScopeStamp = serde_json::from_value(json!({
        "owner": { "kind": "reserved", "module_id": CORE_MODULE },
        "ref": "scope-with-flow",
        "scope_epoch": 1,
        "kind": "head",
        "attributes": { "agent_id": OWNER, "flow_id": "flow-123" },
        "owner_authorized": true,
    }))
    .expect("the 0.29 scope decoder accepts flow_id");
    let handler = handler();
    let caller = caller_of(
        &handler,
        bind_request(RouteHandle::detached(12, 1), SESSION)
            .with_principal(Principal::Direct)
            .with_scope(stamp),
    );

    assert_eq!(
        caller,
        Caller::Agent {
            agent_id: OWNER.into(),
            scope_ref: "scope-with-flow".into(),
            scope_kind: ScopeKind::Head,
        }
    );
}

#[test]
fn an_owner_authorized_core_scope_names_the_agent_and_its_scope() {
    let handler = handler();
    let caller = agent_route(&handler, 1, OWNER, SESSION);
    assert_eq!(
        caller,
        Caller::Agent {
            agent_id: OWNER.into(),
            scope_ref: scope_ref_of(1),
            scope_kind: ScopeKind::Head,
        }
    );

    // The agent installs as itself. Its card names it to core by the scope
    // ref the daemon stamped on its route, and carries no session: the bind
    // identity's session is the opener's own claim.
    let f = fixture("caller-agent", Options::default());
    let reply = install(&f, &caller, SCRIPT, &events_manifest(FLOW));
    let card_id = reply["card_id"].as_str().expect("card id");
    let card = f.consent.card(card_id).expect("raised");
    assert_eq!(
        card.fields["wire_author"],
        json!({ "scope": scope_ref_of(1) }),
        "{:#}",
        card.fields
    );
    assert!(
        card.fields.get("session_ref").is_none(),
        "{:#}",
        card.fields
    );
    assert!(
        !card.fields.to_string().contains(SESSION),
        "the bind session reaches the card: {:#}",
        card.fields
    );

    // Once approved, the flow is the agent's: it may disable and enable it.
    assert!(
        f.consent
            .decide(card_id, basal_host::CardDecision::Approve, "operator")
    );
    call(&f, &caller, "flow.disable", json!({ "flow_id": FLOW })).expect("the owner disables");
    call(&f, &caller, "flow.enable", json!({ "flow_id": FLOW })).expect("the owner enables");
}

#[test]
fn a_scope_owned_by_another_module_names_no_agent() {
    let handler = handler();
    // Any module may register scopes of its own, and the daemon may even
    // mark it owner-authorized, but only a scope core owns can name an
    // agent: core is the module that owns agents' sessions.
    let caller = caller_of(
        &handler,
        bind_request(RouteHandle::detached(1, 1), SESSION)
            .with_principal(Principal::Direct)
            .with_scope(scope("aft", OWNER, true, scope_ref_of(1))),
    );
    assert!(matches!(caller, Caller::Other(_)), "{caller:?}");

    let f = fixture("caller-foreign-scope", Options::default());
    install_approved(
        &f,
        &agent_route(&handler, 2, OWNER, SESSION),
        SCRIPT,
        &events_manifest(FLOW),
    );
    assert_refused_on_the_flow(&f, &caller);
}

#[test]
fn a_scope_without_owner_authorization_names_no_agent() {
    let handler = handler();
    // Core's scope, but the daemon has not marked its owner authorized to
    // set attributes such as `agent_id`, so the agent id in it is not
    // accepted as an identity.
    let caller = caller_of(
        &handler,
        bind_request(RouteHandle::detached(1, 1), SESSION)
            .with_principal(Principal::Direct)
            .with_scope(scope(CORE_MODULE, OWNER, false, scope_ref_of(1))),
    );
    assert!(matches!(caller, Caller::Other(_)), "{caller:?}");

    let f = fixture("caller-unvouched-scope", Options::default());
    install_approved(
        &f,
        &agent_route(&handler, 2, OWNER, SESSION),
        SCRIPT,
        &events_manifest(FLOW),
    );
    assert_refused_on_the_flow(&f, &caller);
}

#[test]
fn a_route_without_a_scope_is_never_an_agent() {
    let handler = handler();
    let unscoped = |channel: u16, principal: Option<Principal>| {
        let request = bind_request(RouteHandle::detached(channel, 1), SESSION);
        caller_of(
            &handler,
            match principal {
                Some(p) => request.with_principal(p),
                None => request,
            },
        )
    };

    // Only the route the daemon attests as callosum is the operator.
    assert_eq!(
        unscoped(
            9,
            Some(Principal::Reserved {
                module_id: OPERATOR_MODULE.into()
            })
        ),
        Caller::Operator
    );
    let local = unscoped(1, Some(Principal::Direct));
    assert_eq!(local, Caller::Local);
    // Even a stamp cannot upgrade a federated harness or shared channel.
    let unscoped_with = |channel: u16, harness: &str, session: &str| {
        caller_of(
            &handler,
            bind_with(RouteHandle::detached(channel, 1), harness, session)
                .with_principal(Principal::Direct)
                .with_peer(app_stamp()),
        )
    };
    for (harness, session) in [
        ("fed-phone", SESSION),
        ("fed-anything", SESSION),
        ("alfonso", "prefrontal"),
    ] {
        assert_eq!(
            unscoped_with(20, harness, session),
            Caller::Local,
            "excluded harness {harness:?} session {session:?}"
        );
    }
    // Near misses of the shared channel are still admitted: only the exact
    // harness and session pair is excluded.
    let admitted = unscoped_with(21, "alfonso", "other");
    assert_eq!(admitted, Caller::OperatorApp);
    assert_eq!(
        unscoped_with(22, "alfonso-desktop", "prefrontal"),
        Caller::OperatorApp
    );
    assert_eq!(
        unscoped(
            2,
            Some(Principal::Reserved {
                module_id: CORE_MODULE.into()
            })
        ),
        Caller::Core
    );

    // These callers cannot manage agents' flows: another module, an unverified route, a
    // route whose principal the daemon did not record, a route never bound,
    // and a route that has gone, even one an agent's scope admitted.
    let others = [
        unscoped(
            3,
            Some(Principal::Reserved {
                module_id: "aft".into(),
            }),
        ),
        unscoped(4, Some(Principal::Unverified)),
        unscoped(5, None),
        handler.caller(&RouteHandle::detached(6, 1)),
        {
            let gone = RouteHandle::detached(7, 1);
            agent_route(&handler, 7, OWNER, SESSION);
            block_on(handler.on_route_gone(&gone));
            handler.caller(&gone)
        },
    ];

    let f = fixture("caller-unscoped", Options::default());
    install_approved(
        &f,
        &agent_route(&handler, 8, OWNER, SESSION),
        SCRIPT,
        &events_manifest(FLOW),
    );
    // Neither the stamped app nor the unstamped local caller is the flow's
    // owner: dry-running it needs the attested operator.
    for caller in [&admitted, &local] {
        let r = call(
            &f,
            caller,
            "flow.dry_run",
            json!({ "flow_id": FLOW, "trigger": { "kind": "synthetic" } }),
        );
        assert!(
            matches!(&r, Err(e) if e.starts_with("operator_attestation_required")),
            "{}: {r:?}",
            caller.label()
        );
    }
    // The stamped app may disable and enable any flow. The unstamped local
    // caller gets the refusal of the Flows screens.
    for method in ["flow.disable", "flow.enable"] {
        let params = json!({ "flow_id": FLOW });
        let r = call(&f, &local, method, params.clone());
        assert!(
            matches!(&r, Err(e) if e.starts_with("operator_carrier_required")),
            "{method}: {r:?}"
        );
        let r = call(&f, &admitted, method, params).expect(method);
        assert_eq!(r["changed"], true, "{method}");
    }
    for caller in &others {
        assert!(
            matches!(caller, Caller::Other(_) | Caller::Module { .. }),
            "{caller:?}"
        );
        assert_refused_on_the_flow(&f, caller);
        let r = call(&f, caller, "flow.health", Value::Null);
        assert!(refused(&r), "flow.health as {}: {r:?}", caller.label());
    }
}

#[test]
fn a_stamped_operator_app_route_reaches_all_three_phone_ops() {
    let handler = handler();
    let admitted = caller_of(
        &handler,
        bind_with(RouteHandle::detached(1, 1), "ckdesk", "desktop-session")
            .with_principal(Principal::Direct)
            .with_peer(app_stamp()),
    );
    assert_eq!(admitted, Caller::OperatorApp);
    let f = fixture("caller-phone-admit", Options::default());
    install_approved(
        &f,
        &agent_route(&handler, 8, OWNER, SESSION),
        SCRIPT,
        &events_manifest(FLOW),
    );
    // All three phone ops succeed for the admitted desktop route.
    call(&f, &admitted, "flow.overview", json!({})).expect("overview admitted");
    call(&f, &admitted, "flow.details", json!({ "flow_id": FLOW })).expect("details admitted");
    call(&f, &admitted, "flow.uninstall", json!({ "flow_id": FLOW })).expect("uninstall admitted");
    let removed_by: Option<String> = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT removed_by FROM flows WHERE flow_id=?1",
                [FLOW],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(removed_by.as_deref(), Some("operator:local-direct"));
}

/// A stamped operator app keeps the permissions it had as a local caller.
#[test]
fn an_admitted_route_keeps_the_local_callers_rights() {
    let handler = handler();
    let admitted = caller_of(
        &handler,
        bind_with(RouteHandle::detached(1, 1), "cke2e", "basal-contract")
            .with_principal(Principal::Direct)
            .with_peer(app_stamp()),
    );
    assert_eq!(admitted, Caller::OperatorApp);
    let f = fixture("caller-admitted-local", Options::default());
    let listed = call(&f, &admitted, "flow.list", json!({})).expect("flow.list stays local");
    assert_eq!(
        listed,
        call(&f, &Caller::Local, "flow.list", json!({})).unwrap()
    );
    // Installing still goes through core's card as an unverified local caller,
    // so it is refused only for what refuses a local caller too.
    // Each caller installs into a fresh store, so neither sees the other's flow.
    let install = |name: &str, caller: &Caller| {
        let f = fixture(name, Options::default());
        call(
            &f,
            caller,
            "flow.install",
            json!({"script": SCRIPT, "manifest": events_manifest(FLOW).to_string()}),
        )
        .map(|_| ())
    };
    let local = install("caller-install-local", &Caller::Local);
    assert!(
        !local
            .as_ref()
            .is_err_and(|e| e.contains("operator_attestation_required")),
        "a local caller may ask to install: {local:?}"
    );
    assert_eq!(install("caller-install-admitted", &admitted), local);
}

#[test]
fn unstamped_ckdesk_route_is_refused_phone_ops() {
    let handler = handler();
    let caller = caller_of(
        &handler,
        bind_with(RouteHandle::detached(1, 1), "ckdesk", "desktop-session")
            .with_principal(Principal::Direct),
    );
    let f = fixture("caller-unstamped-ckdesk", Options::default());
    for (method, params) in [
        ("flow.overview", json!({})),
        ("flow.details", json!({"flow_id": FLOW})),
        ("flow.uninstall", json!({"flow_id": FLOW})),
    ] {
        let result = call(&f, &caller, method, params);
        assert!(
            matches!(&result, Err(e) if e.starts_with("operator_carrier_required:")),
            "{method} on unstamped ckdesk route: {result:?}"
        );
    }
    assert_eq!(caller, Caller::Local);

    install_approved(
        &f,
        &agent_route(&handler, 2, OWNER, SESSION),
        SCRIPT,
        &events_manifest(FLOW),
    );
    let reply = install(&f, &caller, SCRIPT, &events_manifest("flow-local"));
    let card = f
        .consent
        .card(reply["card_id"].as_str().expect("card id"))
        .expect("unverified-local install card");
    assert_eq!(card.fields["wire_author"], json!({"local":true}));
    assert_eq!(card.fields["author"], LOCAL_AUTHOR);
    assert!(card.fields.get("session_ref").is_none());

    let listed = call(&f, &caller, "flow.list", json!({})).expect("list local flows");
    let ids: Vec<_> = listed["flows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|flow| flow["flow_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["flow-local"]);
}

#[test]
fn every_phone_exclusion_is_refused_with_todays_refusal() {
    let handler = handler();
    let f = fixture("caller-phone-exclusions", Options::default());
    install_approved(
        &f,
        &agent_route(&handler, 8, OWNER, SESSION),
        SCRIPT,
        &events_manifest(FLOW),
    );
    // A stamp does not override scope, federation or the shared channel.
    // These routes keep their usual caller and refusal codes.
    let scoped = caller_of(
        &handler,
        bind_request(RouteHandle::detached(11, 1), SESSION)
            .with_principal(Principal::Direct)
            .with_scope(scope(CORE_MODULE, OWNER, true, scope_ref_of(11)))
            .with_peer(app_stamp()),
    );
    let fed_dash = caller_of(
        &handler,
        bind_with(RouteHandle::detached(13, 1), "fed-phone", SESSION)
            .with_principal(Principal::Direct)
            .with_peer(app_stamp()),
    );
    let shared = caller_of(
        &handler,
        bind_with(RouteHandle::detached(14, 1), "alfonso", "prefrontal")
            .with_principal(Principal::Direct)
            .with_peer(app_stamp()),
    );
    let reserved = caller_of(
        &handler,
        bind_request(RouteHandle::detached(15, 1), SESSION).with_principal(Principal::Reserved {
            module_id: "aft".into(),
        }),
    );
    let unverified = caller_of(
        &handler,
        bind_request(RouteHandle::detached(16, 1), SESSION).with_principal(Principal::Unverified),
    );
    assert!(matches!(scoped, Caller::Agent { .. }), "{scoped:?}");
    assert_eq!(fed_dash, Caller::Local);
    assert_eq!(shared, Caller::Local);
    assert!(matches!(reserved, Caller::Module { .. }), "{reserved:?}");
    assert!(matches!(unverified, Caller::Other(_)), "{unverified:?}");
    for caller in [&scoped, &fed_dash, &shared, &reserved, &unverified] {
        let expected = if *caller == Caller::Local {
            "operator_carrier_required"
        } else {
            "not_permitted"
        };
        for method in ["flow.overview", "flow.details", "flow.uninstall"] {
            let r = call(&f, caller, method, json!({ "flow_id": FLOW }));
            assert!(
                matches!(&r, Err(e) if e.starts_with(expected)),
                "{method} as {}: {r:?}, want {expected}",
                caller.label()
            );
        }
    }
}

#[test]
fn an_agent_cannot_act_on_a_flow_it_does_not_own() {
    let handler = handler();
    let owner = agent_route(&handler, 1, OWNER, SESSION);
    let other = agent_route(&handler, 2, "ALF", "ses-alf-1");
    assert_eq!(
        other,
        Caller::Agent {
            agent_id: "ALF".into(),
            scope_ref: scope_ref_of(2),
            scope_kind: ScopeKind::Head,
        }
    );

    let f = fixture("caller-not-owner", Options::default());
    install_approved(&f, &owner, SCRIPT, &events_manifest(FLOW));

    // A vouched agent is still only itself: SYNAPSE's flow is not ALF's.
    assert_refused_on_the_flow(&f, &other);
    let record = f.module.rt.flow(FLOW).expect("flow").expect("exists");
    assert!(record.enabled, "ALF's refused disable changed nothing");

    // The same ops as the owner, on its own route, are allowed.
    call(
        &f,
        &owner,
        "flow.dry_run",
        json!({ "flow_id": FLOW, "trigger": { "kind": "synthetic" } }),
    )
    .expect("the owner dry-runs its flow");
    call(&f, &owner, "flow.disable", json!({ "flow_id": FLOW })).expect("the owner disables");
    let r = call(&f, &other, "flow.enable", json!({ "flow_id": FLOW }));
    assert!(refused(&r), "ALF enabling SYNAPSE's disabled flow: {r:?}");
    call(&f, &owner, "flow.enable", json!({ "flow_id": FLOW })).expect("the owner enables");
}
