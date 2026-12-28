use std::sync::Arc;

use basal_host::{
    CallClass, CallRequest, CompletionSink, DecisionAnswer, DecisionKind, DecisionPath, Dispatched,
    Host, MockCatalog, TransportError, consent::InstallKind, flow_install_keys,
    transport::WireError,
};
use basal_proto::CallKind;
use rusqlite::types::Value as SqlValue;
use serde_json::Value;

use super::super::{
    AGENT, ATTEMPT, KINDS, PROVIDER, Row, VERSION, answer, old_id, open, set, snapshot,
    without_startup_bookkeeping,
};
use super::{NOW, assert_unchanged, fixtures, retire_and_repeat};
use crate::codemode::store::running_runs;
use crate::decisions::{self, Answered, CardState};
use crate::packages::{PackageReconciler, instance_id};
use crate::restore_at_rest::{
    interrupted::tests::dump_entire_store, programs_tests::simulate_release,
    retire_requests::decisions_tests::replay,
};
use crate::{Clock, Config, NoHooks, Runtime, Store, agent_move, cards};
use fixtures::{FIRST_USE_PACKAGE, LOCAL_PROGRAM, RESTART_AGENT, saved_first_use_reply};

const MOVE_CUT: &str = "000000000000000000000000000000ab";

struct NoTransport;

impl Host for NoTransport {
    fn classify(&self, _: &CallKind) -> CallClass {
        panic!("a flow call was classified")
    }

    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("a flow call was dispatched")
    }

    fn now_ms(&self) -> f64 {
        panic!("a flow read the clock")
    }

    fn random(&self) -> f64 {
        panic!("a flow requested randomness")
    }

    fn attach(&self, _: Arc<dyn CompletionSink>) {}

    fn refusal_committed(&self, _: &CallRequest, _: &basal_host::flow_refusal::FlowRefusal) {
        panic!("a refusal was sent")
    }

    fn secret_revoke(&self, _: Value) -> Result<Value, WireError> {
        panic!("a vault revocation was sent")
    }

    fn flow_install_key_status(
        &self,
        _: &flow_install_keys::Identity,
    ) -> Result<flow_install_keys::Status, WireError> {
        panic!("the vault was asked about a copied wait")
    }
}

#[test]
fn composite_retirement_without_review_stays_silent_before_new_requests() {
    let (fixture, store) = fixtures::copied(false, false);
    let path = DecisionPath::Consent(PROVIDER.into());
    let replies = copied_decision_replies(&store, &path);
    let original_outbox = snapshot(&store, "outbox");
    assert!(original_outbox.iter().any(|row| {
        row["kind"] == super::text("secret.revoke_flow_grants")
            && row["delivered_at"] == SqlValue::Null
    }));
    retire_and_repeat(&store);

    // The test releases the backup hold separately so ordinary startup runs.
    // Preparation aborts copied moves; start a new freeze so the real lift
    // below must reconcile this agent's retired copies.
    simulate_release(&store);
    store
        .write(|tx| {
            agent_move::freeze(tx, AGENT, MOVE_CUT, NOW)?.unwrap();
            Ok(())
        })
        .unwrap();
    let released = dump_entire_store(&store);
    let mut costs = snapshot(&store, "classify_costs");
    // Startup scrubs the arguments of older charged flow calls, not the charge.
    let charged = costs
        .iter_mut()
        .find(|row| row["args"] == super::text(r#"{"already_charged":true}"#))
        .unwrap();
    set(charged, "args", super::text("{}"));
    drop(store);
    let catalog = Arc::new(MockCatalog::standard());
    catalog.add_agent(RESTART_AGENT);
    let runtime = Runtime::new(
        Arc::new(open(&fixture)),
        Arc::new(NoTransport),
        catalog,
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(NOW),
            ..Config::default()
        },
    )
    .unwrap();
    let store = runtime.store();
    assert!(matches!(
        store.read(|conn| agent_move::hold(conn, AGENT)).unwrap(),
        Some(agent_move::Hold::Frozen { cut_id }) if cut_id == MOVE_CUT
    ));
    for reply in &replies {
        assert_eq!(
            runtime.answer_decision_on(&path, reply).unwrap(),
            Answered::NoSuchCard
        );
    }
    let late = answer(InstallKind::CatalogCopy, "withdrawn", false);
    assert!(
        !runtime
            .catalog_answer_may_need_cleanup(PROVIDER, &late.elicitation_id)
            .unwrap()
    );
    assert!(!runtime.answer_install_on(&path, &late).unwrap());
    for kind in KINDS {
        assert!(
            !runtime
                .answer_install_on(&path, &answer(kind, "filed", false))
                .unwrap()
        );
        assert!(
            !runtime
                .answer_install_on(&path, &answer(kind, "lost", true))
                .unwrap()
        );
        assert!(
            !runtime
                .expire_install_on(&path, &answer(kind, "withdrawn", false).elicitation_id)
                .unwrap()
        );
    }
    probe_recovery(&runtime);
    let restarted = dump_entire_store(store);
    assert_eq!(snapshot(store, "classify_costs"), costs);
    assert_unchanged(
        &without_startup_bookkeeping(released),
        &without_startup_bookkeeping(restarted.clone()),
        &["classify_costs", "cortexkit_fence", "run_log_segments"],
    );

    let mut copies = snapshot(store, "catalog_copies");
    let serving = copies
        .iter_mut()
        .find(|row| row["flow_id"] == super::text("copy-keys"))
        .unwrap();
    assert_eq!(
        serving["serving_install_id"],
        super::text("serving-test-copy")
    );
    assert_eq!(serving["update_version"], SqlValue::Integer(VERSION.into()));
    // Reconciliation can clear the outdated update target without replacing it.
    set(serving, "update_version", SqlValue::Null);
    store
        .write(|tx| agent_move::lift(tx, AGENT, MOVE_CUT, NOW))
        .unwrap();
    probe_recovery(&runtime);
    let remaining_hold = store.read(|conn| agent_move::hold(conn, AGENT)).unwrap();
    assert!(remaining_hold.is_none());
    assert_eq!(snapshot(store, "catalog_copies"), copies);
    assert_unchanged(
        &restarted,
        &dump_entire_store(store),
        &["agent_move_holds", "catalog_copies"],
    );
    assert_eq!(store.read(running_runs).unwrap(), [LOCAL_PROGRAM]);

    let flow = instance_id(FIRST_USE_PACKAGE, RESTART_AGENT);
    let old_card = format!("{}:a{ATTEMPT}", cards::card_id(&flow, VERSION, &[0; 32]));
    assert_eq!(ensure(&runtime, 1), saved_first_use_reply(&flow, &old_card));
    assert_eq!(snapshot(store, "outbox"), original_outbox);

    let after_poll = poll_copied_key_waits(&runtime, original_outbox);
    assert_new_request_and_unmarked_decline(&runtime, &after_poll, &flow, &old_card);
}

fn copied_decision_replies(store: &Store, path: &DecisionPath) -> Vec<DecisionAnswer> {
    store
        .read(|conn| {
            let cards = decisions::all(conn)?;
            let grant = cards
                .iter()
                .find(|c| c.kind == DecisionKind::GrantLost)
                .unwrap();
            let denied = cards
                .iter()
                .find(|c| c.state == CardState::Declined)
                .unwrap();
            let by_id = replay(grant, grant.elicitation_id.as_deref().unwrap());
            let mut superseded = replay(grant, "older-grant-card");
            superseded.grant_context = Some(grant.context().unwrap());
            let mut by_key = replay(grant, "lost-reply");
            by_key.dedup_key = Some(grant.dedup_key.clone());
            let prior = replay(denied, denied.elicitation_id.as_deref().unwrap());
            for (reply, seq) in [
                (&by_id, grant.seq),
                (&superseded, grant.seq),
                (&by_key, grant.seq),
                (&prior, denied.seq),
            ] {
                assert_eq!(decisions::find(conn, path, reply)?.unwrap().seq, seq);
            }
            Ok(vec![by_id, superseded, by_key, prior])
        })
        .unwrap()
}

fn probe_recovery(runtime: &Runtime) {
    runtime.recover_unprepared_install_attempts().unwrap();
    runtime
        .store()
        .write(|tx| cards::ask_again_after_restore(tx, Some(PROVIDER), None))
        .unwrap();
    runtime.replace_expired_flow_attempts(|_| true).unwrap();
    runtime.replace_expired_catalog_attempts(|_| true).unwrap();
    assert!(runtime.decisions_due().unwrap().is_empty());
    assert!(runtime.restored_cards_to_send().unwrap().is_empty());
    assert!(runtime.flow_card_renewals_to_file().unwrap().is_empty());
    assert!(runtime.catalog_cards_to_file().unwrap().is_empty());
}

fn poll_copied_key_waits(runtime: &Runtime, mut outbox: Vec<Row>) -> Vec<Row> {
    let store = runtime.store();
    let before = dump_entire_store(store);
    let mut waits = 0;
    for row in &mut outbox {
        if row["kind"] == super::text("secret.flow_install_status") {
            assert_eq!(row["delivered_at"], SqlValue::Null);
            set(row, "delivered_at", SqlValue::Integer(NOW));
            waits += 1;
        }
    }
    assert_eq!(waits, 2);
    runtime.poll_flow_install_keys().unwrap();
    assert_eq!(snapshot(store, "outbox"), outbox);
    assert_unchanged(&before, &dump_entire_store(store), &["outbox"]);
    outbox
}

fn ensure(runtime: &Runtime, generation: i64) -> Value {
    runtime
        .ensure_catalog_instance(
            PackageReconciler::Core,
            FIRST_USE_PACKAGE,
            RESTART_AGENT,
            generation,
            Default::default(),
        )
        .unwrap()
}

fn assert_new_request_and_unmarked_decline(
    runtime: &Runtime,
    before: &[Row],
    flow: &str,
    old_card: &str,
) {
    let store = runtime.store();
    let fresh = ensure(runtime, 2);
    let card = fresh["card_id"].as_str().unwrap();
    assert_eq!(fresh["state"], "pending");
    assert_ne!(card, old_card);
    assert_eq!(ensure(runtime, 2), fresh);
    let attempts = snapshot(store, "catalog_copy_cards");
    let attempt = attempts
        .iter()
        .find(|r| r["card_id"] == super::text(card))
        .unwrap();
    assert_eq!(
        attempt["attempt"],
        SqlValue::Integer(i64::from(ATTEMPT) + 1)
    );
    assert_ne!(
        attempt["install_id"],
        super::text(&old_id(InstallKind::CatalogCopy, "prepared"))
    );
    assert_eq!(attempt["disposition"], SqlValue::Null);
    let pending = assert_copy_event(store, before, flow, card, "pending");

    // Model an ordinary decline saved before its announcement. Backfill must
    // publish this decline with no disposition marker, unlike the copied decline.
    store.write(|tx| {
        assert_eq!(tx.execute(
            "UPDATE catalog_copy_cards SET state='declined',decided_by='operator',decided_at=?2 WHERE card_id=?1",
            rusqlite::params![card, NOW],
        )?, 1);
        Ok(())
    }).unwrap();
    runtime.recover_unprepared_install_attempts().unwrap();
    let declined = assert_copy_event(store, &pending, flow, card, "declined");
    assert_eq!(ensure(runtime, 2)["state"], "declined");
    assert_eq!(snapshot(store, "outbox"), declined);
}

fn assert_copy_event(
    store: &Store,
    before: &[Row],
    flow: &str,
    card: &str,
    state: &str,
) -> Vec<Row> {
    let after = snapshot(store, "outbox");
    assert_eq!(after.len(), before.len() + 1);
    assert_eq!(&after[..before.len()], before);
    let row = after.last().unwrap();
    assert_eq!(row["kind"], super::text("flow_copy_changed.v1"));
    assert_eq!(row["flow_id"], super::text(flow));
    let SqlValue::Text(body) = &row["body"] else {
        panic!("expected a copy event body")
    };
    let body: Value = serde_json::from_str(body).unwrap();
    assert_eq!(body["state"], state);
    assert_eq!(body["card_id"], card);
    assert_eq!(body["agent_id"], RESTART_AGENT);
    assert_eq!(body["package"], FIRST_USE_PACKAGE);
    after
}
