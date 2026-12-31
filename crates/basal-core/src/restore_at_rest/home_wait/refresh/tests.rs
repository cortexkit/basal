use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use basal_host::{identity_watch::AgentIdentity, transport::WireError};
use serde_json::{Value, json};

use super::*;

mod catalog;

use crate::{
    Clock, CoreError, Durability, Store, agent_move,
    codemode::store::insert_run,
    restore_at_rest::{
        FinishDecision, FinishOutcome, Inputs, Summary,
        barriers::{held_runtime, runtime},
        finish,
        interrupted::tests::{Fixture, dump, new_program},
        prepare, programs,
    },
};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "confirm-restore-homes",
    this_computer: true,
    restored_at_ms: 10_000,
    read_at_ms: 20_000,
};

type Reply = std::result::Result<Value, WireError>;

struct Script<F>(F);

impl<F: Fn(&str, Value) -> Reply + Send + Sync> Transport for Script<F> {
    fn catalog(&self) -> Reply {
        panic!("unexpected Catalog read")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Reply {
        panic!("unexpected unbounded read")
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Reply {
        panic!("unexpected tool call")
    }

    fn management_with_timeout(&self, module: &str, op: &str, params: Value, _: Duration) -> Reply {
        assert_eq!(module, "entorhinal");
        (self.0)(op, params)
    }
}

fn no_reads(_: &str, _: Value) -> Reply {
    panic!("unexpected home read")
}

fn claim(owner: &str, epoch: u64) -> Value {
    json!({"agent_id":owner,"known":true,"stale":false,"status":"held_here","epoch":epoch})
}

fn answering(owners: &[&str], reply: Value) -> impl Transport {
    let expected = json!({"agentIds": owners});
    Script(move |op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, expected);
        Ok(reply.clone())
    })
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn staged(name: &str, owners: &[&str]) -> Fixture {
    staged_with(name, owners, |_| Ok(()))
}

fn staged_with(
    name: &str,
    owners: &[&str],
    seed: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<()>,
) -> Fixture {
    let mut f = Fixture::new(name);
    f.store()
        .write(|tx| {
            for owner in owners {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,state,disabled_by,created_at)
                 VALUES (?1,?1,'disabled','operator:person',1)",
                    [owner],
                )?;
            }
            seed(tx)
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    drop(f.take_reopened());
    f
}

fn commit_finish(rt: &Runtime) {
    rt.store().set_clock(Clock::manual(INPUTS.read_at_ms));
    assert_eq!(
        finish(rt.store(), INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None },
    );
}

fn open(f: &Fixture, serving: bool) -> Runtime {
    let path = f.root().join("core.db");
    let open = if serving {
        Store::open_serving
    } else {
        Store::open
    };
    runtime(
        Arc::new(open(path, Durability::throwaway()).unwrap()),
        false,
    )
}

fn open_with_log(f: &Fixture) -> Runtime {
    let store = Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap();
    runtime(Arc::new(store), true)
}

fn released(name: &str, owners: &[&str]) -> (Fixture, Runtime) {
    let f = staged(name, owners);
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    (f, rt)
}

fn wakes(rt: &Runtime) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let listener = count.clone();
    rt.on_work(Arc::new(move || {
        listener.fetch_add(1, Ordering::SeqCst);
    }));
    count
}

fn waits(rt: &Runtime) -> Vec<(String, String)> {
    rt.store()
        .read(|c| {
            Ok(c.prepare(
                "SELECT substr(key,length('restore.home.wait:')+1),value
                      FROM meta WHERE key GLOB 'restore.home.wait:*' ORDER BY key",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn run_page(rt: &Runtime, homes: &dyn Transport, cleared: usize, remaining: bool) {
    assert_eq!(
        rt.refresh_restored_homes(homes, deadline(), None).unwrap(),
        HomeWaitRefresh::Page {
            cleared,
            next_position: None,
            remaining
        }
    );
}

pub(in crate::restore_at_rest) fn confirm_only_owner(rt: &Runtime, owner: &str) {
    let owners = [owner];
    let homes = answering(&owners, json!({"agents":[claim(owner, 1)]}));
    run_page(rt, &homes, 1, false);
}

#[test]
fn restored_home_wait_retires_copied_yes_and_allows_only_a_fresh_card() {
    use basal_host::{DecisionAnswer, DecisionContext, DecisionKind, DecisionPath, DisabledReason};

    use crate::decisions::{self, Answered, CardState};

    const OWNER: &str = "agent-cards";
    let rule = DecisionContext::Reenable {
        disabled_at_ms: 5,
        disabled_reason: DisabledReason::RunLimitSaturated,
        limit: 1,
        window_ms: 60_000,
        saturated_windows: 2,
    };
    let f = staged_with("refresh-copied-yes", &[OWNER], |tx| {
        tx.execute_batch(
            "UPDATE flows SET approved_version=1,disabled_by='runtime',disabled_reason='rate',disabled_at=5;
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at)
               SELECT flow_id,1,zeroblob(32),'{\"id\":\"agent-cards\",\"version\":1,\"purpose\":\"test\",\"explanation\":\"Test a re-enable card through a restore.\",\"trigger\":{\"schedule\":{\"interval\":\"1h\"}}}',
                      'return 1',owner,'approved-copy','approved',1 FROM flows;",
        )?;
        decisions::record_auto_disable(tx, OWNER, &rule, 5)?;
        tx.execute_batch("UPDATE decision_cards SET consent_path='consent:approvals',elicitation_id='copied-yes',raised_revision=revision")?;
        Ok(())
    });
    let held = held_runtime(&f);
    let copied = held.decision_cards().unwrap().remove(0);
    let path = DecisionPath::Consent("approvals".into());
    let yes = |flow: &str, id: &str, key: &str| DecisionAnswer {
        grant_context: None,
        elicitation_id: id.into(),
        choice: Some(decisions::REENABLE.into()),
        presence_verified: true,
        dedup_key: Some(key.into()),
        flow_id: flow.into(),
        version: 1,
        decision: DecisionKind::Reenable,
        run_id: None,
        call_key: None,
    };
    let late = yes(OWNER, "copied-yes", &copied.dedup_key);
    let assert_retired = |rt: &Runtime| {
        let all = rt.decision_cards().unwrap();
        let copied = all.iter().find(|card| card.seq == copied.seq).unwrap();
        assert_eq!(copied.state, CardState::Stale);
        assert_eq!(copied.consent_path, None);
    };
    commit_finish(&held);
    assert_retired(&held);
    drop(held);

    let rt = open_with_log(&f);
    assert_retired(&rt);
    assert_eq!(
        rt.answer_decision_on(&path, &late).unwrap(),
        Answered::NoSuchCard
    );
    rt.store()
        .write(|tx| decisions::record_auto_disable(tx, OWNER, &rule, 6))
        .unwrap();
    assert_eq!(rt.decision_cards().unwrap().len(), 1);
    assert!(rt.decisions_due().unwrap().is_empty());

    const LOCAL: &str = "local-card";
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO flows(flow_id,owner,approved_version,state,disabled_by,disabled_reason,disabled_at,created_at)
                 VALUES ('local-card','operator',1,'disabled','runtime','rate',5,1);
                 INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at)
                 VALUES ('local-card',1,zeroblob(32),'{\"id\":\"local-card\",\"version\":1,\"purpose\":\"test\",\"explanation\":\"Test an unrelated re-enable card.\",\"trigger\":{\"schedule\":{\"interval\":\"1h\"}}}',
                         'return 1','operator','approved-local','approved',1);",
            )?;
            decisions::record_auto_disable(tx, LOCAL, &rule, 6)
        })
        .unwrap();
    let due = rt.decisions_due().unwrap();
    let [local] = due.as_slice() else {
        panic!("only the unrelated card should be eligible for filing")
    };
    assert_eq!(local.flow_id, LOCAL);
    rt.select_decision_path(local.seq, &path, false).unwrap();
    rt.decision_raised(local.seq, local.revision, "local-yes")
        .unwrap();
    assert_eq!(
        rt.answer_decision_on(&path, &yes(LOCAL, "local-yes", &local.dedup_key))
            .unwrap(),
        Answered::Now(CardState::Applied)
    );
    assert!(rt.flow(LOCAL).unwrap().unwrap().enabled);
    assert_eq!(waits(&rt), [(OWNER.into(), INPUTS.run_id.into())]);
    assert!(!rt.flow(OWNER).unwrap().unwrap().enabled);

    run_page(
        &rt,
        &answering(&[OWNER], json!({"agents":[claim(OWNER, 1)]})),
        1,
        false,
    );
    assert_eq!(
        rt.answer_decision_on(&path, &late).unwrap(),
        Answered::NoSuchCard
    );
    assert!(!rt.flow(OWNER).unwrap().unwrap().enabled);

    rt.store()
        .write(|tx| {
            // A fresh saturation belongs to the running computer, not the backup.
            tx.execute(
                "UPDATE flows SET disabled_by='runtime',disabled_reason='rate' WHERE flow_id=?1",
                [OWNER],
            )?;
            decisions::record_auto_disable(tx, OWNER, &rule, 7)
        })
        .unwrap();
    let fresh = rt.decisions_due().unwrap().remove(0);
    assert_ne!(fresh.dedup_key, copied.dedup_key);
    rt.select_decision_path(fresh.seq, &path, false).unwrap();
    rt.decision_raised(fresh.seq, fresh.revision, "fresh-yes")
        .unwrap();
    assert_eq!(
        rt.answer_decision_on(&path, &yes(OWNER, "fresh-yes", &fresh.dedup_key))
            .unwrap(),
        Answered::Now(CardState::Applied)
    );
    assert!(rt.flow(OWNER).unwrap().unwrap().enabled);
    assert_retired(&rt);
}

#[test]
fn restored_home_wait_blocks_fresh_ensure_after_last_copy_is_detached() {
    use crate::packages::{PackageError, PackageReconciler};

    let f = staged_with("refresh-detached-ensure", &["ALF"], |tx| {
        tx.execute_batch(
            "INSERT INTO flows(flow_id,package,owner,state,disabled_by,created_at)
                 VALUES ('detached-copy','detached-package','BASAL','disabled','operator:person',1);
             INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,detach_deferred,detach_generation)
                 VALUES ('detached-copy','detached-package','BASAL','on',1,'moving',2);
             INSERT INTO agent_move_holds VALUES ('BASAL','frozen','unfinished',NULL,1);",
        )?;
        Ok(())
    });
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    assert!(
        rt.store()
            .read(|c| crate::packages::removed(c, "detached-copy"))
            .unwrap()
    );
    assert_eq!(
        rt.store().read(|c| agent_move::hold(c, "BASAL")).unwrap(),
        None
    );
    let ensure = || {
        rt.ensure_catalog_instance(
            PackageReconciler::Core,
            "new-package",
            "BASAL",
            1,
            Default::default(),
        )
    };
    let no_intent = || {
        assert!(rt.store().read(|c| Ok(c.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM catalog_copies WHERE package='new-package')
                 AND NOT EXISTS(SELECT 1 FROM catalog_ensure_generations WHERE package='new-package')",
            [],
            |r| r.get::<_, bool>(0),
        )?)).unwrap());
        assert!(!rt.has_open_cards().unwrap());
    };
    assert!(matches!(
        ensure(),
        Err(PackageError::Store(CoreError::RestoreHomePending))
    ));
    no_intent();

    rt.observe_agent_identity("ALF", AgentIdentity::Retired)
        .unwrap();
    assert!(
        rt.store()
            .read(|c| Ok(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM retired_agent_confirmations WHERE agent_id='ALF')",
                [],
                |r| r.get::<_, bool>(0),
            )?))
            .unwrap()
    );
    let homes = answering(&["BASAL"], json!({"agents":[claim("BASAL", 1)]}));
    run_page(&rt, &homes, 1, false);
    assert_eq!(waits(&rt), [("ALF".into(), INPUTS.run_id.into())]);
    no_intent();
    assert_eq!(ensure().unwrap()["state"], "not_installed");
}

#[test]
fn a_pristine_runtime_returns_an_empty_page_without_store_work() {
    let mut f = Fixture::new("refresh-pristine");
    drop(f.take_reopened());
    let rt = open_with_log(&f);
    let due = 30_000;
    rt.config().clock.set(1_000);
    seed_ordinary_timer(&rt, "untouched-timer", "BASAL", due);
    let reads = rt.store().burst_reads_for_test();
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);
    run_page(&rt, &Script(no_reads), 0, false);
    assert_eq!(rt.store().burst_reads_for_test(), reads);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);

    rt.config().clock.set(due);
    let report = rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(report.new_runs().len(), 1);
    assert_eq!(report.admitted[0].flow_id, "untouched-timer");

    rt.stop_for_recovery();
    let reads = rt.store().burst_reads_for_test();
    let writes = rt.store().write_transactions_for_test();
    assert_eq!(
        rt.refresh_restored_homes(&Script(no_reads), deadline(), None)
            .unwrap(),
        HomeWaitRefresh::NotServing,
    );
    assert_eq!(rt.store().burst_reads_for_test(), reads);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
}

fn seed_ordinary_timer(rt: &Runtime, flow: &str, owner: &str, due: i64) {
    let manifest = json!({
        "id":flow,"version":1,"purpose":"Test an ordinary timer.",
        "explanation":"An unaffected timer runs without looking up its owner.",
        "trigger":{"schedule":{"interval":"1h"}}
    });
    crate::test_support::seed_stored_version(rt, "return 1;", &manifest.to_string(), false)
        .unwrap();
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET owner=?2 WHERE flow_id=?1",
                params![flow, owner],
            )?;
            tx.execute(
                "UPDATE installs SET author=?2 WHERE flow_id=?1",
                params![flow, owner],
            )?;
            tx.execute(
                "UPDATE schedules SET anchor_ms=?2,next_due_ms=?3 WHERE flow_id=?1",
                params![flow, due - 3_600_000, due],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn unresolved_reads_skip_the_copied_program_scan_but_clearing_detects_damage() {
    let f = staged_with("refresh-copied-programs", &["owner"], |tx| {
        for i in 1..=128 {
            assert!(insert_run(
                tx,
                &new_program(&format!("copied-{i:03}"), 1),
                None
            )?);
        }
        Ok(())
    });
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    let scans = programs::FINGERPRINT_READS.get();
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);

    let mut away = claim("owner", 1);
    away["status"] = json!("held_elsewhere");
    run_page(
        &rt,
        &answering(&["owner"], json!({"agents":[away]})),
        0,
        true,
    );
    assert_eq!(programs::FINGERPRINT_READS.get(), scans);
    assert_eq!(rt.store().write_transactions_for_test(), writes);

    // Keep the count unchanged so validation must detect a changed ID.
    let homes = Script(|op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["owner"]}));
        rt.store()
            .write(|tx| {
                assert_eq!(
                    tx.execute(
                        "UPDATE restored_programs SET run_id='damaged' WHERE run_id='copied-001'",
                        []
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    assert!(matches!(
        rt.refresh_restored_homes(&homes, deadline(), None),
        Err(crate::CoreError::Corrupt(reason)) if reason.contains("restored_programs does not match"),
    ));
    assert_eq!(programs::FINGERPRINT_READS.get(), scans + 1);
    assert_eq!(waits(&rt), [("owner".into(), INPUTS.run_id.into())]);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
}

#[test]
fn only_the_reopened_serving_handle_can_clear_without_enabling() {
    let f = staged("refresh-serving", &["owner"]);
    let submitter = held_runtime(&f);
    commit_finish(&submitter);
    let requests = AtomicUsize::new(0);
    let homes = Script(|op: &str, params: Value| {
        requests.fetch_add(1, Ordering::SeqCst);
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["owner"]}));
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    let not_serving = |rt: &Runtime| {
        let writes = rt.store().write_transactions_for_test();
        let wakes = wakes(rt);
        assert_eq!(
            rt.refresh_restored_homes(&homes, deadline(), None).unwrap(),
            HomeWaitRefresh::NotServing
        );
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        assert_eq!(rt.store().write_transactions_for_test(), writes);
        assert_eq!(wakes.load(Ordering::SeqCst), 0);
        assert_eq!(waits(rt), [("owner".into(), INPUTS.run_id.into())]);
    };
    not_serving(&submitter);
    drop(submitter);
    not_serving(&open(&f, false));

    let rt = open(&f, true);
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);
    let tables = [
        "flows",
        "schedules",
        "schedule_fires",
        "event_receipts",
        "decision_cards",
        "install_cards",
        "outbox",
    ];
    let unchanged = || {
        rt.store()
            .read(|conn| Ok(tables.map(|table| dump(conn, table))))
            .unwrap()
    };
    let before = unchanged();
    run_page(&rt, &homes, 1, false);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(unchanged(), before);
    assert!(waits(&rt).is_empty());
    drop(rt);
    let rt = open(&f, true);
    let writes = rt.store().write_transactions_for_test();
    run_page(&rt, &Script(no_reads), 0, false);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
}

#[test]
fn restored_home_confirmation_wakes_publication_without_a_restart() {
    use crate::{flow_scope::assert_home_confirmation_publishes, restore_at_rest::review};

    let f = staged_with("refresh-scope-publication", &["owner"], |tx| {
        tx.execute("UPDATE flows SET approved_version=2", [])?;
        let manifest = json!({
            "id":"owner","version":2,"audience":{"kind":"global"},
            "purpose":"Test restored scope publication.",
            "explanation":"An eligible flow should publish as soon as its home is confirmed.",
            "trigger":{"schedule":{"interval":"1h"}}
        });
        review::own_payload(tx, "owner", "return 1;", &manifest.to_string())
    });
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    rt.store()
        .write(|tx| {
            // Make the unresolved home confirmation the only obstacle to publication.
            tx.execute("UPDATE flows SET state='enabled',disabled_by=NULL", [])?;
            Ok(())
        })
        .unwrap();
    let unresolved = answering(&["owner"], json!({"agents":[]}));
    let confirmed = answering(&["owner"], json!({"agents":[claim("owner", 1)]}));
    assert_home_confirmation_publishes(
        &rt,
        "owner",
        || run_page(&rt, &unresolved, 0, true),
        || run_page(&rt, &confirmed, 1, false),
    );
}

#[test]
fn restored_home_wait_refresh_starts_owed_creation_once_without_restarting() {
    let (f, rt) = released("refresh-owed-creation", &["owner"]);
    drop(rt);
    let rt = open_with_log(&f);
    let manifest = json!({
        "id":"setup-job","version":1,"purpose":"Set up a watch.",
        "explanation":"Exercises the first run left to start for a live template instance.",
        "trigger":{"on_create":true,"schedule":{"interval":"1h"}},"params":{},
        "template":{"max_per_agent":4,"max_lifetime":"7d"},"sinks":[{"kind":"wait"}]
    });
    rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
    rt.store().write(|tx| {
        for (flow, owner) in [("setup", "owner"), ("other-setup", "other-owner")] {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,approved_version,state,created_at)
                 VALUES (?1,?2,'setup-job',1,'enabled',1)",
                params![flow, owner],
            )?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version,incarnation)
                 VALUES (?1,'{}','[]',1000000,1,1)",
                [flow],
            )?;
            crate::packages::materialize_version(tx, flow, 1, 1)?;
            tx.execute("INSERT INTO meta VALUES (?1,'1')", [crate::templates::missing_creation_key(flow)])?;
        }
        assert_eq!(rt.start_owed_creation(tx, "setup", rt.config().clock.now_ms())?, None);
        Ok(())
    }).unwrap();
    let triggers = || {
        rt.store()
            .read(|c| {
                Ok(
                    c.prepare("SELECT flow_id,trigger_id FROM trigger_inbox ORDER BY flow_id")?
                        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .unwrap()
    };
    let writes = rt.store().write_transactions_for_test();
    let empty = answering(&["owner"], json!({"agents":[]}));
    run_page(&rt, &empty, 0, true);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert!(
        triggers().is_empty(),
        "even the unrelated creation was not swept"
    );
    let wakes = wakes(&rt);

    // The usual sweep can still start an unrelated creation during the wait.
    rt.start_owed_creations().unwrap();
    assert_eq!(triggers(), [("other-setup".into(), "created:1".into())]);
    assert!(
        rt.store()
            .read(|c| crate::templates::creation_missing(c, "setup"))
            .unwrap()
    );
    assert!(!rt.has_open_cards().unwrap());

    let homes = answering(&["owner"], json!({"agents":[claim("owner", 1)]}));
    let before = wakes.load(Ordering::SeqCst);
    run_page(&rt, &homes, 1, false);
    assert!(wakes.load(Ordering::SeqCst) > before);
    run_page(&rt, &Script(no_reads), 0, false);
    assert_eq!(
        triggers(),
        [
            ("other-setup".into(), "created:1".into()),
            ("setup".into(), "created:1".into())
        ]
    );
    assert!(
        !rt.store()
            .read(|c| crate::templates::creation_missing(c, "setup"))
            .unwrap()
    );
}

#[test]
fn restored_home_wait_does_not_resume_a_paused_schedule_or_change_resume_rules() {
    use crate::restore_at_rest::{ReleaseChoice, review};
    use jiff::Timestamp;

    let mut f = Fixture::new("refresh-paused-timers");
    let rt = runtime(f.take_reopened(), false);
    let stamp = |ms| Timestamp::from_millisecond(ms).unwrap();
    rt.config().clock.set(1_000);
    for (id, trigger, params) in [
        (
            "remind-at",
            json!({"at":"$params.at","missed":"once"}),
            json!({"at":{"type":"timestamp","max_ahead":"7d"}}),
        ),
        (
            "one-shot-watch",
            json!({"at":"$params.at","missed":"once"}),
            json!({"at":{"type":"timestamp","max_ahead":"7d"}}),
        ),
        (
            "recurring-watch",
            json!({"interval":"1m","missed":"once"}),
            json!({}),
        ),
    ] {
        let manifest = json!({
            "id":id,"version":1,"purpose":"Test a timer.",
            "explanation":"Exercises how a restored pause handles elapsed due times.",
            "trigger":{"schedule":trigger},"params":params,
            "template":{"max_per_agent":4,"max_lifetime":"7d"},"sinks":[{"kind":"wait"}]
        });
        rt.register_approved_package_fixture("return true;", &manifest.to_string())
            .unwrap();
    }
    let instantiate = |owner: &str, template: &str, values: Value| {
        rt.instantiate(template, 1, owner, &values, "1h").unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let due = stamp(30_000);
    let missed = instantiate(
        "BASAL",
        "remind-at",
        json!({"at":stamp(15_000).to_string()}),
    );
    let reminder = instantiate("BASAL", "remind-at", json!({"at":due.to_string()}));
    let other_once = instantiate("BASAL", "one-shot-watch", json!({"at":due.to_string()}));
    let recurring = instantiate("BASAL", "recurring-watch", json!({}));
    let verified = instantiate("ALF", "remind-at", json!({"at":due.to_string()}));
    let local = "operator-timer";
    seed_ordinary_timer(&rt, local, "operator", due.as_millisecond());
    prepare(rt.store(), INPUTS).unwrap();
    drop(rt);
    let held = held_runtime(&f);
    held.store().set_clock(Clock::manual(INPUTS.read_at_ms));
    let snapshot = review::read_store(held.store()).unwrap().unwrap();
    let mut away = claim("BASAL", 1);
    away["status"] = json!("held_elsewhere");
    let findings = snapshot.gather(
        &answering(&["ALF", "BASAL"], json!({"agents":[claim("ALF", 1),away]})),
        deadline(),
        |_| review::Checks {
            facts_digest: [1; 32],
            permission: review::Permission::Cleared,
            key_confirmed: false,
            replacement: review::Replacement::NotRequired,
        },
    );
    let review::Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("expected a restore review")
    };
    assert_eq!(review.would_resume().len(), 2);
    assert!(review.would_resume().contains(&verified));
    assert!(review.would_resume().contains(local));
    assert!(matches!(
        finish(
            held.store(),
            INPUTS.run_id,
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice: ReleaseChoice::SwitchBackOn,
                findings: &findings,
            }
        )
        .unwrap(),
        FinishOutcome::Recorded { .. }
    ));
    let homes = answering(&["BASAL"], json!({"agents":[claim("BASAL", 1)]}));
    assert_eq!(
        held.refresh_restored_homes(&homes, deadline(), None)
            .unwrap(),
        HomeWaitRefresh::NotServing
    );
    drop(held);

    let offline = Script(|op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["BASAL"]}));
        Err(WireError::TimedOut("offline".into()))
    });
    let rt = open_with_log(&f);
    run_page(&rt, &offline, 0, true);
    rt.config().clock.set(due.as_millisecond());
    let scheduler = rt.scheduler().unwrap();
    assert_eq!(
        scheduler.schedule(local).unwrap().unwrap().next_due,
        Some(due)
    );
    let report = scheduler.tick().unwrap();
    let started: std::collections::BTreeSet<_> = report
        .admitted
        .iter()
        .map(|fire| (fire.flow_id.as_str(), fire.due))
        .collect();
    assert_eq!(
        started,
        [(local, due), (verified.as_str(), due)].into(),
        "tick: {report:?}"
    );
    assert_eq!(report.new_runs().len(), 2);
    drop(scheduler);
    drop(rt);

    let rt = open_with_log(&f);
    let now = stamp(182_000);
    rt.config().clock.set(now.as_millisecond());
    let assert_off = |rt: &Runtime| {
        for flow in [&reminder, &other_once, &recurring] {
            let record = rt.flow(flow).unwrap().unwrap();
            assert!(!record.enabled);
            assert_eq!(record.disabled_by.as_deref(), Some("operator:restore"));
        }
        assert!(
            rt.scheduler()
                .unwrap()
                .tick()
                .unwrap()
                .new_runs()
                .is_empty()
        );
    };
    let mut stale = claim("BASAL", 1);
    stale["stale"] = json!(true);
    for reply in [
        json!({"agents":[away]}),
        json!({"agents":[stale]}),
        json!({"agents":[{}]}),
    ] {
        run_page(&rt, &answering(&["BASAL"], reply), 0, true);
    }
    assert_eq!(waits(&rt), [("BASAL".into(), INPUTS.run_id.into())]);
    assert_off(&rt);
    let operator = crate::Actor::Operator("operator".into());
    assert!(matches!(
        rt.enable_flow_as(&reminder, &operator),
        Err(crate::InstallError::Store(CoreError::RestoreHomePending))
    ));
    assert_off(&rt);
    run_page(&rt, &homes, 1, false);
    assert_off(&rt);
    drop(rt);

    let rt = open_with_log(&f);
    rt.config().clock.set(now.as_millisecond());
    run_page(&rt, &Script(no_reads), 0, false);
    assert_off(&rt);
    let scheduler = rt.scheduler().unwrap();

    for flow in [&reminder, &other_once, &recurring] {
        assert!(rt.enable_flow_as(flow, &operator).unwrap());
    }
    let _ = rt.enable_flow_as(&missed, &operator).unwrap();
    assert!(
        rt.store()
            .read(|c| crate::packages::removed(c, &missed))
            .unwrap()
    );
    assert_eq!(
        scheduler.schedule(&reminder).unwrap().unwrap().next_due,
        Some(due)
    );
    assert_eq!(
        scheduler.schedule(&other_once).unwrap().unwrap().next_due,
        None
    );
    assert_eq!(
        scheduler.schedule(&recurring).unwrap().unwrap().next_due,
        Some(stamp(241_000))
    );
    let report = scheduler.tick().unwrap();
    let [fire] = report.admitted.as_slice() else {
        panic!("only the unconsumed reminder can run late")
    };
    assert_eq!(fire.flow_id, reminder);
    assert_eq!(fire.due, due);
    assert_eq!(report.new_runs().len(), 1);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    rt.config().clock.set(241_000);
    let report = scheduler.tick().unwrap();
    let [fire] = report.admitted.as_slice() else {
        panic!("only the new recurring due time can run")
    };
    assert_eq!(fire.flow_id, recurring);
    assert_eq!(report.new_runs().len(), 1);
}

#[test]
fn invalid_rows_are_isolated_but_invalid_batch_ids_reject_the_batch() {
    let (_f, rt) = released("refresh-mixed", &["a", "b"]);
    let wakes = wakes(&rt);
    let writes = rt.store().write_transactions_for_test();
    for reply in [
        json!({"agents":[claim("a", 2),claim("a", 2)]}),
        json!({"agents":[claim("a", 2),claim("unrequested", 2)]}),
        json!({"agents":[claim("a", 2),{}]}),
        json!({"wrong-array":[claim("a", 2)]}),
    ] {
        run_page(&rt, &answering(&["a", "b"], reply), 0, true);
        assert_eq!(waits(&rt).len(), 2);
    }
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);

    let mut bad_epoch = claim("b", 2);
    bad_epoch["epoch"] = json!("2");
    run_page(
        &rt,
        &answering(&["a", "b"], json!({"agents":[claim("a", 2),bad_epoch]})),
        1,
        true,
    );
    assert_eq!(waits(&rt), [("b".into(), INPUTS.run_id.into())]);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
}

fn numbered_owners() -> Vec<String> {
    (0..65).map(|i| format!("owner-{i:02}")).collect()
}

#[test]
fn two_pages_reach_the_tail_and_expired_pages_get_another_turn() {
    let owners = numbered_owners();
    let owners: Vec<&str> = owners.iter().map(String::as_str).collect();
    let (_f, rt) = released("refresh-fair", &owners);
    let wakes = wakes(&rt);
    let writes = rt.store().write_transactions_for_test();

    let HomeWaitRefresh::Page {
        cleared: 0,
        next_position: Some(after),
        remaining: true,
    } = rt
        .refresh_restored_homes(&Script(no_reads), Instant::now(), None)
        .unwrap()
    else {
        panic!("the expired page must still advance");
    };
    let tail = answering(&owners[64..], json!({"agents":[]}));
    assert_eq!(
        rt.refresh_restored_homes(&tail, deadline(), Some(&after))
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: None,
            remaining: true
        }
    );

    let prefix = answering(&owners[..64], json!({"agents":[]}));
    assert_eq!(
        rt.refresh_restored_homes(&prefix, deadline(), None)
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: Some(after.clone()),
            remaining: true
        }
    );
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);

    let positive = answering(&owners[64..], json!({"agents":[claim(owners[64], 9)]}));
    assert_eq!(
        rt.refresh_restored_homes(&positive, deadline(), Some(&after))
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 1,
            next_position: None,
            remaining: true
        }
    );
    assert_eq!(waits(&rt).len(), 64);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);

    // Exactly one full page wraps without visiting a separate empty page.
    run_page(&rt, &prefix, 0, true);
}

#[test]
fn remaining_ignores_retirement_across_the_whole_prefix() {
    let owners = numbered_owners();
    let owners: Vec<&str> = owners.iter().map(String::as_str).collect();
    let (_f, rt) = released("refresh-retired-page", &owners);
    for owner in &owners[..64] {
        rt.observe_agent_identity(owner, AgentIdentity::Retired)
            .unwrap();
    }
    let writes = rt.store().write_transactions_for_test();
    let HomeWaitRefresh::Page {
        cleared: 0,
        next_position: Some(after),
        remaining: true,
    } = rt
        .refresh_restored_homes(&Script(no_reads), deadline(), None)
        .unwrap()
    else {
        panic!("a live owner waits after the retired page");
    };
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    rt.observe_agent_identity(owners[64], AgentIdentity::Retired)
        .unwrap();
    let writes = rt.store().write_transactions_for_test();
    assert_eq!(
        rt.refresh_restored_homes(&Script(no_reads), deadline(), None)
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: Some(after.clone()),
            remaining: false
        }
    );
    assert_eq!(
        rt.refresh_restored_homes(&Script(no_reads), deadline(), Some(&after))
            .unwrap(),
        HomeWaitRefresh::Page {
            cleared: 0,
            next_position: None,
            remaining: false
        }
    );
    assert_eq!(rt.store().write_transactions_for_test(), writes);
}

#[test]
fn only_a_fresh_local_claim_or_disabled_sharing_clears_the_wait() {
    let (_f, rt) = released("refresh-affirmative", &["owner"]);
    let writes = rt.store().write_transactions_for_test();
    let wakes = wakes(&rt);
    run_page(
        &rt,
        &Script(|_: &str, _: Value| Err(WireError::TimedOut("offline".into()))),
        0,
        true,
    );
    for (field, value) in [
        ("stale", json!(true)),
        ("known", json!(false)),
        ("status", json!("held_elsewhere")),
    ] {
        let mut row = claim("owner", 2);
        row[field] = value;
        run_page(
            &rt,
            &answering(&["owner"], json!({"agents":[row]})),
            0,
            true,
        );
    }
    let unclaimed = |sharing: &'static str| {
        Script(move |op: &str, params: Value| {
            Ok(match op {
                "agent.where_many" => {
                    assert_eq!(params, json!({"agentIds":["owner"]}));
                    json!({"agents":[{"agent_id":"owner","known":true,"stale":false,"status":"unclaimed","epoch":0,"holder":null}]})
                }
                "identity_log.status" => json!({"state":sharing}),
                _ => panic!("unexpected {op}"),
            })
        })
    };
    run_page(&rt, &unclaimed("enabled"), 0, true);
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    run_page(&rt, &unclaimed("disabled"), 1, false);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
}

#[test]
fn retirement_during_a_positive_read_keeps_the_wait_without_a_wake() {
    let (_f, rt) = released("refresh-retired-race", &["owner"]);
    let wakes = wakes(&rt);
    let homes = Script(|op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(params, json!({"agentIds":["owner"]}));
        rt.observe_agent_identity("owner", AgentIdentity::Retired)
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, false);
    assert_eq!(waits(&rt), [("owner".into(), INPUTS.run_id.into())]);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    run_page(&rt, &Script(no_reads), 0, false);
}

#[test]
fn a_positive_read_does_not_change_a_move_that_arrived_during_lookup() {
    let (f, rt) = released("refresh-move-race", &["archiving", "departing", "owner"]);
    let wakes = wakes(&rt);
    let homes = Script(|op: &str, params: Value| {
        assert_eq!(op, "agent.where_many");
        assert_eq!(
            params,
            json!({"agentIds":["archiving","departing","owner"]})
        );
        rt.store()
            .write(|tx| {
                let staged = agent_move::Staged {
                    agent: "owner".into(),
                    cut_id: "arrival".into(),
                    counts: Default::default(),
                    records: vec![],
                };
                agent_move::activate_for_arrival(
                    tx,
                    "owner",
                    "arrival",
                    &staged,
                    INPUTS.read_at_ms,
                    agent_move::ArrivalKind::DirectMove,
                )?
                .unwrap();
                Ok(())
            })
            .unwrap();
        let elsewhere = |agent| {
            json!({
                "agent_id":agent,"known":true,"stale":false,"status":"held_elsewhere","epoch":1
            })
        };
        Ok(json!({"agents":[elsewhere("archiving"),elsewhere("departing"),claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, true);
    assert_eq!(
        waits(&rt),
        [
            ("archiving".into(), INPUTS.run_id.into()),
            ("departing".into(), INPUTS.run_id.into())
        ]
    );
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT removed_by FROM flows WHERE flow_id='owner'",
                    [],
                    |r| r.get::<_, String>(0)
                )?,
                "moved:replaced"
            );
            Ok(())
        })
        .unwrap();

    rt.store()
        .write(|tx| {
            let now = INPUTS.read_at_ms;
            agent_move::freeze(tx, "departing", "aborted", now)?.unwrap();
            agent_move::lift(tx, "departing", "aborted", now)?;
            assert!(super::super::contains(tx, "departing")?);

            agent_move::freeze(tx, "departing", "completed", now)?.unwrap();
            agent_move::release(tx, "departing", "completed", "other-computer", now)?;
            assert!(!super::super::contains(tx, "departing")?);
            assert!(super::super::contains(tx, "archiving")?);

            agent_move::freeze(tx, "archiving", "completed-archive", now)?.unwrap();
            agent_move::archive(tx, "archiving", "completed-archive", "archive", now)?;
            assert!(!super::super::contains(tx, "archiving")?);
            Ok(())
        })
        .unwrap();
    drop(rt);
    let reopened = open(&f, true);
    run_page(&reopened, &Script(no_reads), 0, false);
}

#[test]
fn a_second_backup_during_lookup_does_not_inherit_the_old_confirmation() {
    let (f, rt) = released("refresh-backup-race", &["owner"]);
    let next = Inputs {
        run_id: "new-backup",
        ..INPUTS
    };
    let wakes = wakes(&rt);
    let homes = Script(|op: &str, _: Value| {
        assert_eq!(op, "agent.where_many");
        prepare(rt.store(), next).unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    assert_eq!(
        rt.refresh_restored_homes(&homes, deadline(), None).unwrap(),
        HomeWaitRefresh::NotServing
    );
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    drop(rt);
    let held = held_runtime(&f);
    assert_eq!(
        finish(held.store(), next.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    drop(held);
    let reopened = open(&f, true);
    assert_eq!(waits(&reopened), [("owner".into(), next.run_id.into())]);
}

#[test]
fn the_writer_rechecks_both_the_wait_value_and_the_durable_release() {
    let f = staged("refresh-durable-fence", &["owner"]);
    let held = held_runtime(&f);
    let crate::RestoreHold::Held(summary) = held.store().restore_hold() else {
        panic!("expected a held restore");
    };
    commit_finish(&held);
    drop(held);
    let rt = open(&f, true);
    let wakes = wakes(&rt);
    let change_wait = |run: &str| {
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE meta SET value=?1 WHERE key='restore.home.wait:owner'",
                    [run],
                )?;
                Ok(())
            })
            .unwrap()
    };
    let homes = Script(|_: &str, _: Value| {
        change_wait("changed-wait");
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, true);
    assert_eq!(waits(&rt), [("owner".into(), "changed-wait".into())]);

    change_wait(INPUTS.run_id);
    // Leave the runtime's serving state and the old wait unchanged so this
    // check depends on re-reading the durable release.
    let second = Summary {
        run_id: "updated-release".into(),
        ..(*summary).clone()
    };
    let homes = Script(|_: &str, _: Value| {
        rt.store()
            .write(|tx| {
                let id = rt.store().store_id();
                programs::ProgramExclusions::save_held(tx, &second, Some(id))?;
                programs::ProgramExclusions::load(tx)?
                    .unwrap()
                    .save_release(
                        tx,
                        id,
                        programs::ReleaseResult::NoReviewNeeded { pending: vec![] },
                    )
            })
            .unwrap();
        Ok(json!({"agents":[claim("owner", 1)]}))
    });
    run_page(&rt, &homes, 0, true);
    assert_eq!(waits(&rt), [("owner".into(), INPUTS.run_id.into())]);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
}

#[test]
fn page_uses_an_index_range_for_the_cursor() {
    let (_f, rt) = released("refresh-plan", &[]);
    rt.store()
        .read(|conn| {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {PAGE_SQL}"))?
                .query_map(
                    params!["restore.home.wait:owner-63", END, PREFIX, PAGE_LIMIT],
                    |r| r.get::<_, String>(3),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter().any(|line| line.starts_with("SEARCH m USING ")
                    && line.ends_with("(key>? AND key<?)")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
}
