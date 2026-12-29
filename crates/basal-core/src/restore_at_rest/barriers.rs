//! The offline restore pass keeps pending work. These probes show how startup
//! and delivery differ between a restored copy and a store with no restore marker.

use super::{
    Inputs, Summary,
    interrupted::tests::{Fixture, dump, rich_fixture},
    prepare,
};
use crate::{Clock, Config, CoreError, Durability, InstallGate, NoHooks, Runtime, Store};
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, MockCatalog, TransportError,
    transport::{Transport, WireError},
};
use basal_proto::{CallKind, JsonText, PreludeHash};
use rusqlite::{Connection, Transaction, params, types::Value as SqlValue};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

const INPUTS: Inputs<'static> = Inputs {
    run_id: "probe-restore",
    this_computer: false,
    restored_at_ms: 10_000,
    read_at_ms: 0,
};
const NOW: i64 = 120_000;

struct Barrier {
    function: &'static str,
    outbox_kinds: &'static [&'static str],
    coverage: &'static str,
    eligibility: &'static str,
    required_check: &'static str,
}

const INVENTORY: &[Barrier] = &[
    Barrier {
        function: "pending_bus_events",
        outbox_kinds: &[
            "flow.owner_notice",
            "codemode.late_result_ready",
            "attribution.fact",
            "flow_copy_changed.v1",
            "flow.owner_cards",
        ],
        coverage: "All unpublished bus rows and unsent owner cards, including backoff, ordered followers and cards held by a prepared move.",
        eligibility: "Due or clock-repaired; oldest unpublished per kind and flow for ordered kinds; no owner cards for frozen agents.",
        required_check: "Restore interlock and outbox sequence before selection or clock repair, including legacy wake retirement.",
    },
    Barrier {
        function: "pending_template_events",
        outbox_kinds: &[],
        coverage: "All unpublished template events, bounded by the sequence of their own flow.",
        eligibility: "Due or clock-repaired; ordered by retry time, flow and sequence.",
        required_check: "Restore interlock and per-flow template event boundary before selecting.",
    },
    Barrier {
        function: "pending_version_events",
        outbox_kinds: &[],
        coverage: "All unpublished version events, including those behind a backed-off head.",
        eligibility: "Position-ordered due or clock-repaired prefix; stop at the first backed-off position.",
        required_check: "Restore interlock and version position boundary before selecting.",
    },
    Barrier {
        function: "next_bus_event_at",
        outbox_kinds: &[],
        coverage: "Wake timers for all three outboxes.",
        eligibility: "Earliest retry of bus heads and sendable owner cards, all pending template events and the first unpublished version position.",
        required_check: "Wake only for work allowed by the same barriers as the three readers.",
    },
    Barrier {
        function: "expire_schedules",
        outbox_kinds: &[],
        coverage: "Held template copies that can produce expiry events after the marker.",
        eligibility: "Unended, unreported expiries at or before the scheduler clock.",
        required_check: "Check the restore interlock at the producer; an old-row cutoff cannot cover a new expiry.",
    },
    Barrier {
        function: "drain_secret_revocations",
        outbox_kinds: &["secret.revoke_flow_grants"],
        coverage: "Outstanding revocations, including a retirement that was blocked by a live run or a charge.",
        eligibility: "Unsent, not failed, due or clock-repaired, and not busy for retirement.",
        required_check: "Quarantine copied revocations during preparation. Never send or acknowledge them here.",
    },
    Barrier {
        function: "drain_run_removals",
        outbox_kinds: &["run.removed"],
        coverage: "Undelivered and unpublished run removals, including ones whose run was closed by restore.",
        eligibility: "Generation bound when supplied; skip a close in progress.",
        required_check: "Interlock before closing or acknowledging any old removal.",
    },
    Barrier {
        function: "flush_refusals",
        outbox_kinds: &["refusal_committed"],
        coverage: "Undelivered and unpublished refusal receipts.",
        eligibility: "Bounded sequence order; an unreadable receipt is deleted instead of sent.",
        required_check: "Interlock before invoking the host or deleting the receipt.",
    },
    Barrier {
        function: "poll_flow_install_keys",
        outbox_kinds: &["secret.flow_install_status"],
        coverage: "Outstanding secret-install wait jobs and their pending cards.",
        eligibility: "Due or clock-repaired unpublished jobs; actionable while the matching card still waits for keys.",
        required_check: "Interlock before polling the vault, settling an attempt or rescheduling the job.",
    },
    Barrier {
        function: "ask_again_after_restore",
        outbox_kinds: &[],
        coverage: "Filed flow, package and Catalog copy cards and open decision cards from the restored copy.",
        eligibility: "Filed pending installs with a saved request, unless waiting for keys; open decisions already raised at their current revision.",
        required_check: "Interlock before log-backed restore re-arms any card.",
    },
    Barrier {
        function: "restored_cards_to_send",
        outbox_kinds: &[],
        coverage: "Pending flow/package cards whose send might have happened.",
        eligibility: "Unknown send with an existing request and provider id, and unexpired statements if any.",
        required_check: "Interlock before filing; do not reuse copied grants or requests automatically.",
    },
    Barrier {
        function: "recover_unprepared_install_attempts",
        outbox_kinds: &[],
        coverage: "Install attempt reservations, pending cards, and recent ended cards eligible for withdrawal backfill.",
        eligibility: "Unprepared idle reservations; follow card-kind recovery rules and backfill recent withdrawals.",
        required_check: "Interlock before resuming attempts, re-arming cards or creating withdrawals.",
    },
    Barrier {
        function: "refresh_closed",
        outbox_kinds: &[],
        coverage: "Unknown obligations of closed runs that can produce new reconcile cards.",
        eligibility: "Decodable call identity and intent, retained run history, and no identical or decided occurrence.",
        required_check: "Interlock before creating, refreshing or raising the card; an outbox boundary is insufficient.",
    },
    Barrier {
        function: "Supervisor::recover/close_leftovers",
        outbox_kinds: &[],
        coverage: "All copied program scope rows whose close can still be owed.",
        eligibility: "Not refused or closed and not known expired; recovery handles running programs separately.",
        required_check: "Interlock before looking up or closing an old scope on the provider.",
    },
    Barrier {
        function: "Codemode::late/ack",
        outbox_kinds: &[],
        coverage: "All copied late results and acknowledgements, even if no wake is pending.",
        eligibility: "The custodian's pending page or results after its cursor.",
        required_check: "Interlock before exporting or acknowledging old results; guarding bus wakes is not enough.",
    },
    Barrier {
        function: "resume_replaced_versions",
        outbox_kinds: &[],
        coverage: "Existing lost-permission pauses, not only flows listed in held_flow_ids.",
        eligibility: "Matching scope of the pass and newer approved version that replaces the loss.",
        required_check: "Interlock before enabling; a non-restore pause must not be lifted automatically during startup.",
    },
    Barrier {
        function: "Store::store_id",
        outbox_kinds: &[],
        coverage: "Copied identity used in run and bus ids.",
        eligibility: "Every new identity-derived id or publication; identity is not a row eligibility filter.",
        required_check: "A replacement must settle its identity before publishing.",
    },
];

fn entry(function: &str) -> &Barrier {
    let mut matched = INVENTORY.iter().filter(|item| item.function == function);
    let barrier = matched.next().expect("missing restore barrier");
    assert!(matched.next().is_none(), "duplicate barrier for {function}");
    assert!(!barrier.coverage.is_empty());
    assert!(!barrier.eligibility.is_empty());
    assert!(!barrier.required_check.is_empty());
    barrier
}

#[derive(Default)]
struct NoIo {
    revocations: Option<std::sync::Mutex<Vec<Value>>>,
}

impl Host for NoIo {
    fn classify(&self, _: &CallKind) -> CallClass {
        panic!("host classification")
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("host dispatch")
    }
    fn now_ms(&self) -> f64 {
        panic!("host clock")
    }
    fn random(&self) -> f64 {
        panic!("host random")
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {
        panic!("host attach")
    }
    fn refusal_committed(&self, _: &CallRequest, _: &basal_host::flow_refusal::FlowRefusal) {
        panic!("old refusal sent")
    }
    fn secret_revoke(&self, request: Value) -> Result<Value, WireError> {
        self.revocations
            .as_ref()
            .expect("old revocation sent")
            .lock()
            .unwrap()
            .push(request);
        Ok(json!({"status":"revoked","grants":1}))
    }
    fn supports_flow_install_status(&self) -> Result<bool, WireError> {
        panic!("vault status checked")
    }
}

impl Transport for NoIo {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("transport catalog")
    }
    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("management call")
    }
    fn management_with_timeout(
        &self,
        _: &str,
        _: &str,
        _: Value,
        _: std::time::Duration,
    ) -> Result<Value, WireError> {
        panic!("timed management call")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("tool call")
    }
    fn tool_for_run(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: Value,
        _: &str,
        _: &basal_host::transport::RunToolOptions,
    ) -> Result<Value, WireError> {
        panic!("program tool call")
    }
}

impl crate::channel::WorkerSource for NoIo {
    fn worker(
        &self,
    ) -> Result<Box<dyn crate::channel::WorkerChannel>, crate::channel::ChannelError> {
        panic!("worker requested")
    }
}

fn config() -> Config {
    Config {
        clock: Clock::manual(NOW),
        install_gate: InstallGate::Off,
        ..Config::default()
    }
}

pub(super) fn runtime(store: Arc<Store>, with_log: bool) -> Runtime {
    let config = config();
    let recovered = with_log
        .then(|| Runtime::recover_hosts(store.clone(), Arc::new(NoHooks), &config).unwrap());
    Runtime::for_restore_probe(
        store,
        recovered,
        Arc::new(NoIo::default()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoIo::default()),
        config,
    )
    .unwrap()
}

pub(super) fn held_runtime(f: &Fixture) -> Runtime {
    let serving =
        Arc::new(Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap());
    Runtime::new_held(
        serving,
        Arc::new(NoIo::default()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        config(),
    )
    .unwrap()
}

fn assert_recovery_refused(store: &Arc<Store>) {
    let assert_held = |result: crate::Result<()>| {
        assert!(
            matches!(result, Err(CoreError::Unavailable(message)) if message.contains("restore is holding flow recovery"))
        );
    };
    let writes = store.write_transactions_for_test();
    assert_held(Runtime::recover_hosts(store.clone(), Arc::new(NoHooks), &config()).map(|_| ()));
    assert_held(
        Runtime::new(
            store.clone(),
            Arc::new(NoIo::default()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            config(),
        )
        .map(|_| ()),
    );
    assert_eq!(store.write_transactions_for_test(), writes);
}

pub(super) fn add_cards(tx: &Transaction<'_>) -> crate::Result<()> {
    tx.execute_batch(
        "INSERT INTO flows(flow_id,created_at,owner) VALUES ('flow-card',0,'agent-a');
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at) VALUES
            ('flow-card',1,zeroblob(32),'{}','return 1','operator','validated',1),
            ('flow-card',2,zeroblob(32),'{}','return 2','operator','validated',2);
         INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
            VALUES('pkg',1,'return 1','{}',zeroblob(32),0);
         INSERT INTO package_approvals(package,version,code_hash) VALUES('pkg',1,zeroblob(32));
         INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,
             attempt,install_id,send_result,request_id,request,provider) VALUES
            ('filed-flow','flow-card',1,zeroblob(32),'operator','{}','pending',1,
             1,'flow-install','filed','provider-flow','{}','approvals'),
            ('reserved','flow-card',2,zeroblob(32),'operator','{}','pending',2,
             1,'in-progress',NULL,NULL,NULL,'approvals');
         INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at,
             send_result,request_id,request,provider)
            VALUES('pkg',1,'pkg-card',zeroblob(32),'operator','{}','pending',1,
             'filed','provider-pkg','{}','approvals');
         INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
             intent_seq,state,created_at,send_result,request_id,request,provider)
            VALUES('flow-card',1,1,'catalog-card','ensure',zeroblob(32),'cat-install',1,'pending',1,
             'filed','provider-cat','{}','approvals');
         INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,
             elicitation_id,revision,raised_revision)
            VALUES('dk-card','reenable','flow-card',1,1,'{}','open',1,'provider-decision',3,3);",
    )?;
    Ok(())
}

pub(super) fn add_outboxes(tx: &Transaction<'_>) -> crate::Result<()> {
    tx.execute_batch(
        "INSERT INTO flows(flow_id,created_at,owner,package) VALUES ('tpl-a',0,'agent-a','templates'),('tpl-b',0,'agent-b','templates');
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version,seq)
            VALUES ('tpl-a','{}','[]',9000,1,7),('tpl-b','{}','[]',200000,1,2);
         INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES ('moving','frozen','prepared',1);
         INSERT INTO outbox(seq,at,kind,flow_id,body,bus_retry_at) VALUES
            (1,1,'flow.owner_notice','flow-a','{\"notice_id\":\"head\"}',121000),
            (2,1,'flow.owner_notice','flow-a','{\"notice_id\":\"follower\"}',119000),
            (3,1,'flow.owner_notice','flow-b','{\"notice_id\":\"other\"}',120000),
            (4,1,'flow_copy_changed.v1','flow-c','{\"flow_id\":\"flow-c\",\"seq\":1}',3600000),
            (5,1,'flow_copy_changed.v1','flow-c','{\"flow_id\":\"flow-c\",\"seq\":2}',120000),
            (7,1,'attribution.fact','flow-a','{\"fact_id\":\"fact\"}',120000),
            (8,1,'flow.owner_cards','','{\"agent_id\":\"moving\",\"notice_id\":\"frozen\"}',120000),
            (9,1,'flow.owner_cards','','{\"agent_id\":\"home\",\"notice_id\":\"sendable\"}',120000);
         INSERT INTO outbox(seq,at,kind,flow_id,body,retry_at) VALUES
            (10,1,'secret.revoke_flow_grants','flow-a','{\"version\":1,\"request\":{\"flow_install_id\":\"clock-repaired\"}}',3600000),
            (11,1,'run.removed','flow-a','{\"run_id\":\"gone\",\"install_generation\":2}',1),
            (12,1,'refusal_committed','flow-a','{}',1),
            (13,1,'secret.flow_install_status','flow-a','{}',121000);
         INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at,published_at) VALUES
            ('tpl-a',2,'flow_instance_created','{}',120000,NULL),
            ('tpl-a',3,'flow_instance_extended','{}',121000,NULL),
            ('tpl-a',7,'flow_instance_rescheduled','{}',1,1),
            ('tpl-b',2,'flow_instance_created','{}',3600000,NULL);
         INSERT INTO flow_version_event_outbox(position,flow_id,version,seq,body,retry_at,published_at)
            VALUES (1,'flow-a',1,1,'{}',120000,NULL),(2,'flow-a',1,2,'{}',121000,NULL),
                   (3,'flow-b',1,1,'{}',119000,NULL),(4,'flow-b',1,2,'{}',3600000,NULL),
                   (5,'flow-b',1,3,'{}',1,1);",
    )?;
    crate::bus_outbox::enqueue_late_result_wake(tx, "reserved:broca", "call", "ok", "wake", NOW)?;
    Ok(())
}

fn assert_untouched_outbox_coverage(store: &Store, summary: &Summary) {
    let rows = store.read(|c| {
        Ok(c.prepare("SELECT seq,kind FROM outbox WHERE delivered_at IS NULL AND bus_published_at IS NULL")?
            .query_map([], |r| Ok((crate::store::read_unsigned::<u64>(r, 0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }).unwrap();
    let mut kinds = BTreeSet::new();
    for (seq, kind) in &rows {
        assert!(*seq <= summary.old_rows_through.outbox);
        let matches: Vec<_> = INVENTORY
            .iter()
            .filter(|item| item.outbox_kinds.contains(&kind.as_str()))
            .collect();
        assert_eq!(matches.len(), 1, "coverage for {kind}, row {seq}");
        entry(matches[0].function);
        kinds.insert(kind.as_str());
    }
    assert_eq!(
        kinds,
        INVENTORY
            .iter()
            .flat_map(|item| item.outbox_kinds.iter().copied())
            .collect()
    );
    for (table, sql) in [
        (
            "pending_template_events",
            "SELECT flow_id,seq FROM template_event_outbox WHERE published_at IS NULL",
        ),
        (
            "pending_version_events",
            "SELECT flow_id,position FROM flow_version_event_outbox WHERE published_at IS NULL",
        ),
    ] {
        entry(table);
        store
            .read(|c| {
                let mut stmt = c.prepare(sql)?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let id = row.get::<_, String>(0)?;
                    let seq = crate::store::read_unsigned::<u64>(row, 1)?;
                    let boundary = if table == "pending_template_events" {
                        summary.old_rows_through.template_event_outbox[&id]
                    } else {
                        summary.old_rows_through.flow_version_event_outbox
                    };
                    assert!(seq <= boundary);
                }
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn pending_deliveries_survive_but_ordinary_startup_cannot_reach_the_readers() {
    let mut f = Fixture::new("sender-inventory");
    f.store()
        .write(|tx| {
            add_cards(tx)?;
            add_outboxes(tx)
        })
        .unwrap();
    let snapshot = |store: &Store| {
        store
            .read(|c| {
                Ok([
                    "outbox",
                    "template_event_outbox",
                    "flow_version_event_outbox",
                    "install_cards",
                    "package_cards",
                    "catalog_copy_cards",
                    "decision_cards",
                ]
                .map(|table| dump(c, table)))
            })
            .unwrap()
    };
    let before = snapshot(f.store());
    let mut held_rows = before.clone();
    super::origin_tests::expect_quarantine(f.store(), &mut held_rows[0], 10, INPUTS.restored_at_ms);
    let frozen = |store: &Store| {
        store
            .read(|conn| crate::agent_move::hold(conn, "moving"))
            .unwrap()
            .is_some()
    };
    assert!(frozen(f.store()));
    let summary = prepare(f.store(), INPUTS).unwrap();
    let store = f.take_reopened();
    assert!(!frozen(&store));
    assert_eq!(snapshot(&store), held_rows);
    assert_eq!(summary.old_rows_through.outbox, 14);
    assert_eq!(summary.old_rows_through.flow_version_event_outbox, 5);
    assert_eq!(
        summary.old_rows_through.template_event_outbox,
        [("tpl-a".into(), 7), ("tpl-b".into(), 2)].into()
    );
    assert_untouched_outbox_coverage(&store, &summary);
    assert_recovery_refused(&store);
    drop(store);

    let held = held_runtime(&f);
    assert!(!held.uses_run_log());
    assert!(matches!(held.scheduler(), Err(CoreError::Unavailable(_))));
    assert!(held.pending_bus_events(30).unwrap().is_empty());
    assert!(!frozen(held.store()));
    assert_eq!(held.next_bus_event_at().unwrap(), None);
    assert_eq!(snapshot(held.store()), held_rows);
    assert!(!f.root().join("run-log").exists());

    let mut control = Fixture::new("sender-inventory-unmarked");
    control
        .store()
        .write(|tx| {
            add_cards(tx)?;
            add_outboxes(tx)
        })
        .unwrap();
    let store = control.take_reopened();
    assert!(frozen(&store));
    let rt = runtime(store.clone(), false);
    let bus = || {
        rt.pending_bus_events(30)
            .unwrap()
            .into_iter()
            .map(|event| event.seq)
            .collect::<Vec<_>>()
    };
    let templates = || {
        rt.pending_template_events(30)
            .unwrap()
            .into_iter()
            .map(|event| (event.flow_id, event.seq))
            .collect::<Vec<_>>()
    };
    let versions = || {
        rt.pending_version_events(30)
            .unwrap()
            .into_iter()
            .map(|event| (event.flow_id, event.seq))
            .collect::<Vec<_>>()
    };
    assert_eq!(bus(), [3, 7, 9, 14, 4]);
    assert_eq!(templates(), [("tpl-a".into(), 2), ("tpl-b".into(), 2)]);
    assert_eq!(versions(), [("flow-a".into(), 1)]);
    assert_eq!(rt.next_bus_event_at().unwrap(), Some(NOW));
    assert_eq!(
        snapshot(&store),
        before,
        "readers only select these valid rows"
    );

    // On this throwaway copy, clear the older rows blocking newer events and
    // remove the agent move hold. The inventory includes those newer rows and the
    // withheld owner card even while the readers cannot select them.
    store
        .write(|tx| {
            tx.execute_batch(
                "UPDATE outbox SET bus_published_at=120000 WHERE seq IN (1,4);
             UPDATE flow_version_event_outbox SET published_at=120000 WHERE position=2;
             DELETE FROM agent_move_holds WHERE agent_id='moving';",
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(bus(), [2, 3, 5, 7, 8, 9, 14]);
    assert_eq!(
        versions(),
        [
            ("flow-a".into(), 1),
            ("flow-b".into(), 1),
            ("flow-b".into(), 2)
        ]
    );
    store.write(|tx| {
        tx.execute_batch(
            "UPDATE outbox SET bus_published_at=120000 WHERE seq IN (2,3,5,7,8,9,14);
             UPDATE template_event_outbox SET published_at=120000 WHERE (flow_id,seq) IN (('tpl-a',2),('tpl-b',2));
             UPDATE flow_version_event_outbox SET published_at=120000;",
        )?;
        Ok(())
    }).unwrap();
    assert_eq!(rt.next_bus_event_at().unwrap(), Some(NOW + 1000));
    assert!(templates().is_empty());
    for function in [
        "next_bus_event_at",
        "drain_secret_revocations",
        "drain_run_removals",
        "flush_refusals",
        "poll_flow_install_keys",
        "recover_unprepared_install_attempts",
    ] {
        entry(function);
    }
}

type Rows = Vec<Vec<SqlValue>>;
const CARDS: [&str; 4] = [
    "install_cards",
    "package_cards",
    "catalog_copy_cards",
    "decision_cards",
];

fn cards(c: &Connection) -> crate::Result<[Rows; 4]> {
    Ok(CARDS.map(|table| dump(c, table)))
}

#[test]
fn only_unmarked_recovery_with_a_missing_log_starts_a_new_epoch_and_rearms_cards() {
    for transformed in [true, false] {
        let mut f = rich_fixture("log-open-probe");
        f.store().write(add_cards).unwrap();
        let meta = f.store().read(crate::run_store_sql::meta).unwrap();
        if transformed {
            prepare(f.store(), INPUTS).unwrap();
            let before = f.store().read(cards).unwrap();
            let store = f.take_reopened();
            assert_recovery_refused(&store);
            assert_eq!(store.read(cards).unwrap(), before);
            assert_eq!(
                store.read(crate::run_store_sql::meta).unwrap().log_epoch,
                meta.log_epoch
            );
            assert!(!f.root().join("run-log").exists());
            continue;
        }
        // Build expected rows separately: recovery marks the filed requests
        // unknown and backs up the open decision's last-sent revision. The
        // unprepared reservation and all other card fields stay unchanged.
        let expected = rich_fixture("log-open-expected");
        expected
            .store()
            .write(|tx| {
                add_cards(tx)?;
                tx.execute_batch(
                    "UPDATE install_cards SET send_result='unknown' WHERE card_id='filed-flow';
                 UPDATE package_cards SET send_result='unknown' WHERE card_id='pkg-card';
                 UPDATE catalog_copy_cards SET send_result='unknown' WHERE card_id='catalog-card';
                 UPDATE decision_cards SET raised_revision=2 WHERE dedup_key='dk-card';",
                )?;
                Ok(())
            })
            .unwrap();
        let before_outbox = f.store().read(|c| Ok(dump(c, "outbox"))).unwrap();
        assert!(!f.root().join("run-log").exists());
        drop(f.take_reopened());
        // Live rows, enabled flows and pending work are normal here.
        let store = Arc::new(
            Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap(),
        );
        let rt = runtime(store.clone(), true);
        let reopened_meta = store.read(crate::run_store_sql::meta).unwrap();
        assert_eq!(reopened_meta.log_epoch, meta.log_epoch + 1);
        assert!(reopened_meta.log_hwm.lsn.sequence > meta.log_hwm.lsn.sequence);
        assert_eq!(reopened_meta.store_id, meta.store_id);
        let lost = store
            .read(|c| {
                Ok(c.query_row(
                    "SELECT count(*),coalesce(sum(history_lost),0) FROM live_runs",
                    [],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                )?)
            })
            .unwrap();
        assert_eq!(lost, (4, 4));
        assert_eq!(
            store.read(cards).unwrap(),
            expected.store().read(cards).unwrap()
        );
        assert_eq!(
            store.read(|c| Ok(dump(c, "outbox"))).unwrap(),
            before_outbox
        );
        assert_eq!(
            rt.restored_cards_to_send()
                .unwrap()
                .into_iter()
                .map(|(_, _, _, id)| id)
                .collect::<Vec<_>>(),
            ["filed-flow", "pkg-card"]
        );
    }
    entry("ask_again_after_restore");
    entry("restored_cards_to_send");
    entry("Store::store_id");
}

fn approved_flow(
    tx: &Transaction<'_>,
    id: &str,
    version: u32,
    trigger: Value,
) -> crate::Result<()> {
    let script = "return 1;";
    let manifest = json!({
        "id": id, "version": version, "purpose": "Restore probe",
        "explanation": "A synthetic flow for offline restore tests.", "trigger": trigger,
    })
    .to_string();
    let hash = crate::ids::code_hash(script, &manifest);
    tx.execute("INSERT INTO flows(flow_id,created_at,owner,approved_version,first_approved_at) VALUES(?1,1,'agent-a',?2,1)", params![id, version])?;
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at)
         VALUES (?1,?2,?3,?4,?5,'operator','test','approved',1,1)",
        params![id, version, hash.as_slice(), manifest, script],
    )?;
    Ok(())
}

fn count(c: &Connection, table: &str) -> crate::Result<i64> {
    Ok(c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
}

#[test]
fn scheduler_on_reopened_copies_plans_and_admits_nothing_after_restore() {
    for transformed in [true, false] {
        let mut f = Fixture::new("scheduler-probe");
        f.store()
            .write(|tx| {
                let spec = json!({"interval":"1m"});
                approved_flow(tx, "timer", 1, json!({"schedule":spec}))?;
                tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES('timer',1,?1,'active',1000,61000,1000)",
                 [spec.to_string()],
            )?;
                Ok(())
            })
            .unwrap();
        if transformed {
            prepare(f.store(), INPUTS).unwrap();
        }
        let store = f.take_reopened();
        if transformed {
            assert_recovery_refused(&store);
            let before = store.read(|c| Ok(dump(c, "schedules"))).unwrap();
            drop(store);
            let store = Arc::new(
                Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap(),
            );
            let held = Runtime::new_held(
                store.clone(),
                Arc::new(NoIo::default()),
                Arc::new(MockCatalog::standard()),
                Arc::new(NoHooks),
                config(),
            )
            .unwrap();
            assert!(matches!(held.scheduler(), Err(CoreError::Unavailable(_))));
            assert_eq!(store.read(|c| count(c, "live_runs")).unwrap(), 0);
            assert_eq!(store.read(|c| Ok(dump(c, "schedules"))).unwrap(), before);
        } else {
            let rt = runtime(store.clone(), true);
            let tick = rt.scheduler().unwrap().tick().unwrap();
            assert_eq!(tick.planned.len(), 1, "{tick:?}");
            assert_eq!(tick.new_runs().len(), 1, "{tick:?}");
        }
    }
}

#[test]
fn startup_cannot_drain_a_prepared_receipt_but_drains_ordinary_backlog() {
    for transformed in [true, false] {
        let mut f = Fixture::new("event-probe");
        let notice = crate::events::Notice {
            subject: "ck.account.event.source.changed.v1".into(),
            event_key: "1".repeat(64),
            digest: "a".repeat(64),
            published_at_ms: NOW - 1,
            headers: Default::default(),
        };
        f.store()
            .write(|tx| {
                approved_flow(
                    tx,
                    "events",
                    1,
                    json!({"events":[{"module":"source","name":"changed","version":1}]}),
                )?;
                tx.execute(
                    "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
                 VALUES('events',?1,?2,?3,'backlog',?4)",
                    params![
                        notice.subject,
                        notice.event_key,
                        serde_json::to_string(&notice).unwrap(),
                        NOW - 1
                    ],
                )?;
                Ok(())
            })
            .unwrap();
        if transformed {
            prepare(f.store(), INPUTS).unwrap();
        }
        let store = f.take_reopened();
        if transformed {
            assert_recovery_refused(&store);
        } else {
            assert_eq!(
                runtime(store.clone(), true).drain_event_backlog().unwrap(),
                1
            );
        }
        let receipt: (String, i64) = store
            .read(|c| {
                Ok(
                    c.query_row("SELECT state,received_at FROM event_receipts", [], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?,
                )
            })
            .unwrap();
        assert_eq!(
            receipt,
            (
                if transformed { "refused" } else { "admitted" }.into(),
                NOW - 1
            )
        );
    }
}

#[test]
fn held_startup_refuses_admission_and_preserves_the_original_trigger_tombstone() {
    use crate::admission::Admission;

    let mut f = Fixture::new("dedup-probe");
    f.store()
        .write(|tx| approved_flow(tx, "manual", 1, json!({"schedule":{"interval":"1m"}})))
        .unwrap();
    let seed = runtime(f.take_reopened(), true);
    let payload = JsonText::new(r#"{"kind":"manual"}"#).unwrap();
    let Admission::Admitted { run_id } = seed
        .admit_trigger("manual", "old", payload.clone())
        .unwrap()
    else {
        panic!("initial trigger was not admitted")
    };
    drop(seed);
    std::fs::remove_dir_all(f.root().join("run-log")).unwrap();
    f.reopen(NOW);
    assert_eq!(prepare(f.store(), INPUTS).unwrap().counts.runs_closed, 1);
    let store = f.take_reopened();
    assert_recovery_refused(&store);
    let tombstoned: String = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT run_id FROM tombstones WHERE kind='trigger' AND run_id=?1",
                [&run_id],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(tombstoned, run_id);
    assert_eq!(store.read(|c| count(c, "live_runs")).unwrap(), 0);
    assert_eq!(store.read(|c| count(c, "run_history")).unwrap(), 1);

    let mut control = Fixture::new("dedup-probe-unmarked");
    control
        .store()
        .write(|tx| approved_flow(tx, "manual", 1, json!({"schedule":{"interval":"1m"}})))
        .unwrap();
    let store = control.take_reopened();
    let rt = runtime(store.clone(), true);
    assert!(matches!(
        rt.admit_trigger("manual", "new", payload).unwrap(),
        Admission::Admitted { .. }
    ));
    assert_eq!(store.read(|c| count(c, "live_runs")).unwrap(), 1);
}

#[test]
fn program_recovery_leaves_copied_runs_and_owed_scopes_untouched() {
    use crate::codemode::{scope, store, supervisor::Supervisor};

    for transformed in [true, false] {
        let mut f = rich_fixture("program-probe");
        // Model a crash before either running program registered its scope.
        // The previously ended program still has an owed scope. Ordinary
        // startup queues it, but a copy must leave it alone to expire.
        f.store()
            .write(|tx| {
                tx.execute(
                    "DELETE FROM codemode_scopes WHERE run_id IN ('prog-main','prog-later')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        if transformed {
            prepare(f.store(), INPUTS).unwrap();
        }
        let reopened = f.take_reopened();
        let running = reopened.read(store::running_runs).unwrap();
        assert_eq!(running.len(), if transformed { 0 } else { 2 });
        let before = reopened.write_transactions_for_test();
        let supervisor = Supervisor::new(
            reopened.clone(),
            Arc::new(NoIo::default()),
            Arc::new(NoIo::default()),
            Clock::manual(NOW),
            PreludeHash([0; 32]),
            crate::authorize::ShellDenylist(vec![]),
        )
        .unwrap();
        let owed = supervisor.owed_scopes_for_test();
        if transformed {
            assert!(
                owed.is_empty(),
                "copied scopes must not be queued: {owed:?}"
            );
            supervisor.close_leftovers();
            supervisor.shutdown().unwrap();
            scope::close(&reopened, &NoIo::default(), "prog-done", NOW).unwrap();
            let closed: bool = reopened
                .read(|conn| {
                    Ok(conn.query_row(
                        "SELECT closed FROM codemode_scopes WHERE run_id='prog-done'",
                        [],
                        |row| row.get(0),
                    )?)
                })
                .unwrap();
            assert!(!closed, "the copied scope was not closed");
        } else {
            assert_eq!(owed, ["prog-done"]);
        }
        assert_eq!(
            reopened.read(store::running_runs).unwrap(),
            Vec::<String>::new()
        );
        for id in ["prog-main", "prog-later"] {
            let store::Lookup::Found(run) = reopened.read(|c| store::lookup(c, id)).unwrap() else {
                panic!("run disappeared")
            };
            assert_eq!(run.status, store::Status::Interrupted);
            assert_eq!(
                run.ended_at,
                Some(if transformed {
                    INPUTS.restored_at_ms
                } else {
                    NOW
                })
            );
        }
        if transformed {
            assert_eq!(reopened.write_transactions_for_test(), before);
        } else {
            assert!(reopened.write_transactions_for_test() > before);
        }
    }
    entry("Supervisor::recover/close_leftovers");
    entry("Codemode::late/ack");
}

#[test]
fn only_unmarked_startup_can_reach_template_expiry() {
    let mut f = Fixture::new("expiry-probe");
    f.store().write(add_outboxes).unwrap();
    let summary = prepare(f.store(), INPUTS).unwrap();
    assert!(summary.held_flow_ids.contains(&"tpl-a".to_owned()));
    let store = f.take_reopened();
    let before = store
        .read(|c| Ok(dump(c, "template_event_outbox")))
        .unwrap();
    assert_recovery_refused(&store);
    assert_eq!(
        store
            .read(|c| Ok(dump(c, "template_event_outbox")))
            .unwrap(),
        before
    );

    let mut control = Fixture::new("expiry-probe-unmarked");
    control.store().write(add_outboxes).unwrap();
    let store = control.take_reopened();
    store
        .write(|tx| crate::templates::expire_schedules(tx, NOW))
        .unwrap();
    let rt = runtime(store, false);
    let events = rt.pending_template_events(30).unwrap();
    let expiry = events
        .iter()
        .find(|event| event.event_name == "flow_instance_expired")
        .unwrap();
    assert_eq!(expiry.flow_id, "tpl-a");
    assert_eq!(expiry.seq, NOW);
    assert!(expiry.seq as u64 > summary.old_rows_through.template_event_outbox["tpl-a"]);
    entry("expire_schedules");
}

#[test]
fn ordinary_startup_reaches_durable_drains_only_on_unmarked_stores() {
    let mut f = Fixture::new("drain-probe");
    f.store()
        .write(|tx| {
            add_cards(tx)?;
            add_outboxes(tx)
        })
        .unwrap();
    prepare(f.store(), INPUTS).unwrap();
    let store = f.take_reopened();
    assert_recovery_refused(&store);

    let mut control = Fixture::new("drain-probe-unmarked");
    control
        .store()
        .write(|tx| {
            add_cards(tx)?;
            add_outboxes(tx)
        })
        .unwrap();
    let store = control.take_reopened();
    let host = Arc::new(NoIo {
        revocations: Some(Default::default()),
    });
    let rt = Runtime::for_restore_probe(
        store.clone(),
        None,
        host.clone(),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoIo::default()),
        config(),
    )
    .unwrap();
    let delivered = |seq| {
        store
            .read(|c| {
                Ok(
                    c.query_row("SELECT delivered_at FROM outbox WHERE seq=?1", [seq], |r| {
                        r.get::<_, Option<i64>>(0)
                    })?,
                )
            })
            .unwrap()
    };
    // The generation-one drain cannot acknowledge the generation-two row.
    assert!(rt.drain_catalog_removals(1).unwrap());
    assert_eq!(delivered(11), None);
    assert!(rt.drain_catalog_removals(2).unwrap());
    assert_eq!(delivered(11), Some(NOW));

    rt.drain_secret_revocations().unwrap();
    assert_eq!(
        *host.revocations.as_ref().unwrap().lock().unwrap(),
        [json!({"flow_install_id":"clock-repaired"})]
    );
    assert_eq!(delivered(10), Some(NOW));

    // The refusal acknowledgement and install-status job have unreadable
    // bodies. The refusal is deleted immediately; the install-status job is
    // backed off when it becomes due. Neither operation needs a host call.
    rt.flush_refusals().unwrap();
    assert!(
        !store
            .read(|c| Ok(c.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbox WHERE seq=12)",
                [],
                |r| r.get::<_, bool>(0)
            )?))
            .unwrap()
    );
    let attempts = || {
        store
            .read(|c| {
                Ok(
                    c.query_row("SELECT attempts FROM outbox WHERE seq=13", [], |r| {
                        r.get::<_, i64>(0)
                    })?,
                )
            })
            .unwrap()
    };
    rt.poll_flow_install_keys().unwrap();
    assert_eq!(attempts(), 0);
    rt.config().clock.set(NOW + 1000);
    rt.poll_flow_install_keys().unwrap();
    assert_eq!(attempts(), 1);

    rt.recover_unprepared_install_attempts().unwrap();
    let state: String = store
        .read(|c| {
            Ok(c.query_row(
                "SELECT state FROM install_cards WHERE card_id='reserved'",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(state, "withdrawn");
}

#[cfg(target_os = "linux")]
#[test]
fn staged_restore_does_not_open_an_old_location_named_in_saved_code() {
    use std::{
        ffi::CString,
        fs::File,
        io::{ErrorKind, Read},
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::ffi::OsStrExt,
        },
    };

    let mut f = Fixture::new("old-home-probe");
    let home = f.root().join("synthetic-old-home");
    std::fs::create_dir(&home).unwrap();
    let path = home.join("old.txt");
    std::fs::write(&path, "old host data").unwrap();
    let script = format!("return {:?};", path.to_str().unwrap());
    let manifest =
        json!({"explanation": format!("Path on the old computer: {}", path.display())}).to_string();
    f.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,created_at,owner) VALUES ('old-text',1,'agent-a')", [])?;
        tx.execute(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
             VALUES ('old-text',1,zeroblob(32),?1,?2,'operator','validated',1)",
            params![manifest, script],
        )?;
        Ok(())
    }).unwrap();

    // Prove the watch detects an open of the synthetic old file before checking
    // that the staged pass did not open or read it.
    let path_arg = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: a successful call returns a new descriptor owned by this test.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(fd >= 0, "{}", std::io::Error::last_os_error());
    // SAFETY: ownership of the fresh descriptor is transferred exactly once.
    let mut watch = unsafe { File::from_raw_fd(fd) };
    // SAFETY: the watch descriptor is live and the path is a NUL-terminated string.
    let added = unsafe {
        libc::inotify_add_watch(
            watch.as_raw_fd(),
            path_arg.as_ptr(),
            libc::IN_OPEN | libc::IN_ACCESS,
        )
    };
    assert!(added >= 0, "{}", std::io::Error::last_os_error());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "old host data");
    let mut events = [0; 4096];
    assert!(watch.read(&mut events).unwrap() > 0);

    let store_id = f.store().store_id().to_owned();
    let summary = prepare(f.store(), INPUTS).unwrap();
    assert_eq!(summary.held_flow_ids, ["old-text"]);
    f.reopen(NOW);
    assert_eq!(f.store().store_id(), store_id);
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    let preserved: (String, String) = f
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT script,manifest FROM installs WHERE flow_id='old-text'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .unwrap();
    assert_eq!(preserved, (script, manifest));
}

#[test]
fn held_startup_cannot_recover_permissions_even_for_other_pauses() {
    let mut f = Fixture::new("grant-resume-probe");
    let seed = |tx: &Transaction<'_>| {
        let trigger = json!({"schedule":{"interval":"1m"}});
        approved_flow(tx, "eligible", 2, trigger.clone())?;
        approved_flow(tx, "stopped", 2, trigger)?;
        tx.execute_batch(
                "UPDATE flows SET state='disabled',disabled_by='basal',disabled_reason='grant_lost';
                 INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                 VALUES('eligible','provider','a','test',1,'old-1',1,'cleared',5,4),
                       ('stopped','provider','b','test',1,'old-2',1,'stopped',5,4);",
            )?;
        Ok(())
    };
    f.store().write(seed).unwrap();
    let summary = prepare(f.store(), INPUTS).unwrap();
    assert!(summary.held_flow_ids.is_empty());
    assert_eq!(summary.counts.flows_already_paused, 2);
    let store = f.take_reopened();
    assert_recovery_refused(&store);

    let mut control = Fixture::new("grant-resume-probe-unmarked");
    control.store().write(seed).unwrap();
    let store = control.take_reopened();
    assert!(
        store
            .write(|tx| crate::grant_loss::resume_replaced_versions(tx, None, None, NOW))
            .unwrap()
    );
    let states = store
        .read(|c| {
            Ok(c.prepare("SELECT state FROM flows ORDER BY flow_id")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .unwrap();
    assert_eq!(states, ["enabled", "disabled"]);
    entry("resume_replaced_versions");
}
