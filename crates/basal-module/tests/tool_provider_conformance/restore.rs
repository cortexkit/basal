use super::*;
use basal_core::{Clock, Durability, NoHooks, Store, restore_at_rest};
use basal_module::module::{Hosts, Module};
use rusqlite::{Connection, Transaction, types::Value as SqlValue};

const NOW: i64 = common::T0;
const R1: restore_at_rest::Inputs<'static> = restore_at_rest::Inputs {
    run_id: "replacement-R1",
    this_computer: false,
    restored_at_ms: NOW,
    read_at_ms: NOW,
};
const R2: restore_at_rest::Inputs<'static> = restore_at_rest::Inputs {
    run_id: "same-computer-R2",
    this_computer: true,
    restored_at_ms: NOW + 100,
    read_at_ms: NOW + 100,
};

fn offline(root: &Path) -> Store {
    Store::open(root.join("basal.db"), Durability::throwaway()).unwrap()
}

fn staged_backup(root: &Path) -> Store {
    let log = root.join("run-log");
    let store = Arc::new(offline(root));
    basal_core::run_cutover::Migration::new(store.clone(), &log, Arc::new(NoHooks))
        .run()
        .unwrap();
    // The staged backup contains the SQLite store, not its source run log.
    std::fs::remove_dir_all(log).unwrap();
    Arc::try_unwrap(store).ok().unwrap()
}

fn seed_flow(tx: &Transaction<'_>, flow: &str, trigger: Value) -> basal_core::Result<Vec<u8>> {
    let script = "return 1;";
    let manifest = json!({
        "id":flow,"version":1,"title":"Keep the old name","purpose":"Exercise startup","explanation":"Restore fixture",
        "trigger":trigger
    })
    .to_string();
    let hash = basal_core::ids::code_hash(script, &manifest).to_vec();
    tx.execute(
        "INSERT INTO flows(flow_id,created_at,owner,approved_version,first_approved_at)
         VALUES(?1,1,'agent',1,1)",
        [flow],
    )?;
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at)
         VALUES(?1,1,?2,?3,?4,'operator','existing-authorization','approved',1,1)",
        rusqlite::params![flow, hash, manifest, script],
    )?;
    Ok(hash)
}

const LIVE_RUN: &str = "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,
    trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,
    self_input,params_input,grant_guards,end_instance)
    VALUES('copied-flow-run','copied-flow',1,1,'event:original','event','{}',0,1,1,1,1,0,4102444800000,'null','{}','[]',0);";

fn seed_flow_work(store: &Store) {
    store.write(|tx| {
        seed_flow(tx, "copied-flow", json!({"events":[{"module":"source","name":"changed","version":1}]}))?;
        seed_flow(tx, "due-interval", json!({"schedule":{"interval":"1m"}}))?;
        let at = jiff::Timestamp::from_millisecond(NOW - 1).unwrap().to_string();
        let reminder = json!({"at":at});
        seed_flow(tx, "overdue-reminder", json!({"schedule":reminder}))?;
        let moved_hash = seed_flow(tx, "moved-flow", json!({"manual":true}))?;
        tx.execute(
            "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at) VALUES
             ('due-interval',1,'{\"interval\":\"1m\"}','active',0,?1,0),
             ('overdue-reminder',1,?2,'active',0,?1,0)",
            rusqlite::params![NOW - 1, reminder.to_string()],
        )?;
        tx.execute_batch(
            "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
             SELECT 1,flow_id,version,code_hash,script,manifest FROM installs WHERE flow_id='copied-flow';",
        )?;
        tx.execute_batch(LIVE_RUN)?;
        tx.execute_batch(
            "INSERT INTO trigger_inbox(flow_id,trigger_id,attempt,run_id,admitted_at)
               VALUES('copied-flow','event:original',0,'copied-flow-run',1);
             INSERT INTO flows(flow_id,created_at,owner,state,disabled_by,disabled_reason) VALUES
               ('prior-pause',1,'agent','disabled','operator:person','do not resume'),
               ('unlisted-pause',1,'agent','disabled','operator:restore','prior unrelated pause'),
               ('old-template',1,'moving','disabled','operator:person','do not expire');
             UPDATE flows SET owner='moving',state='disabled',disabled_by='move',
               disabled_reason='moved_pending_approval',disabled_at=1 WHERE flow_id='moved-flow';
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version,seq)
               VALUES('old-template','{}','[]',1,1,1);
             INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at)
               VALUES('old-template',1,'flow_instance_created','{}',1);
             INSERT INTO flow_version_event_outbox(position,flow_id,version,seq,body,retry_at)
               VALUES(1,'copied-flow',1,1,'{}',1);
             INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
               VALUES('prior-pause','provider','lost','Existing grant',1,'copied-flow-run',1,'polling',1,1);
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES('moving','frozen','transfer',1);
             INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,
               attempt,install_id,send_result,request_id,request,provider)
               VALUES('old-card','copied-flow',1,zeroblob(32),'operator','{}','pending',1,
               1,'old-install','filed','provider-card','{}','approvals');
             INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,
               elicitation_id,revision,raised_revision)
               VALUES('old-decision','reenable','copied-flow',1,1,'{}','open',1,'old-request',3,3);
             INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
               VALUES('old-package',1,'return 1;','{}',zeroblob(32),1);
             INSERT INTO package_approvals(package,version,code_hash) VALUES('old-package',1,zeroblob(32));
             INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at,
               send_result,request_id,request,provider)
               VALUES('old-package',1,'old-package-card',zeroblob(32),'operator','{}','pending',1,
               'filed','provider-package','{}','approvals');
             INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,install_id,
               intent_seq,state,created_at,send_result,request_id,request,provider)
               VALUES('copied-flow',1,1,'old-copy-card','ensure',zeroblob(32),'copy-install',1,
               'pending',1,'filed','provider-copy','{}','approvals');
             INSERT INTO outbox(at,kind,flow_id,body) VALUES
               (1,'flow.owner_notice','copied-flow','{}'),
               (1,'run.removed','copied-flow','{\"run_id\":\"gone\",\"install_generation\":2}'),
               (1,'refusal_committed','copied-flow','{}');",
        )?;
        tx.execute(
            "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since,retry_at)
             VALUES('moved-flow','moving','transfer',1,?1,'{\"state\":\"enabled\"}',1,?2)",
            rusqlite::params![moved_hash, NOW + 250_000],
        )?;
        tx.execute(
            "INSERT INTO outbox(at,kind,flow_id,body,retry_at,bus_retry_at) VALUES
             (1,'secret.revoke_flow_grants','copied-flow','{\"version\":1,\"request\":{\"flow_install_id\":\"former-install\"}}',?1,?1),
             (1,'secret.flow_install_status','copied-flow','{}',1,1)",
            [NOW + 250_000],
        )?;
        Ok(())
    }).unwrap();
}

fn copied_id(key: &str) -> String {
    basal_module::codemode::run_id("agent", key)
}

fn seed_program_work(store: &Store) {
    store.write(|tx| {
        for (key, saved_answer) in [("copied", Some(r#"{"answer":"withdrawn"}"#)), ("copied-unsaved", None)] {
            let id = copied_id(key);
            tx.execute(
                "INSERT INTO codemode_runs(run_id,agent_id,program,catalog,catalog_digest,limits,scope,deadline_ms,status,admitted_at)
                 VALUES(?1,'agent','return 666;','[]',printf('%064d',0),'{}','{}',?2,'running',?3)",
                rusqlite::params![id, NOW + 60_000, NOW - 100],
            )?;
            tx.execute(
                "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian,withdrawal,published)
                 VALUES('reserved:broca',?1,?2,?3,'reserved:broca',?4,1)",
                rusqlite::params![key, id, serde_json::to_string(&principals().scope).unwrap(), saved_answer],
            )?;
            tx.execute(
                "INSERT INTO codemode_scopes(run_id,request,opened) VALUES(?1,?2,?3)",
                rusqlite::params![id, json!({"run_id":id,"expires_at_ms":NOW + 60_000}).to_string(),
                    json!({"scope":{"ref":id,"epoch":7},"catalog":[],"expires_at_ms":NOW + 60_000}).to_string()],
            )?;
        }
        tx.execute(
            "INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at)
             VALUES('reserved:broca','{\"call_key\":\"copied\"}','copied-late',?1)",
            [NOW - 1],
        )?;
        tx.execute_batch("INSERT INTO codemode_late_acks VALUES('reserved:broca',40);
                          INSERT INTO outbox(at,kind,flow_id,body) VALUES
                            (1,'codemode.late_result_ready','','{}'),
                            (1,'codemode.late_result_ready','','malformed');")?;
        Ok(())
    }).unwrap();
}

const COPIED_FLOW_TABLES: &[&str] = &[
    "flows",
    "installs",
    "live_runs",
    "run_history",
    "trigger_inbox",
    "outbox",
    "schedules",
    "template_instances",
    "template_event_outbox",
    "flow_version_event_outbox",
    "flow_grant_losses",
    "install_cards",
    "decision_cards",
    "package_approvals",
    "package_cards",
    "catalog_copy_cards",
    "agent_move_holds",
    "agent_move_pending",
];
const COPIED_PROGRAM_TABLES: &[&str] = &[
    "codemode_runs",
    "codemode_tool_calls",
    "codemode_scopes",
    "codemode_late_results",
    "codemode_late_acks",
    "restored_programs",
];

fn rows(conn: &Connection, sql: &str) -> Vec<Vec<SqlValue>> {
    let mut statement = conn.prepare(sql).unwrap();
    let columns = statement.column_count();
    statement
        .query_map([], |row| (0..columns).map(|pos| row.get(pos)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn snapshot(conn: &Connection, tables: &[&str]) -> Vec<Vec<Vec<SqlValue>>> {
    tables
        .iter()
        .map(|table| rows(conn, &format!("SELECT * FROM {table} ORDER BY 1")))
        .collect()
}

fn metadata(conn: &Connection, key: &str) -> String {
    conn.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
        .unwrap()
}

fn read_live(live: &Live) -> Connection {
    Connection::open_with_flags(&live.db_file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

async fn clean_stop(subject: &Subject, mut live: Live) {
    bounded("sending GOODBYE", async {
        write_frame(
            &mut *live.wire.writer.lock().await,
            &frame(FrameType::Goodbye, 0, 0, Value::Null),
        )
        .await
        .unwrap();
    })
    .await;
    bounded("joining provider shutdown", live.provider.take().unwrap())
        .await
        .unwrap();
    bounded("joining the wire reader", live.reader.take().unwrap())
        .await
        .unwrap();
    drop(live);
    subject.join_stopped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_starts_quarantine_the_backup_and_only_unmarked_start_recovers() {
    for (held, empty) in [(true, false), (true, true), (false, false)] {
        let root = common::scratch("restore-start-stop");
        let data = root.join("data");
        let store = staged_backup(&data);
        if !empty {
            seed_flow_work(&store);
            seed_program_work(&store);
        }
        if held {
            let summary = restore_at_rest::prepare(&store, R1).unwrap();
            assert_eq!(summary.counts.reminders_not_started, usize::from(!empty));
            assert_eq!(
                summary.held_flow_ids,
                if empty {
                    vec![]
                } else {
                    vec!["copied-flow", "due-interval", "overdue-reminder"]
                }
            );
        }
        let original_id = store.store_id().to_owned();
        let old_flow = store.read(|c| Ok(snapshot(c, COPIED_FLOW_TABLES))).unwrap();
        let old_program = store
            .read(|c| Ok(snapshot(c, COPIED_PROGRAM_TABLES)))
            .unwrap();
        drop(store);

        let clock = Clock::manual(NOW);
        let subject = Subject {
            clock: Some(clock.clone()),
            event_reader: held,
            ..Default::default()
        };
        let mut held_id = None;
        for start_at in if held {
            vec![NOW, NOW - 60_000]
        } else {
            vec![NOW]
        } {
            // Future retries in the copy would be repaired and become due on
            // an ordinary start after a backwards jump of the wall clock.
            clock.set(start_at);
            let live = subject.spawn(&root).await.unwrap();
            let id = metadata(&read_live(&live), "store_id");
            let probe = live.core.clone();
            assert_eq!(probe.ready_hosts.load(Ordering::SeqCst), !held);
            if held {
                assert_ne!(id, original_id);
                assert_eq!(&id, held_id.get_or_insert_with(|| id.clone()));
                // A held store follows the local Catalog but must not replay
                // a copied request. Wait for both independent startup reads.
                bounded(
                    "the event reader and Catalog requesting their inputs",
                    async {
                        loop {
                            {
                                let calls = probe.transport_calls.lock().unwrap();
                                if calls.iter().any(|(_, op, _)| op == "ckbus.credential")
                                    && calls
                                        .iter()
                                        .any(|(_, op, _)| op == "catalog.install_generation")
                                {
                                    break;
                                }
                            }
                            tokio::task::yield_now().await;
                        }
                    },
                )
                .await;
            } else {
                assert_eq!(id, original_id);
                bounded("ordinary startup cleaning up a copied scope", async {
                    while !probe
                        .transport_calls
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(_, op, _)| op == "codemode.run_scope.close")
                    {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
            }
            clean_stop(&subject, live).await;
            let inspection = offline(&data);
            if held {
                assert_eq!(
                    inspection
                        .read(|c| Ok(snapshot(c, COPIED_FLOW_TABLES)))
                        .unwrap(),
                    old_flow
                );
                assert_eq!(
                    inspection
                        .read(|c| Ok(snapshot(c, COPIED_PROGRAM_TABLES)))
                        .unwrap(),
                    old_program
                );
                assert_eq!(probe.host.total_sends(), 0);
                assert!(probe.host.install_queries().is_empty());
                assert!(probe.transport_calls.lock().unwrap().iter().all(
                    |(module, op, _)| matches!(
                        (module.as_str(), op.as_str()),
                        ("ckbus", "ckbus.credential")
                            | ("entorhinal", "catalog.install_generation")
                    )
                ));
                assert!(!data.join("run-log").exists());
            } else {
                assert!(data.join("run-log").is_dir());
                let recovered = inspection.read(|c| Ok(rows(c,
                    "SELECT f.state,h.history_lost,(SELECT count(*) FROM live_runs WHERE run_id=h.run_id) FROM flows f JOIN run_history h USING(flow_id) WHERE h.run_id='copied-flow-run'"))).unwrap();
                // The run's log isn't in the copy, so the start ends the run.
                assert_eq!(
                    recovered,
                    vec![vec![
                        SqlValue::Text("enabled".into()),
                        SqlValue::Integer(1),
                        SqlValue::Integer(0)
                    ]]
                );
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

struct NoFlowWorkers;

impl basal_module::pool::Spawn for NoFlowWorkers {
    fn spawn(
        &self,
    ) -> Result<basal_module::process::WorkerProcess, basal_module::process::SpawnError> {
        panic!("a refused startup cannot spawn a flow worker")
    }
}

#[test]
fn damaged_restore_evidence_refuses_full_start_before_provider_work() {
    for (damage, message) in [
        ("UPDATE meta SET value='{' WHERE key='restore.at_rest'", "restore.at_rest"),
        ("UPDATE meta SET value=json_set(value,'$.version',2) WHERE key='restore.at_rest'", "unknown version"),
        ("DELETE FROM meta WHERE key='restore.at_rest'", "missing restore.at_rest"),
        ("DELETE FROM meta WHERE key='restore.review_watermark'", "restore.review_watermark: missing record"),
        ("UPDATE meta SET value=json_set(value,'$.version','private-review-text') WHERE key='restore.review_watermark'", "restore.review_watermark: invalid record"),
        ("DELETE FROM restored_programs WHERE run_id=(SELECT min(run_id) FROM restored_programs)", "restored_programs does not match"),
        ("UPDATE sqlite_sequence SET seq=0 WHERE name='outbox'", "outbox: allocator below restore floor"),
        ("INSERT INTO outbox(at,kind,flow_id,body) VALUES(1,'flow.owner_notice','copied-flow','{}')", "outbox: copied position above restore floor"),
        ("INSERT INTO codemode_late_results(custodian,entry,event_id,settled_at) VALUES('reserved:broca','{}','extra',1)", "codemode_late_results: copied position above restore floor"),
        ("UPDATE flows SET disabled_by='changed-owner' WHERE flow_id='copied-flow'", "listed flow copied-flow is not paused by restore"),
        ("UPDATE flows SET state='enabled',disabled_by=NULL WHERE flow_id='unlisted-pause'", "an unremoved flow is not disabled"),
        (LIVE_RUN, "live flow runs remain"),
        ("DROP TRIGGER codemode_runs_terminal_is_final;
          UPDATE codemode_runs SET status='running',ended_at=NULL,duration_ms=NULL,error_code=NULL,error_message=NULL",
         "a restored program is still running"),
    ] {
        let root = common::scratch("restore-evidence");
        let staged = staged_backup(&root);
        seed_flow_work(&staged);
        seed_program_work(&staged);
        let summary = restore_at_rest::prepare(&staged, R1).unwrap();
        let original_id = staged.store_id().to_owned();
        staged.write(|tx| Ok(tx.execute_batch(damage)?)).unwrap();
        let before = staged.read(|c| {
            if damage.starts_with("INSERT INTO outbox") {
                assert_eq!(rows(c, "SELECT max(seq) FROM outbox"), vec![vec![SqlValue::Integer(summary.old_rows_through.outbox as i64 + 1)]]);
            }
            if damage.starts_with("INSERT INTO codemode_late_results") {
                assert_eq!(rows(c, "SELECT max(seq) FROM codemode_late_results"), vec![vec![SqlValue::Integer(summary.old_rows_through.codemode_late_results as i64 + 1)]]);
            }
            Ok(rows(c, "SELECT * FROM meta ORDER BY key"))
        }).unwrap();
        drop(staged);

        let core = Arc::new(MockCore::default());
        let failure = Module::start_with_store(
            module_config(root.join("basal.db"), Clock::manual(NOW)),
            Hosts {
                host: Arc::new(core.host.clone()),
                consent: Arc::new(core.consent.clone()),
                transport: core.clone(),
                catalog: Arc::new(MockCatalog::standard()),
                hooks: Arc::new(NoHooks),
            },
            Arc::new(NoFlowWorkers),
            |_, _| panic!("a refused startup cannot initialize its hosts"),
        )
        .err().expect("damaged evidence must refuse startup");
        assert!(!failure.contains("private-review-text"));
        assert!(failure.contains(message), "{damage}: {failure}");
        assert!(core.transport_calls.lock().unwrap().is_empty());
        assert_eq!(core.host.total_sends(), 0);
        assert!(!root.join("run-log").exists());
        let inspection = offline(&root);
        assert_eq!(inspection.store_id(), original_id);
        assert_eq!(inspection.read(|c| Ok(rows(c, "SELECT * FROM meta ORDER BY key"))).unwrap(), before);
        drop(inspection);
        std::fs::remove_dir_all(root).unwrap();
    }
}

fn program(key: &str, code: &str) -> Value {
    json!({"name":"codemode","call_key":key,"arguments":{"code":code}})
}

fn read_on(id: &str) -> Value {
    json!({"name":"codemode","arguments":{"run_id":id}})
}

fn withdraw(key: &str) -> Value {
    json!({"name":"tool.withdraw","arguments":{"call_key":key}})
}

async fn refused(route: &Route, request: Value, code: &str) {
    let exchange = route.request(request.clone()).await.unwrap();
    match cortexkit_role_tool_provider_conformance::single_terminal(&exchange).unwrap() {
        ObservedFrame::Error(error) => assert_eq!(error.code, code, "{request}: {error:?}"),
        other => panic!("expected {code} for {request}, got {other:?}"),
    }
}

async fn pull(route: &Route, since: &Value) -> Value {
    response(
        route,
        json!({"name":"late_results","arguments":{"since":since}}),
    )
    .await
}

async fn ack(route: &Route, through: &Value) {
    assert_eq!(
        response(
            route,
            json!({"name":"late_results.ack","arguments":{"through":through}})
        )
        .await,
        json!({})
    );
}

async fn held_route(subject: &Subject, live: &Live, carrier: &str) -> Route {
    subject
        .route_with_consumer_capabilities(
            live,
            &principals().stamp(carrier),
            &["tool-result/v1".into(), "held-reply/v1".into()],
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn served_new_programs_remain_local_until_a_different_restore() {
    use cortexkit_role_tool_provider::stop_session::StopSessionArguments;

    let root = common::scratch("restore-chain");
    let data = root.join("data");
    let store = staged_backup(&data);
    seed_program_work(&store);
    let r1 = restore_at_rest::prepare(&store, R1).unwrap();
    let original_id = store.store_id().to_owned();
    let copied_rows = store
        .read(|c| Ok(snapshot(c, COPIED_PROGRAM_TABLES)))
        .unwrap();
    drop(store);

    let clock = Clock::manual(NOW);
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        clock: Some(clock.clone()),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let first_id = metadata(&read_live(&live), "store_id");
    assert_ne!(first_id, original_id);
    let carrier = held_route(&subject, &live, "reserved:broca").await;
    let other = held_route(&subject, &live, "reserved:aft").await;
    let unknown = json!({"answer":"completed","outcome":"unknown","result_retained":false});
    for route in [&carrier, &other] {
        for key in ["copied", "copied-unsaved"] {
            refused(route, program(key, "return 666;"), "unknown_run").await;
            refused(route, read_on(&copied_id(key)), "run_not_found").await;
            assert_eq!(response(route, withdraw(key)).await, unknown);
        }
        assert_eq!(
            response(route, withdraw("not-in-backup")).await,
            json!({"answer":"unknown_call"})
        );
        let empty = pull(route, &Value::Null).await;
        assert_eq!(empty["entries"], json!([]));
        assert_eq!(empty["cursor"]["seq"], 0);
        assert_eq!(pull(route, &empty["cursor"]).await, empty);
        ack(route, &empty["cursor"]).await;
    }
    assert_eq!(
        snapshot(&read_live(&live), COPIED_PROGRAM_TABLES),
        copied_rows
    );
    assert!(live.core.transport_calls.lock().unwrap().is_empty());

    let cursor = pull(&carrier, &Value::Null).await["cursor"].clone();
    *live.core.action_gate.lock().unwrap() = Some(false);
    let marker = root.join("new-action.marker");
    let body = program(
        "local",
        &format!(
            "return await tools.write_marker({{path:{}}});",
            json!(marker)
        ),
    );
    let held = response(&carrier, body.clone()).await;
    assert_eq!(held["held"]["reason"], "running", "{held}");
    let local_id = held["structuredContent"]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    bounded(
        "the local program reaching its action",
        live.core.action_entered.notified(),
    )
    .await;
    refused(&carrier, read_on(&local_id), "run_not_finished").await;
    *live.core.action_gate.lock().unwrap() = Some(true);
    live.core.action_changed.notify_all();

    let page = bounded("the local late reply", async {
        loop {
            let page = pull(&carrier, &cursor).await;
            if page["entries"] != json!([]) {
                break page;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["call_key"], "local");
    assert_eq!(
        page["entries"][0]["result"]["structuredContent"]["value"],
        42
    );
    let read = response(&carrier, read_on(&local_id)).await;
    assert!(
        read["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("\n42"),
        "{read}"
    );
    assert_eq!(std::fs::read(&marker).unwrap(), b"executed");
    let local_seq = page["cursor"]["seq"].as_u64().unwrap();
    assert!(local_seq > r1.old_rows_through.codemode_late_results);
    ack(&carrier, &page["cursor"]).await;
    assert_eq!(
        snapshot(&read_live(&live), &["codemode_late_results"])[0],
        copied_rows[3]
    );

    let stopping = response(&carrier, program("stopping", "await sleep(10000);")).await;
    assert_eq!(stopping["structuredContent"]["status"], "running");
    let stopping_id = stopping["structuredContent"]["run_id"].as_str().unwrap();
    let stopped = response(
        &carrier,
        serde_json::to_value(StopSessionArguments::new("stop-new").into_request()).unwrap(),
    )
    .await;
    assert!(
        stopped["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == stopping_id && item["outcome"] == "stopped"),
        "{stopped}"
    );
    assert_eq!(
        stop_session::status(&live, stopping_id).unwrap(),
        "cancelled"
    );

    let live_probe = live.core.clone();
    drop((carrier, other));
    clean_stop(&subject, live).await;
    assert!(
        live_probe
            .transport_calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, op, body)| op == "codemode.run_scope.close" && body["run_id"] == local_id)
    );

    let store = offline(&data);
    let wake = u64::try_from(
        store
            .read(|c| {
                Ok(c.query_row(
                    "SELECT seq FROM outbox WHERE kind='codemode.late_result_ready' AND
         CASE WHEN json_valid(body) THEN json_extract(body,'$.call_key') END='local'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .unwrap(),
    )
    .unwrap();
    assert!(wake > r1.old_rows_through.outbox);
    let observer = Connection::open(data.join("basal.db")).unwrap();
    let data_version = || {
        observer
            .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let before_repeat = data_version();
    assert_eq!(restore_at_rest::prepare(&store, R1).unwrap(), r1);
    assert_eq!(
        data_version(),
        before_repeat,
        "a same-run offline retry must not commit writes"
    );
    assert_eq!(
        rows(&observer, "SELECT * FROM restored_programs ORDER BY 1"),
        copied_rows[5]
    );
    assert_eq!(metadata(&observer, "store_id"), first_id);
    let r2 = restore_at_rest::prepare(&store, R2).unwrap();
    assert!(
        r2.replacement_checks_pending,
        "same-computer R2 cannot clear the earlier replacement review"
    );
    assert_eq!(store.store_id(), first_id);
    let init: Value =
        serde_json::from_str(&metadata(&observer, "restore.local_initialization")).unwrap();
    assert_eq!(init["run_id"], R2.run_id);
    assert_eq!(init["state"], "not_initialized");
    assert!(init.get("store_id").is_none());
    assert!(r2.old_rows_through.outbox >= wake);
    assert!(r2.old_rows_through.codemode_late_results >= local_seq);
    let excluded = rows(&observer, "SELECT * FROM restored_programs ORDER BY 1");
    assert!(copied_rows[5].iter().all(|row| excluded.contains(row)));
    assert!(excluded.contains(&vec![SqlValue::Text(local_id.clone())]));
    drop((observer, store));

    let mut second_id = None;
    for advance_past_retention in [false, true] {
        let live = subject.spawn(&root).await.unwrap();
        let conn = read_live(&live);
        let id = metadata(&conn, "store_id");
        assert_ne!(id, first_id);
        assert_eq!(&id, second_id.get_or_insert_with(|| id.clone()));
        let init: Value =
            serde_json::from_str(&metadata(&conn, "restore.local_initialization")).unwrap();
        assert_eq!(init["state"], "initialized");
        assert_eq!(init["store_id"], id);
        drop(conn);
        let route = held_route(&subject, &live, "reserved:broca").await;
        refused(&route, body.clone(), "unknown_run").await;
        refused(&route, read_on(&local_id), "run_not_found").await;
        assert_eq!(pull(&route, &Value::Null).await["entries"], json!([]));
        if advance_past_retention {
            // Age the feed without pulling again or providing a connected bus.
            let conn = read_live(&live);
            let outbox = snapshot(&conn, &["outbox"]);
            assert!(
                !rows(
                    &conn,
                    "SELECT seq FROM codemode_late_results WHERE event_id='copied-late'"
                )
                .is_empty()
            );
            clock.set(NOW + 8 * 24 * common::HOUR);
            bounded("retention aging the copied feed", async {
                while !rows(&conn, "SELECT seq FROM codemode_late_results").is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert_eq!(
                snapshot(&conn, &["outbox"]),
                outbox,
                "retention sends no wake or acknowledgement"
            );
            assert_eq!(
                rows(&conn, "SELECT * FROM restored_programs ORDER BY 1"),
                excluded
            );
        }
        drop(route);
        clean_stop(&subject, live).await;
    }
    assert!(!data.join("run-log").exists());
    std::fs::remove_dir_all(root).unwrap();
}
