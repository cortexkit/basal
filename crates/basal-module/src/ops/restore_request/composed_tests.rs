use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use basal_core::{RestoreHold, Store, ids, run_store::lock_order::assert_lock_free};
use basal_host::transport::WireError;
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use super::{
    read_tests::{assert_error, finished},
    submit_tests::{KEEP, SWITCH, receipt, saved, scheduled},
    *,
};
use crate::{
    catalog_consumer::tests::RestoreEvidenceFixture,
    restore_service::tests::{RUN, exercise_at, restart, run_report},
};

const OWNER: &str = "agent-owned-restore";
const SCRIPT: &str = "return 1;";
const RECORD: &str = "fixture-grant-record";
// Encodes {"id":"fixture-grant-record","kind":"fleet-grant/v1"}.
const RECORD_B64: &str = "eyJpZCI6ImZpeHR1cmUtZ3JhbnQtcmVjb3JkIiwia2luZCI6ImZsZWV0LWdyYW50L3YxIn0";

fn manifest(flow: &str, keyed: bool) -> String {
    let mut value = json!({
        "id":flow,"version":1,"purpose":"Check for changes",
        "explanation":"Return a summary without making any calls.",
        "trigger":{"schedule":{"interval":"1h"}},
    });
    if keyed {
        value["secrets"] = json!([{"name":"key","credential":"key",
            "target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}]);
    }
    value.to_string()
}

fn seed(tx: &Transaction<'_>, flow: &str, keyed: bool, record: bool) -> basal_core::Result<()> {
    let text = manifest(flow, keyed);
    let hash = ids::code_hash(SCRIPT, &text);
    tx.execute(
        "INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
         VALUES (?1,?2,'enabled',1,1)",
        params![flow, OWNER],
    )?;
    tx.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,
                              approval_ref,install_id)
         VALUES (?1,1,?2,?3,?4,?5,'approved',1,'approved',?1)",
        params![flow, hash.as_slice(), text, SCRIPT, OWNER],
    )?;
    if record {
        let statements = json!([{"fleet_key":{"kind":"grant","name":"key"},
                                "grant":{"record_b64url":RECORD_B64}}]);
        tx.execute(
            "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,
                   decided_by,created_at,decided_at,install_id,statements)
             VALUES ('copied-card-' || ?1,?1,1,?2,?3,'{}','approved','operator',1,2,?1,?4)",
            params![flow, hash.as_slice(), OWNER, statements.to_string()],
        )?;
    }
    Ok(())
}

fn home(params: Value) -> Value {
    assert_eq!(params, json!({"agentIds":[OWNER]}));
    json!({"agents":[{"agent_id":OWNER,"known":true,"stale":false,"status":"held_here","epoch":1}]})
}

fn vault_call(params: Value, timeout: Duration, flow: &str) {
    assert!(!timeout.is_zero() && timeout <= Duration::from_secs(1));
    let hash = ids::hex(&ids::code_hash(SCRIPT, &manifest(flow, true)));
    assert_eq!(
        params,
        json!({"flow_install_id":flow,"flow_version":1,"flow_code_hash":hash})
    );
}

async fn request(
    fixture: &RestoreEvidenceFixture,
    service: &ModuleHandle,
    method: &str,
    params: Value,
) -> OpResult {
    let frame = json!({"method":method,"params":params}).to_string();
    let wire = serde_json::from_str(&frame).unwrap();
    handle(
        fixture.module().clone(),
        &Caller::OperatorApp,
        &wire,
        frame.as_bytes(),
        &restore_service::Connection::new(service),
    )
    .await
}

fn counts(store: &Store) -> (i64, i64, i64) {
    store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT (SELECT count(*) FROM flows WHERE state='disabled'),
                    (SELECT count(*) FROM restored_customs),
                    (SELECT count(*) FROM install_cards)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
        .unwrap()
}

#[tokio::test]
async fn unchecked_kinds_shown_in_the_review_say_why_they_stay_off() {
    let fixture = RestoreEvidenceFixture::with_setup(
        Some(RUN),
        &[],
        Box::new(|_, method, params, _| {
            assert_eq!(method, "agent.where_many");
            Ok(home(params))
        }),
        |module| {
            module.rt.store().write(|tx| {
                for flow in ["catalog-copy", "registered"] {
                    seed(tx, flow, false, false)?;
                    tx.execute("UPDATE flows SET package=?1 WHERE flow_id=?1", [flow])?;
                }
                tx.execute(
                    "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,event_seq)
                     VALUES('catalog-copy','catalog-copy',?1,'on',1,1,1)", [OWNER],
                )?;
                let text = manifest("registered", false);
                let hash = ids::code_hash(SCRIPT, &text);
                tx.execute(
                    "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                     VALUES ('registered',1,?1,?2,?3,1)", params![SCRIPT, text, hash.as_slice()],
                )?;
                Ok(())
            }).unwrap();
        },
    );
    exercise_at(
        None,
        true,
        true,
        finished(run_report(RUN, "finished")),
        |_| {},
        async |service| {
            let status = request(&fixture, service, "flow.restore_status", json!({}))
                .await
                .unwrap();
            assert_eq!(status["restore"]["count"], 0);
            for (flow, code, group) in [
                ("catalog-copy", "restore_kind_stays_off", "settings"),
                (
                    "registered",
                    "restore_package_approval_required",
                    "permission",
                ),
            ] {
                let row = fixture
                    .module()
                    .handle(
                        &Caller::OperatorApp,
                        "flow.details",
                        json!({"flow_id":flow}),
                    )
                    .unwrap();
                assert_eq!(row["restore"]["would_resume"], false);
                assert_eq!(
                    row["restore"]["causes"],
                    json!([{"code":code,"group":group}])
                );
            }
        },
    )
    .await;
}

#[tokio::test]
async fn silent_vault_leaves_time_for_review_and_keep_all_off() {
    let status_calls = Arc::new(AtomicUsize::new(0));
    let calls = status_calls.clone();
    let fixture = RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new(move |module, method, params, timeout| {
            assert_lock_free();
            match (module, method) {
                ("entorhinal", "agent.where_many") => Ok(home(params)),
                ("claustrum", "secret.flow_install_status") => {
                    let flow = params["flow_install_id"].as_str().unwrap().to_owned();
                    vault_call(params, timeout, &flow);
                    calls.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(timeout);
                    Err(WireError::TimedOut("no vault reply".into()))
                }
                _ => panic!("unexpected call {module}/{method}"),
            }
        }),
        |module| {
            module
                .rt
                .store()
                .write(|tx| {
                    for i in 0..8 {
                        seed(tx, &format!("keyed-{i:03}"), true, false)?;
                        seed(tx, &format!("keyless-{i:03}"), false, false)?;
                    }
                    Ok(())
                })
                .unwrap();
        },
    );
    let store = fixture.module().rt.store();
    assert_eq!(counts(store), (16, 0, 0));
    let mut steps = finished(run_report(RUN, "finished"));
    steps.extend(finished(run_report(RUN, "finished")));
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            let review = tokio::time::timeout(
                Duration::from_secs(5),
                request(&fixture, service, "flow.restore_status", json!({})),
            )
            .await
            .expect("review should return within its budget")
            .unwrap();
            assert_eq!(review["restore"]["count"], 8);
            assert_eq!(status_calls.load(Ordering::Relaxed), 8);
            let id = review["restore"]["review_id"].as_str().unwrap();
            let kept = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":KEEP,
                }),
            )
            .await
            .unwrap();
            assert_eq!(kept, receipt(id, KEEP));
            assert_eq!(status_calls.load(Ordering::Relaxed), 8);
        },
    )
    .await;
    assert_eq!(counts(store), (16, 8, 0));
    assert!(saved(store).is_some());
}

#[tokio::test]
async fn late_workspace_checks_still_allow_keep_all_off_on_another_computer() {
    let workspace_reads = Arc::new(AtomicUsize::new(0));
    let reads = workspace_reads.clone();
    let fixture = RestoreEvidenceFixture::with_setup(
        Some(RUN),
        &[],
        Box::new(move |module, method, params, timeout| {
            assert_eq!(module, "entorhinal");
            assert_eq!(method, "agent.fleet_identity");
            assert_eq!(params, json!({}));
            assert!(!timeout.is_zero() && timeout <= Duration::from_secs(5));
            reads.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(timeout + Duration::from_millis(10));
            Ok(
                json!({"agents":[{"agentId":OWNER,"workspace":{"id":"space"},
                "role":"owner","project":{"id":"project"}}]}),
            )
        }),
        |module| {
            module
                .rt
                .store()
                .write(|tx| {
                    for flow in ["workspace-first", "workspace-second"] {
                        seed(tx, flow, false, false)?;
                        let mut text: Value = serde_json::from_str(&manifest(flow, false)).unwrap();
                        text["audience"] = json!({"kind":"workspace","id":"space"});
                        let text = text.to_string();
                        let hash = ids::code_hash(SCRIPT, &text);
                        tx.execute(
                            "UPDATE installs SET manifest=?2,code_hash=?3 WHERE flow_id=?1",
                            params![flow, text, hash.as_slice()],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();
        },
    );
    fixture.register_workspace("space", OWNER);
    fixture.module().install_settings.apply(Default::default());
    let mut steps = finished(run_report(RUN, "finished"));
    steps.extend(finished(run_report(RUN, "finished")));
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            let shown = request(&fixture, service, "flow.restore_status", json!({}))
                .await
                .unwrap();
            assert_eq!(shown["restore"]["count"], 0);
            let id = shown["restore"]["review_id"].as_str().unwrap();
            let answer = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":KEEP,
                }),
            )
            .await
            .unwrap();
            assert_eq!(answer, receipt(id, KEEP));
        },
    )
    .await;
    assert_eq!(
        workspace_reads.load(Ordering::Relaxed),
        1,
        "Keep all off asked for fresh workspace evidence"
    );
    assert_eq!(counts(fixture.module().rt.store()).0, 2);
}

#[tokio::test]
async fn unreadable_rows_stay_off_without_blocking_status_pages_or_the_answer() {
    for (own, choice) in [(true, SWITCH), (false, KEEP)] {
        let transport = Box::new(|_: &str, method: &str, params, _: Duration| {
            assert_eq!(method, "agent.where_many");
            Ok(home(params))
        });
        let setup = |module: &crate::module::Module| {
            module
                .rt
                .store()
                .write(|tx| {
                    for flow in ["okay", "unknown-manifest", "unknown-schedule"] {
                        seed(tx, flow, false, false)?;
                    }
                    Ok(())
                })
                .unwrap();
        };
        let fixture = if own {
            RestoreEvidenceFixture::with_own_computer(RUN, transport, setup)
        } else {
            RestoreEvidenceFixture::with_setup(Some(RUN), &[], transport, setup)
        };
        let store = fixture.module().rt.store();
        store
            .write(|tx| {
                tx.execute_batch(
                    r#"
                INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,updated_at)
                    VALUES('unknown-schedule',1,'{"interval":"obsolete unit"}','disabled',100,100);
                UPDATE installs SET manifest='{' WHERE flow_id='unknown-manifest';
            "#,
                )?;
                Ok(())
            })
            .unwrap();
        let mut steps: Vec<_> = (0..2)
            .flat_map(|_| finished(run_report(RUN, "finished")))
            .collect();
        steps.push(restart(scheduled()));
        exercise_at(
            None,
            true,
            true,
            steps,
            |_| {},
            async |service| {
                let shown = request(&fixture, service, "flow.restore_status", json!({}))
                    .await
                    .unwrap();
                assert_eq!(shown["restore"]["count"], usize::from(own));
                let id = shown["restore"]["review_id"].as_str().unwrap();
                let page = request(
                    &fixture,
                    service,
                    "flow.restore_status",
                    json!({
                        "run":RUN,"review_id":id,"offset":0,
                    }),
                )
                .await
                .unwrap();
                assert_eq!(shown["restore"], page["restore"]);
                let overview = fixture
                    .module()
                    .handle(&Caller::OperatorApp, "flow.overview", json!({}))
                    .unwrap();
                for name in ["unknown-manifest", "unknown-schedule"] {
                    let row = overview["flows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|row| row["flow_id"] == name)
                        .unwrap();
                    assert!(row["when"].is_null());
                    assert_eq!(row["restore"]["would_resume"], false);
                    assert_eq!(row["restore"]["causes"][0]["code"], "restore_not_verified");
                }
                let answer = request(
                    &fixture,
                    service,
                    "flow.restore_resume",
                    json!({
                        "run":RUN,"review_id":id,"choice":choice,
                    }),
                )
                .await
                .unwrap();
                assert_eq!(answer, receipt(id, choice));
            },
        )
        .await;
        assert_eq!(counts(store).0, if own { 2 } else { 3 });
    }
}

#[tokio::test]
async fn uneven_vault_makes_progress_without_changing_the_review_or_losing_approvals() {
    let phase = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let peak = Arc::new(AtomicUsize::new(0));
    let fixture = RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new({
            let (phase, seen, peak) = (phase.clone(), seen.clone(), peak.clone());
            let active = AtomicUsize::new(0);
            move |module, method, params, timeout| {
                assert_lock_free();
                match (module, method) {
                    ("entorhinal", "agent.where_many") => Ok(home(params)),
                    ("claustrum", "secret.flow_install_status") => {
                        let flow = params["flow_install_id"].as_str().unwrap().to_owned();
                        let index: u64 = flow.strip_prefix("keyed-").unwrap().parse().unwrap();
                        vault_call(params, timeout, &flow);
                        *seen.lock().unwrap().entry(flow).or_default() += 1;
                        peak.fetch_max(
                            active.fetch_add(1, Ordering::Relaxed) + 1,
                            Ordering::Relaxed,
                        );
                        let phase = phase.load(Ordering::Relaxed);
                        let unavailable = phase == 0 && index != 1;
                        std::thread::sleep(if unavailable {
                            timeout
                        } else {
                            Duration::from_millis(5 + index % 17)
                        });
                        active.fetch_sub(1, Ordering::Relaxed);
                        assert_ne!(phase, 2, "status and answer must reuse the cached reports");
                        if unavailable {
                            Err(WireError::TimedOut("no vault reply yet".into()))
                        } else {
                            Ok(
                                json!({"items":[{"name":"key","kind":"grant","state":"granted","record_id":RECORD}]}),
                            )
                        }
                    }
                    _ => panic!("unexpected call {module}/{method}"),
                }
            }
        }),
        |module| {
            module
                .rt
                .store()
                .write(|tx| {
                    for i in 0..200 {
                        seed(tx, &format!("keyed-{i:03}"), true, true)?;
                    }
                    Ok(())
                })
                .unwrap();
        },
    );
    let store = fixture.module().rt.store();
    let mut steps: Vec<_> = (0..3)
        .flat_map(|_| finished(run_report(RUN, "finished")))
        .collect();
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            assert_error(
                request(&fixture, service, "flow.restore_status", json!({})).await,
                "restore_pending",
                &[],
            );
            assert_eq!(counts(store), (200, 0, 200));
            assert!(saved(store).is_none());
            let asked_first = seen.lock().unwrap().len();
            assert!((2..200).contains(&asked_first));

            phase.store(1, Ordering::Relaxed);
            let shown = request(&fixture, service, "flow.restore_status", json!({}))
                .await
                .unwrap();
            let eligible = 200 - asked_first + 1;
            assert_eq!(shown["restore"]["count"], eligible);
            assert_eq!(seen.lock().unwrap()["keyed-001"], 1);
            assert!((2..=8).contains(&peak.load(Ordering::Relaxed)));
            phase.store(2, Ordering::Relaxed);
            let again = request(&fixture, service, "flow.restore_status", json!({}))
                .await
                .unwrap();
            assert_eq!(shown, again);
            let id = shown["restore"]["review_id"].as_str().unwrap();
            let answer = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":SWITCH,
                }),
            )
            .await
            .unwrap();
            assert_eq!(answer, receipt(id, SWITCH));
            assert_eq!(
                counts(store),
                ((200 - eligible) as i64, (200 - eligible) as i64, 200)
            );
            assert_eq!(seen.lock().unwrap().len(), 200);
            assert!(seen.lock().unwrap().values().all(|&count| count == 1));
        },
    )
    .await;
    assert!(matches!(store.restore_hold(), RestoreHold::Held(_)));
}

#[tokio::test]
async fn partial_vault_timeout_completes_the_review_and_leaves_the_row_off() {
    let calls = Arc::new(AtomicUsize::new(0));
    let fixture = RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new({
            let calls = calls.clone();
            move |module, method, params, timeout| match (module, method) {
                ("entorhinal", "agent.where_many") => Ok(home(params)),
                ("claustrum", "secret.flow_install_status") => {
                    calls.fetch_add(1, Ordering::Relaxed);
                    let flow = params["flow_install_id"].as_str().unwrap();
                    vault_call(params.clone(), timeout, flow);
                    if flow == "unanswered-key" {
                        Err(WireError::TimedOut("this key has no reply".into()))
                    } else {
                        Ok(
                            json!({"items":[{"name":"key","kind":"grant","state":"granted","record_id":RECORD}]}),
                        )
                    }
                }
                _ => panic!("unexpected call {module}/{method}"),
            }
        }),
        |module| {
            module
                .rt
                .store()
                .write(|tx| {
                    seed(tx, "answered-key", true, true)?;
                    seed(tx, "unanswered-key", true, true)
                })
                .unwrap();
        },
    );
    let mut steps: Vec<_> = (0..3)
        .flat_map(|_| finished(run_report(RUN, "finished")))
        .collect();
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            let first = request(&fixture, service, "flow.restore_status", json!({})).await;
            let shown = first.expect("every row was asked; a timeout must not prevent the review");
            assert_eq!(shown["restore"]["count"], 1);
            assert_eq!(
                request(&fixture, service, "flow.restore_status", json!({}))
                    .await
                    .unwrap(),
                shown
            );
            let id = shown["restore"]["review_id"].as_str().unwrap();
            let choice = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":SWITCH,
                }),
            )
            .await
            .unwrap();
            assert_eq!(choice, receipt(id, SWITCH));
            let rt = &fixture.module().rt;
            assert!(rt.flow("answered-key").unwrap().unwrap().enabled);
            assert!(!rt.flow("unanswered-key").unwrap().unwrap().enabled);
            assert_eq!(calls.load(Ordering::Relaxed), 2);
        },
    )
    .await;
}

#[tokio::test]
async fn unreadable_restored_schedule_explains_the_pause_after_restart() {
    let fixture = RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new(|_, method, params, _| {
            assert_eq!(method, "agent.where_many");
            Ok(home(params))
        }),
        |module| {
            module.rt.store().write(|tx| {
                seed(tx, "readable", false, false)?;
                seed(tx, "unreadable-schedule", false, false)?;
                // This was already a disabled schedule, so placement doesn't
                // need to compile it to stop its work.
                tx.execute_batch(
                    "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,updated_at)
                     VALUES('unreadable-schedule',1,'{\"interval\":\"obsolete unit\"}','disabled',100,100);",
                )?;
                Ok(())
            }).unwrap();
        },
    );
    let mut steps = finished(run_report(RUN, "finished"));
    steps.extend(finished(run_report(RUN, "finished")));
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            let shown = request(&fixture, service, "flow.restore_status", json!({}))
                .await
                .unwrap();
            assert_eq!(shown["restore"]["count"], 1);
            let id = shown["restore"]["review_id"].as_str().unwrap();
            let choice = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":KEEP,
                }),
            )
            .await
            .unwrap();
            assert_eq!(choice, receipt(id, KEEP));
        },
    )
    .await;

    let fixture = fixture.reopen();
    let module = fixture.module();
    assert!(!module.automations_held());
    let params = json!({"flow_id":"unreadable-schedule"});
    let row = module
        .handle(&Caller::OperatorApp, "flow.details", params.clone())
        .unwrap();
    let sentence = "This automation's saved schedule can't be read, so it stays off. Remove it and set it up again.";
    assert_eq!(row["disabled"]["reason"], sentence);
    assert_eq!(
        row["disabled"]["causes"],
        json!([{"code":"restore_schedule_unreadable","group":"settings"}])
    );
    assert!(row["when"].is_null());
    assert!(row["trigger"].is_null());
    assert_eq!(row["allowed_actions"], json!(["uninstall"]));
    let refusal = module
        .handle(&Caller::OperatorApp, "flow.enable", params)
        .unwrap_err();
    assert_eq!(refusal.message, sentence);
    assert_eq!(
        refusal.detail.unwrap()["causes"],
        json!([{"code":"restore_schedule_unreadable","group":"settings","started":"no"}])
    );
}

#[tokio::test]
async fn flow_tool_reports_restart_not_review_after_recording_the_choice() {
    let fixture = RestoreEvidenceFixture::with_own_computer(
        RUN,
        Box::new(|_, method, params, _| {
            assert_eq!(method, "agent.where_many");
            Ok(home(params))
        }),
        |module| {
            module
                .rt
                .store()
                .write(|tx| seed(tx, "flow", false, false))
                .unwrap()
        },
    );
    let module = fixture.module();
    let context = crate::tool::Context {
        principal: subc_protocol::Principal::Direct,
        scope: None,
        bind_identity: subc_protocol::BindIdentity::new("test-carrier", "test-session"),
        call_mode: cortexkit_role_tool_provider::CallMode::Classic,
        consumer_capabilities: None,
    };
    let invocation =
        serde_json::from_value(json!({"name":"flow","arguments":{"action":"list"}})).unwrap();
    let before = module.flow_tool(&context, &invocation).unwrap_err();
    assert_eq!(
        before.message,
        "Automations is waiting for review after a restore. Try again after the review."
    );

    let mut steps = finished(run_report(RUN, "finished"));
    steps.extend(finished(run_report(RUN, "finished")));
    steps.push(restart(scheduled()));
    exercise_at(
        None,
        true,
        true,
        steps,
        |_| {},
        async |service| {
            let shown = request(&fixture, service, "flow.restore_status", json!({}))
                .await
                .unwrap();
            let id = shown["restore"]["review_id"].as_str().unwrap();
            let choice = request(
                &fixture,
                service,
                "flow.restore_resume",
                json!({
                    "run":RUN,"review_id":id,"choice":KEEP,
                }),
            )
            .await
            .unwrap();
            assert_eq!(choice, receipt(id, KEEP));
            let after = module.flow_tool(&context, &invocation).unwrap_err();
            assert_eq!(after.code, before.code);
            assert_eq!(after.detail, before.detail);
            assert_eq!(
                after.message,
                "Automations wait for a restart after the restore. Try again in a moment."
            );
            let management = module
                .handle(
                    &Caller::OperatorApp,
                    "flow.enable",
                    json!({"flow_id":"flow"}),
                )
                .unwrap_err();
            assert_eq!(management.message, after.message);
        },
    )
    .await;
}
