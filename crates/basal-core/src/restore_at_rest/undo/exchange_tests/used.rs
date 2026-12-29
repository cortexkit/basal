use super::*;

use basal_host::mock::MockHost;
use basal_proto::JsonText;
use serde_json::Value;

use crate::admission::Admission;
use crate::cards::Decision;
use crate::install::{InstallRequest, Validation};
use crate::restore_at_rest::undo::use_mark;

#[path = "used/programs.rs"]
mod programs;

const DUE: i64 = 61_000;
const NEXT: i64 = 121_000;
const ACTION: &str = "use-action";

fn request(flow: &str, author: &str, trigger: Value) -> InstallRequest {
    InstallRequest {
        script: "return 1;".into(), author: author.into(), loop_override: false,
        manifest: json!({"id":flow,"version":1,"purpose":"Test replacement use",
            "explanation":"Checks whether Undo suppresses the original timer after a single action.",
            "trigger":trigger}).to_string(),
    }
}

fn seed(rt: &Runtime, flow: &str, author: &str, trigger: Value) -> [u8; 32] {
    let installed = rt.install(&request(flow, author, trigger)).unwrap();
    rt.approve(flow, 1, &installed.code_hash, "use-fixture")
        .unwrap();
    installed.code_hash
}

fn interval() -> Value {
    json!({"schedule":{"interval":"1m"}})
}

fn exercise<S>(
    name: &str,
    expected: ReplacementUse,
    setup: impl FnOnce(&Runtime) -> S,
    action: impl FnOnce(&Runtime, S, &Vault),
) {
    let original = Disk::new(name);
    let vault = Arc::new(Vault::default());
    let rt = original.runtime(&vault, 1_000);
    seed(&rt, "undo-timer", "operator", interval());
    let setup = setup(&rt);
    let replacement = Disk::backup(rt.store(), "use-branch");
    drop(rt);
    replacement.prepare(PLACEMENT, ReleaseChoice::SwitchBackOn);

    let rt = replacement.runtime(&vault, PLACED + 2);
    assert_eq!(
        replacement
            .capture(PLACEMENT, UNDONE)
            .effects
            .replacement_use(),
        ReplacementUse::Unused,
        "{name}: restore alone"
    );
    action(&rt, setup, &vault);
    rt.store()
        .read(|c| {
            let unused = use_mark::read_unused(c)?;
            assert_eq!(
                unused,
                (expected == ReplacementUse::Unused).then(|| (PLACEMENT.run_id.into(), PLACED)),
                "{name}: durable use mark"
            );
            Ok(())
        })
        .unwrap();
    drop(rt);
    let handoff = replacement.capture(PLACEMENT, UNDONE);
    assert_eq!(
        handoff.effects.replacement_use(),
        expected,
        "{name}: captured use"
    );
    original.apply(name, PLACEMENT, UNDONE, &handoff);

    let returned = original.runtime(&vault, UNDONE);
    let stored_due = returned
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT next_due_ms FROM schedules WHERE flow_id='undo-timer'",
                [],
                |r| r.get::<_, i64>(0),
            )?)
        })
        .unwrap();
    let due = |now| {
        returned.config().clock.set(now);
        let report = returned.scheduler().unwrap().tick().unwrap();
        report
            .admitted
            .iter()
            .filter(|fire| fire.flow_id == "undo-timer")
            .map(|fire| {
                assert!(matches!(fire.admission, Admission::Admitted { .. }));
                fire.due.as_millisecond()
            })
            .collect::<Vec<_>>()
    };
    if expected == ReplacementUse::Used {
        assert_eq!(stored_due, NEXT, "{name}: timer cursor");
        assert!(due(UNDONE).is_empty(), "{name}: suppressed timer rang");
        assert_eq!(due(NEXT), [NEXT], "{name}: next timer");
    } else {
        assert_eq!(stored_due, DUE, "{name}: timer cursor");
        assert_eq!(due(UNDONE), [DUE], "{name}: untouched timer");
    }
    vault.assert_done();
}

#[test]
fn exchange_use_distinguishes_new_retried_refused_duplicate_tombstoned_and_rolled_back_runs() {
    for author in ["operator", "local:direct"] {
        for (case, expected) in [
            ("new", ReplacementUse::Used),
            ("retry", ReplacementUse::Used),
            ("refused", ReplacementUse::Unused),
            ("duplicate", ReplacementUse::Unused),
            ("tombstone", ReplacementUse::Unused),
            ("rollback", ReplacementUse::Unused),
        ] {
            exercise(
                &format!("{author}-{case}"),
                expected,
                |rt| {
                    seed(rt, ACTION, author, interval());
                    if matches!(case, "retry" | "tombstone") {
                        let Admission::Admitted { run_id } =
                            rt.admit_trigger(ACTION, "prior", JsonText::null()).unwrap()
                        else {
                            panic!("expected a fixture run");
                        };
                        rt.cancel(&run_id, "operator").unwrap();
                        if case == "tombstone" {
                            assert!(
                                crate::run_retention::prune(rt.store(), 20_000, 0)
                                    .unwrap()
                                    .pruned
                                    .contains(&run_id)
                            );
                        }
                        Some(run_id)
                    } else {
                        None
                    }
                },
                |rt, prior, _| {
                    let admit = |flow, trigger| rt.admit_trigger(flow, trigger, JsonText::null());
                    match case {
                        "new" => assert!(matches!(
                            admit(ACTION, "new").unwrap(),
                            Admission::Admitted { .. }
                        )),
                        "retry" => assert!(matches!(
                            rt.retrigger(&prior.unwrap()).unwrap(),
                            Admission::Admitted { .. }
                        )),
                        "refused" => {
                            assert_eq!(admit("unknown", "never").unwrap(), Admission::NotApproved)
                        }
                        "duplicate" => {
                            let Admission::Admitted { run_id } = admit(ACTION, "fresh").unwrap()
                            else {
                                panic!("expected a local inbox entry");
                            };
                            // Restore retires copied inbox entries into tombstones.
                            // Isolate duplicate handling using a local admission.
                            rt.store()
                                .write(|tx| use_mark::prepare_in_tx(tx, PLACEMENT.run_id, PLACED))
                                .unwrap();
                            assert_eq!(
                                admit(ACTION, "fresh").unwrap(),
                                Admission::Duplicate { run_id }
                            );
                        }
                        "tombstone" => assert_eq!(
                            admit(ACTION, "prior").unwrap(),
                            Admission::Tombstoned {
                                run_id: prior.unwrap()
                            }
                        ),
                        "rollback" => {
                            let context = rt.admit_context().unwrap();
                            let result = rt.store().write(|tx| {
                                let outcome = rt.staged_admission().fixture_current(
                                    tx,
                                    ACTION,
                                    "aborted",
                                    JsonText::null(),
                                    &context,
                                )?;
                                assert!(matches!(outcome, Admission::Admitted { .. }));
                                assert!(use_mark::read_unused(tx)?.is_none());
                                Err::<(), _>(crate::CoreError::Invalid(
                                    "test rollback after admission".into(),
                                ))
                            });
                            assert!(
                                matches!(result, Err(crate::CoreError::Invalid(reason)) if reason == "test rollback after admission")
                            );
                            assert!(
                                rt.store()
                                    .read(|c| Ok(!c.query_row(
                                        "SELECT EXISTS(SELECT 1 FROM live_runs WHERE flow_id=?1)",
                                        [ACTION],
                                        |r| r.get::<_, bool>(0)
                                    )?))
                                    .unwrap()
                            );
                        }
                        _ => unreachable!(),
                    }
                },
            );
        }
    }
}

#[test]
fn exchange_use_preview_and_reads_leave_the_original_timer_due() {
    for author in ["operator", "local:direct"] {
        exercise(
            &format!("{author}-preview"),
            ReplacementUse::Unused,
            |_| (),
            |rt, (), _| {
                assert!(rt.flow("undo-timer").unwrap().is_some());
                let root = Disk::new("preview-parent");
                let scratch = Runtime::scratch_for_dry_run(
                    &root.0,
                    Arc::new(MockHost::new()),
                    Arc::new(MockCatalog::standard()),
                    Arc::new(NoHooks),
                    None,
                    rt.config().clone(),
                )
                .unwrap();
                let request = request("preview", author, interval());
                let manifest = crate::Manifest::parse(&request.manifest).unwrap();
                let prepared = scratch
                    .prepare_preview(
                        &request,
                        &manifest,
                        Validation {
                            warnings: Vec::new(),
                            tool_policies: Default::default(),
                            changes_elsewhere: false,
                        },
                        None,
                    )
                    .unwrap();
                assert!(matches!(
                    prepared.admit_trigger("preview", JsonText::null()).unwrap(),
                    Admission::Admitted { .. }
                ));
                assert!(rt.flow("preview").unwrap().is_none());
            },
        );
    }
}

#[test]
fn exchange_use_distinguishes_accepted_flow_template_catalog_and_install_writes() {
    for author in ["operator", "local:direct"] {
        for (case, expected) in [
            ("install", ReplacementUse::Used),
            ("same-install", ReplacementUse::Unused),
            ("approve", ReplacementUse::Used),
            ("decision", ReplacementUse::Used),
            ("pause", ReplacementUse::Used),
            ("resume", ReplacementUse::Used),
            ("uninstall", ReplacementUse::Used),
            ("noop-resume", ReplacementUse::Unused),
            ("template", ReplacementUse::Used),
            ("catalog", ReplacementUse::Used),
        ] {
            let actor = if author == "operator" {
                crate::Actor::Operator("operator".into())
            } else {
                crate::Actor::Operator("local-direct".into())
            };
            exercise(
                &format!("{author}-{case}"),
                expected,
                |rt| match case {
                    "approve" | "decision" => Some(
                        rt.install(&request(ACTION, author, interval()))
                            .unwrap()
                            .code_hash,
                    ),
                    "resume" => {
                        seed(rt, ACTION, author, interval());
                        assert!(
                            rt.disable_flow(ACTION, &actor, "paused before placement")
                                .unwrap()
                        );
                        None
                    }
                    "template" => {
                        let manifest = json!({"id":"use-template","version":1,"purpose":"Test a new template instance",
                            "trigger":{"schedule":{"interval":"1h"}}, "params":{"name":{"type":"string","max_bytes":24}},
                            "template":{"max_per_agent":10,"max_lifetime":"1d"}});
                        crate::test_support::seed_stored_version(
                            rt,
                            "return true;",
                            &manifest.to_string(),
                            true,
                        )
                        .unwrap();
                        None
                    }
                    "install" | "catalog" => None,
                    _ => Some(seed(rt, ACTION, author, interval())),
                },
                |rt, hash, _| {
                    match case {
                        "install" | "same-install" => assert_eq!(
                            rt.install(&request(ACTION, author, interval()))
                                .unwrap()
                                .new,
                            case == "install"
                        ),
                        "approve" => {
                            rt.approve(ACTION, 1, &hash.unwrap(), "new approval")
                                .unwrap();
                        }
                        "decision" => {
                            // The copied pending card is retired at release. File a
                            // fresh local card, then isolate the decision's mark.
                            let card = rt
                                .record_card(ACTION, 1, &hash.unwrap(), author, "{}")
                                .unwrap();
                            rt.store()
                                .write(|tx| use_mark::prepare_in_tx(tx, PLACEMENT.run_id, PLACED))
                                .unwrap();
                            rt.decide_card(&card.card_id, Decision::Approve, author)
                                .unwrap();
                        }
                        "pause" => assert!(
                            rt.disable_flow(ACTION, &actor, "paused on replacement")
                                .unwrap()
                        ),
                        "resume" | "noop-resume" => {
                            assert_eq!(rt.enable_flow_as(ACTION, &actor).unwrap(), case == "resume")
                        }
                        "uninstall" => assert!(rt.uninstall_flow_as(ACTION, &actor).unwrap()),
                        "template" => assert_eq!(
                            rt.instantiate(
                                "use-template",
                                1,
                                author,
                                &json!({"name":"test"}),
                                "1h"
                            )
                            .unwrap()["new"],
                            true
                        ),
                        "catalog" => {
                            let reply = rt
                                .ensure_catalog_instance(
                                    crate::packages::PackageReconciler::Core,
                                    "absent-catalog-package",
                                    "exchange-agent",
                                    1,
                                    Default::default(),
                                )
                                .unwrap();
                            assert_eq!(reply["state"], "not_installed");
                        }
                        _ => unreachable!(),
                    }
                },
            );
        }
    }
}

#[test]
fn exchange_use_permission_settlement_and_late_answer_alone_leave_timer_due() {
    for late in [false, true] {
        let name = if late {
            "late-answer-alone"
        } else {
            "settlement-alone"
        };
        exercise(
            name,
            ReplacementUse::Unused,
            |_| (),
            |rt, (), vault| {
                if late {
                    let (attempt, answer) = send_ordinary(rt, "use-late", true);
                    close_ordinary(rt, &attempt);
                    // Filing the approval card already marked the store as used.
                    // Reset only the mark to isolate the late answer's effect.
                    rt.store()
                        .write(|tx| use_mark::prepare_in_tx(tx, PLACEMENT.run_id, PLACED))
                        .unwrap();
                    assert!(deliver(rt, &answer));
                    assert_eq!(super::super::records(rt.store()).len(), 2);
                } else {
                    let (id, _) = super::super::queue_version_cleanup(rt.store(), "use-settlement");
                    vault.expect(
                        json!({"flow_install_id":id,"flow_version":1}),
                        Ok(json!({"status":"revoked","grants":0})),
                    );
                    rt.drain_secret_revocations().unwrap();
                    vault.assert_done();
                    assert_eq!(super::super::records(rt.store())[0].5, "confirmed");
                }
            },
        );
    }
}

#[test]
fn exchange_use_queued_event_leaves_timer_due_but_admission_suppresses_it() {
    for author in ["operator", "local:direct"] {
        for admitted in [false, true] {
            let expected = if admitted {
                ReplacementUse::Used
            } else {
                ReplacementUse::Unused
            };
            exercise(
                &format!("{author}-event-{admitted}"),
                expected,
                |rt| {
                    seed(
                        rt,
                        ACTION,
                        author,
                        json!({"events":[{"module":"source","name":"changed","version":1}]}),
                    );
                },
                |rt, (), _| {
                    let mut ctx = rt.admit_context().unwrap();
                    ctx.rate.max_runs = u32::from(admitted);
                    let notice = crate::events::Notice {
                        subject: "ck.account.event.source.changed.v1".into(),
                        event_key: "1".repeat(64),
                        digest: "a".repeat(64),
                        headers: Default::default(),
                        published_at_ms: PLACED + 2,
                    };
                    let report = rt
                        .staged_admission()
                        .admit_events(&[notice], &ctx, || Ok(()))
                        .unwrap();
                    assert_eq!(
                        (report.admitted, report.queued),
                        (usize::from(admitted), usize::from(!admitted))
                    );
                },
            );
        }
    }
}
