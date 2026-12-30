use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};

#[path = "catalog_tests/replacement.rs"]
mod replacement;
#[path = "catalog_tests/residence_membership.rs"]
mod residence_membership;

use super::{
    tests::{AGENT, RestoreCopy, empty_arrival},
    *,
};
use crate::catalog_consumer::{ActiveReconcile, Commit, Root};
use crate::catalog_use::{
    delivery_tests::{Index, identity},
    test_support::Call,
};
use crate::packages::{PackageError, PackageReconciler, instance_id};
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Admission, Runtime};

const PACKAGE: &str = "moving-copy";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BACK: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const PROVIDER: &str = "cingulate";

fn runtime() -> TestRuntime {
    let f = TestRuntime::new();
    f.catalog.add_agent(AGENT);
    f
}

fn roots(rt: &Runtime, generation: i64, root: Option<(u32, u32, bool)>) -> Commit {
    roots_with_target(rt, generation, root, AGENT)
}

fn roots_with_target(
    rt: &Runtime,
    generation: i64,
    root: Option<(u32, u32, bool)>,
    target: &str,
) -> Commit {
    let prepared = root.map(|(version, epoch, wider)| {
        let mut manifest = json!({
            "id":PACKAGE,"version":version,"state_epoch":epoch,
            "purpose":"Test agent moves.","explanation":"A scheduled flow used by an individual agent.",
            "trigger":{"schedule":{"interval":"1h"}},"status":[target]
        });
        if wider {
            manifest["facts"] = json!({"targets":[target],"text":false});
        }
        rt.prepare_catalog_root(Root {
            item_id: format!("item-{version}"),
            incarnation: "fixture".into(),
            catalog_semver: format!("{version}.0.0"),
            archive_sha256: "00".repeat(32),
            package: PACKAGE.into(),
            version,
            script: "return 1;".into(),
            manifest: manifest.to_string(),
        }).unwrap()
    });
    let commit = rt
        .commit_catalog_generation(
            rt.catalog_progress().unwrap().committed,
            &format!("generation-{generation}"),
            prepared.as_slice(),
            &[],
        )
        .unwrap();
    if prepared.is_none() {
        assert!(matches!(
            rt.reconcile_active_catalog(
                rt.catalog_progress().unwrap().committed,
                &Default::default(),
                None,
            )
            .unwrap(),
            ActiveReconcile::Complete,
        ));
    }
    commit
}

fn ensure(rt: &Runtime, generation: i64) -> std::result::Result<Value, PackageError> {
    rt.ensure_catalog_instance(
        PackageReconciler::Core,
        PACKAGE,
        AGENT,
        generation,
        Default::default(),
    )
}

fn pending(rt: &Runtime, generation: i64) -> String {
    let reply = ensure(rt, generation).unwrap();
    assert_eq!(reply["state"], "pending");
    reply["card_id"].as_str().unwrap().into()
}

#[test]
fn restored_home_wait_blocks_catalog_ensure_before_first_use() {
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    let flow = instance_id(PACKAGE, AGENT);
    let no_reservation = || {
        assert!(rt.flow(&flow).unwrap().is_none());
        assert!(
            rt.store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT NOT EXISTS(SELECT 1 FROM catalog_copy_cards WHERE flow_id=?1)
                    AND NOT EXISTS(SELECT 1 FROM catalog_copies WHERE flow_id=?1)
                    AND NOT EXISTS(SELECT 1 FROM catalog_ensure_generations
                                   WHERE package=?2 AND agent_id=?3)",
                        params![flow, PACKAGE, AGENT],
                        |r| r.get::<_, bool>(0),
                    )?)
                })
                .unwrap()
        );
    };
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta VALUES (?1,'restore')",
                [format!("restore.home.wait:{AGENT}")],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        ensure(rt, 1),
        Err(PackageError::Store(CoreError::RestoreHomePending))
    ));
    no_reservation();

    rt.store()
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, AGENT))
        .unwrap();
    no_reservation();
    let card = pending(rt, 1);
    assert!(!card.is_empty());
    assert!(
        rt.flow(&flow).unwrap().is_none(),
        "first use still needs an answer"
    );
}

// Set up the recorded reply binding without a real card provider; the answer
// itself takes the same decision path as a provider's answer.
fn filed(rt: &Runtime, id: &str, choice: InstallChoice, statements: bool) -> InstallAnswer {
    rt.store().write(|tx| {
        let (subject, version, code_hash, attempt) = tx.query_row(
            "UPDATE catalog_copy_cards SET provider=?2,request_id=?1,binding='{}',send_result='filed',
               had_statements=?3 WHERE card_id=?1 RETURNING flow_id,version,lower(hex(code_hash)),attempt",
            params![id, PROVIDER, statements],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        Ok(InstallAnswer {
            kind: InstallKind::Flow, elicitation_id: id.into(), dedup_key: None,
            subject, version, code_hash, binding: json!({}), attempt, choice, presence_verified: true,
        })
    }).unwrap()
}

fn answer(rt: &Runtime, answer: &InstallAnswer) {
    assert!(
        rt.answer_install_on(&basal_host::DecisionPath::Consent(PROVIDER.into()), answer)
            .unwrap()
    );
}

fn approve(rt: &Runtime, generation: i64, statements: bool) {
    let card = pending(rt, generation);
    answer(rt, &filed(rt, &card, InstallChoice::Approved, statements));
}

fn restored_use_catalog_answer(choice: InstallChoice, expected: restored_use::State) {
    use restored_use::tests::{assert_mark, reset_marks};

    let f = runtime();
    let rt = &f.rt;
    reset_marks(rt, &[AGENT]);
    roots(rt, 1, Some((1, 1, false)));
    let card = pending(rt, 1);
    assert_eq!(ensure(rt, 2).unwrap()["card_id"], card);
    let decision = filed(rt, &card, choice, false);
    assert_mark(rt, AGENT, restored_use::State::Unused);
    answer(rt, &decision);
    assert_mark(rt, AGENT, expected);
    reset_marks(rt, &[AGENT]);
    answer(rt, &decision);
    assert_mark(rt, AGENT, restored_use::State::Unused);
}

#[test]
fn restored_use_marks_an_accepted_catalog_approval() {
    restored_use_catalog_answer(InstallChoice::Approved, restored_use::State::Used);
}

#[test]
fn restored_use_marks_an_accepted_catalog_decline() {
    restored_use_catalog_answer(InstallChoice::Declined, restored_use::State::Used);
}

#[test]
fn restored_use_does_not_mark_catalog_expiry() {
    restored_use_catalog_answer(InstallChoice::Expired, restored_use::State::Unused);
}

#[test]
fn restored_use_marks_only_a_still_current_catalog_decline_during_a_freeze() {
    use restored_use::tests::{assert_mark, reset_marks};

    for obsolete in [false, true] {
        let f = runtime();
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        let card = pending(rt, 1);
        let decision = filed(rt, &card, InstallChoice::Declined, false);
        cut(rt, CUT);
        if obsolete {
            // Same pending card, but it no longer names the copy's intent.
            rt.store()
                .write(|tx| {
                    tx.execute(
                        "UPDATE catalog_copies SET intent_seq=intent_seq+1 WHERE flow_id=?1",
                        [&decision.subject],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        reset_marks(rt, &[AGENT]);
        answer(rt, &decision);
        assert_eq!(
            text(rt, "SELECT state FROM catalog_copy_cards"),
            ["declined"]
        );
        assert_mark(
            rt,
            AGENT,
            if obsolete {
                restored_use::State::Unused
            } else {
                restored_use::State::Used
            },
        );
        reset_marks(rt, &[AGENT]);
        answer(rt, &decision);
        assert_mark(rt, AGENT, restored_use::State::Unused);
    }
}

fn cut(rt: &Runtime, id: &str) -> Staged {
    rt.store()
        .write(|tx| {
            freeze(tx, AGENT, id, 1000)?.unwrap();
            let bytes = encode(tx, AGENT, id)?.unwrap();
            Ok(stream::decode(&bytes).unwrap())
        })
        .unwrap()
}

fn receive(rt: &Runtime, staged: &Staged) {
    let now = rt.config().clock.now_ms();
    rt.store()
        .write(|tx| {
            activate(tx, AGENT, &staged.cut_id, staged, now)?.unwrap();
            Ok(())
        })
        .unwrap();
}

fn leave(rt: &Runtime, id: &str) {
    rt.release_agent(AGENT, id, "away", |_, _| Ok(())).unwrap();
}

fn text(rt: &Runtime, sql: &str) -> Vec<String> {
    rt.store()
        .read(|conn| {
            Ok(conn
                .prepare(sql)?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn count(rt: &Runtime, sql: &str) -> i64 {
    rt.store()
        .read(|conn| Ok(conn.query_row(sql, [], |r| r.get(0))?))
        .unwrap()
}

fn restored_runtime(store: crate::Store) -> Runtime {
    use std::sync::Arc;

    let catalog = basal_host::MockCatalog::standard();
    catalog.add_agent(AGENT);
    Runtime::new(
        Arc::new(store),
        Arc::new(basal_host::mock::MockHost::new()),
        Arc::new(catalog),
        Arc::new(crate::NoHooks),
        None,
        crate::Config::default(),
    )
    .unwrap()
}

#[test]
fn restored_arrival_retires_catalog_authority_and_ends_the_restore_stop() {
    for ended in [false, true] {
        let copy = RestoreCopy::new();
        let rt = restored_runtime(copy.open());
        roots(&rt, 1, Some((1, 1, false)));
        let old_card = pending(&rt, 1);
        let old_answer = filed(&rt, &old_card, InstallChoice::Approved, false);
        answer(&rt, &old_answer);
        let now = rt.config().clock.now_ms();
        drop(rt);

        let rt = restored_runtime(copy.prepare_and_simulate_release(copy.open(), now));
        assert_eq!(
            text(&rt, "SELECT disabled_by FROM flows"),
            ["operator:restore"]
        );
        if ended {
            // Catalog can independently detach a stopped copy without making
            // the automation count as used. Replace its removed row too.
            roots(&rt, 2, None);
            assert_eq!(
                text(&rt, "SELECT removed_by||':'||disabled_by FROM flows"),
                ["catalog:operator:restore"]
            );
        }
        restored_use::tests::assert_mark(&rt, AGENT, RestoreUse::Unused);
        rt.store()
            .write(|tx| {
                activate_for_arrival(
                    tx,
                    AGENT,
                    BACK,
                    &empty_arrival(),
                    now + 1,
                    ArrivalKind::DirectMove,
                )?
                .unwrap();
                assert_eq!(restored_use::read(tx, AGENT)?, None);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            text(&rt, "SELECT removed_by||':'||disabled_by FROM flows"),
            ["moved:replaced:move"]
        );
        assert_eq!(
            count(
                &rt,
                "SELECT count(*) FROM catalog_copies WHERE approved_card_id IS NULL AND version IS NULL AND serving_install_id IS NULL"
            ),
            1
        );
        if ended {
            roots(&rt, 3, Some((1, 1, false)));
        }
        let fresh = pending(&rt, 4);
        assert_ne!(fresh, old_card);
        answer(&rt, &old_answer);
        assert_eq!(
            count(
                &rt,
                "SELECT count(*) FROM catalog_copies WHERE version IS NULL"
            ),
            1
        );
        answer(&rt, &filed(&rt, &fresh, InstallChoice::Approved, false));
        assert_eq!(text(&rt, COPY_STATE), ["enabled:-:0:active"]);
        assert!(matches!(
            rt.admit_trigger(
                &instance_id(PACKAGE, AGENT),
                "after-restore-move",
                basal_proto::JsonText::null(),
            )
            .unwrap(),
            Admission::Admitted { .. }
        ));
    }
}

#[test]
fn restored_departure_allows_starting_the_same_template_after_an_empty_return() {
    let copy = RestoreCopy::new();
    let mut rt = restored_runtime(copy.open());
    std::sync::Arc::make_mut(&mut rt.config).clock = crate::Clock::manual(NOW);
    install_reminder(&rt, 1);
    let id = remind(&rt, 1)["flow_id"].as_str().unwrap().to_owned();
    drop(rt);
    let mut rt = restored_runtime(copy.prepare_and_simulate_release(copy.open(), NOW));
    std::sync::Arc::make_mut(&mut rt.config).clock = crate::Clock::manual(NOW + 100);
    rt.store()
        .write(|tx| restored_use::mark_used_in_tx(tx, AGENT))
        .unwrap();
    assert_eq!(
        text(&rt, "SELECT disabled_by FROM flows"),
        ["operator:restore"]
    );
    come_back_with_nothing(&rt);
    let restarted = remind(&rt, 1);
    assert_eq!(restarted["flow_id"], id);
    assert_eq!(text(&rt, COPY_STATE), ["enabled:-:0:active"]);
}

fn script_request(script: &str) -> crate::InstallRequest {
    crate::InstallRequest {
        script: script.into(),
        manifest: json!({
            "id":"restored-script","version":1,"purpose":"Test restored scripts.",
            "explanation":"An automation with a conventional schedule.",
            "trigger":{"schedule":{"interval":"1h"}}
        })
        .to_string(),
        author: AGENT.into(),
        loop_override: false,
    }
}

fn file_script_card(rt: &Runtime, id: &str) -> InstallAnswer {
    use crate::cards::{Filing, FilingOrigin};

    let Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Flow,
            "restored-script",
            1,
            PROVIDER,
            &json!({}),
            FilingOrigin::Basal,
        )
        .unwrap()
    else {
        panic!("expected a new install card")
    };
    let binding = json!({"fixture":id});
    let request = json!({"dedup_key":id, "binding":binding});
    assert!(rt.store_install_request(&attempt, &request, &[]).unwrap());
    let filed = rt.mark_install_sending(&attempt).unwrap().unwrap();
    rt.finish_install_send(&attempt, &Ok(id.into())).unwrap();
    InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: id.into(),
        dedup_key: Some(id.into()),
        subject: "restored-script".into(),
        version: 1,
        code_hash: crate::ids::hex(&attempt.card.code_hash),
        binding: filed["binding"].clone(),
        attempt: attempt.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    }
}

#[test]
fn restored_arrival_carried_script_needs_its_own_approval_and_stop_state() {
    let person = crate::Actor::Operator("operator".into());
    for (incoming_script, source_stopped, local_stopped) in [
        ("return 1;", false, false),
        ("return 2;", true, false),
        ("return 1;", false, true),
        ("return 2;", true, true),
    ] {
        let source = runtime();
        let version = source.rt.install(&script_request(incoming_script)).unwrap();
        source
            .rt
            .approve(
                "restored-script",
                1,
                &version.code_hash,
                "incoming-approval",
            )
            .unwrap();
        if source_stopped {
            source
                .rt
                .disable_flow("restored-script", &person, "source-pause")
                .unwrap();
        }
        let staged = cut(&source.rt, BACK);

        let copy = RestoreCopy::new();
        let rt = restored_runtime(copy.open());
        rt.install(&script_request("return 1;")).unwrap();
        let old_answer = file_script_card(&rt, "copied-answer");
        answer(&rt, &old_answer);
        if local_stopped {
            rt.disable_flow("restored-script", &person, "local-pause")
                .unwrap();
        }
        let now = rt.config().clock.now_ms();
        drop(rt);
        let store = copy.prepare_and_simulate_release(copy.open(), now);
        store
            .write(|tx| {
                let stop = if local_stopped {
                    "operator:operator"
                } else {
                    "operator:restore"
                };
                assert_eq!(
                    tx.query_row("SELECT disabled_by FROM flows", [], |r| r
                        .get::<_, String>(0))?,
                    stop
                );
                activate_for_arrival(tx, AGENT, BACK, &staged, now + 1, ArrivalKind::DirectMove)?
                    .unwrap();
                Ok(())
            })
            .unwrap();
        drop(store);

        let rt = restored_runtime(copy.open());
        assert_eq!(
            text(
                &rt,
                "SELECT state||':'||COALESCE(approval_ref,'-') FROM installs"
            ),
            ["validated:-"]
        );
        assert_eq!(text(&rt, "SELECT script FROM installs"), [incoming_script]);
        assert!(rt.cards("restored-script").unwrap().is_empty());
        let new_answer = file_script_card(&rt, "fresh-answer");
        assert!(
            !rt.answer_install_on(
                &basal_host::DecisionPath::Consent(PROVIDER.into()),
                &old_answer
            )
            .unwrap()
        );
        assert_eq!(text(&rt, "SELECT state FROM installs"), ["validated"]);
        assert_eq!(
            text(&rt, "SELECT state||':'||disabled_by FROM flows"),
            ["disabled:move"]
        );
        answer(&rt, &new_answer);
        drop(rt);
        let rt = restored_runtime(copy.open());
        let state = if source_stopped {
            "disabled:source-pause"
        } else {
            "enabled:-"
        };
        assert_eq!(
            text(
                &rt,
                "SELECT state||':'||COALESCE(disabled_reason,'-') FROM flows"
            ),
            [state]
        );
        assert_eq!(
            text(&rt, "SELECT state||':'||approval_ref FROM installs"),
            ["approved:fresh-answer"]
        );
    }
}

#[test]
fn ensured_catalog_settings_move_without_looking_up_the_destination_zone() {
    use crate::schedule::spec::with_system_zone_for_test;

    let source = runtime();
    let receiver = runtime();
    let manifest = json!({
        "id":PACKAGE,"version":1,"purpose":"Test agent moves.","explanation":"Checks in on weekdays.",
        "trigger":{"schedule":{"cron":"0 9 * * 1-5","tz":"$params.zone"}},
        "params":{"zone":{"type":"tz","default":"local"}},
        "template":{"max_per_agent":1,"max_lifetime":"1d"}
    });
    for f in [&source, &receiver] {
        let prepared =
            f.rt.prepare_catalog_root(Root {
                item_id: "item-1".into(),
                incarnation: "fixture".into(),
                catalog_semver: "1.0.0".into(),
                archive_sha256: "00".repeat(32),
                package: PACKAGE.into(),
                version: 1,
                script: "return 1;".into(),
                manifest: manifest.to_string(),
            })
            .unwrap();
        let committed = f.rt.catalog_progress().unwrap().committed;
        f.rt.commit_catalog_generation(committed, "generation-1", &[prepared], &[])
            .unwrap();
    }
    let reply = with_system_zone_for_test(Some("Europe/Madrid"), || ensure(&source.rt, 1)).unwrap();
    assert_eq!(reply["params"], json!({"zone":"Europe/Madrid"}));
    // What the agent chose itself moves in the same way.
    let set = source
        .rt
        .instantiate(PACKAGE, 1, AGENT, &json!({"zone":"Europe/Paris"}), "1d")
        .unwrap();
    assert_eq!(set["flow_id"], reply["flow_id"]);
    let moved = cut(&source.rt, CUT);
    with_system_zone_for_test(Some("Asia/Tokyo"), || {
        receive(&receiver.rt, &moved);
        assert_eq!(
            text(&receiver.rt, "SELECT params FROM catalog_copies"),
            [r#"{"zone":"Europe/Paris"}"#]
        );
        // A change that comes before the first ensure here must not start a
        // second copy beside the one that the ensure turns on.
        let change = || {
            receiver
                .rt
                .instantiate(PACKAGE, 1, AGENT, &json!({"zone":"Europe/Lisbon"}), "1d")
        };
        let Err(crate::templates::TemplateError::Refused(refusal)) = change() else {
            panic!("the copy that came with the move doesn't run yet");
        };
        assert_eq!(refusal.code, "instance_limit_reached");
        assert_eq!(
            count(&receiver.rt, "SELECT count(*) FROM template_instances"),
            0
        );
        let ensured = ensure(&receiver.rt, 2).unwrap();
        assert_eq!(ensured["flow_id"], reply["flow_id"]);
        assert_eq!(ensured["params"], set["params"]);
        let changed = change().unwrap();
        assert_eq!(changed["flow_id"], reply["flow_id"]);
        assert_eq!(changed["params"], json!({"zone":"Europe/Lisbon"}));
    });
}

fn seed_kv(rt: &Runtime, epoch: u32) {
    rt.store()
        .write(|tx| {
            let id = instance_id(PACKAGE, AGENT);
            tx.execute(
                "UPDATE catalog_copies SET kv_epoch=?2 WHERE flow_id=?1",
                params![id, epoch],
            )?;
            tx.execute(
                "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES (?1,'counter','42',2,1)",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_index_clears_on_turn_off_move_out_and_detach_and_refreshes_after_move_in() {
    let source = runtime();
    let rt = &source.rt;
    let index = Index::default();
    index.reside("source", AGENT);
    let expect = |calls: &[(&str, i64, &str)]| {
        assert_eq!(
            index.take_calls().iter().map(identity).collect::<Vec<_>>(),
            calls
        );
    };
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 2, false);
    index.drain(rt.store(), "source");
    expect(&[("source", 1, "set"), ("source", 1, "sync")]);
    assert!(index.contains("item-1", AGENT));

    rt.remove_instance_as(PackageReconciler::Core, PACKAGE, AGENT, 3)
        .unwrap();
    index.drain(rt.store(), "source");
    expect(&[("source", 2, "clear"), ("source", 2, "sync")]);
    assert!(!index.contains("item-1", AGENT));

    approve(rt, 4, false);
    let staged = cut(rt, CUT);
    leave(rt, CUT);
    index.drain(rt.store(), "source");
    // The clear queued by the move supersedes the approval's queued set.
    expect(&[("source", 4, "clear"), ("source", 4, "sync")]);
    assert!(!index.contains("item-1", AGENT));

    let destination = runtime();
    let rt = &destination.rt;
    roots(rt, 1, Some((1, 1, false)));
    index.reside("destination", AGENT);
    let arriving = rt.clone();
    index.before(move |call| {
        assert!(matches!(call, Call::Sync(sync) if sync.use_rev == 0 && sync.uses.is_empty()));
        receive(&arriving, &staged);
        Ok(())
    });
    index.drain(rt.store(), "destination");
    expect(&[("destination", 0, "sync"), ("destination", 1, "sync")]);
    assert!(!index.contains("item-1", AGENT));

    approve(rt, 5, false);
    index.drain(rt.store(), "destination");
    expect(&[("destination", 2, "set"), ("destination", 2, "sync")]);
    assert!(index.contains("item-1", AGENT));

    roots(rt, 2, None);
    index.drain(rt.store(), "destination");
    expect(&[("destination", 3, "clear"), ("destination", 3, "sync")]);
    assert!(!index.contains("item-1", AGENT));
}

#[test]
fn pending_copy_moves_as_a_floor_and_a_late_source_answer_creates_nothing() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    let card = pending(rt, 7);
    let approval = filed(rt, &card, InstallChoice::Approved, true);
    assert_eq!(count(rt, "SELECT count(*) FROM flows"), 0);
    rt.store().write(|tx| {
        tx.execute("INSERT INTO instance_generations(package,agent_id,generation,operation,version,reply)
            VALUES ('ordinary',?1,3,'ensure',1,'{\"ordinary\":true}'),(?2,?1,4,'ensure',1,'{\"old_reply\":true}')",
            params![AGENT, PACKAGE])?;
        assert!(has_live_flows(tx, AGENT)?);
        Ok(())
    }).unwrap();

    let staged = cut(rt, CUT);
    let copies: Vec<_> = staged.of_kind("catalog_copy").collect();
    assert_eq!(copies.len(), 1);
    let mut copy = json!(copies[0]);
    let seq = copy.as_object_mut().unwrap().remove("event_seq").unwrap();
    assert!(seq.as_i64().unwrap() > 0);
    assert_eq!(
        copy,
        json!({
            "kind":"catalog_copy","flow_id":instance_id(PACKAGE, AGENT),"package":PACKAGE,
            "intent":"on","kv_epoch":null,"generation":7,"operation":"ensure","flow":null
        })
    );
    assert_eq!(staged.of_kind("generation").count(), 1);

    leave(rt, CUT);
    assert_eq!(
        text(rt, "SELECT state FROM catalog_copy_cards"),
        ["superseded"]
    );
    assert_eq!(text(rt, "SELECT call FROM catalog_use_calls"), ["clear"]);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants'"
        ),
        1
    );
    answer(rt, &approval);
    assert_eq!(text(rt, "SELECT state FROM catalog_copy_cards"), ["stale"]);
    assert_eq!(count(rt, "SELECT count(*) FROM flows"), 0);
    assert_eq!(text(rt, "SELECT call FROM catalog_use_calls"), ["clear"]);

    let destination = runtime();
    roots(&destination.rt, 1, Some((1, 1, false)));
    receive(&destination.rt, &staged);
    assert_eq!(
        text(
            &destination.rt,
            "SELECT package||':'||reply FROM instance_generations"
        ),
        ["ordinary:{\"ordinary\":true}"]
    );
    assert_eq!(
        count(
            &destination.rt,
            "SELECT count(*) FROM catalog_ensure_generations WHERE generation=7 AND operation='ensure' AND reply IS NULL"
        ),
        1
    );
    assert!(matches!(
        ensure(&destination.rt, 7),
        Err(PackageError::Refused {
            code: "generation_stale",
            current: Some(7)
        })
    ));
    assert_eq!(
        count(&destination.rt, "SELECT count(*) FROM catalog_copy_cards"),
        0
    );
    assert_eq!(
        count(&destination.rt, "SELECT use_dirty FROM catalog_generation"),
        1
    );
}

#[test]
fn turned_off_copy_moves_back_with_its_kv_epoch_and_next_admission_keeps_values() {
    let source = runtime();
    let rt = &source.rt;
    let destination = runtime();
    for computer in [rt, &destination.rt] {
        roots(computer, 1, Some((2, 2, false)));
    }
    approve(rt, 2, false);
    seed_kv(rt, 2);
    rt.remove_instance_as(PackageReconciler::Core, PACKAGE, AGENT, 3)
        .unwrap();

    let there = cut(rt, CUT);
    let frame = there.of_kind("catalog_copy").next().unwrap();
    assert_eq!(frame["intent"], "off");
    assert_eq!(frame["operation"], "remove");
    assert_eq!(frame["kv_epoch"], 2);
    assert!(frame["flow"].get("approved_version").is_none());
    assert!(frame["flow"].get("package_code_hash").is_none());
    let seq = frame["event_seq"].as_i64().unwrap();
    leave(rt, CUT);
    receive(&destination.rt, &there);
    assert_eq!(
        count(&destination.rt, "SELECT event_seq FROM catalog_copies"),
        seq
    );
    let back = cut(&destination.rt, BACK);
    leave(&destination.rt, BACK);
    receive(rt, &back);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM flows WHERE removed=1 AND approved_version IS NULL"
        ),
        1
    );
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM catalog_copies WHERE version IS NULL AND intent='off' AND kv_epoch=2"
        ),
        1
    );
    assert_eq!(count(rt, "SELECT count(*) FROM agent_move_pending"), 0);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE state='pending'"
        ),
        0
    );
    assert_eq!(count(rt, "SELECT count(*) FROM schedules"), 0);
    assert_eq!(text(rt, "SELECT value FROM kv"), ["42"]);

    approve(rt, 4, false);
    let admission = rt
        .admit_trigger(
            &instance_id(PACKAGE, AGENT),
            "after-move",
            basal_proto::JsonText::null(),
        )
        .unwrap();
    assert!(
        matches!(admission, Admission::Admitted { .. }),
        "{admission:?}"
    );
    assert_eq!(text(rt, "SELECT value FROM kv"), ["42"]);
    assert_eq!(count(rt, "SELECT kv_epoch FROM catalog_copies"), 2);
    assert!(count(rt, "SELECT event_seq FROM catalog_copies") > seq);
    assert_eq!(
        text(
            rt,
            "SELECT call FROM catalog_use_calls ORDER BY use_rev DESC LIMIT 1"
        ),
        ["set"]
    );
}

const COPY_STATE: &str =
    "SELECT f.state||':'||COALESCE(f.disabled_by,'-')||':'||f.removed||':'||s.state
     FROM flows f JOIN schedules s USING(flow_id)";

/// Moves the agent away and back with a cut that carries nothing.
fn come_back_with_nothing(rt: &Runtime) {
    cut(rt, CUT);
    leave(rt, CUT);
    let nothing = Staged {
        agent: AGENT.into(),
        cut_id: BACK.into(),
        counts: Default::default(),
        records: Vec::new(),
    };
    receive(rt, &nothing);
    assert_eq!(
        text(rt, "SELECT removed_by FROM flows"),
        [REPLACED],
        "only the row of the flow is left"
    );
}

#[test]
fn a_copy_that_a_move_back_did_not_bring_runs_again_once_it_is_approved() {
    for (stopped, after) in [
        (false, "enabled:-:0:active"),
        (true, "disabled:operator:operator:0:disabled"),
    ] {
        let f = runtime();
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        approve(rt, 1, false);
        if stopped {
            let operator = crate::Actor::Operator("operator".into());
            rt.disable_flow(&instance_id(PACKAGE, AGENT), &operator, "paused")
                .unwrap();
        }
        come_back_with_nothing(rt);

        approve(rt, 5, false);
        assert_eq!(text(rt, COPY_STATE), [after]);
    }
}

/// An earlier build approved such a copy again without lifting the stop that the
/// move had given it.
#[test]
fn the_start_lifts_the_stop_that_a_move_left_on_a_copy_that_is_back() {
    const LEFT: &str = "disabled:move:0:disabled";
    const RUNS: &str = "enabled:-:0:active";
    for (change, after) in [
        ("", RUNS),
        (
            "UPDATE flows SET disabled_by='operator:operator'",
            "disabled:operator:operator:0:disabled",
        ),
        (
            "UPDATE flows SET disabled_reason='moved_pending_approval'",
            LEFT,
        ),
        (
            "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) SELECT owner,'frozen','cut',1 FROM flows",
            LEFT,
        ),
        (
            "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
             SELECT flow_id,owner,'cut',1,zeroblob(32),'{}',1 FROM flows",
            LEFT,
        ),
    ] {
        let f = runtime();
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        approve(rt, 1, false);
        rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "UPDATE flows SET state='disabled',disabled_by='move',
                         disabled_reason='replaced_by_move',disabled_at=1;
                     UPDATE schedules SET state='disabled';",
                )?;
                Ok(tx.execute_batch(change)?)
            })
            .unwrap();
        rt.lift_replaced_after_update().unwrap();
        assert_eq!(text(rt, COPY_STATE), [after], "{change}");

        let writes = rt.store().write_transactions_for_test();
        rt.lift_replaced_after_update().unwrap();
        assert_eq!(rt.store().write_transactions_for_test(), writes);
    }
}

/// "Keep disabled" on the card about a lost permission is a stop by the person,
/// which the copy takes along. The permission itself belongs to one computer.
#[test]
fn a_copy_that_a_person_kept_disabled_stays_off_after_a_move() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    let flow = instance_id(PACKAGE, AGENT);
    rt.store()
        .write(|tx| {
            crate::install::disable(tx, &flow, &crate::Actor::Core, "grant_lost", 100).unwrap();
            tx.execute(
                "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                 VALUES (?1,'plexus','g1','Read access',1,'run',1,'polling',0,0)",
                [&flow],
            )?;
            let loss = crate::grant_loss::losses(tx, Some(&flow))?.remove(0);
            crate::decisions::record_grant_loss(tx, &loss)
        })
        .unwrap();
    let path = basal_host::DecisionPath::Consent(PROVIDER.into());
    let card = rt.decision_cards().unwrap().remove(0);
    rt.select_decision_path(card.seq, &path, false).unwrap();
    rt.decision_raised(card.seq, card.revision, "grant-card")
        .unwrap();
    let answered = rt
        .answer_decision_on(
            &path,
            &basal_host::DecisionAnswer {
                elicitation_id: "grant-card".into(),
                choice: Some(crate::decisions::KEEP_DISABLED.into()),
                presence_verified: false,
                dedup_key: Some(card.dedup_key.clone()),
                flow_id: flow.clone(),
                version: 0,
                decision: basal_host::DecisionKind::GrantLost,
                run_id: None,
                call_key: None,
                grant_context: Some(card.context().unwrap()),
            },
        )
        .unwrap();
    assert_eq!(
        answered,
        crate::decisions::Answered::Now(crate::decisions::CardState::Declined)
    );
    let staged = cut(rt, CUT);

    let destination = runtime();
    let rt = &destination.rt;
    roots(rt, 1, Some((1, 1, false)));
    receive(rt, &staged);
    approve(rt, 2, false);
    let active = "SELECT count(*) FROM schedules WHERE state='active'";
    assert_eq!(
        text(
            rt,
            "SELECT disabled_by FROM flows WHERE approved_version=1 AND removed=0"
        ),
        ["operator:operator"]
    );
    assert_eq!(count(rt, active), 0);
    assert!(
        rt.enable_flow_as(&flow, &crate::Actor::Operator("operator".into()))
            .unwrap()
    );
    assert_eq!(count(rt, active), 1);
}

/// The permission belongs to one computer, and nothing checks for it on the new
/// one, so there the pause would never end. A person's stop moves along.
#[test]
fn a_flow_paused_for_a_lost_permission_goes_on_after_a_move() {
    const TICKER: &str = "moving-ticker";
    let schedule = json!({"schedule":{"interval":"1h"}});
    let install = |rt: &Runtime| {
        install_template(
            rt,
            TICKER,
            1,
            json!({
                "id":TICKER,"version":1,"purpose":"Look every hour.",
                "explanation":"Runs every hour.","trigger":schedule,"params":{},
                "template":{"max_per_agent":10,"max_lifetime":"30d"}
            }),
        );
    };
    for (stopped_by, after) in [
        ("basal", "enabled:-:active"),
        ("core", "enabled:-:active"),
        ("operator:operator", "disabled:operator:operator:disabled"),
    ] {
        let source = clocked();
        let rt = &source.rt;
        install(rt);
        rt.instantiate(TICKER, 1, AGENT, &json!({}), "30d").unwrap();
        let own = rt
            .install_for_owner(&crate::InstallRequest {
                script: "return 1;".into(),
                manifest: json!({"id":"own","version":1,"purpose":"Move test.",
                    "explanation":"Runs every hour.","trigger":schedule})
                .to_string(),
                author: AGENT.into(),
                loop_override: false,
            })
            .unwrap();
        rt.approve("own", 1, &own.code_hash, "card").unwrap();
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE flows SET state='disabled',disabled_by=?1,disabled_reason='grant_lost',disabled_at=1",
                    [stopped_by],
                )?;
                tx.execute_batch(
                    "UPDATE schedules SET state='disabled';
                     INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                     SELECT flow_id,'plexus','g1','Read access',1,'run',1,'polling',0,0 FROM flows;",
                )?;
                Ok(())
            })
            .unwrap();
        let staged = cut(rt, CUT);

        let destination = clocked();
        let rt = &destination.rt;
        install(rt);
        receive(rt, &staged);
        assert_eq!(count(rt, "SELECT count(*) FROM agent_move_pending"), 2);
        settled(rt);
        rt.approve("own", 1, &own.code_hash, "card").unwrap();
        assert_eq!(
            text(
                rt,
                "SELECT f.state||':'||COALESCE(f.disabled_by,'-')||':'||s.state
                 FROM flows f JOIN schedules s USING(flow_id)"
            ),
            [after, after],
            "{stopped_by}"
        );
    }
}

/// Those messages are about automations that the agent wrote itself.
#[test]
fn an_answer_about_a_copy_from_the_catalog_is_no_message_about_cards() {
    for choice in [InstallChoice::Declined, InstallChoice::Approved] {
        let host = basal_host::mock::MockHost::new();
        host.provide_core_capability("flow-owner-cards/v1");
        let f = TestRuntime::with_host(std::sync::Arc::new(host));
        f.catalog.add_agent(AGENT);
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        let card = pending(rt, 1);
        answer(rt, &filed(rt, &card, choice, false));
        assert_eq!(
            count(
                rt,
                "SELECT count(*) FROM catalog_copy_cards WHERE state='pending'"
            ),
            0
        );
        assert_eq!(
            count(
                rt,
                "SELECT count(*) FROM outbox WHERE kind='flow.owner_cards'"
            ),
            0
        );
    }
}

#[test]
fn first_use_after_move_targets_the_wider_local_version_and_honors_the_answer() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    seed_kv(rt, 1);
    rt.store().write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:operator',disabled_reason='paused',disabled_at=100", [])?;
        Ok(())
    }).unwrap();
    let staged = cut(rt, CUT);
    leave(rt, CUT);
    for choice in [InstallChoice::Declined, InstallChoice::Approved] {
        let destination = runtime();
        let rt = &destination.rt;
        roots(rt, 1, Some((2, 2, true)));
        receive(rt, &staged);
        assert_eq!(
            count(
                rt,
                "SELECT count(*) FROM flows WHERE removed=0 OR approved_version IS NOT NULL"
            ),
            0
        );
        assert_eq!(
            count(
                rt,
                "SELECT count(*) FROM catalog_copies WHERE version IS NOT NULL"
            ),
            0
        );
        assert_eq!(count(rt, "SELECT count(*) FROM agent_move_pending"), 0);
        assert_eq!(count(rt, "SELECT count(*) FROM catalog_use_calls"), 0);
        assert_eq!(count(rt, "SELECT count(*) FROM catalog_copy_cards"), 0);
        assert_eq!(count(rt, "SELECT kv_epoch FROM catalog_copies"), 1);
        let card = pending(rt, 2);
        let approved = choice == InstallChoice::Approved;
        let decision = filed(rt, &card, choice, false);
        assert_eq!(decision.version, 2);
        assert_eq!(
            text(rt, "SELECT origin FROM catalog_copy_cards"),
            ["ensure"]
        );
        answer(rt, &decision);
        if approved {
            assert_eq!(
                count(rt, "SELECT count(*) FROM catalog_copies WHERE version=2"),
                1
            );
            assert_eq!(
                text(
                    rt,
                    "SELECT disabled_by FROM flows WHERE approved_version=2 AND removed=0"
                ),
                ["operator:operator"]
            );
            assert_eq!(text(rt, "SELECT call FROM catalog_use_calls"), ["set"]);
        } else {
            assert_eq!(count(rt, "SELECT count(*) FROM catalog_use_calls"), 0);
            assert_eq!(
                count(
                    rt,
                    "SELECT count(*) FROM flows WHERE removed=0 OR approved_version IS NOT NULL"
                ),
                0
            );
            assert_eq!(ensure(rt, 2).unwrap()["state"], "declined");
        }
        assert_eq!(count(rt, "SELECT kv_epoch FROM catalog_copies"), 1);
        assert_eq!(
            count(rt, "SELECT count(*) FROM schedules WHERE state='active'"),
            0
        );
    }
}

#[test]
fn a_copy_is_dropped_when_the_destination_has_no_active_root() {
    let source = runtime();
    roots(&source.rt, 1, Some((1, 1, false)));
    approve(&source.rt, 1, false);
    seed_kv(&source.rt, 1);
    let staged = cut(&source.rt, CUT);
    let inherited_seq = staged.of_kind("catalog_copy").next().unwrap()["event_seq"]
        .as_i64()
        .unwrap();
    for had_install in [false, true] {
        let destination = runtime();
        let rt = &destination.rt;
        if had_install {
            roots(rt, 1, Some((1, 1, false)));
            roots(rt, 2, None);
            assert_eq!(count(rt, "SELECT count(*) FROM catalog_installs"), 1);
        }
        receive(rt, &staged);
        assert_eq!(
            count(
                rt,
                "SELECT count(*) FROM flows WHERE removed=1 AND removed_by='catalog'"
            ),
            1
        );
        assert_eq!(
            count(
                rt,
                "SELECT count(*) FROM catalog_copies WHERE removed_by='catalog' AND kv_epoch IS NULL"
            ),
            1
        );
        assert_eq!(count(rt, "SELECT count(*) FROM kv"), 0);
        assert_eq!(count(rt, "SELECT count(*) FROM catalog_copy_cards"), 0);
        assert_eq!(count(rt, "SELECT count(*) FROM catalog_use_calls"), 0);

        let reply = ensure(rt, 2).unwrap();
        assert_eq!(reply["state"], "not_installed");
        assert!(reply["seq"].as_i64().unwrap() > inherited_seq);
        let event = rt
            .pending_bus_events(64)
            .unwrap()
            .into_iter()
            .find(|event| event.name == crate::bus_outbox::FLOW_COPY_CHANGED)
            .expect("destination announces that the copy is not installed");
        let body: Value = serde_json::from_str(&event.body).unwrap();
        assert_eq!(body["state"], reply["state"]);
        assert_eq!(body["seq"], reply["seq"]);
        rt.bus_event_published(&event).unwrap();
        assert_eq!(ensure(rt, 3).unwrap()["seq"], reply["seq"]);
        assert!(
            rt.pending_bus_events(64)
                .unwrap()
                .into_iter()
                .all(|event| { event.name != crate::bus_outbox::FLOW_COPY_CHANGED })
        );
    }
}

#[test]
fn sealed_copy_ignores_source_detach_and_waits_for_ensure_until_locally_detached() {
    let source = runtime();
    roots(&source.rt, 1, Some((1, 1, false)));
    approve(&source.rt, 1, false);
    seed_kv(&source.rt, 1);
    let staged = cut(&source.rt, CUT);
    roots(&source.rt, 2, None);
    assert_eq!(
        count(&source.rt, "SELECT detach_generation FROM catalog_copies"),
        2
    );
    leave(&source.rt, CUT);
    assert_eq!(count(&source.rt, "SELECT count(*) FROM kv"), 0);

    let destination = runtime();
    let rt = &destination.rt;
    roots(rt, 1, Some((1, 1, false)));
    receive(rt, &staged);
    assert_eq!(text(rt, "SELECT value FROM kv"), ["42"]);
    assert!(matches!(
        roots(rt, 2, Some((2, 2, true))),
        Commit::Applied {
            reserved_cards: false,
            ..
        }
    ));
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM catalog_copies WHERE version IS NULL AND detach_generation IS NULL AND removed_by IS NULL"
        ),
        1
    );
    assert_eq!(count(rt, "SELECT kv_epoch FROM catalog_copies"), 1);
    for table in ["schedules", "catalog_copy_cards", "catalog_use_calls"] {
        assert_eq!(
            count(rt, &format!("SELECT count(*) FROM {table}")),
            0,
            "{table}"
        );
    }
    roots(rt, 3, None);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM flows WHERE removed_by='catalog' AND approved_version IS NULL"
        ),
        1
    );
    assert_eq!(count(rt, "SELECT count(*) FROM kv"), 0);
    assert_eq!(text(rt, "SELECT call FROM catalog_use_calls"), ["clear"]);
}

#[test]
fn release_retires_the_serving_grant_and_revokes_a_pending_update() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, true);
    let serving = text(rt, "SELECT serving_install_id FROM catalog_copies")
        .pop()
        .unwrap();
    roots(rt, 2, Some((2, 1, true)));
    let card = text(
        rt,
        "SELECT card_id FROM catalog_copy_cards WHERE state='pending'",
    )
    .pop()
    .unwrap();
    let approval = filed(rt, &card, InstallChoice::Approved, true);
    let update = text(
        rt,
        "SELECT install_id FROM catalog_copy_cards WHERE state='pending'",
    )
    .pop()
    .unwrap();
    cut(rt, CUT);
    leave(rt, CUT);
    assert_eq!(text(rt, "SELECT json_extract(body,'$.request.flow_install_id')||':'||json_extract(body,'$.retirement')
                         FROM outbox WHERE kind='secret.revoke_flow_grants' ORDER BY seq"), [format!("{update}:0"), format!("{serving}:1")]);
    assert_eq!(
        text(rt, "SELECT call FROM catalog_use_calls ORDER BY use_rev"),
        ["set", "clear"]
    );
    answer(rt, &approval);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM flows WHERE removed=0 OR approved_version=2"
        ),
        0
    );
}

#[test]
fn ending_a_hold_does_not_refile_a_declined_update_but_reserves_a_missed_one() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    roots(rt, 2, Some((2, 1, true)));
    let card = text(
        rt,
        "SELECT card_id FROM catalog_copy_cards WHERE state='pending'",
    )
    .pop()
    .unwrap();
    answer(rt, &filed(rt, &card, InstallChoice::Declined, false));
    cut(rt, CUT);
    end_hold(rt);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE version=2"
        ),
        1
    );

    cut(rt, BACK);
    assert!(matches!(
        roots(rt, 3, Some((3, 1, true))),
        Commit::Applied {
            reserved_cards: false,
            ..
        }
    ));
    rt.store()
        .write(|tx| {
            archive(tx, AGENT, BACK, "archive", 2000)?;
            assert!(reopen(tx, AGENT, BACK, 3000)?);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE version=3 AND state='pending'"
        ),
        1
    );
}

const ATTEMPTS: &str = "SELECT count(*) FROM catalog_copy_cards";
const OPEN: &str = "SELECT count(*) FROM catalog_copy_cards WHERE state='pending'";

/// The declines announced to Agent Coordination.
const DECLINES: &str = "SELECT count(*) FROM outbox WHERE kind='flow_copy_changed.v1'
    AND json_extract(body,'$.state')='declined'";

fn end_hold(rt: &Runtime) {
    rt.store().write(|tx| lift(tx, AGENT, CUT, 2000)).unwrap();
}

fn copied_catalog_attempt(
    rt: &Runtime,
    card: &str,
    state: &str,
    version_at_retirement: Option<u32>,
) {
    let disposition = match version_at_retirement {
        Some(version) => format!("backup_restored:{version}"),
        None => "backup_restored".into(),
    };
    // Model the rows after a backup review ends. Recovery can run at startup
    // or when flow activity resumes after an agent move.
    rt.store()
        .write(|tx| {
            let changed = tx.execute(
                "UPDATE catalog_copy_cards SET state=?2,disposition=?3,provider=NULL,decided_at=1500,
                   rejected_reason=CASE ?2 WHEN 'refused' THEN 'backup_restored' ELSE rejected_reason END,
                   decided_by=CASE ?2 WHEN 'refused' THEN 'basal' ELSE decided_by END
                 WHERE card_id=?1",
                params![card, state, disposition],
            )?;
            assert_eq!(changed, 1);
            Ok(())
        })
        .unwrap();
}

const PENDING_CATALOG_CARD: &str = "SELECT card_id FROM catalog_copy_cards WHERE state='pending'";
const PENDING_CATALOG_VERSION: &str =
    "SELECT version FROM catalog_copy_cards WHERE state='pending'";

#[test]
fn retired_catalog_attempts_wait_for_a_version_after_the_backup() {
    for update in [false, true] {
        for state in ["refused", "withdrawn"] {
            let f = runtime();
            let rt = &f.rt;
            roots(rt, 1, Some((1, 1, false)));
            let attempted = if update {
                approve(rt, 1, false);
                roots(rt, 2, Some((2, 1, true)));
                2
            } else {
                pending(rt, 1);
                1
            };
            let card = text(rt, PENDING_CATALOG_CARD).remove(0);
            cut(rt, CUT);
            let installed = attempted + 1;
            roots(rt, i64::from(installed), Some((installed, 1, true)));
            copied_catalog_attempt(rt, &card, state, Some(installed));
            let attempts = count(rt, ATTEMPTS);
            end_hold(rt);
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, OPEN), 0, "{state}, update: {update}");
            assert_eq!(count(rt, ATTEMPTS), attempts);
            assert_eq!(count(rt, DECLINES), 0);
            if update {
                assert_eq!(count(rt, "SELECT version FROM catalog_copies"), 1);
                assert_eq!(
                    count(rt, "SELECT update_version IS NULL FROM catalog_copies"),
                    1
                );
            }

            cut(rt, BACK);
            let next = installed + 1;
            roots(rt, i64::from(next), Some((next, 1, true)));
            assert_eq!(count(rt, OPEN), 0);
            rt.store().write(|tx| lift(tx, AGENT, BACK, 3000)).unwrap();
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, OPEN), 1);
            assert_eq!(count(rt, ATTEMPTS), attempts + 1);
            assert_eq!(count(rt, PENDING_CATALOG_VERSION), i64::from(next));
        }
    }
}

#[test]
fn retired_catalog_update_preserves_updates_that_need_no_new_card() {
    for covered_by_install in [false, true] {
        let f = runtime();
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        approve(rt, 1, false);
        roots(rt, 2, Some((2, 1, true)));
        let card = text(rt, PENDING_CATALOG_CARD).remove(0);
        cut(rt, CUT);
        if covered_by_install {
            roots_with_target(rt, 3, Some((3, 1, true)), "$self");
        } else {
            roots(rt, 3, Some((3, 1, false)));
        }
        copied_catalog_attempt(rt, &card, "refused", Some(3));
        end_hold(rt);
        assert_eq!(count(rt, "SELECT version FROM catalog_copies"), 3);
        assert_eq!(count(rt, "SELECT approved_version FROM flows"), 3);
        assert_eq!(count(rt, OPEN), 0);
        assert_eq!(count(rt, ATTEMPTS), 2);
        assert_eq!(
            count(
                rt,
                "SELECT approved_via IS 'catalog_install' FROM catalog_copies"
            ),
            i64::from(covered_by_install)
        );
    }
}

#[test]
fn retired_catalog_recovery_still_asks_for_an_update_after_an_approved_winner() {
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    cut(rt, CUT);
    roots(rt, 2, Some((2, 1, true)));
    assert_eq!(count(rt, OPEN), 0);
    end_hold(rt);
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(count(rt, OPEN), 1);
    assert_eq!(count(rt, ATTEMPTS), 2);
    assert_eq!(count(rt, PENDING_CATALOG_VERSION), 2);
}

#[test]
fn retired_catalog_lapsed_winner_is_quiet_at_start_until_an_uncovered_version() {
    for state in ["stale", "withdrawn", "expired"] {
        for covered in [None, Some(2)] {
            let f = runtime();
            let rt = &f.rt;
            roots(rt, 1, Some((1, 1, false)));
            let older = pending(rt, 1);
            answer(rt, &filed(rt, &older, InstallChoice::Expired, true));
            rt.recover_unprepared_install_attempts().unwrap();
            let winner = text(rt, PENDING_CATALOG_CARD).remove(0);
            assert_ne!(winner, older);
            assert_eq!(count(rt, ATTEMPTS), 2);
            filed(rt, &winner, InstallChoice::Expired, true);
            copied_catalog_attempt(rt, &winner, state, covered);

            let mut generation = 1;
            if let Some(version) = covered {
                generation += 1;
                roots(rt, generation, Some((version, 1, false)));
                rt.recover_unprepared_install_attempts().unwrap();
                assert_eq!(count(rt, ATTEMPTS), 2, "{state}, retirement version");
                generation += 1;
                roots(rt, generation, Some((1, 1, false)));
            }
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, ATTEMPTS), 2, "{state}, attempt version");
            assert_eq!(count(rt, OPEN), 0);

            roots(rt, generation + 1, Some((3, 1, false)));
            assert_eq!(count(rt, OPEN), 0);
            for _ in 0..2 {
                rt.recover_unprepared_install_attempts().unwrap();
                assert_eq!(count(rt, ATTEMPTS), 3);
                assert_eq!(count(rt, OPEN), 1);
                assert_eq!(count(rt, PENDING_CATALOG_VERSION), 3);
            }
        }
    }
}

#[test]
fn retired_catalog_declines_are_not_announced_but_prior_announcements_remain() {
    for covered in [None, Some(1)] {
        for announced in [false, true] {
            let f = runtime();
            let rt = &f.rt;
            roots(rt, 1, Some((1, 1, false)));
            let card = pending(rt, 1);
            let decline = filed(rt, &card, InstallChoice::Declined, false);
            if !announced {
                cut(rt, CUT);
            }
            answer(rt, &decline);
            assert_eq!(count(rt, DECLINES), i64::from(announced));
            let cause = "SELECT json_array(state,rejected_reason) FROM catalog_copy_cards";
            let cause_before = text(rt, cause);
            assert_eq!(cause_before, [r#"["declined",null]"#]);
            copied_catalog_attempt(rt, &card, "declined", covered);
            if !announced {
                end_hold(rt);
            }
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, DECLINES), i64::from(announced));
            assert_eq!(text(rt, cause), cause_before);
            assert_eq!(count(rt, OPEN), 0);
            let reply = ensure(rt, 1).unwrap();
            assert_eq!(
                reply["state"],
                if announced { "declined" } else { "pending" }
            );
            assert_eq!(reply["card_id"], card);
            assert_eq!(count(rt, ATTEMPTS), 1);
        }
    }
}

#[test]
fn retired_catalog_first_use_replays_the_old_ensure_and_allows_a_new_one() {
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    let old = ensure(rt, 1).unwrap();
    copied_catalog_attempt(rt, old["card_id"].as_str().unwrap(), "refused", Some(1));
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(ensure(rt, 1).unwrap(), old);
    assert_eq!(count(rt, ATTEMPTS), 1);
    assert_eq!(count(rt, OPEN), 0);
    assert_eq!(count(rt, DECLINES), 0);

    let new = ensure(rt, 2).unwrap();
    assert_eq!(new["state"], "pending");
    assert_ne!(new["card_id"], old["card_id"]);
    assert_eq!(ensure(rt, 2).unwrap(), new);
    assert_eq!(count(rt, ATTEMPTS), 2);
    assert_eq!(count(rt, OPEN), 1);
}

#[test]
fn a_card_that_ended_during_a_hold_is_asked_again_once_unless_it_was_declined() {
    for update in [false, true] {
        for (choice, state, renewed) in [
            (InstallChoice::Expired, "expired", 1),
            (InstallChoice::Approved, "stale", 1),
            (InstallChoice::Declined, "declined", 0),
        ] {
            let f = runtime();
            let rt = &f.rt;
            roots(rt, 1, Some((1, 1, false)));
            let card = if update {
                approve(rt, 1, false);
                roots(rt, 2, Some((2, 1, true)));
                text(
                    rt,
                    "SELECT card_id FROM catalog_copy_cards WHERE state='pending'",
                )
                .remove(0)
            } else {
                pending(rt, 1)
            };
            let decision = filed(rt, &card, choice, true);
            cut(rt, CUT);
            answer(rt, &decision);
            let ended = format!("SELECT state FROM catalog_copy_cards WHERE card_id='{card}'");
            assert_eq!(text(rt, &ended), [state]);
            let attempts = count(rt, ATTEMPTS);
            // A start during the hold leaves the copy alone too.
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, ATTEMPTS), attempts);

            assert_eq!(count(rt, DECLINES), 0);

            end_hold(rt);
            assert_eq!(count(rt, OPEN), renewed, "{state}, update: {update}");
            // Agent Coordination asks for a first use only, not for an update.
            let announced = i64::from(state == "declined" && !update);
            assert_eq!(count(rt, DECLINES), announced);
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, ATTEMPTS), attempts + renewed);
            assert_eq!(count(rt, DECLINES), announced);
            if announced == 1 {
                let reply = ensure(rt, 1).unwrap();
                assert_eq!(reply["state"], "declined");
                assert_eq!(reply["card_id"], card.as_str());
            }
            let target = "SELECT version FROM catalog_copy_cards ORDER BY rowid DESC LIMIT 1";
            assert_eq!(count(rt, target), if update { 2 } else { 1 });
        }
    }
}

/// An earlier version ended the hold without telling Agent Coordination.
#[test]
fn the_start_announces_a_decline_that_the_end_of_a_hold_left_out() {
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    let card = pending(rt, 1);
    let decline = filed(rt, &card, InstallChoice::Declined, false);
    cut(rt, CUT);
    answer(rt, &decline);
    rt.store()
        .write(|tx| {
            tx.execute("DELETE FROM agent_move_holds", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(ensure(rt, 1).unwrap()["state"], "pending");
    for _ in 0..2 {
        rt.recover_unprepared_install_attempts().unwrap();
        assert_eq!(count(rt, DECLINES), 1);
    }
    let declined = ensure(rt, 1).unwrap();
    assert_eq!(declined["state"], "declined");
    assert_eq!(declined["card_id"], card.as_str());
}

#[test]
fn a_version_installed_during_a_hold_is_asked_for_when_the_hold_ends() {
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    let card = pending(rt, 1);
    filed(rt, &card, InstallChoice::Approved, false);
    cut(rt, CUT);
    roots(rt, 2, Some((2, 1, false)));
    assert_eq!(
        text(rt, "SELECT state FROM catalog_copy_cards"),
        ["superseded"]
    );
    end_hold(rt);
    assert_eq!(
        count(
            rt,
            "SELECT version FROM catalog_copy_cards WHERE state='pending'"
        ),
        2
    );
}

#[test]
fn a_refused_first_use_is_asked_again_for_a_version_installed_during_a_hold() {
    for (version, open) in [(None, 0), (Some(2), 1)] {
        let f = runtime();
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        pending(rt, 1);
        rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "UPDATE catalog_copy_cards SET state='refused',decided_at=1;
                     UPDATE catalog_copies SET first_use_code='connect_ref_required';",
                )?;
                Ok(())
            })
            .unwrap();
        cut(rt, CUT);
        if let Some(version) = version {
            roots(rt, 2, Some((version, 1, false)));
        }
        assert_eq!(count(rt, OPEN), 0);
        end_hold(rt);
        assert_eq!(count(rt, OPEN), open);
        if open == 1 {
            let target = "SELECT version FROM catalog_copy_cards WHERE state='pending'";
            assert_eq!(count(rt, target), 2);
        }
    }
}

/// After an older store was put back, a card counts as uncertain until it has been
/// sent again, but its id is known. While the agent is held it isn't sent again.
#[test]
fn a_card_that_waits_to_be_sent_again_is_withdrawn_when_it_ends() {
    const WITHDRAWN: &str = "SELECT elicitation_id FROM decision_withdrawals";
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    let card = pending(rt, 1);
    filed(rt, &card, InstallChoice::Approved, false);
    rt.store()
        .write(|tx| {
            tx.execute("UPDATE catalog_copy_cards SET send_result='unknown'", [])?;
            Ok(())
        })
        .unwrap();
    cut(rt, CUT);
    roots(rt, 2, Some((2, 1, false)));
    assert_eq!(
        text(rt, "SELECT state FROM catalog_copy_cards"),
        ["superseded"]
    );
    assert_eq!(text(rt, WITHDRAWN), [card.as_str()]);

    // An earlier build ended such a card without queuing its withdrawal. The
    // start queues it then.
    rt.store()
        .write(|tx| {
            tx.execute("DELETE FROM decision_withdrawals", [])?;
            Ok(())
        })
        .unwrap();
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(text(rt, WITHDRAWN), [card.as_str()]);
}

/// The person would otherwise see an approval that changes nothing.
#[test]
fn an_update_that_the_catalog_took_back_during_a_hold_is_withdrawn() {
    let f = runtime();
    let rt = &f.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    roots(rt, 2, Some((2, 1, true)));
    let card = text(
        rt,
        "SELECT card_id FROM catalog_copy_cards WHERE state='pending'",
    )
    .remove(0);
    filed(rt, &card, InstallChoice::Approved, false);
    cut(rt, CUT);
    roots(rt, 3, Some((1, 1, false)));
    assert_eq!(count(rt, OPEN), 1);
    end_hold(rt);
    assert_eq!(count(rt, OPEN), 0);
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM catalog_copies WHERE version=1 AND update_version IS NULL"
        ),
        1
    );
    assert_eq!(
        text(rt, "SELECT elicitation_id FROM decision_withdrawals"),
        [card]
    );
}

/// Earlier versions ended cards like this without asking again.
#[test]
fn the_start_asks_again_for_each_copy_that_still_wants_its_lapsed_card() {
    for (wanted, change) in [
        (true, None),
        (true, Some("UPDATE catalog_copy_cards SET state='stale'")),
        (
            false,
            Some("UPDATE catalog_copy_cards SET state='superseded'"),
        ),
        (false, Some("UPDATE catalog_installs SET revoked_at=1")),
        (false, Some("UPDATE catalog_copies SET detach_generation=1")),
        (
            false,
            Some(
                "UPDATE catalog_copies SET intent='off',intent_seq=intent_seq+1,removed_by='catalog'",
            ),
        ),
        (
            false,
            Some("UPDATE catalog_copy_cards SET state='declined'"),
        ),
        (false, Some("UPDATE catalog_copy_cards SET state='refused'")),
    ] {
        let f = runtime();
        let rt = &f.rt;
        roots(rt, 1, Some((1, 1, false)));
        pending(rt, 1);
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE catalog_copy_cards SET state='expired',had_statements=1",
                    [],
                )?;
                if let Some(change) = change {
                    tx.execute(change, [])?;
                }
                Ok(())
            })
            .unwrap();
        for _ in 0..2 {
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, OPEN), i64::from(wanted), "{change:?}");
            assert_eq!(count(rt, ATTEMPTS), 1 + i64::from(wanted));
        }
        if wanted {
            // The person declines the new card, and that counts for good.
            let card = text(
                rt,
                "SELECT card_id FROM catalog_copy_cards WHERE state='pending'",
            )
            .remove(0);
            answer(rt, &filed(rt, &card, InstallChoice::Declined, true));
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(count(rt, OPEN), 0);
        }
    }
}

const REMINDER: &str = "moving-reminder";
const NOW: i64 = 1_800_000_000_000;
const DUE: &str = "2027-01-15T09:00:00Z";
const DUE_MS: i64 = NOW + 3_600_000;
/// When the reminder ends, a week after its time. [`remind`] asks for only a day.
const REMINDER_ENDS: i64 = DUE_MS + 7 * 24 * 3_600_000;

fn clocked() -> TestRuntime {
    let mut f = runtime();
    std::sync::Arc::make_mut(&mut f.rt.config).clock = crate::Clock::manual(NOW);
    f
}

/// Installs one version of a one-shot reminder template from the catalog.
fn install_reminder(rt: &Runtime, version: u32) {
    let params = json!({"at":{"type":"timestamp","max_ahead":"365d"}});
    install_reminder_taking(rt, version, params);
}

/// [`install_reminder`] with a version that takes other settings.
fn install_reminder_taking(rt: &Runtime, version: u32, params: Value) {
    install_one_shot(rt, REMINDER, version, params);
}

fn install_one_shot(rt: &Runtime, package: &str, version: u32, params: Value) {
    install_template(
        rt,
        package,
        version,
        json!({
            "id":package,"version":version,"purpose":"Remind once.",
            "explanation":"Runs once at the requested time.","changes":"Another version.",
            "trigger":{"schedule":{"at":"$params.at"}},
            "params":params,
            "template":{"max_per_agent":10,"max_lifetime":"30d"}
        }),
    );
}

fn install_template(rt: &Runtime, package: &str, version: u32, manifest: Value) {
    let prepared = rt
        .prepare_catalog_root(Root {
            item_id: format!("@example/{package}"),
            incarnation: "fixture".into(),
            catalog_semver: format!("{version}.0.0"),
            archive_sha256: "00".repeat(32),
            package: package.into(),
            version,
            script: format!("return {version};"),
            manifest: manifest.to_string(),
        })
        .unwrap();
    let committed = rt.catalog_progress().unwrap().committed;
    assert!(matches!(
        rt.commit_catalog_generation(
            committed,
            &format!("{package}-{version}-{committed}"),
            &[prepared],
            &[]
        )
        .unwrap(),
        Commit::Applied { .. }
    ));
}

fn remind(rt: &Runtime, version: u32) -> Value {
    rt.instantiate(REMINDER, version, AGENT, &json!({"at":DUE}), "1d")
        .unwrap()
}

/// A reminder set on one computer, cut for its move to another.
fn moving_reminder() -> (TestRuntime, String, Staged) {
    let source = clocked();
    install_reminder(&source.rt, 1);
    let id = remind(&source.rt, 1)["flow_id"].as_str().unwrap().into();
    let staged = cut(&source.rt, CUT);
    (source, id, staged)
}

/// The flow's enable state and its schedule's state, after the check the
/// engine makes of the moved flows that are due for one.
fn settled(rt: &Runtime) -> String {
    rt.check_due_moved_flows().unwrap();
    text(
        rt,
        "SELECT f.state||':'||COALESCE(f.disabled_reason,'-')||':'||s.state
         FROM flows f JOIN schedules s USING(flow_id)",
    )
    .remove(0)
}

const HELD: &str = "disabled:moved_pending_approval:disabled";
const LIVE: &str = "enabled:-:active";

fn runs_at(rt: &Runtime, now: i64) -> usize {
    rt.config().clock.set(now);
    let runs = rt.scheduler().unwrap().tick().unwrap().new_runs().len();
    assert_eq!(count(rt, "SELECT count(*) FROM schedule_dropped"), 0);
    runs
}

#[test]
fn residence_return_restores_catalog_reminder_but_not_catalog_copy_after_release() {
    use basal_host::residence::{Location, LocationFacts};

    let f = clocked();
    let rt = &f.rt;
    let package = "remind-at";
    install_one_shot(
        rt,
        package,
        1,
        json!({"at":{"type":"timestamp","max_ahead":"365d"}}),
    );
    let created = rt
        .instantiate(package, 1, AGENT, &json!({"at":DUE}), "1d")
        .unwrap();
    let reminder = created["flow_id"].as_str().unwrap();
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    let copy = instance_id(PACKAGE, AGENT);
    let released_at = DUE_MS - 1;
    rt.store()
        .write(|tx| {
            let fingerprint = fingerprint(tx, AGENT)?;
            release(tx, AGENT, CUT, "pine", released_at)?;
            save_cut(
                tx,
                &Cut {
                    cut_id: CUT.into(),
                    agent: Some(AGENT.into()),
                    side: "source".into(),
                    step: "released".into(),
                    refs: json!([]),
                    session_ref: None,
                    end_offset: None,
                    digest: None,
                    fingerprint: Some(fingerprint),
                    dropped: None,
                },
                released_at,
            )
        })
        .unwrap();
    assert_eq!(runs_at(rt, DUE_MS), 0);
    assert_eq!(
        rt.store()
            .write(|tx| residence::apply(
                tx,
                AGENT,
                &residence::snapshot(tx, AGENT)?,
                &LocationFacts {
                    location: Location::Here(3),
                    holder: None,
                    cut_id: None,
                    moving: false
                },
                false,
                DUE_MS + 1,
                &rt.config().schedule,
            ))
            .unwrap(),
        residence::Applied::HoldEnded
    );
    rt.store()
        .read(|conn| {
            assert!(crate::packages::removed(conn, &copy)?);
            assert!(!crate::packages::removed(conn, reminder)?);
            assert_eq!(local(conn, AGENT)?, Local::AtCut);
            Ok(())
        })
        .unwrap();
    assert_eq!(runs_at(rt, DUE_MS + 2), 0);
    assert!(!rt.enable_flow(reminder).unwrap());
    assert!(
        rt.enable_flow_as(reminder, &crate::Actor::Operator("operator".into()))
            .unwrap()
    );
    assert_eq!(runs_at(rt, DUE_MS + 3), 1);
    assert_eq!(runs_at(rt, DUE_MS + 4), 0);
}

#[test]
fn a_catalog_reminder_runs_after_its_move_when_the_template_is_already_installed() {
    let (_source, id, staged) = moving_reminder();
    // A sender of an earlier build names no code hash for a catalog template.
    let mut unnamed = staged.clone();
    for record in &mut unnamed.records {
        if record["kind"] == "flow" {
            assert!(
                record["package_code_hash"].is_string(),
                "the sender names the catalog template's code"
            );
            record.insert("package_code_hash".into(), Value::Null);
        }
    }
    for staged in [staged, unnamed] {
        let destination = clocked();
        let rt = &destination.rt;
        install_reminder(rt, 1);
        receive(rt, &staged);
        assert_eq!(settled(rt), LIVE);
        assert_eq!(count(rt, "SELECT count(*) FROM agent_move_pending"), 0);
        assert_eq!(count(rt, "SELECT use_dirty FROM catalog_generation"), 1);
        assert_eq!(text(rt, "SELECT flow_id FROM flows"), [id.as_str()]);
        assert_eq!(runs_at(rt, DUE_MS - 1), 0);
        assert_eq!(runs_at(rt, DUE_MS), 1);
        assert_eq!(runs_at(rt, DUE_MS + 1), 0);
    }
}

#[test]
fn a_moved_catalog_reminder_waits_for_its_template_and_then_catches_up_once() {
    let (_source, id, staged) = moving_reminder();
    let destination = clocked();
    let rt = &destination.rt;
    receive(rt, &staged);
    assert_eq!(settled(rt), HELD);
    // Its time passes before the template arrives.
    assert_eq!(runs_at(rt, DUE_MS + 60_000), 0);
    install_reminder(rt, 1);
    assert_eq!(settled(rt), LIVE);
    assert!(
        rt.store()
            .read(|conn| crate::packages::approved(conn, &id))
            .unwrap()
            .is_some()
    );
    assert_eq!(runs_at(rt, DUE_MS + 120_000), 1);
    assert_eq!(runs_at(rt, DUE_MS + 180_000), 0);
}

/// Does for the waiting flows what the worker does that brings them back, after
/// the engine's check. Returns the codes of the reasons that are left.
fn look(rt: &Runtime) -> Vec<String> {
    rt.check_due_moved_flows().unwrap();
    let mut left = Vec::new();
    for moved in rt.waiting_after_move().unwrap() {
        if moved.due != waiting::Due::Never {
            assert!(rt.begin_look(&moved).unwrap());
            if let Some(reason) = rt.resume_moved_instance(&moved).unwrap() {
                rt.end_look(&moved, &reason).unwrap();
            }
        }
    }
    for moved in rt.waiting_after_move().unwrap() {
        left.push(moved.reason.code);
    }
    left
}

const VERSION: &str = "SELECT f.approved_version||':'||t.current_version||':'||t.expires_at
     FROM flows f JOIN template_instances t USING(flow_id)";

/// A new computer has only the newest version of a template. Whoever moves there
/// would lose every reminder that was set before the last update, if each waited
/// for exactly the version it ran.
#[test]
fn a_moved_catalog_reminder_goes_on_with_the_version_that_is_installed_here() {
    let (_source, id, staged) = moving_reminder();
    let ends = REMINDER_ENDS;
    for passed in [false, true] {
        let destination = clocked();
        let rt = &destination.rt;
        install_reminder(rt, 2);
        receive(rt, &staged);
        assert_eq!(settled(rt), HELD, "the engine waits for the same version");
        if passed {
            // Its time comes while the Fonso is between the computers.
            assert_eq!(runs_at(rt, DUE_MS + 60_000), 0);
        }
        assert!(look(rt).is_empty());
        assert_eq!(settled(rt), LIVE);
        assert_eq!(text(rt, "SELECT flow_id FROM flows"), [id.as_str()]);
        assert_eq!(text(rt, VERSION), [format!("2:2:{ends}")]);
        assert_eq!(
            runs_at(rt, DUE_MS - 1 + if passed { 120_000 } else { 0 }),
            usize::from(passed)
        );
        assert_eq!(runs_at(rt, DUE_MS + 180_000), usize::from(!passed));
        assert_eq!(runs_at(rt, DUE_MS + 240_000), 0);
    }

    // The template can also arrive after the Fonso.
    let destination = clocked();
    let rt = &destination.rt;
    receive(rt, &staged);
    assert_eq!(look(rt), [waiting::PACKAGE_MISSING]);
    assert_eq!(
        rt.waiting_after_move().unwrap()[0].due,
        waiting::Due::Never,
        "only the package can help"
    );
    install_reminder(rt, 3);
    assert!(look(rt).is_empty());
    assert_eq!(settled(rt), LIVE);
    assert_eq!(runs_at(rt, DUE_MS), 1);

    // The exact version counts even when a newer one has replaced it here.
    let destination = clocked();
    let rt = &destination.rt;
    install_reminder(rt, 1);
    install_reminder(rt, 2);
    receive(rt, &staged);
    assert!(look(rt).is_empty());
    assert_eq!(settled(rt), LIVE);
    assert_eq!(text(rt, VERSION), [format!("1:1:{ends}")]);
    assert_eq!(runs_at(rt, DUE_MS), 1);
}

#[test]
fn catch_up_moved_template_never_falls_back_from_unchecked_history() {
    let (_source, id, staged) = moving_reminder();
    let destination = clocked();
    let rt = &destination.rt;
    install_reminder(rt, 1);
    install_reminder(rt, 2);
    let set_wait = |both: bool| {
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE catalog_installs SET awaiting_local_check=(version=1 OR ?1)",
                    [both],
                )?;
                Ok(())
            })
            .unwrap();
    };
    set_wait(true);
    receive(rt, &staged);
    assert_eq!(settled(rt), HELD);
    let [moved] = rt.waiting_after_move().unwrap().try_into().unwrap();
    assert_eq!(moved.due, waiting::Due::Never);
    assert_eq!(
        rt.resume_moved_instance(&moved).unwrap().unwrap().code,
        waiting::NOT_READY
    );
    assert_eq!(count(rt, "SELECT count(*) FROM catalog_copy_cards"), 0);

    set_wait(false);
    rt.recheck_moved_flows(None, Some(REMINDER)).unwrap();
    assert_eq!(look(rt), [waiting::PACKAGE_MISSING]);
    assert_eq!(settled(rt), HELD);
    assert_eq!(rt.waiting_after_move().unwrap()[0].due, waiting::Due::Never);
    assert_eq!(text(rt, "SELECT flow_id FROM flows"), [id.as_str()]);
    assert_eq!(
        count(rt, "SELECT current_version FROM template_instances"),
        1
    );
    assert_eq!(runs_at(rt, DUE_MS), 0);
}

/// The other computer can still have the released version, which took any
/// lifetime. The reminder goes on here at once or, if this computer has another
/// version of its template, after a look.
#[test]
fn a_reminder_that_comes_with_an_early_end_gets_a_later_one_here() {
    let (_source, id, mut staged) = moving_reminder();
    for record in &mut staged.records {
        if record["kind"] == "instance" {
            record.insert("expires_at".into(), json!(DUE_MS + 3_600_000));
        }
    }
    for version in [1, 2] {
        let destination = clocked();
        let rt = &destination.rt;
        install_reminder(rt, version);
        receive(rt, &staged);
        assert!(look(rt).is_empty());
        assert_eq!(settled(rt), LIVE);
        assert_eq!(
            text(rt, VERSION),
            [format!("{version}:{version}:{REMINDER_ENDS}")]
        );
        assert_eq!(
            text(
                rt,
                "SELECT flow_id||':'||event_name||':'||json_extract(body,'$.expires_at')
                 FROM template_event_outbox"
            ),
            [format!("{id}:flow_instance_extended:{REMINDER_ENDS}")]
        );
        // The computer slept over the end that came along.
        assert_eq!(runs_at(rt, DUE_MS + 48 * 3_600_000), 1);
    }
}

#[test]
fn a_moved_catalog_reminder_whose_settings_no_longer_fit_waits_and_says_so() {
    let (_source, id, staged) = moving_reminder();
    let destination = clocked();
    let rt = &destination.rt;
    let mut params = json!({"at":{"type":"timestamp","max_ahead":"365d"},
        "note":{"type":"string","max_bytes":20}});
    install_reminder_taking(rt, 2, params.clone());
    receive(rt, &staged);
    assert_eq!(look(rt), [waiting::SETTINGS_DONT_FIT]);
    assert_eq!(settled(rt), HELD);
    assert_eq!(
        rt.store()
            .read(|conn| waiting::sentences(conn, None, NOW))
            .unwrap()[&id],
        "It came along when its Fonso moved here and doesn't run yet, because its settings don't fit on this computer: required parameter `note` is missing for moving-reminder. Once that is put right, Automations tries again by itself within an hour; or its Fonso starts it again with other settings."
    );

    // A default gives the instance a setting that its id doesn't stand for.
    params["note"]["default"] = json!("");
    install_reminder_taking(rt, 3, params);
    assert_eq!(look(rt), [waiting::SETTINGS_DONT_FIT]);
    assert_eq!(settled(rt), HELD);
    assert_eq!(text(rt, "SELECT flow_id FROM flows"), [id.as_str()]);

    install_reminder(rt, 4);
    assert!(look(rt).is_empty());
    assert_eq!(settled(rt), LIVE);
    assert_eq!(runs_at(rt, DUE_MS), 1);
}

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

/// Released builds left a flow waiting for good if its code wasn't approved here.
/// When a later start lets it go on, nobody expects the runs of those weeks.
#[test]
fn a_flow_that_waited_for_weeks_goes_on_without_a_run_for_the_past() {
    const HOURLY: &str = "moving-hourly";
    let install = |rt: &Runtime, version: u32| {
        install_template(
            rt,
            HOURLY,
            version,
            json!({
                "id":HOURLY,"version":version,"purpose":"Look every hour.",
                "explanation":"Runs every hour.","changes":"Another version.",
                "trigger":{"schedule":{"interval":"1h"}},"params":{},
                "template":{"max_per_agent":10,"max_lifetime":"30d"}
            }),
        );
    };
    let source = clocked();
    install(&source.rt, 1);
    source
        .rt
        .instantiate(HOURLY, 1, AGENT, &json!({}), "30d")
        .unwrap();
    let staged = cut(&source.rt, CUT);
    for version in [1, 2] {
        for (waited, owed) in [(HOUR, 1), (20 * DAY, 0)] {
            let destination = clocked();
            let rt = &destination.rt;
            receive(rt, &staged);
            assert_eq!(settled(rt), HELD);
            let now = NOW + waited + HOUR / 2;
            assert_eq!(runs_at(rt, now), 0);

            install(rt, version);
            // What every start does.
            rt.recheck_moved_flows(None, None).unwrap();
            assert!(look(rt).is_empty());
            assert_eq!(settled(rt), LIVE);
            assert_eq!(runs_at(rt, now), owed, "{version} {waited}");
            assert_eq!(runs_at(rt, now + HOUR), 1, "{version} {waited}");
        }
    }
}

/// A reminder set for `at` that lives for 30 days came here and waited until `now`.
fn long_waiting_reminder(at: i64, now: i64) -> TestRuntime {
    let source = clocked();
    install_reminder(&source.rt, 1);
    let at = jiff::Timestamp::from_millisecond(at).unwrap().to_string();
    source
        .rt
        .instantiate(REMINDER, 1, AGENT, &json!({"at":at}), "30d")
        .unwrap();
    let staged = cut(&source.rt, CUT);
    let destination = clocked();
    receive(&destination.rt, &staged);
    assert_eq!(settled(&destination.rt), HELD);
    assert_eq!(runs_at(&destination.rt, now), 0);
    destination
}

#[test]
fn a_reminder_that_waited_for_weeks_still_comes_if_its_time_was_this_week() {
    let now = NOW + 20 * DAY;
    let f = long_waiting_reminder(now - 6 * DAY, now);
    install_reminder(&f.rt, 1);
    assert_eq!(settled(&f.rt), LIVE);
    assert_eq!(runs_at(&f.rt, now), 1);
    assert_eq!(runs_at(&f.rt, now + HOUR), 0);
}

/// Without a next run it would stay in the lists until its own end, and its agent
/// would hear only then that nothing came.
#[test]
fn a_reminder_whose_time_is_weeks_past_expires_instead_of_waiting_on() {
    let now = NOW + 20 * DAY;
    for template_is_here in [true, false] {
        let f = long_waiting_reminder(NOW + DAY, now);
        let rt = &f.rt;
        if template_is_here {
            install_reminder(rt, 1);
        }
        rt.recheck_moved_flows(None, None).unwrap();
        settled(rt);
        assert!(rt.waiting_after_move().unwrap().is_empty());
        assert!(rt.untold_arrivals().unwrap().is_empty());
        for _ in 0..2 {
            assert_eq!(runs_at(rt, now), 0);
            assert_eq!(
                text(
                    rt,
                    "SELECT event_name||':'||json_extract(body,'$.expires_at') FROM template_event_outbox"
                ),
                [format!("flow_instance_expired:{now}")]
            );
        }
        // The template comes later. That brings nothing back.
        install_reminder(rt, 2);
        settled(rt);
        assert!(look(rt).is_empty());
        assert_eq!(runs_at(rt, now + HOUR), 0);
        assert_eq!(text(rt, "SELECT state FROM schedules"), ["disabled"]);
    }
}

const WATCH: &str = "moving-watch";

/// Installs one version of a template that looks at a file in a project.
fn install_watch(rt: &Runtime, version: u32) {
    install_template(
        rt,
        WATCH,
        version,
        json!({
            "id":WATCH,"version":version,"purpose":"Watch one file.",
            "explanation":"Looks at one file in one of the projects.","changes":"Another version.",
            "trigger":{"schedule":{"interval":"1h"}},
            "fs":{"read":["$params.path"]},
            "params":{"path":{"type":"path","under":["$projects"]}},
            "template":{"max_per_agent":10,"max_lifetime":"30d"}
        }),
    );
}

/// The project often arrives after the Fonso. A watch that ran before would find
/// its file out of reach and end for good.
#[test]
fn a_moved_file_watch_waits_until_its_project_is_registered_here() {
    let project = crate::test_support::timestamp_scratch("agent-move", "watched-project");
    let source = clocked();
    source.catalog.set_project_folders(&[&project]);
    install_watch(&source.rt, 1);
    let file = project.join("notes.txt");
    let values = json!({"path":file.to_str().unwrap()});
    let id = source
        .rt
        .instantiate(WATCH, 1, AGENT, &values, "1d")
        .unwrap()["flow_id"]
        .clone();
    let staged = cut(&source.rt, CUT);
    let ends = NOW + 24 * 3_600_000;

    for newer in [false, true] {
        let destination = clocked();
        let rt = &destination.rt;
        install_watch(rt, 1);
        if newer {
            install_watch(rt, 2);
        }
        destination.catalog.set_project_folders(&[]);
        receive(rt, &staged);
        assert_eq!(
            settled(rt),
            HELD,
            "the engine leaves the values to the worker"
        );
        assert_eq!(look(rt), [waiting::SETTINGS_DONT_FIT]);
        assert_eq!(
            rt.waiting_after_move().unwrap()[0].due,
            waiting::Due::Later,
            "it is tried again"
        );
        assert_eq!(runs_at(rt, NOW + 2 * 3_600_000), 0);

        destination.catalog.set_project_folders(&[&project]);
        assert!(look(rt).is_empty());
        assert_eq!(settled(rt), LIVE);
        assert_eq!(
            text(rt, "SELECT flow_id FROM flows"),
            [id.as_str().unwrap()]
        );
        // The version that it ran comes first, also where a newer one is installed.
        assert_eq!(text(rt, VERSION), [format!("1:1:{ends}")]);
        // Two times passed while it waited. It catches up once.
        assert_eq!(runs_at(rt, NOW + 5 * 1_800_000), 1);
    }

    // A computer that has only the newer version checks the values against that.
    let destination = clocked();
    let rt = &destination.rt;
    install_watch(rt, 2);
    destination.catalog.set_project_folders(&[&project]);
    receive(rt, &staged);
    assert!(look(rt).is_empty());
    assert_eq!(text(rt, VERSION), [format!("2:2:{ends}")]);
    std::fs::remove_dir_all(project).unwrap();
}

/// A look can end after the instance did. It must not begin a new lifetime.
#[test]
fn a_moved_catalog_reminder_that_ended_during_a_look_stays_ended() {
    let (_source, id, staged) = moving_reminder();
    let destination = clocked();
    let rt = &destination.rt;
    install_reminder(rt, 2);
    receive(rt, &staged);
    settled(rt);
    let listed = rt.waiting_after_move().unwrap().remove(0);
    rt.end_instance(&id).unwrap();
    assert_eq!(rt.resume_moved_instance(&listed).unwrap(), None);
    assert_eq!(text(rt, "SELECT CAST(removed AS TEXT) FROM flows"), ["1"]);
    assert_eq!(runs_at(rt, DUE_MS), 0);
}

#[test]
fn an_ended_catalog_reminder_neither_waits_nor_comes_back_after_a_move() {
    let source = clocked();
    install_reminder(&source.rt, 1);
    let id = remind(&source.rt, 1)["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    source.rt.end_instance(&id).unwrap();
    let staged = cut(&source.rt, CUT);
    let destination = clocked();
    let rt = &destination.rt;
    receive(rt, &staged);
    assert_eq!(count(rt, "SELECT count(*) FROM agent_move_pending"), 0);
    install_reminder(rt, 1);
    assert_eq!(runs_at(rt, DUE_MS), 0);

    // Ending it while it waits here has the same result.
    let (_source, id, staged) = moving_reminder();
    let destination = clocked();
    let rt = &destination.rt;
    receive(rt, &staged);
    assert_eq!(settled(rt), HELD);
    let live = rt.live_instances().unwrap();
    assert_eq!(live["instances"][0]["flow_id"], id.as_str());
    rt.end_instance(&id).unwrap();
    install_reminder(rt, 1);
    settled(rt);
    assert_eq!(text(rt, "SELECT state FROM schedules"), ["disabled"]);
    assert_eq!(runs_at(rt, DUE_MS), 0);
}

#[test]
fn a_moved_catalog_reminder_expires_even_if_its_template_never_arrives() {
    let (_source, _, staged) = moving_reminder();
    let destination = clocked();
    let rt = &destination.rt;
    receive(rt, &staged);
    assert_eq!(runs_at(rt, REMINDER_ENDS), 0);
    assert_eq!(
        text(rt, "SELECT event_name FROM template_event_outbox"),
        ["flow_instance_expired"]
    );
    install_reminder(rt, 1);
    settled(rt);
    assert_eq!(runs_at(rt, REMINDER_ENDS + 3_600_000), 0);
}

/// Withdrawing a version clears the approval, not what the instance was made
/// of. The receiver needs that version when the instance ends.
#[test]
fn an_instance_of_a_withdrawn_version_moves_with_that_version_and_no_approval() {
    let source = clocked();
    install_reminder(&source.rt, 1);
    let id = remind(&source.rt, 1)["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    source
        .rt
        .store()
        .write(|tx| crate::install::revoke(tx, &id, 1, "withdrawn", NOW))
        .unwrap();
    let staged = cut(&source.rt, CUT);
    let edited = |schedule: bool, snapshots: bool| {
        let mut staged = staged.clone();
        for record in staged.records.iter_mut().filter(|r| r["kind"] == "flow") {
            assert!(record["approved_version"].is_null());
            if !schedule {
                record.insert("schedule".into(), Value::Null);
            }
        }
        staged
            .records
            .retain(|r| snapshots || r["kind"] != "snapshot");
        staged
    };
    for (staged, version) in [
        (staged.clone(), "1"),
        // Without a schedule, as for a template that waits for events.
        (edited(false, true), "1"),
        // From an earlier build, which carried no version of its own.
        (edited(true, false), "1"),
        (edited(false, false), "-"),
    ] {
        let destination = clocked();
        let rt = &destination.rt;
        receive(rt, &staged);
        assert_eq!(
            text(
                rt,
                "SELECT COALESCE(t.current_version,'-')||':'||COALESCE(f.approved_version,'-')
                 FROM template_instances t JOIN flows f USING(flow_id)"
            ),
            [format!("{version}:-")]
        );
        assert_eq!(count(rt, "SELECT count(*) FROM agent_move_pending"), 0);
        assert_eq!(
            cut(rt, BACK).materialized_version(&id),
            staged.materialized_version(&id),
            "the next move says the same"
        );
    }

    let destination = clocked();
    let rt = &destination.rt;
    receive(rt, &staged);
    assert_eq!(runs_at(rt, REMINDER_ENDS), 0);
    assert_eq!(
        text(
            rt,
            "SELECT event_name||':'||json_extract(body,'$.version') FROM template_event_outbox"
        ),
        ["flow_instance_expired:1"]
    );
}

#[test]
fn a_moved_catalog_reminder_whose_code_differs_here_keeps_waiting() {
    let (_source, _, mut staged) = moving_reminder();
    for record in &mut staged.records {
        if record["kind"] == "flow" {
            record.insert("package_code_hash".into(), json!("ab".repeat(32)));
        }
    }
    let destination = clocked();
    let rt = &destination.rt;
    install_reminder(rt, 1);
    receive(rt, &staged);
    assert_eq!(settled(rt), HELD);
    assert_eq!(look(rt), [waiting::OTHER_CODE]);
    assert_eq!(settled(rt), HELD);
    assert_eq!(runs_at(rt, DUE_MS), 0);
}

/// Ops are admitted before they ask other modules anything, so a move can begin
/// before they write. Each call here starts where such an op would continue.
#[test]
fn a_change_admitted_before_the_freeze_is_refused_when_it_writes() {
    let f = clocked();
    let rt = &f.rt;
    install_reminder(rt, 1);
    let reminder = remind(rt, 1)["flow_id"].as_str().unwrap().to_owned();
    let manifest = |id: &str, version: u32| {
        let mut manifest = json!({"id":id,"version":version,"purpose":"Move test.",
            "explanation":"Runs every hour.","trigger":{"schedule":{"interval":"1h"}}});
        if version > 1 {
            manifest["changes"] = json!("Another version.");
        }
        manifest.to_string()
    };
    let version = |id: &str, version: u32, author: &str| crate::InstallRequest {
        script: format!("return {version};"),
        manifest: manifest(id, version),
        author: author.into(),
        loop_override: false,
    };
    let own = rt.install_for_owner(&version("own", 1, AGENT)).unwrap();
    rt.approve("own", 1, &own.code_hash, "card").unwrap();
    rt.install_for_owner(&version("own", 2, AGENT)).unwrap();
    rt.register_approved_package_fixture("return 1;", &manifest("pinned", 1))
        .unwrap();
    rt.ensure_instance("pinned", 1, AGENT, 1).unwrap();

    rt.store()
        .write(|tx| {
            freeze(tx, AGENT, CUT, NOW)?.unwrap();
            Ok(())
        })
        .unwrap();
    let state = || rt.store().read(|c| fingerprint(c, AGENT)).unwrap();
    let frozen = state();
    let agent = crate::Actor::Agent(AGENT.into());
    let refused = |what: &str, error: String| {
        assert!(error.contains("AgentHeld"), "{what}: {error}");
        assert_eq!(state(), frozen, "{what} changed the frozen flows");
    };
    macro_rules! refuse {
        ($($what:literal => $call:expr),+ $(,)?) => {
            $(refused($what, format!("{:?}", $call.unwrap_err()));)+
        };
    }
    refuse! {
        "instantiate" => rt.instantiate(REMINDER, 1, AGENT, &json!({"at":"2027-01-15T10:00:00Z"}), "1d"),
        "end" => rt.end_instance(&reminder),
        "ensure" => rt.ensure_instance("pinned", 1, AGENT, 2),
        "remove" => rt.remove_instance_as(PackageReconciler::Core, "pinned", AGENT, 2),
        "catalog ensure" => ensure(rt, 1),
        "install" => rt.install_for_owner(&version("new", 1, AGENT)),
        "operator install" => rt.install(&version("own", 3, "operator")),
        "card" => rt.begin_install_filing(InstallKind::Flow, "own", 2, PROVIDER, &Value::Null, crate::cards::FilingOrigin::Basal),
        "disable" => rt.disable_flow("own", &agent, "test"),
        "enable" => rt.enable_flow_as("own", &agent),
        "uninstall" => rt.uninstall_flow("own"),
    }

    rt.store().write(|tx| lift(tx, AGENT, CUT, NOW)).unwrap();
    assert!(rt.disable_flow("own", &agent, "test").unwrap());
}
