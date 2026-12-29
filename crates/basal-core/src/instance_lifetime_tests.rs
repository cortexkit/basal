//! How template instances end, and what a new lifetime takes over from the old
//! one.

use std::sync::Arc;

use rusqlite::params;
use serde_json::{Value, json};

use super::{InstanceEnds, InstanceLifetimeRequest, InstanceNotes, NO_INSTANCE_END, TemplateError};
use crate::packages::InstanceMaker;
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Clock, InstallGate};

const NOW: i64 = 1_000_000;

fn runtime() -> TestRuntime {
    let mut f = TestRuntime::new();
    let config = Arc::make_mut(&mut f.rt.config);
    config.clock = Clock::manual(NOW);
    config.install_gate = InstallGate::Off;
    *f.rt.shared.retention_next.lock().unwrap() = Some(NOW + 3_600_000);
    f
}

fn sql(f: &TestRuntime, statements: &str) {
    f.rt.store()
        .write(|tx| {
            tx.execute_batch(statements)?;
            Ok(())
        })
        .unwrap();
}

/// One text column of `query`, in its order.
fn texts(f: &TestRuntime, query: &str) -> Vec<String> {
    f.rt.store()
        .read(|c| {
            Ok(c.prepare(query)?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

/// An instance of a template that this computer doesn't have, with a schedule
/// that runs and isn't due.
fn instance(f: &TestRuntime, flow: &str, owner: &str, expires_at: i64) {
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,approved_version,created_at) VALUES(?1,?2,'watch',1,0)",
                [flow, owner],
            )?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                 VALUES(?1,'{}','[]',?2,1)",
                params![flow, expires_at],
            )?;
            tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES(?1,1,'{\"interval\":\"1h\"}','active',0,?2,0)",
                params![flow, NOW + 3_600_000],
            )?;
            Ok(())
        })
        .unwrap();
}

fn tick(f: &TestRuntime) {
    f.rt.scheduler().unwrap().tick().unwrap();
}

/// The instances whose end is announced, with the end that the event names.
fn announced(f: &TestRuntime) -> Vec<String> {
    texts(
        f,
        "SELECT flow_id||' '||json_extract(body,'$.expires_at') FROM template_event_outbox
         WHERE event_name='flow_instance_expired' ORDER BY flow_id,seq",
    )
}

#[test]
fn an_unreadable_instance_ends_by_itself_and_stops_nothing_else() {
    let f = runtime();
    for flow in ["garbled", "healthy", "lost", "ownerless", "taken"] {
        instance(&f, flow, "agent_a", NOW);
    }
    instance(&f, "open", "agent_a", NOW + 50_000);
    sql(
        &f,
        &format!(
            "UPDATE flows SET approved_version=NULL WHERE flow_id IN ('lost','open');
             UPDATE template_instances SET current_version=NULL WHERE flow_id IN ('lost','open');
             UPDATE flows SET owner=NULL WHERE flow_id='ownerless';
             UPDATE flows SET package='garbled' WHERE flow_id='garbled';
             INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES('garbled',1,'return 1','not a manifest',zeroblob(32),0);
             INSERT INTO template_event_outbox(flow_id,seq,event_name,body,published_at,retry_at)
                 VALUES('taken',1,'flow_instance_created','{{}}',{NOW},0);
             INSERT INTO flows(flow_id,created_at) VALUES('plain',0);
             INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                 VALUES('plain',1,'{{\"interval\":\"1h\"}}','active',0,{NOW},0);"
        ),
    );
    let audits = "SELECT json_extract(detail,'$.flow_id') FROM audit WHERE action='instance.corrupt' ORDER BY 1";
    let unreadable = ["garbled", "lost", "ownerless"];

    tick(&f);
    // An event whose number is taken gets another one.
    assert_eq!(
        announced(&f),
        [format!("healthy {NOW}"), format!("taken {NOW}")]
    );
    assert_eq!(texts(&f, audits), unreadable);
    assert_eq!(
        texts(
            &f,
            "SELECT flow_id FROM template_instances WHERE expiry_notified=0"
        ),
        ["open"]
    );
    assert_eq!(
        texts(
            &f,
            "SELECT flow_id FROM schedules WHERE state='active' ORDER BY flow_id"
        ),
        ["open", "plain"]
    );
    assert_eq!(
        texts(
            &f,
            &format!("SELECT flow_id FROM schedules WHERE flow_id='plain' AND next_due_ms>{NOW}")
        ),
        ["plain"],
        "a due schedule goes on"
    );

    // Handled once: the next pass finds nothing to do.
    let writes = f.rt.store().write_transactions_for_test();
    tick(&f);
    assert_eq!(f.rt.store().write_transactions_for_test(), writes);
    assert_eq!(texts(&f, audits), unreadable);

    // The others stay listed, and an unreadable one can be ended by hand.
    let live = f.rt.live_instances().unwrap();
    let listed: Vec<_> = live["instances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["flow_id"].as_str().unwrap())
        .collect();
    assert_eq!(listed, ["healthy", "taken"]);
    assert_eq!(f.rt.end_instance("open").unwrap()["ended"], true);
}

/// Stores a template with a creation run, which [`create`] starts.
fn store_template(f: &TestRuntime) {
    store_version(f, 1, serde_json::json!({}));
}

/// Stores a version of that template with the members of `other` in place of
/// the usual ones.
fn store_version(f: &TestRuntime, version: u32, other: serde_json::Value) {
    let mut manifest = serde_json::json!({
        "id":"on-create","version":version,"purpose":"Exercise a renewal.",
        "changes":"Changes nothing that a test looks at.",
        "trigger":{"on_create":true,"schedule":{"interval":"1h"}},
        "params":{},"template":{"max_per_agent":10,"max_lifetime":"1d"}
    });
    for (key, value) in other.as_object().unwrap() {
        manifest[key] = value.clone();
    }
    let manifest = manifest.to_string();
    crate::test_support::seed_stored_version(&f.rt, "return true;", &manifest, true).unwrap();
}

fn create(f: &TestRuntime) -> serde_json::Value {
    f.rt.instantiate("on-create", 1, "BASAL", &serde_json::json!({}), "1h")
        .unwrap()
}

#[test]
fn a_renewed_instance_starts_although_a_run_of_the_old_lifetime_is_left() {
    for under_way in [false, true] {
        let f = runtime();
        store_template(&f);
        let startable = || -> Vec<String> {
            f.rt.startable()
                .unwrap()
                .into_iter()
                .map(|(run, _)| run)
                .collect()
        };
        let first = create(&f);
        let old = startable();
        assert_eq!(old.len(), 1);
        if under_way {
            assert!(f.rt.staged_claim(&old[0]).unwrap().is_ok());
        }

        f.rt.config()
            .clock
            .set(first["expires_at"].as_i64().unwrap());
        assert_eq!(create(&f)["flow_id"], first["flow_id"]);
        let new = startable();
        assert_eq!(new.len(), 1, "under_way={under_way}");
        assert_ne!(new, old);
        let ended = f.rt.run(&old[0]).unwrap();
        assert_eq!(ended.state, crate::RunState::Cancelled);
        assert_eq!(ended.error_kind.as_deref(), Some("removed"));
    }
}

/// An expired instance gets no access any more, so a run that waited for access
/// would stay for good, and an agent with a run can't be moved.
#[test]
fn a_run_that_never_started_ends_with_its_instance() {
    use crate::templates::TemplateError;
    for under_way in [false, true] {
        let mut f = runtime();
        if !under_way {
            Arc::make_mut(&mut f.rt.config).install_gate = InstallGate::Core;
        }
        store_template(&f);
        let first = create(&f);
        let run = texts(&f, "SELECT run_id FROM live_runs").remove(0);
        if under_way {
            assert!(f.rt.staged_claim(&run).unwrap().is_ok());
        }
        let expiry = first["expires_at"].as_i64().unwrap();
        f.rt.config().clock.set(expiry);
        tick(&f);
        let busy = || {
            f.rt.store()
                .read(|c| crate::agent_move::cut_busy(c, "BASAL", expiry))
                .unwrap()
                .is_some()
        };
        assert!(busy());
        store_version(&f, 2, serde_json::json!({"state_epoch":2}));
        let renew = || {
            f.rt.instantiate("on-create", 2, "BASAL", &serde_json::json!({}), "1h")
        };
        let Err(TemplateError::Refused(refusal)) = renew() else {
            panic!("the old run holds the state of the old version");
        };
        assert_eq!(refusal.detail, serde_json::json!({"reason":"state_busy"}));

        // A start does this, and so does every pass of the engine.
        f.rt.resume_run_removals().unwrap();
        assert_eq!(busy(), under_way);
        let writes = f.rt.store().write_transactions_for_test();
        f.rt.resume_run_removals().unwrap();
        assert_eq!(f.rt.store().write_transactions_for_test(), writes);
        if under_way {
            assert_eq!(f.rt.run(&run).unwrap().state, crate::RunState::Running);
            continue;
        }
        let ended = f.rt.run(&run).unwrap();
        assert_eq!(ended.state, crate::RunState::Cancelled);
        assert_eq!(ended.error_kind.as_deref(), Some("removed"));
        renew().unwrap();
        assert_eq!(texts(&f, "SELECT trigger_id FROM live_runs"), ["created:2"]);
    }
}

/// A drain keeps planned runs waiting. An older build left them behind when
/// their instance expired.
#[test]
fn a_renewed_instance_takes_over_no_planned_run() {
    const HOUR: i64 = 3_600_000;
    for left_behind in [false, true] {
        let f = runtime();
        store_version(
            &f,
            1,
            serde_json::json!({"trigger":{"schedule":{"interval":"1h"}}}),
        );
        let first =
            f.rt.instantiate("on-create", 1, "BASAL", &serde_json::json!({}), "90m")
                .unwrap();
        let flow = first["flow_id"].as_str().unwrap();
        let drain = |on: bool| {
            f.rt.store()
                .write(|tx| crate::admission::set_draining(tx, on))
                .unwrap();
        };
        let planned = || texts(&f, "SELECT flow_id FROM schedule_fires");
        drain(true);
        f.rt.config().clock.set(NOW + HOUR);
        tick(&f);
        assert_eq!(planned(), [flow]);
        f.rt.config()
            .clock
            .set(first["expires_at"].as_i64().unwrap());
        tick(&f);
        assert!(planned().is_empty());
        if left_behind {
            sql(
                &f,
                &format!(
                    "INSERT INTO schedule_fires(flow_id,trigger_id,version,due_ms,payload,planned_at,seq)
                     VALUES('{flow}','schedule:old',1,{due},'{{}}',{due},99)",
                    due = NOW + HOUR
                ),
            );
        }

        create(&f);
        drain(false);
        let report = f.rt.scheduler().unwrap().tick().unwrap();
        assert!(report.new_runs().is_empty(), "left_behind={left_behind}");
        assert!(planned().is_empty());
    }
}

/// The rows of an agent that is being moved or is archived must stay unchanged.
/// The clock goes on for them, but nothing may write to them here.
#[test]
fn an_end_that_passes_during_a_hold_is_handled_once_the_agent_is_back() {
    use crate::agent_move;
    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const ARCHIVE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const LATER: i64 = NOW + 3_600_000;
    for archived in [false, true] {
        let f = runtime();
        store_template(&f);
        instance(&f, "held", "agent_a", NOW + 10_000);
        instance(&f, "other", "agent_b", NOW + 20_000);
        instance(&f, "third", "agent_b", NOW + 90_000);
        let wake = || f.rt.next_flow_wake_at(None).unwrap();
        tick(&f);
        assert_eq!(wake(), Some(NOW + 10_000));

        f.rt.store()
            .write(|tx| {
                agent_move::freeze(tx, "agent_a", CUT, NOW)?.unwrap();
                if archived {
                    agent_move::archive(tx, "agent_a", CUT, ARCHIVE, NOW)?;
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(wake(), Some(NOW + 20_000), "the hold ends the wait");
        let held = || {
            texts(
                &f,
                "SELECT json_array(t.seq,t.expiry_notified,t.expires_at,s.state,s.updated_at)
                 FROM template_instances t JOIN schedules s USING(flow_id) WHERE t.flow_id='held'",
            )
        };
        let before = held();
        f.rt.config().clock.set(NOW + 10_000);
        let writes = f.rt.store().write_transactions_for_test();
        tick(&f);
        assert_eq!(f.rt.store().write_transactions_for_test(), writes);
        assert_eq!(wake(), Some(NOW + 20_000), "no timer that is always due");

        // Neither another end nor another agent's own changes touch it.
        f.rt.config().clock.set(NOW + 20_000);
        tick(&f);
        f.rt.end_instance("third").unwrap();
        create(&f);
        assert_eq!(announced(&f), [format!("other {}", NOW + 20_000)]);
        assert_eq!(held(), before);
        assert_eq!(wake(), Some(LATER));

        f.rt.store()
            .write(|tx| {
                if archived {
                    assert!(agent_move::reopen(tx, "agent_a", CUT, NOW + 20_000)?);
                    Ok(())
                } else {
                    agent_move::lift(tx, "agent_a", CUT, NOW + 20_000)
                }
            })
            .unwrap();
        assert_eq!(
            wake(),
            Some(NOW + 10_000),
            "the wait goes on after the hold"
        );
        for _ in 0..2 {
            tick(&f);
            assert_eq!(
                announced(&f),
                [
                    format!("held {}", NOW + 10_000),
                    format!("other {}", NOW + 20_000)
                ]
            );
        }
        assert_eq!(wake(), Some(LATER));
        assert_eq!(
            texts(&f, "SELECT state FROM schedules WHERE flow_id='held'"),
            ["disabled"]
        );
    }
}

/// Nobody can resume an instance that stays removed or over, so it comes back
/// paused, and its creation run waits for the person.
#[test]
fn a_persons_stop_holds_the_creation_run_back_until_they_resume() {
    let operator = crate::Actor::Operator("operator".into());
    for removed in [true, false] {
        let f = runtime();
        store_template(&f);
        let first = create(&f);
        let flow = first["flow_id"].as_str().unwrap();
        if removed {
            f.rt.uninstall_flow(flow).unwrap();
        } else {
            f.rt.disable_flow(flow, &operator, "manual stop").unwrap();
            f.rt.config()
                .clock
                .set(first["expires_at"].as_i64().unwrap());
        }
        assert_eq!(creations(&f), ["created:1"]);

        for _ in 0..2 {
            let paused = create(&f);
            assert_eq!(paused["flow_id"], flow);
            assert_eq!(paused["paused"], true);
            assert_eq!(creations(&f), ["created:1"], "removed={removed}");
        }
        let advice = if removed {
            "Don't create another copy. Wait for the person to press Resume; until then it never runs"
        } else {
            "Ask them to press Resume under Flows; until then it never runs"
        };
        assert!(f.rt.paused_words(flow).unwrap().contains(advice));

        // Resume starts it, and nothing that comes after does so again.
        for _ in 0..2 {
            f.rt.enable_flow_as(flow, &operator).unwrap();
            assert_eq!(creations(&f), ["created:1", "created:2"]);
            assert_eq!(f.rt.startable().unwrap().len(), 1);
            assert!(create(&f).get("paused").is_none());
            f.rt.disable_flow(flow, &operator, "manual stop").unwrap();
        }
        assert_eq!(creations(&f), ["created:1", "created:2"]);
        assert!(owed(&f).is_empty());
    }
}

/// The triggers of all creation runs so far.
fn creations(f: &TestRuntime) -> Vec<String> {
    texts(
        f,
        "SELECT trigger_id FROM trigger_inbox WHERE trigger_id LIKE 'created:%' ORDER BY 1",
    )
}

/// The notes of creation runs that are still to be started.
fn owed(f: &TestRuntime) -> Vec<String> {
    texts(
        f,
        "SELECT value FROM meta WHERE key LIKE 'creation_missing:%'",
    )
}

fn answer_watch_resume(
    f: &TestRuntime,
    flow: &str,
    choice: Option<&str>,
) -> crate::decisions::Answered {
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    let card = f.rt.decisions_due().unwrap().remove(0);
    assert_eq!(card.flow_id, flow);
    f.rt.select_decision_path(card.seq, &path, true).unwrap();
    f.rt.decision_raised(card.seq, card.revision, "resume-card")
        .unwrap();
    let answer = basal_host::DecisionAnswer {
        grant_context: Some(card.context().unwrap()),
        elicitation_id: "resume-card".into(),
        choice: choice.map(str::to_owned),
        presence_verified: true,
        dedup_key: Some(card.dedup_key),
        flow_id: card.flow_id,
        version: card.version,
        decision: card.kind,
        run_id: None,
        call_key: None,
    };
    f.rt.answer_decision_on(&path, &answer).unwrap()
}

#[test]
fn a_moved_paused_watch_runs_its_missing_setup_once_on_resume() {
    use crate::agent_move;
    use crate::decisions::{Answered, CardState, KEEP};

    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HOLD: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let operator = crate::Actor::Operator("operator".into());
    for (choice, state) in [
        (Some(KEEP), CardState::Declined),
        (None, CardState::Expired),
    ] {
        let source = runtime();
        store_template(&source);
        let first = create(&source);
        let flow = first["flow_id"].as_str().unwrap();
        source.rt.uninstall_flow(flow).unwrap();
        source.rt.config().clock.set(NOW + 1);
        assert_eq!(create(&source)["paused"], true);
        assert_eq!(
            answer_watch_resume(&source, flow, choice),
            Answered::Now(state)
        );
        assert_eq!(creations(&source), ["created:1"]);
        assert_eq!(owed(&source), ["2"]);

        let bytes = source
            .rt
            .store()
            .write(|tx| {
                agent_move::freeze(tx, "BASAL", CUT, NOW + 1)?.unwrap();
                let bytes = agent_move::encode(tx, "BASAL", CUT)?.unwrap();
                if choice.is_some() {
                    agent_move::release(tx, "BASAL", CUT, "destination", NOW + 1)?;
                } else {
                    agent_move::archive(tx, "BASAL", CUT, "archive", NOW + 1)?;
                }
                Ok(bytes)
            })
            .unwrap();
        let staged = agent_move::stream::decode(&bytes).unwrap();
        let destination = runtime();
        store_template(&destination);
        destination.rt.config().clock.set(NOW + 1);
        destination
            .rt
            .store()
            .write(|tx| {
                agent_move::activate(tx, "BASAL", CUT, &staged, NOW + 1)?.unwrap();
                Ok(())
            })
            .unwrap();
        assert_eq!(
            destination.rt.check_moved_flows(None).unwrap().approved,
            [flow]
        );
        assert!(!destination.rt.flow(flow).unwrap().unwrap().enabled);
        destination
            .rt
            .store()
            .write(|tx| {
                agent_move::freeze(tx, "BASAL", HOLD, NOW + 1)?.unwrap();
                Ok(())
            })
            .unwrap();
        assert!(destination.rt.enable_flow_as(flow, &operator).is_err());
        assert!(creations(&destination).is_empty());

        destination
            .rt
            .store()
            .write(|tx| agent_move::lift(tx, "BASAL", HOLD, NOW + 1))
            .unwrap();
        destination.rt.agent_move_changed();
        assert!(
            creations(&destination).is_empty(),
            "lifting the hold is not Resume"
        );
        assert!(destination.rt.enable_flow_as(flow, &operator).unwrap());
        assert_eq!(
            creations(&destination),
            ["created:2"],
            "Resume owes the moved lifetime's setup"
        );
        destination.rt.enable_flow_as(flow, &operator).unwrap();
        assert_eq!(creations(&destination), ["created:2"]);
        assert!(owed(&destination).is_empty());
    }
}

#[test]
fn restoring_a_paused_watch_uses_its_original_creation_trigger() {
    use crate::agent_move;
    use crate::decisions::{Answered, CardState};

    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const AWAY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let operator = crate::Actor::Operator("operator".into());

    let source = runtime();
    store_template(&source);
    let first = create(&source);
    let flow = first["flow_id"].as_str().unwrap();
    source.rt.uninstall_flow(flow).unwrap();
    source.rt.config().clock.set(NOW + 1);
    assert_eq!(create(&source)["paused"], true);
    assert_eq!(
        answer_watch_resume(&source, flow, None),
        Answered::Now(CardState::Expired)
    );
    assert_eq!(owed(&source), ["2"]);
    let bytes = source
        .rt
        .store()
        .write(|tx| {
            agent_move::freeze(tx, "BASAL", CUT, NOW + 1)?.unwrap();
            let bytes = agent_move::encode(tx, "BASAL", CUT)?.unwrap();
            agent_move::archive(tx, "BASAL", CUT, "archive", NOW + 1)?;
            Ok(bytes)
        })
        .unwrap();
    let older = agent_move::stream::decode(&bytes).unwrap();

    for floor in [3, 2] {
        let receiver = runtime();
        store_template(&receiver);
        receiver.rt.config().clock.set(NOW + 2);
        let apply_cut = || {
            receiver
                .rt
                .store()
                .write(|tx| {
                    agent_move::activate(tx, "BASAL", CUT, &older, NOW + 2)?.unwrap();
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                receiver.rt.check_moved_flows(None).unwrap().approved,
                [flow]
            );
            assert!(!receiver.rt.flow(flow).unwrap().unwrap().enabled);
        };
        let move_away = || {
            receiver.rt.end_instance(flow).unwrap();
            receiver
                .rt
                .store()
                .write(|tx| {
                    agent_move::freeze(tx, "BASAL", AWAY, NOW + 2)?.unwrap();
                    agent_move::release(tx, "BASAL", AWAY, "away", NOW + 2)?;
                    Ok(())
                })
                .unwrap();
        };
        let resume = || assert!(receiver.rt.enable_flow_as(flow, &operator).unwrap());
        let running = || {
            texts(
                &receiver,
                "SELECT trigger_id||':'||template_incarnation FROM live_runs",
            )
        };
        let tombstoned = |incarnation| {
            let key = crate::admission::trigger_key(flow, &format!("created:{incarnation}"));
            receiver
                .rt
                .store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM tombstones WHERE kind='trigger' AND key=?1)",
                        [&key],
                        |r| r.get::<_, bool>(0),
                    )?)
                })
                .unwrap()
        };

        apply_cut();
        if floor == 3 {
            receiver.rt.end_instance(flow).unwrap();
            assert_eq!(create(&receiver)["paused"], true);
        }
        resume();
        assert_eq!(running(), [format!("created:{floor}:{floor}")]);
        move_away();
        apply_cut();
        assert!(tombstoned(floor));
        assert!(running().is_empty());
        if floor == 3 {
            assert!(!tombstoned(2));
            let (_, notes) = receiver
                .rt
                .instantiate_selected(
                    "on-create",
                    Some(1),
                    "BASAL",
                    &json!({}),
                    "1h",
                    InstanceMaker::Agent { agent_id: "BASAL" },
                )
                .unwrap();
            assert!(
                !notes.setup_kept,
                "the floor's trigger is not the owed setup"
            );
            resume();
            assert_eq!(
                running(),
                ["created:2:3"],
                "the older setup has its own trigger despite the floor"
            );
            assert_eq!(
                texts(
                    &receiver,
                    "SELECT value FROM meta WHERE key LIKE 'creation_source:%'"
                ),
                ["3:2"]
            );
            move_away();
            apply_cut();
            assert!(tombstoned(2));
        }

        resume();
        assert!(running().is_empty(), "the original setup already ran here");
        assert!(owed(&receiver).is_empty());
        receiver.rt.end_instance(flow).unwrap();
        assert!(create(&receiver).get("paused").is_none());
        let next = floor + 1;
        assert_eq!(running(), [format!("created:{next}:{next}")]);
        assert!(
            texts(
                &receiver,
                "SELECT key FROM meta WHERE key LIKE 'creation_source:%'"
            )
            .is_empty()
        );
    }
}

#[test]
fn a_resume_stands_although_the_creation_run_is_not_admitted() {
    let operator = crate::Actor::Operator("operator".into());
    let f = runtime();
    store_template(&f);
    let first = create(&f);
    let flow = first["flow_id"].as_str().unwrap();
    f.rt.uninstall_flow(flow).unwrap();
    create(&f);
    let drain = |on: bool| {
        f.rt.store()
            .write(|tx| crate::admission::set_draining(tx, on))
            .unwrap();
    };
    drain(true);
    assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
    assert!(f.rt.flow(flow).unwrap().unwrap().enabled);
    assert_eq!(creations(&f), ["created:1"]);
    assert_eq!(owed(&f), ["2"]);

    // The next call starts it, as it does for a flow that was never stopped.
    drain(false);
    for _ in 0..2 {
        create(&f);
        assert_eq!(creations(&f), ["created:1", "created:2"]);
        assert!(owed(&f).is_empty());
    }
}

/// After `ck upgrade --undo`, the earlier build only switches the instance on: it
/// doesn't know that the creation run is still missing. The watch would then wait
/// until its end for something that was never asked for.
#[test]
fn a_start_begins_the_creation_run_that_an_earlier_builds_resume_left_out() {
    let f = runtime();
    store_template(&f);
    let first = create(&f);
    let flow = first["flow_id"].as_str().unwrap();
    f.rt.uninstall_flow(flow).unwrap();
    assert_eq!(create(&f)["paused"], true);
    let mut f = f.restart();
    assert_eq!(creations(&f), ["created:1"], "the person keeps it paused");
    assert_eq!(owed(&f), ["2"]);

    f.rt.store()
        .write(|tx| {
            crate::install::enable(tx, flow, NOW)
                .map_err(|error| crate::CoreError::Invalid(error.to_string()))
        })
        .unwrap();
    assert_eq!(creations(&f), ["created:1"]);
    for _ in 0..2 {
        f = f.restart();
        assert_eq!(creations(&f), ["created:1", "created:2"]);
        assert!(owed(&f).is_empty());
        assert_eq!(f.rt.startable().unwrap().len(), 1);
    }
}

/// An instance that an earlier build switched on without its creation run.
fn owes_its_creation(f: &TestRuntime) -> String {
    store_template(f);
    let flow = create(f)["flow_id"].as_str().unwrap().to_owned();
    f.rt.uninstall_flow(&flow).unwrap();
    assert_eq!(create(f)["paused"], true);
    f.rt.store()
        .write(|tx| {
            crate::install::enable(tx, &flow, NOW)
                .map_err(|error| crate::CoreError::Invalid(error.to_string()))
        })
        .unwrap();
    assert_eq!(creations(f), ["created:1"]);
    assert_eq!(owed(f), ["2"]);
    flow
}

/// The start leaves the instances of a held agent alone.
#[test]
fn the_end_of_a_hold_begins_the_creation_run_that_a_start_left_out() {
    let f = runtime();
    owes_its_creation(&f);
    sql(
        &f,
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES('BASAL','frozen','cut',1)",
    );
    let f = f.restart();
    f.rt.agent_move_changed();
    assert_eq!(creations(&f), ["created:1"], "the hold is still on");

    f.rt.store()
        .write(|tx| crate::agent_move::lift(tx, "BASAL", "cut", NOW))
        .unwrap();
    for _ in 0..2 {
        f.rt.agent_move_changed();
        assert_eq!(creations(&f), ["created:1", "created:2"]);
        assert!(owed(&f).is_empty());
        assert_eq!(f.rt.startable().unwrap().len(), 1);
    }
}

#[test]
fn a_start_writes_nothing_for_a_creation_run_that_cannot_start() {
    let writes_of_a_start = |f: &TestRuntime| {
        let writes = f.rt.store().write_transactions_for_test();
        f.rt.start_owed_creations().unwrap();
        f.rt.store().write_transactions_for_test() - writes
    };
    let f = runtime();
    let flow = owes_its_creation(&f);
    let full = format!(
        "INSERT INTO rate_windows(flow_id,window_ms,window_start,runs) VALUES('{flow}',60000,{},60)
         ON CONFLICT DO UPDATE SET runs=60",
        crate::rate::window_start(NOW, 60_000)
    );
    for (keep_waiting, let_go) in [
        (
            "INSERT INTO meta(key,value) VALUES('draining','1')",
            "DELETE FROM meta WHERE key='draining'",
        ),
        (full.as_str(), "UPDATE rate_windows SET runs=0"),
    ] {
        sql(&f, keep_waiting);
        assert_eq!(writes_of_a_start(&f), 0, "{keep_waiting}");
        assert_eq!(owed(&f), ["2"]);
        sql(&f, let_go);
    }
    assert!(writes_of_a_start(&f) > 0);
    assert_eq!(creations(&f), ["created:1", "created:2"]);
    assert!(owed(&f).is_empty());

    // The version that the instance runs now has no such run any more.
    let f = runtime();
    owes_its_creation(&f);
    let trigger = serde_json::json!({"trigger":{"schedule":{"interval":"1h"}}});
    store_version(&f, 2, trigger);
    f.rt.instantiate("on-create", 2, "BASAL", &serde_json::json!({}), "1h")
        .unwrap();
    assert_eq!(owed(&f), ["2"]);
    assert_eq!(writes_of_a_start(&f), 0);
}

#[test]
fn restored_home_wait_creation_sweep_looks_up_only_creation_keys_and_the_owner_key() {
    use rusqlite::{StatementStatus, params};

    let c = crate::runtime_authorization_regressions::connection();
    c.execute_batch(
        "INSERT INTO flows(flow_id,created_at,state) VALUES ('owed',1,'enabled');
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
             VALUES ('owed',1,zeroblob(32),'{}','','sole-author','validated',1);
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation)
             VALUES ('owed','{}','[]',10,2);
         INSERT INTO meta VALUES ('creation_missing:owed','2');",
    )
    .unwrap();
    let args = params![
        super::CREATION_MISSING_PREFIX,
        super::CREATION_MISSING_END,
        2
    ];
    let sql = super::owing_creation_sql();
    let plan = c
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map(args, |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.starts_with("SEARCH m ") && line.contains("(key>? AND key<?)")),
        "{plan:?}"
    );
    assert!(
        plan.iter()
            .any(|line| line.starts_with("SEARCH home_wait ") && line.contains("(key=?)")),
        "{plan:?}"
    );
    let steps = || {
        let mut query = c.prepare(&sql).unwrap();
        assert_eq!(
            query.query_row(args, |r| r.get::<_, String>(0)).unwrap(),
            "owed"
        );
        query.get_status(StatementStatus::VmStep)
    };
    let baseline = steps();
    c.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<512)
             INSERT INTO meta SELECT 'restore.home.wait:agent-'||i,'restored' FROM n;
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4096)
             INSERT INTO meta SELECT 'history-'||i,'old' FROM n;",
    )
    .unwrap();
    assert_eq!(steps(), baseline);
    c.execute(
        "INSERT INTO meta VALUES ('restore.home.wait:sole-author','restored')",
        [],
    )
    .unwrap();
    assert!(super::owing_creation(&c, 2).unwrap().is_empty());
}

#[test]
fn a_resume_starts_no_creation_run_of_a_version_without_one() {
    let f = runtime();
    store_template(&f);
    let first = create(&f);
    let flow = first["flow_id"].as_str().unwrap();
    f.rt.uninstall_flow(flow).unwrap();
    create(&f);
    let trigger = serde_json::json!({"trigger":{"schedule":{"interval":"1h"}}});
    store_version(&f, 2, trigger);
    f.rt.instantiate("on-create", 2, "BASAL", &serde_json::json!({}), "1h")
        .unwrap();
    f.rt.enable_flow_as(flow, &crate::Actor::Operator("operator".into()))
        .unwrap();
    assert_eq!(creations(&f), ["created:1"]);
}

#[test]
fn a_creation_run_refused_for_another_stop_reopens_nothing_and_says_why() {
    let f = runtime();
    store_template(&f);
    let first = create(&f);
    let flow = first["flow_id"].as_str().unwrap();
    f.rt.disable_flow(flow, &crate::Actor::Agent("BASAL".into()), "own stop")
        .unwrap();
    f.rt.end_instance(flow).unwrap();
    let Err(crate::templates::TemplateError::Refused(refusal)) =
        f.rt.instantiate("on-create", 1, "BASAL", &serde_json::json!({}), "1h")
    else {
        panic!("expected a creation refusal");
    };
    assert_eq!(refusal.code, "on_create_not_admitted");
    assert_eq!(refusal.detail, serde_json::json!({"reason":"disabled"}));
    let message = refusal.message.unwrap();
    assert!(
        message.contains("because its own Fonso switched it off. Switch it on again"),
        "{message}"
    );
    assert_eq!(
        texts(
            &f,
            "SELECT flow_id FROM flows WHERE package='on-create' AND removed=1"
        ),
        [flow]
    );
}

/// Beside `schedules_go_on_after_the_clock_was_put_back`, which is about
/// schedules that a wrong clock didn't stop.
#[test]
fn an_instance_that_a_wrong_clock_ended_goes_on_until_its_end() {
    const HOUR: i64 = 3_600_000;
    // After the clock is put right, either the next pass of the engine comes
    // first or another request for the same instance.
    for asked_again in [false, true] {
        let f = runtime();
        store_template(&f);
        let ask = |lifetime: &str| {
            f.rt.instantiate("on-create", 1, "BASAL", &serde_json::json!({}), lifetime)
                .unwrap()
        };
        let watch = ask("10h");
        let watch = watch["flow_id"].as_str().unwrap();
        // It has no schedule at all.
        instance(&f, "events", "agent_a", NOW + 10 * HOUR);
        sql(&f, "DELETE FROM schedules WHERE flow_id='events'");
        instance(&f, "paused", "agent_a", NOW + 10 * HOUR);
        f.rt.disable_flow(
            "paused",
            &crate::Actor::Operator("operator".into()),
            "manual stop",
        )
        .unwrap();
        let active = || {
            texts(
                &f,
                "SELECT flow_id FROM schedules WHERE state='active' ORDER BY flow_id",
            )
        };
        let extended = || {
            texts(
                &f,
                "SELECT flow_id FROM template_event_outbox
                 WHERE event_name='flow_instance_extended' ORDER BY flow_id",
            )
        };
        let runs = || f.rt.scheduler().unwrap().tick().unwrap().new_runs().len();
        let end = NOW + 10 * HOUR;
        let ends = [
            format!("events {end}"),
            format!("{watch} {end}"),
            format!("paused {end}"),
        ];

        f.rt.config().clock.set(NOW + 11 * HOUR);
        assert_eq!(runs(), 0);
        assert_eq!(announced(&f), ends);
        assert!(active().is_empty());
        assert!(extended().is_empty());

        f.rt.config().clock.set(NOW + 120_000);
        if asked_again {
            assert_eq!(ask("1h")["expires_at"], end);
            assert_eq!(active(), [watch]);
            assert_eq!(extended(), [watch]);
        }
        assert_eq!(runs(), 0);
        assert_eq!(active(), [watch], "a person's stop stays");
        assert_eq!(extended(), ["events", watch, "paused"]);
        assert_eq!(creations(&f), ["created:1"], "it is the same lifetime");
        let writes = f.rt.store().write_transactions_for_test();
        assert_eq!(runs(), 0);
        assert_eq!(f.rt.store().write_transactions_for_test(), writes);

        f.rt.config().clock.set(NOW + HOUR);
        assert_eq!(runs(), 1);
        f.rt.config().clock.set(end);
        assert_eq!(runs(), 0);
        assert!(active().is_empty());
        let twice: Vec<_> = ends
            .iter()
            .flat_map(|end| [end.clone(), end.clone()])
            .collect();
        assert_eq!(announced(&f), twice, "the true end is announced too");
    }
}

/// A call reads the time before it waits for the store. Meanwhile the engine can
/// announce the expiry.
#[test]
fn a_renewal_from_a_moment_before_the_expiry_starts_a_new_lifetime() {
    let f = runtime();
    store_template(&f);
    let first = create(&f);
    let expiry = first["expires_at"].as_i64().unwrap();
    f.rt.config().clock.set(expiry);
    tick(&f);
    f.rt.config().clock.set(expiry - 5);
    create(&f);
    assert_eq!(
        texts(
            &f,
            "SELECT json_array(t.incarnation,t.expiry_notified,s.state)
             FROM template_instances t JOIN schedules s USING(flow_id)"
        ),
        ["[2,0,\"active\"]"]
    );
}

/// Moves the Fonso away and back with a copy that carries nothing.
fn come_back_with_nothing(f: &TestRuntime) {
    use crate::agent_move::{self, stream::Staged};
    const AWAY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const BACK: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let nothing = Staged {
        agent: "BASAL".into(),
        cut_id: BACK.into(),
        counts: Default::default(),
        records: Vec::new(),
    };
    f.rt.store()
        .write(|tx| {
            agent_move::freeze(tx, "BASAL", AWAY, NOW)?.unwrap();
            agent_move::release(tx, "BASAL", AWAY, "elsewhere", NOW)?;
            agent_move::activate(tx, "BASAL", BACK, &nothing, NOW)?.unwrap();
            Ok(())
        })
        .unwrap();
}

/// A move back can bring no instance of a template that ran here before. Only
/// the row of its flow stays, and it must not keep the template from starting.
#[test]
fn an_instance_that_a_move_back_replaced_starts_again() {
    let operator = crate::Actor::Operator("operator".into());
    for stopped in [false, true] {
        let f = runtime();
        store_template(&f);
        let first = create(&f);
        let flow = first["flow_id"].as_str().unwrap();
        let run = f.rt.startable().unwrap().remove(0).0;
        f.rt.staged_cancel(&run, "operator").unwrap();
        if stopped {
            f.rt.disable_flow(flow, &operator, "manual stop").unwrap();
        }
        come_back_with_nothing(&f);
        assert!(texts(&f, "SELECT flow_id FROM template_instances").is_empty());

        let again = create(&f);
        assert_eq!(again["flow_id"], flow);
        assert_eq!(again.get("paused").is_some(), stopped);
        if stopped {
            assert!(f.rt.startable().unwrap().is_empty());
            assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
        }
        let startable = f.rt.startable().unwrap();
        assert_eq!(
            startable.len(),
            1,
            "stopped={stopped}: its own creation run"
        );
        assert_ne!(startable[0].0, run);
        assert_eq!(
            texts(
                &f,
                "SELECT f.flow_id FROM flows f JOIN template_instances t USING(flow_id)
                 JOIN schedules s USING(flow_id)
                 WHERE f.state='enabled' AND f.removed=0 AND f.removed_by IS NULL
                   AND s.state='active' AND t.seq>1"
            ),
            [flow],
            "it runs, a later move carries it, and readers take its events"
        );
    }
}

/// The same for a package copy, which an ensure brings back. With
/// `ensured_before`, the row is one from a build whose ensure cleared `removed`
/// but left the copy stopped by the move.
#[test]
fn a_package_copy_that_a_move_back_replaced_starts_again() {
    let operator = crate::Actor::Operator("operator".into());
    for (stopped, ensured_before) in [(false, false), (true, false), (false, true)] {
        let f = runtime();
        let manifest = serde_json::json!({
            "id":"kept","version":1,"purpose":"Exercise a move back.",
            "explanation":"Runs on a schedule for a test, without additional effects.",
            "trigger":{"schedule":{"interval":"1h"}}
        });
        f.rt.register_approved_package_fixture("return 1;", &manifest.to_string())
            .unwrap();
        let ensure = |generation: i64| f.rt.ensure_instance("kept", 1, "BASAL", generation);
        let first = ensure(1).unwrap();
        let flow = first["flow_id"].as_str().unwrap();
        if stopped {
            f.rt.disable_flow(flow, &operator, "manual stop").unwrap();
        }
        come_back_with_nothing(&f);
        if ensured_before {
            sql(
                &f,
                &format!(
                    "UPDATE flows SET removed=0,approved_version=1 WHERE flow_id='{flow}';
                     INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
                         VALUES('{flow}',1,'{{\"interval\":\"1h\"}}','disabled',0,NULL,0);"
                ),
            );
        }

        assert_eq!(ensure(2).unwrap()["flow_id"], flow);
        let copies = |condition: &str| {
            texts(
                &f,
                &format!(
                    "SELECT f.flow_id FROM flows f JOIN schedules s USING(flow_id)
                     WHERE f.removed=0 AND f.removed_by IS NULL AND {condition}"
                ),
            )
        };
        let runs = "f.state='enabled' AND s.state='active'";
        if stopped {
            assert_eq!(copies("f.disabled_by='operator:operator'"), [flow]);
            assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
        }
        assert_eq!(copies(runs), [flow], "it runs, and a later move carries it");
    }
}

/// The checks for a lost permission end with the version that lost it, so only
/// the next version itself can end the pause.
#[test]
fn another_version_ends_the_pause_for_a_lost_permission_alone() {
    let retired = "UPDATE flows SET agent_retirement='{\"agent_id\":\"other\",\"agent_reference\":null,\"provider\":\"plexus\",\"action\":\"send\",\"at_ms\":1}'";
    for template in [true, false] {
        for (stop, by) in [
            ("", None),
            (
                "UPDATE flows SET disabled_by='operator:operator'",
                Some("operator:operator"),
            ),
            (
                "UPDATE flow_grant_losses SET state='stopped'",
                Some("basal"),
            ),
            (retired, Some("basal")),
        ] {
            let f = runtime();
            let serve = |version: u32| -> String {
                let reply = if template {
                    store_version(&f, version, serde_json::json!({}));
                    f.rt.instantiate("on-create", version, "BASAL", &serde_json::json!({}), "1h")
                        .unwrap()
                } else {
                    let manifest = serde_json::json!({
                        "id":"kept","version":version,"purpose":"Exercise an update.",
                        "explanation":"Runs on a schedule for a test, without additional effects.",
                        "changes":"Changes the test behavior to exercise an upgrade.",
                        "trigger":{"schedule":{"interval":"1h"}}
                    });
                    f.rt.register_approved_package_fixture("return 1;", &manifest.to_string())
                        .unwrap();
                    f.rt.ensure_instance("kept", version, "BASAL", version.into())
                        .unwrap()
                };
                reply["flow_id"].as_str().unwrap().to_owned()
            };
            let flow = serve(1);
            f.rt.store()
                .write(|tx| {
                    crate::install::disable(tx, &flow, &crate::Actor::Core, "grant_lost", NOW)
                        .unwrap();
                    tx.execute(
                        "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
                         VALUES (?1,'plexus','g1','Read access',1,'run',1,'polling',0,0)",
                        [&flow],
                    )?;
                    tx.execute_batch(stop)?;
                    Ok(())
                })
                .unwrap();

            assert_eq!(serve(2), flow);
            let record = f.rt.flow(&flow).unwrap().unwrap();
            assert_eq!(record.approved_version, Some(2));
            assert_eq!(
                record.disabled_by.as_deref(),
                by,
                "template={template} {stop}"
            );
            assert_eq!(record.enabled, by.is_none());
            let schedule = if by.is_none() {
                "2 active"
            } else {
                "2 disabled"
            };
            assert_eq!(
                texts(&f, "SELECT version||' '||state FROM schedules"),
                [schedule]
            );
        }
    }
}

/// A reminder can wait for its access until its lifetime is over, for example
/// while Agent Coordination isn't there after a start. Nothing else would tell
/// its Fonso that it never came.
#[test]
fn a_one_time_run_that_never_started_is_told_when_the_lifetime_is_over() {
    const DUE: i64 = NOW + 600_000;
    let once = serde_json::json!({"at":"$params.at","missed":"once"});
    let often = serde_json::json!({"interval":"10m"});
    for (schedule, ended_by_hand, told) in [(&once, false, 1), (&once, true, 0), (&often, false, 0)]
    {
        let mut f = runtime();
        Arc::make_mut(&mut f.rt.config).install_gate = InstallGate::Core;
        store_version(
            &f,
            1,
            serde_json::json!({
                "trigger":{"schedule":schedule},
                "params":{"at":{"type":"timestamp","max_ahead":"365d"}},
            }),
        );
        let at = jiff::Timestamp::from_millisecond(DUE).unwrap().to_string();
        let reminder =
            f.rt.instantiate(
                "on-create",
                1,
                "BASAL",
                &serde_json::json!({"at":at}),
                "30m",
            )
            .unwrap();
        f.rt.config().clock.set(DUE);
        tick(&f);
        let run = texts(&f, "SELECT run_id FROM live_runs").remove(0);
        let notices = || texts(&f, "SELECT body FROM outbox WHERE kind='flow.owner_notice'");
        f.rt.resume_run_removals().unwrap();
        assert!(notices().is_empty());

        f.rt.config()
            .clock
            .set(reminder["expires_at"].as_i64().unwrap());
        if ended_by_hand {
            f.rt.end_instance(reminder["flow_id"].as_str().unwrap())
                .unwrap();
        }
        f.rt.resume_run_removals().unwrap();
        assert_eq!(f.rt.run(&run).unwrap().state, crate::RunState::Cancelled);
        let notices = notices();
        assert_eq!(notices.len(), told, "{schedule} by hand: {ended_by_hand}");
        for notice in notices {
            let notice: serde_json::Value = serde_json::from_str(&notice).unwrap();
            assert_eq!(notice["kind"], "failing");
            assert_eq!(notice["error_kind"], "removed");
            assert_eq!(notice["phase"], "preamble");
            assert_eq!(notice["consecutive_failures"], 1);
            assert_eq!(notice["run_id"], run.as_str());
        }
    }
}

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const WEEK: i64 = 7 * 24 * HOUR;

fn repeating_template(version: u32, max_lifetime: &str) -> String {
    serde_json::json!({
        "id":"repeating","version":version,"purpose":"Test ongoing copies.",
        "explanation":"Runs once an hour for the assigned Fonso.",
        "changes":"Changes the limit on how long copies can run.",
        "trigger":{"schedule":{"interval":"1h"}},
        "params":{},"template":{"max_per_agent":10,"max_lifetime":max_lifetime},
    })
    .to_string()
}

fn store_ongoing_template(f: &TestRuntime) {
    f.rt.register_approved_package_fixture("return true;", &repeating_template(1, "until_stopped"))
        .unwrap();
}

fn register_repeating(f: &TestRuntime, version: u32, limit: &str) {
    f.rt.register_approved_package_fixture("return true;", &repeating_template(version, limit))
        .unwrap();
}

fn request_lifetime(
    f: &TestRuntime,
    version: Option<u32>,
    duration: Option<&str>,
    capability: Option<bool>,
) -> Result<(Value, InstanceNotes), TemplateError> {
    f.rt.instantiate_selected_with_lifetime(
        "repeating",
        version,
        "BASAL",
        &json!({}),
        duration.map_or(
            InstanceLifetimeRequest::Omitted {
                without_end_capability: capability,
            },
            InstanceLifetimeRequest::Dated,
        ),
        InstanceMaker::Agent { agent_id: "BASAL" },
    )
}

/// Compare every column of the rows a refused instantiation might change.
fn instance_rows(f: &TestRuntime) -> Vec<Vec<rusqlite::types::Value>> {
    f.rt.store()
        .read(|c| {
            let mut rows = Vec::new();
            for query in [
                "SELECT * FROM flows ORDER BY flow_id",
                "SELECT * FROM template_instances ORDER BY flow_id",
                "SELECT * FROM schedules ORDER BY flow_id",
                "SELECT * FROM template_event_outbox ORDER BY flow_id,seq",
            ] {
                rows.extend(
                    c.prepare(query)?
                        .query_map([], |row| {
                            (0..row.as_ref().column_count())
                                .map(|i| row.get(i))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                );
            }
            Ok(rows)
        })
        .unwrap()
}

#[derive(Debug, PartialEq)]
struct LifetimeRow {
    end: i64,
    version: u32,
    incarnation: i64,
    seq: i64,
    expiry_notified: bool,
}

fn lifetime_row(f: &TestRuntime) -> LifetimeRow {
    f.rt.store().read(|c| Ok(c.query_row(
        "SELECT expires_at,current_version,incarnation,seq,expiry_notified FROM template_instances",
        [],
        |r| Ok(LifetimeRow { end: r.get(0)?, version: r.get(1)?, incarnation: r.get(2)?, seq: r.get(3)?, expiry_notified: r.get(4)? }),
    )?)).unwrap()
}

const CREATED: &str = "flow_instance_created";
const EXTENDED: &str = "flow_instance_extended";
const EXPIRED: &str = "flow_instance_expired";
const ENDED: &str = "flow_instance_ended";

fn lifecycle(f: &TestRuntime) -> Vec<(String, Value)> {
    texts(
        f,
        "SELECT json_array(event_name, json(body)) FROM template_event_outbox ORDER BY seq",
    )
    .into_iter()
    .map(|line| serde_json::from_str(&line).unwrap())
    .collect()
}

fn expiry_timer(f: &TestRuntime) -> Option<i64> {
    f.rt.store()
        .read(|c| InstanceEnds::next_expiry(f.rt.store(), c))
        .unwrap()
}

#[derive(Clone, Copy)]
enum LifetimeRefusal {
    InvalidDuration,
    TooLong,
    EndFirst,
    EndFirstForDated,
    UpdateAgentCoordination,
}

#[derive(Clone, Copy, Debug)]
enum Before {
    Missing,
    Ended(Option<&'static str>),
    Expired,
    Live(Option<&'static str>),
}

#[derive(Clone, Copy)]
enum Outcome {
    Applied(Option<i64>, &'static [&'static str]),
    Refused(LifetimeRefusal),
}

/// Prior state, selected limit, whether the version is unchanged, and the request.
struct LifetimeCase(Before, &'static str, bool, Option<&'static str>, Outcome);

fn check_lifetime_cases(cases: &[LifetimeCase]) {
    for &LifetimeCase(before, limit, same_version, duration, outcome) in cases {
        for explicit in [false, true] {
            let context = format!(
                "{before:?}, {limit}, same_version={same_version}, {duration:?}, explicit={explicit}"
            );
            let f = runtime();
            let version = if same_version { 1 } else { 2 };
            if same_version {
                register_repeating(&f, 1, limit);
            } else if !matches!(before, Before::Missing) {
                let old_limit =
                    if matches!(before, Before::Live(Some(_))) && limit == "until_stopped" {
                        "30d"
                    } else {
                        "until_stopped"
                    };
                register_repeating(&f, 1, old_limit);
            }
            let flow = super::instance_id("repeating", "BASAL", &json!({}));
            if !matches!(before, Before::Missing) {
                let old_duration = match before {
                    Before::Missing => unreachable!(),
                    Before::Expired => Some("1h"),
                    Before::Ended(duration) | Before::Live(duration) => duration,
                };
                let (reply, _) = request_lifetime(&f, Some(1), old_duration, Some(true)).unwrap();
                assert_eq!(reply["flow_id"], flow);
                match before {
                    Before::Ended(_) => {
                        assert_eq!(f.rt.end_instance(&flow).unwrap()["ended"], true)
                    }
                    Before::Expired => f.rt.config().clock.set(NOW + HOUR),
                    _ => {}
                }
            }
            if !same_version {
                register_repeating(&f, version, limit);
            }
            if explicit {
                // There is a newer approved choice, but the request names its version.
                register_repeating(&f, version + 1, "30d");
            }
            let old_events = lifecycle(&f);
            let old_seq = old_events
                .last()
                .map_or(0, |(_, body)| body["seq"].as_i64().unwrap());
            let old_rows = instance_rows(&f);
            let result = request_lifetime(&f, explicit.then_some(version), duration, Some(true));
            let (deadline, names) = match outcome {
                Outcome::Applied(deadline, names) => (deadline, names),
                Outcome::Refused(expected) => {
                    expected.check(
                        result
                            .err()
                            .unwrap_or_else(|| panic!("expected a refusal: {context}")),
                    );
                    assert_eq!(instance_rows(&f), old_rows, "{context}");
                    continue;
                }
            };
            let (reply, notes) = result.unwrap_or_else(|error| panic!("{context}: {error:?}"));
            assert_eq!(reply["flow_id"], flow, "{context}");
            assert_eq!(reply["version"], version, "{context}");
            assert_eq!(reply["new"], matches!(before, Before::Missing), "{context}");
            assert_eq!(reply.get("expires_at"), Some(&json!(deadline)), "{context}");
            assert!(!notes.persona_managed, "{context}");
            assert_eq!(expiry_timer(&f), deadline, "{context}");

            let events = lifecycle(&f);
            assert_eq!(
                &events[..old_events.len()],
                old_events.as_slice(),
                "{context}"
            );
            let added = &events[old_events.len()..];
            assert_eq!(
                added
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
                names,
                "{context}"
            );
            let mut seq = old_seq;
            for (name, body) in added {
                seq = (seq + 1).max(f.rt.config().clock.now_ms());
                assert_eq!(body["seq"], seq, "{context}");
                assert_eq!(body["flow_id"], flow, "{context}");
                let (event_deadline, event_version) = if name == EXPIRED {
                    (Some(NOW + HOUR), 1)
                } else {
                    (deadline, version)
                };
                assert_eq!(
                    body.get("expires_at"),
                    Some(&json!(event_deadline)),
                    "{context}"
                );
                assert_eq!(body["version"], event_version, "{context}");
            }
            assert_eq!(
                lifetime_row(&f),
                LifetimeRow {
                    end: deadline.unwrap_or(NO_INSTANCE_END),
                    version,
                    seq,
                    expiry_notified: false,
                    incarnation: if matches!(before, Before::Ended(_) | Before::Expired) {
                        2
                    } else {
                        1
                    },
                },
                "{context}"
            );
        }
    }
}

#[test]
fn instantiate_lifetime_for_a_copy_that_is_not_live() {
    use Before::{Ended, Expired, Missing};
    use LifetimeRefusal::InvalidDuration;
    use Outcome::{Applied, Refused};
    check_lifetime_cases(&[
        LifetimeCase(
            Missing,
            "until_stopped",
            false,
            None,
            Applied(None, &[CREATED]),
        ),
        LifetimeCase(
            Ended(Some("365d")),
            "until_stopped",
            false,
            None,
            Applied(None, &[CREATED]),
        ),
        LifetimeCase(
            Expired,
            "until_stopped",
            false,
            None,
            Applied(None, &[EXPIRED, EXTENDED]),
        ),
        LifetimeCase(
            Missing,
            "until_stopped",
            false,
            Some("1d"),
            Applied(Some(NOW + DAY), &[CREATED]),
        ),
        LifetimeCase(
            Ended(Some("365d")),
            "until_stopped",
            false,
            Some("1d"),
            Applied(Some(NOW + DAY), &[CREATED]),
        ),
        LifetimeCase(
            Ended(None),
            "until_stopped",
            false,
            Some("1d"),
            Applied(Some(NOW + DAY), &[CREATED]),
        ),
        LifetimeCase(
            Expired,
            "until_stopped",
            true,
            Some("1d"),
            Applied(Some(NOW + HOUR + DAY), &[EXPIRED, EXTENDED]),
        ),
        LifetimeCase(Missing, "30d", false, None, Refused(InvalidDuration)),
        LifetimeCase(Ended(None), "30d", false, None, Refused(InvalidDuration)),
        LifetimeCase(Expired, "30d", false, None, Refused(InvalidDuration)),
        LifetimeCase(
            Missing,
            "30d",
            false,
            Some("1d"),
            Applied(Some(NOW + DAY), &[CREATED]),
        ),
        LifetimeCase(
            Ended(None),
            "30d",
            false,
            Some("1d"),
            Applied(Some(NOW + DAY), &[CREATED]),
        ),
        LifetimeCase(
            Ended(Some("365d")),
            "30d",
            false,
            Some("1d"),
            Applied(Some(NOW + DAY), &[CREATED]),
        ),
        LifetimeCase(
            Ended(Some("10d")),
            "30d",
            false,
            Some("1d"),
            Applied(Some(NOW + 10 * DAY), &[CREATED]),
        ),
        LifetimeCase(
            Expired,
            "30d",
            false,
            Some("1d"),
            Applied(Some(NOW + HOUR + DAY), &[EXPIRED, EXTENDED]),
        ),
    ]);
}

#[test]
fn instantiate_lifetime_for_a_live_copy() {
    use Before::Live;
    use LifetimeRefusal::{EndFirst, EndFirstForDated, InvalidDuration, TooLong};
    use Outcome::{Applied, Refused};
    let finite = Live(Some("2d"));
    let ongoing = Live(None);
    let kept = Some(NOW + 2 * DAY);
    let later = Some(NOW + 3 * DAY);
    check_lifetime_cases(&[
        LifetimeCase(finite, "until_stopped", true, None, Applied(kept, &[])),
        LifetimeCase(
            finite,
            "until_stopped",
            false,
            None,
            Applied(kept, &[EXTENDED]),
        ),
        LifetimeCase(
            finite,
            "until_stopped",
            true,
            Some("1d"),
            Applied(kept, &[]),
        ),
        LifetimeCase(
            finite,
            "until_stopped",
            true,
            Some("3d"),
            Applied(later, &[EXTENDED]),
        ),
        LifetimeCase(
            finite,
            "until_stopped",
            false,
            Some("3d"),
            Applied(later, &[EXTENDED]),
        ),
        LifetimeCase(finite, "30d", true, None, Refused(InvalidDuration)),
        LifetimeCase(finite, "30d", false, None, Refused(InvalidDuration)),
        LifetimeCase(finite, "30d", true, Some("1d"), Applied(kept, &[])),
        LifetimeCase(finite, "30d", true, Some("3d"), Applied(later, &[EXTENDED])),
        LifetimeCase(finite, "30d", false, Some("1d"), Applied(kept, &[EXTENDED])),
        LifetimeCase(finite, "1d", false, Some("1d"), Refused(TooLong)),
        LifetimeCase(finite, "30d", true, Some("31d"), Refused(TooLong)),
        LifetimeCase(ongoing, "until_stopped", true, None, Applied(None, &[])),
        LifetimeCase(
            ongoing,
            "until_stopped",
            false,
            None,
            Applied(None, &[EXTENDED]),
        ),
        LifetimeCase(
            ongoing,
            "until_stopped",
            true,
            Some("1d"),
            Refused(EndFirst),
        ),
        LifetimeCase(ongoing, "30d", false, None, Refused(EndFirstForDated)),
        LifetimeCase(ongoing, "30d", false, Some("1d"), Refused(EndFirstForDated)),
    ]);
}

impl LifetimeRefusal {
    fn check(self, error: TemplateError) {
        let TemplateError::Refused(refusal) = error else {
            panic!("expected a refusal, got {error:?}");
        };
        let (code, detail, message) = match self {
            Self::InvalidDuration => ("invalid_params", json!({"field":"expires_in"}), None),
            Self::TooLong => ("lifetime_too_long", Value::Null, None),
            Self::EndFirst => (
                "invalid_params",
                json!({"field":"expires_in"}),
                Some("End the copy first"),
            ),
            Self::EndFirstForDated => {
                ("lifetime_too_long", Value::Null, Some("End the copy first"))
            }
            Self::UpdateAgentCoordination => (
                "version_not_approved",
                Value::Null,
                Some("Update Agent Coordination"),
            ),
        };
        assert_eq!(refusal.code, code);
        assert_eq!(refusal.detail, detail);
        if let Some(message) = message {
            assert!(
                refusal
                    .message
                    .as_deref()
                    .is_some_and(|text| text.contains(message)),
                "{refusal:?}"
            );
        }
    }
}

#[test]
fn instantiate_lifetime_requires_a_confirmed_reader_only_for_a_new_ongoing_copy() {
    for capability in [None, Some(false)] {
        for explicit in [None, Some(1)] {
            let f = runtime();
            store_ongoing_template(&f);
            let ask = |duration| request_lifetime(&f, explicit, duration, capability);
            LifetimeRefusal::UpdateAgentCoordination.check(ask(None).err().unwrap());
            assert!(instance_rows(&f).is_empty());
            assert_eq!(expiry_timer(&f), None);

            let (dated, _) = ask(Some("1d")).unwrap();
            assert_eq!(dated["expires_at"], NOW + DAY);
            assert_eq!(ask(None).unwrap().0["expires_at"], NOW + DAY);
            let flow = dated["flow_id"].as_str().unwrap();
            f.rt.end_instance(flow).unwrap();
            let ended = instance_rows(&f);
            LifetimeRefusal::UpdateAgentCoordination.check(ask(None).err().unwrap());
            assert_eq!(instance_rows(&f), ended);

            let (ongoing, _) = request_lifetime(&f, explicit, None, Some(true)).unwrap();
            assert_eq!(ongoing.get("expires_at"), Some(&Value::Null));
            let live = instance_rows(&f);
            assert_eq!(ask(None).unwrap().0.get("expires_at"), Some(&Value::Null));
            assert_eq!(instance_rows(&f), live);

            register_repeating(&f, 2, "30d");
            f.rt.end_instance(flow).unwrap();
            let (dated, _) =
                request_lifetime(&f, explicit.map(|_| 2), Some("1d"), capability).unwrap();
            assert_eq!(dated["expires_at"], NOW + DAY);
            assert_eq!(dated["version"], 2);
        }
    }
}

#[test]
fn instantiate_lifetime_refusal_rolls_back_a_wrong_clock_expiry_repair() {
    for version in [None, Some(2)] {
        let f = runtime();
        register_repeating(&f, 1, "1d");
        let (reply, _) = request_lifetime(&f, Some(1), Some("10h"), None).unwrap();
        let end = NOW + 10 * HOUR;
        f.rt.config().clock.set(end);
        tick(&f);
        assert!(lifetime_row(&f).expiry_notified);
        assert_eq!(texts(&f, "SELECT state FROM schedules"), ["disabled"]);
        register_repeating(&f, 2, "1h");
        f.rt.config().clock.set(NOW + 120_000);

        let before = instance_rows(&f);
        LifetimeRefusal::TooLong.check(
            request_lifetime(&f, version, Some("1h"), None)
                .err()
                .unwrap(),
        );
        assert_eq!(
            instance_rows(&f),
            before,
            "a refusal committed the clock repair"
        );
        assert!(lifetime_row(&f).expiry_notified);
        assert_eq!(
            announced(&f),
            [format!("{} {end}", reply["flow_id"].as_str().unwrap())]
        );

        tick(&f);
        let repaired = lifetime_row(&f);
        assert_eq!(repaired.end, end);
        assert_eq!(repaired.version, 1);
        assert_eq!(repaired.incarnation, 1);
        assert!(!repaired.expiry_notified);
        assert_eq!(texts(&f, "SELECT state FROM schedules"), ["active"]);
        let events = lifecycle(&f);
        assert_eq!(
            events
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            [CREATED, EXPIRED, EXTENDED]
        );
        assert_eq!(events[2].1["expires_at"], end);
        assert_eq!(events[2].1["seq"], repaired.seq);
        tick(&f);
        assert_eq!(lifecycle(&f), events);
    }
}

#[test]
fn a_removed_ongoing_copy_needs_one_resume_decision_without_a_deadline() {
    let f = runtime();
    store_ongoing_template(&f);
    let (first, _) = request_lifetime(&f, None, None, Some(true)).unwrap();
    let flow = first["flow_id"].as_str().unwrap();
    assert!(f.rt.uninstall_flow(flow).unwrap());
    for _ in 0..2 {
        let (paused, _) = request_lifetime(&f, None, None, Some(true)).unwrap();
        assert_eq!(paused["flow_id"], flow);
        assert_eq!(paused["paused"], true);
        assert_eq!(paused.get("expires_at"), Some(&Value::Null));
    }
    let cards = texts(&f, "SELECT card FROM decision_cards WHERE state='open'");
    assert_eq!(cards.len(), 1);
    let context: Value = serde_json::from_str(&cards[0]).unwrap();
    assert_eq!(context.get("expires_at"), Some(&Value::Null));
    assert_eq!(context["template"], "repeating");
    assert_eq!(context["params"], json!({}));
    assert_eq!(texts(&f, "SELECT state FROM schedules"), ["disabled"]);
}

#[test]
fn instantiate_lifetime_after_ending_an_ongoing_copy_expires_once() {
    let f = runtime();
    store_ongoing_template(&f);
    let (ongoing, _) = request_lifetime(&f, None, None, Some(true)).unwrap();
    let flow = ongoing["flow_id"].as_str().unwrap();
    let before = instance_rows(&f);
    LifetimeRefusal::EndFirst.check(request_lifetime(&f, None, Some("1d"), None).err().unwrap());
    assert_eq!(instance_rows(&f), before);
    assert_eq!(f.rt.end_instance(flow).unwrap()["ended"], true);
    let (dated, _) = request_lifetime(&f, None, Some("1d"), None).unwrap();
    assert_eq!(dated["flow_id"], flow);
    assert_eq!(dated["new"], false);
    let end = NOW + DAY;
    assert_eq!(dated["expires_at"], end);
    let row = lifetime_row(&f);
    assert_eq!(row.incarnation, 2);
    assert_eq!(row.end, end);
    assert_eq!(expiry_timer(&f), Some(end));
    let events = lifecycle(&f);
    assert_eq!(events[1].0, ENDED);
    assert_eq!(events[1].1.get("expires_at"), Some(&Value::Null));
    assert_eq!(events[2].0, CREATED);
    assert_eq!(events[2].1["expires_at"], end);

    f.rt.config().clock.set(end);
    tick(&f);
    tick(&f);
    assert_eq!(announced(&f), [format!("{flow} {end}")]);
    assert_eq!(expiry_timer(&f), None);
}

#[test]
fn instantiate_lifetime_events_and_live_snapshot_use_present_null() {
    for by_operator in [false, true] {
        let f = runtime();
        let mut manifest: Value =
            serde_json::from_str(&repeating_template(1, "until_stopped")).unwrap();
        manifest["sinks"] = json!([{"kind":"wait"}]);
        f.rt.register_approved_package_fixture("return true;", &manifest.to_string())
            .unwrap();
        let (reply, _) = request_lifetime(&f, None, None, Some(true)).unwrap();
        let flow = reply["flow_id"].as_str().unwrap();
        let creation_body =
            "SELECT body FROM template_event_outbox WHERE event_name='flow_instance_created'";
        let first = texts(&f, creation_body);
        let live = f.rt.live_instances().unwrap();
        assert_eq!(live["instances"][0].get("expires_at"), Some(&Value::Null));

        f.rt.config().clock.advance(HOUR);
        tick(&f);
        if by_operator {
            assert!(f.rt.uninstall_flow(flow).unwrap());
        } else {
            assert_eq!(f.rt.end_instance(flow).unwrap()["ended"], true);
        }
        let events = lifecycle(&f);
        assert_eq!(
            events
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            [CREATED, "flow_instance_rescheduled", ENDED]
        );
        assert_eq!(texts(&f, creation_body), first);
        for (name, body) in events {
            assert_eq!(body.get("expires_at"), Some(&Value::Null), "{name}");
        }
    }
}

fn seed_no_end(f: &TestRuntime, flow: &str) {
    f.rt.store()
        .write(|tx| {
            assert_eq!(
                tx.execute(
                    "UPDATE template_instances SET expires_at=?2 WHERE flow_id=?1",
                    params![flow, NO_INSTANCE_END],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn ongoing_copy_has_a_fire_but_no_expiry_and_runs_after_a_year() {
    use serde_json::json;

    let f = runtime();
    store_ongoing_template(&f);
    let repeating =
        f.rt.instantiate("repeating", 1, "BASAL", &json!({}), "1d")
            .unwrap();
    let flow = repeating["flow_id"].as_str().unwrap();
    seed_no_end(&f, flow);
    let expiry = || {
        f.rt.store()
            .read(|c| InstanceEnds::next_expiry(f.rt.store(), c))
            .unwrap()
    };
    let next_fire = || {
        f.rt.store()
            .read(|c| {
                crate::template_events::next_fire_at_ms(c, flow, f.rt.config().clock.now_ms())
            })
            .unwrap()
    };
    let runs = || f.rt.scheduler().unwrap().tick().unwrap().new_runs().len();
    assert_eq!(expiry(), None);
    assert_eq!(next_fire(), Some(NOW + HOUR));

    store_version(&f, 1, json!({"trigger":{"schedule":{"interval":"1h"}}}));
    let finite =
        f.rt.instantiate("on-create", 1, "BASAL", &json!({}), "30m")
            .unwrap();
    let finite = finite["flow_id"].as_str().unwrap();
    assert_eq!(expiry(), Some(NOW + HOUR / 2));
    f.rt.config().clock.advance(HOUR / 2);
    assert_eq!(runs(), 0);
    assert_eq!(announced(&f), [format!("{finite} {}", NOW + HOUR / 2)]);
    assert_eq!(expiry(), None);
    assert_eq!(
        texts(&f, "SELECT flow_id FROM schedules WHERE state='active'"),
        [flow]
    );

    let after_year = NOW + 366 * 24 * HOUR;
    f.rt.config().clock.set(after_year);
    assert!(runs() > 0);
    assert_eq!(next_fire(), Some(after_year + HOUR));
    assert_eq!(expiry(), None);
    assert_eq!(announced(&f), [format!("{finite} {}", NOW + HOUR / 2)]);

    let operator = crate::Actor::Operator("operator".into());
    assert!(
        f.rt.disable_flow(flow, &operator, "paused by operator")
            .unwrap()
    );
    f.rt.config().clock.advance(HOUR);
    assert_eq!(runs(), 0);
    assert_eq!(next_fire(), None);
    assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
    assert_eq!(next_fire(), Some(after_year + 2 * HOUR));
    assert!(f.rt.uninstall_flow(flow).unwrap());
    f.rt.config().clock.advance(HOUR);
    assert_eq!(runs(), 0);
    assert_eq!(next_fire(), None);
}

#[test]
fn ongoing_copy_uses_its_missed_policy_after_downtime() {
    use serde_json::json;

    for (policy, expected) in [("skip", 0), ("once", 1), ("each", 2)] {
        let f = runtime();
        let mut manifest: serde_json::Value =
            serde_json::from_str(&repeating_template(1, "until_stopped")).unwrap();
        manifest["trigger"]["schedule"]["missed"] = json!(policy);
        if policy == "each" {
            manifest["trigger"]["schedule"]["each_cap"] = json!(2);
        }
        f.rt.register_approved_package_fixture("return true;", &manifest.to_string())
            .unwrap();
        let reply =
            f.rt.instantiate("repeating", 1, "BASAL", &json!({}), "1h")
                .unwrap();
        seed_no_end(&f, reply["flow_id"].as_str().unwrap());
        f.rt.config().clock.advance(3 * HOUR + HOUR / 2);
        let report = f.rt.scheduler().unwrap().tick().unwrap();
        assert_eq!(report.new_runs().len(), expected, "{policy}");
        assert!(announced(&f).is_empty());
        assert_eq!(
            texts(&f, "SELECT CAST(next_due_ms AS TEXT) FROM schedules"),
            [(NOW + 4 * HOUR).to_string()]
        );
    }
}

#[test]
fn ongoing_copy_is_ignored_even_by_expiry_clock_repair() {
    let f = runtime();
    instance(&f, "ongoing", "agent_a", NO_INSTANCE_END);
    let ends = || {
        f.rt.store()
            .read(|c| InstanceEnds::known(f.rt.store(), c))
            .unwrap()
    };
    assert_eq!((ends().unannounced, ends().scheduled), (None, None));

    // An expiry flag on an ongoing row is not evidence that the clock ran ahead.
    sql(
        &f,
        "UPDATE template_instances SET expiry_notified=1 WHERE flow_id='ongoing'",
    );
    assert_eq!(ends().announced, None);
    f.rt.store()
        .write(|tx| super::undo_early_end(tx, "ongoing", NOW))
        .unwrap();
    assert_eq!(
        texts(
            &f,
            "SELECT CAST(expiry_notified AS TEXT) FROM template_instances"
        ),
        ["1"]
    );
}

#[test]
fn ongoing_copy_keeps_its_quota_until_ended_or_removed() {
    use crate::templates::TemplateError;
    use serde_json::json;

    for (scope, second_owner) in [("agent", "BASAL"), ("template", "agent_second")] {
        let f = runtime();
        f.catalog.add_named_agent("agent_second", "Second");
        let register = |version| {
            let mut manifest: serde_json::Value =
                serde_json::from_str(&repeating_template(version, "until_stopped")).unwrap();
            manifest["params"]["label"] = json!({"type":"string","max_bytes":16});
            manifest["template"]["max_per_agent"] = json!(1);
            manifest["template"]["max_live"] = json!(1);
            f.rt.register_approved_package_fixture("return true;", &manifest.to_string())
                .unwrap();
        };
        register(1);
        let create = |version, agent, label| {
            f.rt.instantiate("repeating", version, agent, &json!({"label":label}), "1d")
        };
        let refused = |error, expected_scope| {
            let TemplateError::Refused(refusal) = error else {
                panic!("expected a quota refusal, got {error:?}");
            };
            assert_eq!(refusal.code, "instance_limit_reached");
            assert_eq!(refusal.detail, json!({"limit":1,"scope":expected_scope}));
        };
        let first = create(1, "BASAL", "first").unwrap();
        let first = first["flow_id"].as_str().unwrap();
        seed_no_end(&f, first);
        f.rt.config().clock.advance(366 * 24 * HOUR);

        let operator = crate::Actor::Operator("operator".into());
        assert!(
            f.rt.disable_flow(first, &operator, "paused by operator")
                .unwrap()
        );
        refused(create(1, second_owner, "second").unwrap_err(), scope);
        assert!(f.rt.enable_flow_as(first, &operator).unwrap());
        assert!(
            f.rt.store()
                .write(|tx| crate::install::revoke(tx, first, 1, "revoked", NOW))
                .unwrap()
        );
        refused(create(1, second_owner, "second").unwrap_err(), scope);

        // Seed the states of an imported copy before and after the move hold is lifted.
        sql(&f, &format!(
            "UPDATE flows SET state='disabled',disabled_by='move',disabled_reason='moved_pending_approval'
                 WHERE flow_id='{first}';
             INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
                 VALUES('{first}','BASAL','incoming',1,zeroblob(32),'{{}}',{NOW});"
        ));
        refused(create(1, second_owner, "second").unwrap_err(), scope);
        sql(&f, &format!(
            "DELETE FROM agent_move_pending WHERE flow_id='{first}';
             DELETE FROM instance_revocations WHERE flow_id='{first}';
             UPDATE flows SET approved_version=1,state='enabled',disabled_by=NULL,disabled_reason=NULL
                 WHERE flow_id='{first}';"
        ));
        refused(create(1, second_owner, "second").unwrap_err(), scope);
        register(2);
        sql(
            &f,
            &format!(
                "UPDATE flows SET approved_version=2 WHERE flow_id='{first}';
                 UPDATE template_instances SET current_version=2 WHERE flow_id='{first}';"
            ),
        );
        refused(create(2, second_owner, "second").unwrap_err(), scope);

        if scope == "agent" {
            assert_eq!(f.rt.end_instance(first).unwrap()["ended"], true);
        } else {
            assert!(f.rt.uninstall_flow(first).unwrap());
        }
        let second = create(2, second_owner, "second").unwrap();
        let second = second["flow_id"].as_str().unwrap();
        assert_ne!(second, first);
        refused(create(2, "BASAL", "first").unwrap_err(), scope);
    }
}

#[test]
fn persona_copy_is_marked_in_notes_without_an_instance_row() {
    use crate::packages::InstanceMaker;
    use serde_json::json;

    let f = runtime();
    let mut manifest: serde_json::Value =
        serde_json::from_str(&repeating_template(1, "1d")).unwrap();
    manifest["template"]["max_per_agent"] = json!(1);
    manifest["params"]["label"] = json!({"type":"string","max_bytes":16,"default":"initial"});
    f.rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
    let copy = f.rt.ensure_instance("repeating", 1, "BASAL", 1).unwrap();
    let flow = copy["flow_id"].as_str().unwrap();
    let (reply, notes) =
        f.rt.instantiate_selected(
            "repeating",
            Some(1),
            "BASAL",
            &json!({"label":"updated"}),
            "1h",
            InstanceMaker::Agent { agent_id: "BASAL" },
        )
        .unwrap();
    assert_eq!(reply["flow_id"], flow);
    assert_eq!(reply["params"]["label"], "updated");
    assert_eq!(reply.get("expires_at"), Some(&serde_json::Value::Null));
    assert!(reply.get("persona_managed").is_none());
    assert!(notes.persona_managed);

    for (label, capability) in [("missing", Some(false)), ("unknown", None)] {
        let (reply, notes) =
            f.rt.instantiate_selected_with_lifetime(
                "repeating",
                None,
                "BASAL",
                &json!({"label":label}),
                InstanceLifetimeRequest::Omitted {
                    without_end_capability: capability,
                },
                InstanceMaker::Agent { agent_id: "BASAL" },
            )
            .unwrap();
        assert_eq!(reply["flow_id"], flow);
        assert_eq!(reply["params"]["label"], label);
        assert_eq!(reply.get("expires_at"), Some(&Value::Null));
        assert!(notes.persona_managed);
    }

    let facts =
        f.rt.store()
            .read(|c| crate::flow_actions::FlowFacts::load(c, flow))
            .unwrap()
            .unwrap();
    assert!(!facts.is_instance());
    assert!(facts.managed_by_core());
}

#[test]
fn ongoing_template_accepts_an_explicit_finite_end() {
    let f = runtime();
    store_ongoing_template(&f);
    let reply =
        f.rt.instantiate("repeating", 1, "BASAL", &serde_json::json!({}), "365d")
            .unwrap();
    let expiry = NOW + 365 * 24 * HOUR;
    assert_eq!(reply["expires_at"], expiry);
    let end = format!("{} {expiry}", reply["flow_id"].as_str().unwrap());
    assert_eq!(ends(&f), [end.as_str()]);
    assert_eq!(told(&f, "flow_instance_created"), [end.as_str()]);
}

#[test]
fn ongoing_template_refuses_an_explicit_end_outside_jiff_range() {
    let f = runtime();
    store_ongoing_template(&f);
    let error =
        f.rt.instantiate(
            "repeating",
            1,
            "BASAL",
            &serde_json::json!({}),
            "999999999d",
        )
        .unwrap_err();
    let crate::templates::TemplateError::Refused(refusal) = error else {
        panic!("expected an expires_in refusal, got {error:?}");
    };
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail, serde_json::json!({"field":"expires_in"}));
    assert!(ends(&f).is_empty());
    assert!(texts(&f, "SELECT flow_id FROM flows").is_empty());
    assert!(texts(&f, "SELECT flow_id FROM template_event_outbox").is_empty());
}

#[test]
fn ongoing_template_update_needs_approval_and_does_not_change_the_running_copy() {
    use crate::grant_growth::{GrantVersion, Growth, compare};
    use crate::templates::TemplateError;
    use serde_json::json;

    let f = runtime();
    let dated = repeating_template(1, "30d");
    let opt_in = repeating_template(2, "until_stopped");
    let (old, new) = (
        crate::Manifest::parse(&dated).unwrap(),
        crate::Manifest::parse(&opt_in).unwrap(),
    );
    let policies = Default::default();
    let grants = |manifest| GrantVersion {
        manifest,
        kinds: None,
        policies: &policies,
    };
    assert_eq!(
        compare(grants(&old), grants(&new)),
        [Growth {
            kind: "template_changed".into(),
            item: "template".into(),
        }]
    );

    f.rt.register_approved_package_fixture("return true;", &dated)
        .unwrap();
    let reply =
        f.rt.instantiate("repeating", 1, "BASAL", &json!({}), "1h")
            .unwrap();
    let approval = || {
        texts(
            &f,
            "SELECT json_array(install_id, state, hex(code_hash)) FROM package_approvals WHERE package='repeating' AND version=1",
        )
    };
    let old_approval = approval();
    let copy = || {
        texts(
            &f,
            "SELECT json_array(approved_version,current_version,expires_at) FROM flows JOIN template_instances USING(flow_id)",
        )
    };
    let old_copy = [json!([1, 1, NOW + HOUR]).to_string()];
    assert_eq!(copy(), old_copy);

    f.rt.register_package("return true;", &opt_in).unwrap();
    let error =
        f.rt.instantiate("repeating", 2, "BASAL", &json!({}), "1h")
            .unwrap_err();
    assert!(
        matches!(&error, TemplateError::Refused(refusal) if refusal.code == "version_pending"),
        "{error:?}"
    );
    assert_eq!(approval(), old_approval);
    assert_eq!(copy(), old_copy);

    f.rt.approve_package_fixture("repeating", 2).unwrap();
    assert_eq!(approval(), old_approval);
    assert_eq!(copy(), old_copy);
    let end = format!("{} {}", reply["flow_id"].as_str().unwrap(), NOW + HOUR);
    assert_eq!(told(&f, "flow_instance_created"), [end.as_str()]);
    assert!(told(&f, "flow_instance_extended").is_empty());
}

/// Stores a version of the template that runs once, at the time it is given.
fn store_reminder(f: &TestRuntime, version: u32, max_lifetime: &str) {
    let other = serde_json::json!({
        "trigger":{"schedule":{"at":"$params.at","missed":"once"}},
        "params":{"at":{"type":"timestamp","max_ahead":"365d"}},
        "template":{"max_per_agent":10,"max_lifetime":max_lifetime},
    });
    store_version(f, version, other);
}

fn remind(
    f: &TestRuntime,
    version: u32,
    agent: &str,
    at: i64,
    expires_in: &str,
) -> serde_json::Value {
    let at = jiff::Timestamp::from_millisecond(at).unwrap().to_string();
    let values = serde_json::json!({"at":at});
    f.rt.instantiate("on-create", version, agent, &values, expires_in)
        .unwrap()
}

#[test]
fn reminder_lifetime_must_end_after_the_scheduled_time() {
    let f = runtime();
    store_reminder(&f, 1, "365d");
    let expiry = NOW + 365 * DAY;
    let request = |at| {
        let at = jiff::Timestamp::from_millisecond(at).unwrap().to_string();
        f.rt.instantiate("on-create", 1, "BASAL", &json!({"at":at}), "1h")
    };
    let check_refusal = || {
        let error = request(expiry).expect_err("a reminder cannot run at its exclusive expiry");
        let TemplateError::Refused(refusal) = error else {
            panic!("expected a refusal, got {error:?}");
        };
        assert_eq!(refusal.code, "invalid_params");
        assert!(refusal.message.unwrap().contains("earlier"));
    };

    check_refusal();
    assert!(lifecycle(&f).is_empty());

    // At the same scheduled instant, a start one millisecond later still
    // gives the reminder time to run. Removing it doesn't make it possible
    // to start it again at the clock reading that would leave it no time.
    f.rt.config().clock.set(NOW + 1);
    let first = request(expiry).unwrap();
    assert_eq!(first["next_fire_at_ms"], expiry);
    assert_eq!(first["expires_at"], expiry + 1);
    let flow = first["flow_id"].as_str().unwrap();
    assert!(f.rt.uninstall_flow(flow).unwrap());
    let before = lifecycle(&f);
    f.rt.config().clock.set(NOW);
    check_refusal();
    assert_eq!(
        texts(&f, "SELECT flow_id FROM flows WHERE removed=1"),
        [flow]
    );
    assert_eq!(lifecycle(&f), before);
}

fn wait_reminder(f: &TestRuntime, at: i64) -> Value {
    f.rt.instantiate(
        "remind-at",
        1,
        "BASAL",
        &json!({"at":jiff::Timestamp::from_millisecond(at).unwrap().to_string()}),
        "1h",
    )
    .unwrap()
}

fn store_wait_reminder(f: &TestRuntime) {
    let manifest = json!({
        "id":"remind-at","version":1,"purpose":"Send a reminder.",
        "explanation":"Exercises the next date announced by a resumed reminder.",
        "trigger":{"schedule":{"at":"$params.at","missed":"once"}},
        "params":{"at":{"type":"timestamp","max_ahead":"7d"}},
        "template":{"max_per_agent":4,"max_lifetime":"7d","fire_is_due":true},
        "sinks":[{"kind":"wait"}]
    });
    f.rt.register_approved_package_fixture("return true;", &manifest.to_string())
        .unwrap();
}

#[test]
fn reminder_resume_announces_its_date_after_a_manual_pause() {
    let operator = crate::Actor::Operator("operator".into());
    for now in [NOW, NOW + 2 * HOUR] {
        let f = runtime();
        store_wait_reminder(&f);
        let at = NOW + HOUR;
        let first = wait_reminder(&f, at);
        let flow = first["flow_id"].as_str().unwrap();
        let before = lifecycle(&f);
        assert_eq!(before[0].0, CREATED);
        assert_eq!(before[0].1["next_fire_at_ms"], at);
        assert!(f.rt.disable_flow(flow, &operator, "manual stop").unwrap());
        f.rt.config().clock.set(now);
        let next_fire =
            || f.rt.live_instances().unwrap()["instances"][0]["next_fire_at_ms"].clone();
        assert_eq!(next_fire(), Value::Null);
        assert_eq!(lifecycle(&f), before);

        assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
        assert_eq!(next_fire(), at);
        assert_resume_event(&f, &before, flow, at);
        assert!(!f.rt.enable_flow_as(flow, &operator).unwrap());
        assert_resume_event(&f, &before, flow, at);
    }
}

#[test]
fn schedule_undo_manual_resume_rings_only_the_reminder_before_placement() {
    let operator = crate::Actor::Operator("operator".into());
    for suppressed in [false, true] {
        let f = runtime();
        store_wait_reminder(&f);
        let at = NOW + HOUR;
        let first = wait_reminder(&f, at);
        let flow = first["flow_id"].as_str().unwrap();
        assert!(f.rt.disable_flow(flow, &operator, "manual stop").unwrap());
        let floor = if suppressed { at } else { at + 1 };
        f.rt.store()
            .write(|tx| {
                crate::schedule::skips::fixture_skip(
                    tx,
                    flow,
                    "undo",
                    Some(1),
                    (Some(floor), Some(floor), at + 1),
                )
            })
            .unwrap();
        let before = lifecycle(&f);
        f.rt.config().clock.set(at + 1);
        assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
        let scheduler = f.rt.scheduler().unwrap();
        let next = scheduler.schedule(flow).unwrap().unwrap().next_due;
        assert_eq!(
            next.map(|due| due.as_millisecond()),
            (!suppressed).then_some(at)
        );
        if suppressed {
            assert_eq!(lifecycle(&f), before);
        } else {
            assert_resume_event(&f, &before, flow, at);
        }
        assert_eq!(
            scheduler.tick().unwrap().new_runs().len(),
            usize::from(!suppressed)
        );
    }
}

#[test]
fn reminder_resume_request_announces_the_date_missing_from_the_created_event() {
    use crate::decisions::{Answered, CardState, REENABLE};
    use basal_host::{DecisionAnswer, DecisionPath};

    let f = runtime();
    store_wait_reminder(&f);
    let at = NOW + HOUR;
    let first = wait_reminder(&f, at);
    let flow = first["flow_id"].as_str().unwrap();
    assert!(f.rt.uninstall_flow(flow).unwrap());
    let recreated = wait_reminder(&f, at);
    assert_eq!(recreated["flow_id"], flow);
    assert_eq!(recreated["paused"], true);
    let before = lifecycle(&f);
    assert_eq!(before[2].0, CREATED);
    assert_eq!(before[2].1["flow_id"], flow);
    assert_eq!(before[2].1.get("next_fire_at_ms"), Some(&Value::Null));

    let path = DecisionPath::Consent("cingulate".into());
    let cards = f.rt.decisions_due().unwrap();
    let [card] = cards.as_slice() else {
        panic!("expected one Resume request");
    };
    assert_eq!(card.flow_id, flow);
    f.rt.select_decision_path(card.seq, &path, true).unwrap();
    let elicitation_id = "resume-reminder";
    f.rt.decision_raised(card.seq, card.revision, elicitation_id)
        .unwrap();
    let answer = DecisionAnswer {
        grant_context: Some(card.context().unwrap()),
        elicitation_id: elicitation_id.into(),
        choice: Some(REENABLE.into()),
        presence_verified: true,
        dedup_key: Some(card.dedup_key.clone()),
        flow_id: flow.into(),
        version: card.version,
        decision: card.kind,
        run_id: None,
        call_key: None,
    };
    let answer = || f.rt.answer_decision_on(&path, &answer).unwrap();
    assert_eq!(answer(), Answered::Now(CardState::Applied));
    assert_resume_event(&f, &before, flow, at);
    assert_eq!(answer(), Answered::AlreadyAnswered(CardState::Applied));
    assert_resume_event(&f, &before, flow, at);
}

#[test]
fn reminder_resume_does_not_reschedule_a_consumed_or_expired_trigger() {
    let operator = crate::Actor::Operator("operator".into());
    for consumed in [true, false] {
        let f = runtime();
        store_wait_reminder(&f);
        let at = NOW + HOUR;
        let first = wait_reminder(&f, at);
        let flow = first["flow_id"].as_str().unwrap();
        if consumed {
            f.rt.config().clock.set(at);
            let report = f.rt.scheduler().unwrap().tick().unwrap();
            assert_eq!(report.admitted.len(), 1);
        }
        assert!(f.rt.disable_flow(flow, &operator, "manual stop").unwrap());
        let before = lifecycle(&f);
        // A clock correction can put a consumed date in the future again.
        // It must not be announced by Resume even then.
        let now = if consumed {
            NOW
        } else {
            first["expires_at"].as_i64().unwrap()
        };
        f.rt.config().clock.set(now);
        assert!(f.rt.enable_flow_as(flow, &operator).unwrap());
        assert_eq!(lifecycle(&f), before);
        assert_eq!(
            f.rt.store()
                .read(|c| crate::template_events::next_fire_at_ms(c, flow, now))
                .unwrap(),
            None
        );
    }
}

fn assert_resume_event(f: &TestRuntime, before: &[(String, Value)], flow: &str, at: i64) {
    let events = lifecycle(f);
    let [(name, body)] = &events[before.len()..] else {
        panic!("expected exactly one reschedule for {flow}");
    };
    assert_eq!(&events[..before.len()], before);
    assert_eq!(name, "flow_instance_rescheduled");
    assert_eq!(body["flow_id"], flow);
    assert_eq!(body["next_fire_at_ms"], at);
    assert!(body["seq"].as_i64().unwrap() > before.last().unwrap().1["seq"].as_i64().unwrap());
}

/// The instances with their ends, by their ids.
fn ends(f: &TestRuntime) -> Vec<String> {
    let query = "SELECT flow_id||' '||expires_at FROM template_instances ORDER BY flow_id";
    texts(f, query)
}

/// The ends that the events named `event` give, with their instances.
fn told(f: &TestRuntime, event: &str) -> Vec<String> {
    texts(
        f,
        &format!(
            "SELECT flow_id||' '||json_extract(body,'$.expires_at') FROM template_event_outbox
             WHERE event_name='{event}' ORDER BY flow_id,seq"
        ),
    )
}

/// On Friday morning a Fonso sets a reminder for the evening and asks for a
/// lifetime of two days. The laptop is shut before the time and opened on Monday.
#[test]
fn a_reminder_comes_after_a_weekend_with_the_computer_shut() {
    let f = runtime();
    store_reminder(&f, 1, "365d");
    let at = NOW + 11 * HOUR;
    let reminder = remind(&f, 1, "BASAL", at, "2d");
    assert_eq!(reminder["expires_at"], at + WEEK);
    let end = format!("{} {}", reminder["flow_id"].as_str().unwrap(), at + WEEK);
    assert_eq!(told(&f, "flow_instance_created"), [end.as_str()]);

    f.rt.config().clock.set(NOW + 72 * HOUR);
    let runs = f.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(runs.new_runs().len(), 1);
    assert!(announced(&f).is_empty());
}

#[test]
fn a_lifetime_is_raised_only_for_a_single_run_and_only_as_far_as_the_template_allows() {
    let f = runtime();
    store_reminder(&f, 1, "3d");
    let at = NOW + HOUR;
    assert_eq!(
        remind(&f, 1, "BASAL", at, "1h")["expires_at"],
        NOW + 72 * HOUR
    );
    // The next version allows more, and the same reminder is started again.
    store_reminder(&f, 2, "30d");
    let raised = remind(&f, 2, "BASAL", at, "1h");
    assert_eq!(raised["new"], false);
    assert_eq!(raised["expires_at"], at + WEEK);
    let end = format!("{} {}", raised["flow_id"].as_str().unwrap(), at + WEEK);
    assert_eq!(told(&f, "flow_instance_extended"), [end.as_str()]);
    // What the Fonso asks for counts if it is later.
    assert_eq!(
        remind(&f, 2, "BASAL", at, "20d")["expires_at"],
        NOW + 20 * 24 * HOUR
    );

    let f = runtime();
    store_template(&f);
    assert_eq!(create(&f)["expires_at"], NOW + HOUR);
}

/// The released version took every lifetime as it was asked for, so these stores
/// have reminders that end within hours of their time.
#[test]
fn a_start_raises_the_ends_that_an_earlier_version_left_too_early() {
    use crate::agent_move;
    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const ARCHIVED: &str = "agent_archived";
    const DAY: i64 = 24 * HOUR;
    let f = runtime();
    f.catalog.add_agent(ARCHIVED);
    store_reminder(&f, 1, "30d");
    let set = |agent: &str, at: i64, released_end: i64| -> String {
        let reminder = remind(&f, 1, agent, at, "1h");
        let id = reminder["flow_id"].as_str().unwrap().to_owned();
        sql(
            &f,
            &format!(
                "UPDATE template_instances SET expires_at={released_end} WHERE flow_id='{id}'"
            ),
        );
        id
    };
    let over = set("BASAL", NOW + 10 * HOUR, NOW + 12 * HOUR);
    let owed = set("BASAL", NOW + 20 * HOUR, NOW + 40 * HOUR);
    let ahead = set("BASAL", NOW + 100 * HOUR, NOW + 102 * HOUR);
    let paused = set("BASAL", NOW + 101 * HOUR, NOW + 102 * HOUR);
    let distant = set("BASAL", NOW + 29 * DAY, NOW + 29 * DAY + HOUR);
    let away = set(ARCHIVED, NOW + 100 * HOUR, NOW + 102 * HOUR);
    instance(&f, "hourly", "BASAL", NOW + 60 * HOUR);
    sql(
        &f,
        &format!(
            "UPDATE schedules SET next_due_ms={} WHERE flow_id='hourly'",
            NOW + 50 * HOUR
        ),
    );
    f.rt.disable_flow(
        &paused,
        &crate::Actor::Operator("operator".into()),
        "manual stop",
    )
    .unwrap();
    f.rt.store()
        .write(|tx| {
            tx.execute("DELETE FROM template_event_outbox", [])?;
            agent_move::freeze(tx, ARCHIVED, CUT, NOW)?.unwrap();
            agent_move::archive(tx, ARCHIVED, CUT, "archive", NOW)?;
            Ok(())
        })
        .unwrap();

    f.rt.config().clock.set(NOW + 30 * HOUR);
    let mut f = f.restart();
    let line = |id: &str, end: i64| format!("{id} {end}");
    let mut raised = [
        line(&owed, NOW + 20 * HOUR + WEEK),
        line(&ahead, NOW + 100 * HOUR + WEEK),
        line(&paused, NOW + 101 * HOUR + WEEK),
        // A week after its time would be longer than the template allows.
        line(&distant, NOW + 30 * DAY),
    ];
    raised.sort();
    let mut all = raised.to_vec();
    all.extend([
        line(&over, NOW + 12 * HOUR),
        line(&away, NOW + 102 * HOUR),
        line("hourly", NOW + 60 * HOUR),
    ]);
    all.sort();
    assert_eq!(ends(&f), all);
    assert_eq!(told(&f, "flow_instance_extended"), raised);

    // Another start, a day later, finds nothing to do.
    f.rt.config().clock.set(NOW + 39 * HOUR);
    f = f.restart();
    assert_eq!(ends(&f), all);
    assert_eq!(told(&f, "flow_instance_extended"), raised);

    // The reminder that is owed comes. The one that was over before stays so.
    f.rt.config().clock.set(NOW + 41 * HOUR);
    let runs = f.rt.scheduler().unwrap().tick().unwrap();
    assert_eq!(runs.new_runs().len(), 1);
    assert_eq!(announced(&f), [line(&over, NOW + 12 * HOUR)]);

    // Nothing may change the rows of an archived Fonso, so its turn comes when it
    // is back.
    f.rt.store()
        .write(|tx| agent_move::reopen(tx, ARCHIVED, CUT, NOW + 41 * HOUR))
        .unwrap();
    let back = line(&away, NOW + 100 * HOUR + WEEK);
    assert!(ends(&f).contains(&back));
    assert!(told(&f, "flow_instance_extended").contains(&back));
}
