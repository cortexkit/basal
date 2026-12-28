use std::future::Future;
use std::task::{Context, Waker};

use basal_host::consent::{
    CarriedApproval, InstallAnswer, InstallChoice, InstallKind, PreparedStatement,
};
use basal_host::flow_install_keys::{Key, Kind};
use rusqlite::params;

use super::{owner_notices::restart, *};
use crate::agent_move::{
    self,
    waiting::{
        CANT_RUN_HERE, CARD_ENDED, NOT_READY, OTHER_CODE, PACKAGE_MISSING, Reason,
        SETTINGS_DONT_FIT,
    },
};
use crate::cards::{CardState, Filing, FilingAttempt};

const AGENT: &str = "agent_0123456789abcdef";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// A computer whose prefrontal reads the messages.
fn computer() -> Fixture {
    let f = Fixture::new(1000);
    f.source.reads_owner_cards.store(true, Ordering::Relaxed);
    f
}

fn exec(f: &Fixture, sql: &str) {
    f.rt.store().write(|tx| Ok(tx.execute_batch(sql)?)).unwrap();
}

fn count(f: &Fixture, sql: &str) -> i64 {
    f.rt.store()
        .read(|c| Ok(c.query_row(sql, [], |r| r.get(0))?))
        .unwrap()
}

/// `flow` came with a move of its agent and waits, and nobody has looked at it.
fn arrived(f: &Fixture, flow: &str, title: Option<&str>) {
    let mut request = f.request(flow);
    request.author = AGENT.into();
    if let Some(title) = title {
        let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
        manifest["title"] = json!(title);
        request.manifest = manifest.to_string();
    }
    let installed = f.rt.install(&request).unwrap();
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET owner=?2,state='disabled',disabled_by='move',
                     disabled_reason='moved_pending_approval',disabled_at=1 WHERE flow_id=?1",
                params![flow, AGENT],
            )?;
            tx.execute(
                r#"INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
                 VALUES (?1,?2,?3,1,?4,'{"state":"enabled"}',1000)"#,
                params![flow, AGENT, CUT, installed.code_hash.as_slice()],
            )?;
            Ok(())
        })
        .unwrap();
}

/// A file watch from the Catalog came with the same move. It ran on the other
/// computer, and its package isn't installed here. Returns its id.
fn watch_arrived(f: &Fixture) -> String {
    const PACKAGE: &str = "cortexkit--flow-watch-file";
    let values = json!({"note":"The build is ready.","path":"/work/site/build.log",
        "condition":"contains","text":"READY","every":"10m"});
    let id = crate::templates::instance_id(PACKAGE, AGENT, &values);
    f.rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,approved_version,created_at,state,disabled_by,
                                   disabled_reason,disabled_at)
                 VALUES (?1,?2,?3,7,1,'disabled','move','moved_pending_approval',1)",
                params![id, AGENT, PACKAGE],
            )?;
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                 VALUES (?1,?2,'[]',1000000000,7)",
                params![id, crate::templates::canonical_params(&values)],
            )?;
            tx.execute(
                "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
                 VALUES (?1,7,zeroblob(32),'',?2)",
                params![id, include_str!("../../../templates/watch-file/manifest.json")],
            )?;
            tx.execute(
                r#"INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
                 VALUES (?1,?2,?3,7,zeroblob(32),'{"state":"enabled"}',1000)"#,
                params![id, AGENT, CUT],
            )?;
            Ok(())
        })
        .unwrap();
    id
}

fn looked(f: &Fixture, flow: &str, code: &str) {
    let moved =
        f.rt.waiting_after_move()
            .unwrap()
            .into_iter()
            .find(|moved| moved.flow_id == flow)
            .unwrap();
    assert!(f.rt.begin_look(&moved).unwrap());
    let reason = Reason::new(code, Some("a detail that stays here".into()));
    f.rt.end_look(&moved, &reason).unwrap();
}

/// `flow` goes on here.
fn goes_on(f: &Fixture, flow: &str) {
    assert!(
        f.rt.store()
            .write(|tx| agent_move::lift_move(tx, flow, 1000))
            .unwrap()
    );
}

/// Does what the worker does after a pass, without its patience.
fn tell(f: &Fixture) {
    for arrival in f.rt.untold_arrivals().unwrap() {
        f.rt.tell_of_arrival(&arrival, f.rt.reads_owner_cards())
            .unwrap();
    }
}

/// The messages that the bus gets now.
fn sent(f: &Fixture) -> Vec<String> {
    let mut bodies = Vec::new();
    for event in f.rt.pending_bus_events(64).unwrap() {
        assert_eq!(event.name, "flow_owner_cards");
        assert_eq!(event.reader, None);
        let body: serde_json::Value = serde_json::from_str(&event.body).unwrap();
        assert_eq!(event.message_id, body["notice_id"]);
        f.rt.bus_event_published(&event).unwrap();
        bodies.push(event.body);
    }
    bodies
}

fn named(body: &str) -> Vec<String> {
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    body["flows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|flow| {
            format!(
                "{}:{}",
                flow["flow_id"].as_str().unwrap(),
                flow["reason"].as_str().unwrap()
            )
        })
        .collect()
}

#[test]
fn one_message_says_why_each_automation_still_waits_after_a_move() {
    let f = computer();
    arrived(&f, "deploy-notes", Some("Deploy notes"));
    arrived(&f, "disk-watch", Some("Disk watch"));
    let watch = watch_arrived(&f);
    looked(&f, "disk-watch", CANT_RUN_HERE);
    looked(&f, &watch, PACKAGE_MISSING);
    tell(&f);
    assert!(sent(&f).is_empty(), "one automation wasn't looked at yet");

    exec(
        &f,
        "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,send_result)
         SELECT 'card',flow_id,version,code_hash,author,'{}','pending',1,'filed'
         FROM installs WHERE flow_id='deploy-notes'",
    );
    tell(&f);
    let bodies = sent(&f);
    assert_eq!(bodies.len(), 1);
    let sample = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flow-owner-cards-v1.1-pretag/waiting-after-move.json");
    if let Some(dir) = std::env::var_os("BASAL_RECORD_OWNER_TITLE_VECTORS") {
        std::fs::write(
            std::path::Path::new(&dir).join(sample.file_name().unwrap()),
            &bodies[0],
        )
        .unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(sample).unwrap(), bodies[0]);
    }

    // Whatever changes now, nothing more is said about this arrival.
    looked(&f, &watch, SETTINGS_DONT_FIT);
    goes_on(&f, "disk-watch");
    exec(
        &f,
        "UPDATE install_cards SET state='declined',decided_by='operator',decided_at=2",
    );
    tell(&f);
    assert!(sent(&f).is_empty());
}

/// Right after a move, modules, packages and projects appear one after another.
#[test]
fn only_what_a_card_decides_is_told_at_once() {
    for (code, soon) in [
        (CARD_ENDED, false),
        (NOT_READY, true),
        (CANT_RUN_HERE, true),
        (SETTINGS_DONT_FIT, true),
        (OTHER_CODE, true),
        (PACKAGE_MISSING, true),
    ] {
        let f = computer();
        arrived(&f, "first", None);
        arrived(&f, "second", None);
        looked(&f, "first", CARD_ENDED);
        looked(&f, "second", code);
        let arrival = f.rt.untold_arrivals().unwrap().remove(0);
        assert_eq!(arrival.may_go_on_soon(), soon, "{code}");
    }
}

/// The message says what waits here, so it is out of date once the agent leaves.
#[test]
fn a_message_that_the_bus_does_not_have_yet_is_not_sent_after_the_agent_left() {
    let f = computer();
    arrived(&f, "first", None);
    looked(&f, "first", CARD_ENDED);
    tell(&f);
    let event = f.rt.pending_bus_events(64).unwrap().remove(0);
    f.rt.release_agent(AGENT, "next", "away", |_, _| Ok(()))
        .unwrap();
    // The publisher had taken it already, and the bus didn't answer.
    f.rt.bus_event_retry(&event).unwrap();
    f.rt.config().clock.advance(60_000);
    assert!(
        f.rt.pending_bus_events(64)
            .unwrap()
            .iter()
            .all(|event| event.name != "flow_owner_cards")
    );
}

#[test]
fn an_arrival_of_which_everything_runs_is_not_worth_a_message() {
    let f = computer();
    arrived(&f, "first", None);
    arrived(&f, "second", None);
    looked(&f, "first", NOT_READY);
    looked(&f, "second", NOT_READY);
    assert!(f.rt.untold_arrivals().unwrap()[0].may_go_on_soon());
    // They go on one after the other while the message is held back.
    goes_on(&f, "first");
    assert_eq!(f.rt.untold_arrivals().unwrap()[0].waiting.len(), 1);
    goes_on(&f, "second");
    assert!(f.rt.untold_arrivals().unwrap().is_empty());
    tell(&f);
    assert!(sent(&f).is_empty());
}

#[test]
fn a_flow_that_went_on_before_the_message_is_not_in_it() {
    let f = computer();
    arrived(&f, "first", None);
    arrived(&f, "second", None);
    looked(&f, "first", NOT_READY);
    looked(&f, "second", CARD_ENDED);
    let listed = f.rt.untold_arrivals().unwrap().remove(0);
    goes_on(&f, "first");
    f.rt.tell_of_arrival(&listed, true).unwrap();
    // The list was read before the first message, so it is no reason for another.
    f.rt.tell_of_arrival(&listed, true).unwrap();
    let bodies = sent(&f);
    assert_eq!(bodies.len(), 1);
    assert_eq!(named(&bodies[0]), ["second:card_ended"]);
}

#[test]
fn a_restart_neither_loses_the_message_nor_sends_it_twice() {
    let mut f = computer();
    arrived(&f, "first", None);
    looked(&f, "first", CARD_ENDED);
    // What every start does with the moved flows.
    let start = |f: &mut Fixture| {
        restart(f);
        f.rt.recheck_moved_flows(None, None).unwrap();
        tell(f);
        assert_eq!(f.rt.check_due_moved_flows().unwrap().waiting, ["first"]);
        tell(f);
    };
    start(&mut f);
    assert!(
        sent(&f).is_empty(),
        "after a start, each flow is looked at again first"
    );
    looked(&f, "first", CARD_ENDED);
    tell(&f);

    // Queued, but not sent yet.
    start(&mut f);
    looked(&f, "first", PACKAGE_MISSING);
    tell(&f);
    let bodies = sent(&f);
    assert_eq!(bodies.len(), 1);
    assert_eq!(named(&bodies[0]), ["first:card_ended"]);

    start(&mut f);
    looked(&f, "first", PACKAGE_MISSING);
    tell(&f);
    assert!(sent(&f).is_empty());
}

#[test]
fn a_message_names_twenty_automations_and_counts_the_rest() {
    let f = computer();
    for n in 0..22 {
        arrived(&f, &format!("flow-{n:02}"), None);
    }
    for n in 0..22 {
        looked(&f, &format!("flow-{n:02}"), CARD_ENDED);
    }
    tell(&f);
    let bodies = sent(&f);
    assert_eq!(bodies.len(), 1);
    assert_eq!(named(&bodies[0]).len(), 20);
    crate::owner_cards::samples::check("waiting-after-move-more.json", &bodies[0]);
}

const WEEK: i64 = 7 * 24 * 3_600_000;

/// The programs are updated one by one, so prefrontal can follow days later.
#[test]
fn an_arrival_that_prefrontal_cannot_read_about_is_told_once_it_can() {
    let mut f = computer();
    f.source.reads_owner_cards.store(false, Ordering::Relaxed);
    arrived(&f, "first", None);
    looked(&f, "first", CARD_ENDED);
    let arrival = f.rt.untold_arrivals().unwrap().remove(0);
    let left = f.rt.tell_of_arrival(&arrival, false).unwrap();
    assert_eq!(left, Some(WEEK.unsigned_abs()));
    f.rt.config().clock.advance(WEEK);
    let left = f.rt.tell_of_arrival(&arrival, false).unwrap();
    assert_eq!(left, Some(1), "a week isn't over yet");
    assert!(sent(&f).is_empty());

    restart(&mut f);
    f.source.reads_owner_cards.store(true, Ordering::Relaxed);
    tell(&f);
    assert_eq!(named(&sent(&f)[0]), ["first:card_ended"]);
    tell(&f);
    assert!(sent(&f).is_empty());
}

#[test]
fn an_arrival_that_prefrontal_cannot_read_about_for_a_week_is_never_told() {
    let f = computer();
    f.source.reads_owner_cards.store(false, Ordering::Relaxed);
    let logs = CapturedLogs::default();
    arrived(&f, "first", None);
    looked(&f, "first", CARD_ENDED);
    f.rt.config().clock.advance(WEEK + 1);
    tell(&f);
    assert!(logs.0.lock().unwrap().iter().any(|(level, fields)| {
        *level == tracing::Level::INFO && fields.contains("their agent isn't told")
    }));
    // An update of prefrontal doesn't bring up what is long past.
    f.source.reads_owner_cards.store(true, Ordering::Relaxed);
    tell(&f);
    assert!(sent(&f).is_empty());
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM outbox WHERE kind='flow.owner_cards'"
        ),
        0
    );
}

#[test]
fn a_frozen_agent_is_told_once_its_move_is_given_up() {
    let f = computer();
    arrived(&f, "first", None);
    looked(&f, "first", CARD_ENDED);
    exec(
        &f,
        &format!(
            "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES ('{AGENT}','frozen','next',1)"
        ),
    );
    tell(&f);
    assert!(sent(&f).is_empty());
    exec(&f, "DELETE FROM agent_move_holds WHERE cut_id='next'");
    tell(&f);
    assert_eq!(sent(&f).len(), 1);
}

#[test]
fn an_unsent_message_is_tried_again_and_found_without_reading_the_whole_outbox() {
    let f = computer();
    arrived(&f, "first", None);
    looked(&f, "first", CARD_ENDED);
    tell(&f);
    let event = f.rt.pending_bus_events(64).unwrap().remove(0);
    f.rt.bus_event_retry(&event).unwrap();
    assert!(f.rt.pending_bus_events(64).unwrap().is_empty());
    assert_eq!(f.rt.next_bus_event_at().unwrap(), Some(1250));
    f.rt.config().clock.advance(250);
    let plan =
        f.rt.store()
            .read(|c| {
                Ok(c.prepare(&format!(
                    "EXPLAIN QUERY PLAN SELECT MIN(bus_retry_at) FROM outbox WHERE {}",
                    crate::owner_cards::sendable()
                ))?
                .query_map([], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap();
    assert!(plan[0].contains("outbox_waiting (kind=?)"), "{plan:?}");

    assert_eq!(sent(&f).len(), 1);
    assert_eq!(f.rt.next_bus_event_at().unwrap(), None);
    // By `delivered_at` the released build knows that the row is done.
    assert_eq!(
        count(
            &f,
            "SELECT count(*) FROM outbox WHERE kind='flow.owner_cards' AND delivered_at=1250 AND bus_published_at=1250"
        ),
        1
    );
}

const NOTES: &str = "deploy-notes";
const PROVIDER: &str = "cingulate";
const DAY: i64 = 24 * 3_600_000;

/// An automation that the agent wrote.
fn own(f: &Fixture, version: u32) -> InstallRequest {
    let mut request = f.request(NOTES);
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["title"] = json!("Deploy notes");
    manifest["version"] = json!(version);
    if version > 1 {
        manifest["changes"] = json!("Reads one more event.");
    }
    request.manifest = manifest.to_string();
    request.author = AGENT.into();
    request
}

/// [`own`], and it needs a key.
fn own_with_key(f: &Fixture) -> InstallRequest {
    let mut request = own(f, 1);
    let mut manifest: serde_json::Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["secrets"] = json!([{"name":"key","methods":["GET"],
        "target":{"scheme":"https","host":"x.test","path":"/"}}]);
    request.manifest = manifest.to_string();
    request
}

/// Installs `request` and files its card, as `flow.install` does for the caller
/// that `author` describes.
fn file(f: &Fixture, request: &InstallRequest, author: serde_json::Value) -> FilingAttempt {
    let installed = f.rt.install(request).unwrap();
    let key = request.manifest.contains("secrets");
    file_as(
        f,
        InstallKind::Flow,
        &installed.flow_id,
        installed.version,
        author,
        key,
    )
}

fn file_as(
    f: &Fixture,
    kind: InstallKind,
    id: &str,
    version: u32,
    author: serde_json::Value,
    key: bool,
) -> FilingAttempt {
    let fields = json!({"wire_author":author});
    let attempt = match f
        .rt
        .begin_install_filing(
            kind,
            id,
            version,
            PROVIDER,
            &fields,
            crate::cards::FilingOrigin::Basal,
        )
        .unwrap()
    {
        Filing::Send(attempt) => attempt,
        other => panic!("{other:?}"),
    };
    let statement = PreparedStatement {
        request_id: "request".into(),
        carried: CarriedApproval::Statement {
            statement_b64url: "c3RhdGVtZW50".into(),
        },
        expires_at_ms: f.rt.config().clock.now_ms() + DAY,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: Some(Key {
            kind: Kind::Grant,
            name: "key".into(),
        }),
    };
    let statements = if key { vec![statement] } else { Vec::new() };
    let request = json!({"dedup_key":attempt.install_id,"binding":{"attempt":attempt.attempt}});
    assert!(
        f.rt.store_install_request(&attempt, &request, &statements)
            .unwrap()
    );
    assert!(f.rt.mark_install_sending(&attempt).unwrap().is_some());
    f.rt.finish_install_send(&attempt, &Ok(format!("card-{}", attempt.install_id)))
        .unwrap();
    attempt
}

/// What Approvals says about the card of `attempt`.
fn reply(attempt: &FilingAttempt, choice: InstallChoice) -> InstallAnswer {
    InstallAnswer {
        kind: attempt.kind,
        elicitation_id: format!("card-{}", attempt.install_id),
        dedup_key: Some(attempt.install_id.clone()),
        subject: attempt.card.flow_id.clone(),
        version: attempt.card.version,
        code_hash: crate::ids::hex(&attempt.card.code_hash),
        binding: json!({"attempt":attempt.attempt}),
        attempt: attempt.attempt,
        choice,
        presence_verified: true,
    }
}

fn deliver(f: &Fixture, answer: &InstallAnswer) -> crate::Result<bool> {
    let path = basal_host::DecisionPath::Consent(PROVIDER.into());
    f.rt.answer_install_on(&path, answer)
}

fn answer(f: &Fixture, attempt: &FilingAttempt, choice: InstallChoice) {
    assert!(deliver(f, &reply(attempt, choice)).unwrap());
}

#[test]
fn restored_use_records_both_owners_on_install_and_on_an_accepted_transfer() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    const NEXT_OWNER: &str = "agent_1111111111111111";
    let f = computer();
    let rt = &f.rt;
    let v1 = rt.install(&own(&f, 1)).unwrap();
    rt.approve(NOTES, 1, &v1.code_hash, "first").unwrap();
    let mut request = own(&f, 2);
    request.author = NEXT_OWNER.into();
    reset_marks(rt, &[AGENT, NEXT_OWNER]);
    let v2 = rt.install(&request).unwrap();
    assert!(v2.new);
    for agent in [AGENT, NEXT_OWNER] {
        assert_mark(rt, agent, State::Used);
    }
    assert_eq!(
        rt.flow(NOTES).unwrap().unwrap().owner.as_deref(),
        Some(AGENT)
    );

    reset_marks(rt, &[AGENT, NEXT_OWNER]);
    let attempt = file_as(
        &f,
        InstallKind::Flow,
        NOTES,
        2,
        json!({"scope":"operator"}),
        false,
    );
    for agent in [AGENT, NEXT_OWNER] {
        assert_mark(rt, agent, State::Unused);
    }
    let rolled_back: crate::Result<()> = rt.store().write(|tx| {
        crate::install::approve(
            tx,
            NOTES,
            2,
            &v2.code_hash,
            ("rollback", crate::install::ApprovalProvenance::Card),
            crate::install::ApprovalProof::Card,
            rt.config().clock.now_ms(),
            &rt.config().schedule,
        )
        .unwrap();
        Err(crate::CoreError::Invalid("rollback".into()))
    });
    assert!(rolled_back.is_err());
    for agent in [AGENT, NEXT_OWNER] {
        assert_mark(rt, agent, State::Unused);
    }

    answer(&f, &attempt, InstallChoice::Approved);
    for agent in [AGENT, NEXT_OWNER] {
        assert_mark(rt, agent, State::Used);
    }
    assert_eq!(
        rt.flow(NOTES).unwrap().unwrap().owner.as_deref(),
        Some(NEXT_OWNER)
    );
    reset_marks(rt, &[AGENT, NEXT_OWNER]);
    answer(&f, &attempt, InstallChoice::Approved);
    for agent in [AGENT, NEXT_OWNER] {
        assert_mark(rt, agent, State::Unused);
    }
}

#[test]
fn restored_use_marks_a_decline_but_not_expiry_or_a_replay() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    for (choice, expected) in [
        (InstallChoice::Declined, State::Used),
        (InstallChoice::Expired, State::Unused),
    ] {
        let f = computer();
        let attempt = file(&f, &own(&f, 1), json!({"scope":"head"}));
        reset_marks(&f.rt, &[AGENT]);
        answer(&f, &attempt, choice);
        assert_mark(&f.rt, AGENT, expected);
        reset_marks(&f.rt, &[AGENT]);
        answer(&f, &attempt, choice);
        assert_mark(&f.rt, AGENT, State::Unused);
    }
}

#[test]
fn restored_use_ignores_stale_or_withdrawn_install_answers() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    let f = computer();
    let attempt = file(&f, &own(&f, 1), json!({"scope":"head"}));
    reset_marks(&f.rt, &[AGENT]);
    let mut stale = reply(&attempt, InstallChoice::Approved);
    stale.attempt += 1;
    deliver(&f, &stale).unwrap();
    assert_mark(&f.rt, AGENT, State::Unused);
    exec(
        &f,
        "UPDATE install_cards SET state='withdrawn',decided_by='basal',decided_at=1",
    );
    answer(&f, &attempt, InstallChoice::Approved);
    assert_mark(&f.rt, AGENT, State::Unused);
}

/// The messages to the agent among everything that the bus gets now.
fn told(f: &Fixture) -> Vec<String> {
    let mut bodies = Vec::new();
    for event in f.rt.pending_bus_events(64).unwrap() {
        f.rt.bus_event_published(&event).unwrap();
        if event.name == "flow_owner_cards" {
            bodies.push(event.body);
        }
    }
    bodies
}

/// The kind of each message, with the reason if it has one.
fn said(f: &Fixture) -> Vec<String> {
    told(f)
        .iter()
        .map(|body| {
            let body: serde_json::Value = serde_json::from_str(body).unwrap();
            let kind = body["kind"].as_str().unwrap();
            assert_eq!(body["flows"].as_array().unwrap().len(), 1);
            match body["flows"][0]["reason"].as_str() {
                Some(reason) => format!("{kind}:{reason}"),
                None => kind.to_owned(),
            }
        })
        .collect()
}

/// Approves a version as the approval settings do, without a card.
fn approved_by_settings(f: &Fixture, request: &InstallRequest) {
    let installed = f.rt.install(request).unwrap();
    f.rt.store()
        .write(|tx| {
            crate::install::approve(
                tx,
                &installed.flow_id,
                installed.version,
                &installed.code_hash,
                ("policy", crate::install::ApprovalProvenance::Policy("self")),
                crate::install::ApprovalProof::Other,
                1000,
                &f.rt.config().schedule,
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_fonso_hears_once_what_became_of_its_card() {
    for (choice, sample) in [
        (InstallChoice::Approved, "approved.json"),
        (InstallChoice::Declined, "declined.json"),
        (InstallChoice::Expired, "card-ended.json"),
    ] {
        let mut f = computer();
        let request = own(&f, 1);
        f.rt.install(&request).unwrap();
        exec(
            &f,
            "UPDATE installs SET install_id='00112233445566778899aabbccddeeff'",
        );
        let attempt = file(&f, &request, json!({"scope":"head"}));
        let answer = reply(&attempt, choice);

        // Without the message, the answer isn't stored either, and Approvals
        // sends it again.
        exec(
            &f,
            "CREATE TRIGGER stop BEFORE INSERT ON outbox WHEN NEW.kind='flow.owner_cards'
             BEGIN SELECT RAISE(ABORT,'stopped'); END",
        );
        assert!(deliver(&f, &answer).is_err());
        let card = f.rt.card(&attempt.card.card_id).unwrap().unwrap();
        assert_eq!(card.state, CardState::Pending);
        exec(&f, "DROP TRIGGER stop");

        assert!(deliver(&f, &answer).unwrap());
        restart(&mut f);
        f.rt.recover_unprepared_install_attempts().unwrap();
        assert!(deliver(&f, &answer).unwrap());
        let bodies = told(&f);
        assert_eq!(bodies.len(), 1, "{sample}");
        crate::owner_cards::samples::check(sample, &bodies[0]);

        restart(&mut f);
        f.rt.recover_unprepared_install_attempts().unwrap();
        assert!(deliver(&f, &answer).unwrap());
        assert!(told(&f).is_empty(), "{sample}");
    }
}

/// The reader drops a message whose id it has seen.
#[test]
fn the_second_card_of_a_version_has_a_message_of_its_own() {
    let f = computer();
    let mut ids = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let attempt = file(&f, &own(&f, 1), json!({"scope":"head"}));
        answer(&f, &attempt, InstallChoice::Expired);
        let bodies = told(&f);
        assert_eq!(bodies.len(), 1);
        let body: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
        assert_eq!(
            body["notice_id"],
            format!("{AGENT}:{}:card_ended", attempt.install_id)
        );
        ids.insert(attempt.install_id);
    }
    assert_eq!(ids.len(), 2);
}

#[test]
fn an_approval_of_a_paused_automation_says_so() {
    let f = computer();
    let first = file(&f, &own(&f, 1), json!({"scope":"head"}));
    answer(&f, &first, InstallChoice::Approved);
    assert_eq!(said(&f), ["approved"]);
    f.rt.disable_flow(
        NOTES,
        &crate::install::Actor::Operator("operator".into()),
        "paused",
    )
    .unwrap();
    let second = file(&f, &own(&f, 2), json!({"scope":"head"}));
    answer(&f, &second, InstallChoice::Approved);
    assert_eq!(said(&f), ["approved:paused"]);
}

#[test]
fn an_approval_that_waits_for_a_key_is_told_once_the_vault_has_decided() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    for (state, message) in [("granted", "approved"), ("ended", "declined:key_missing")] {
        let f = computer();
        let vault = |state: &str| {
            *f.source.key_status.lock().unwrap() =
                Some(json!([{"kind":"grant","name":"key","state":state}]));
        };
        vault("pending");
        let attempt = file(&f, &own_with_key(&f), json!({"scope":"head"}));
        reset_marks(&f.rt, &[AGENT]);
        answer(&f, &attempt, InstallChoice::Approved);
        assert_mark(&f.rt, AGENT, State::Used);
        reset_marks(&f.rt, &[AGENT]);
        answer(&f, &attempt, InstallChoice::Approved);
        assert_mark(&f.rt, AGENT, State::Unused);
        f.rt.poll_flow_install_keys().unwrap();
        assert!(said(&f).is_empty(), "the version doesn't serve yet");
        vault(state);
        for _ in 0..2 {
            f.rt.config().clock.advance(60_000);
            f.rt.poll_flow_install_keys().unwrap();
        }
        assert_eq!(said(&f), [message]);
        assert_mark(&f.rt, AGENT, State::Unused);
    }
}

#[test]
fn only_a_fonso_that_installed_the_automation_itself_is_told() {
    for (author, caller) in [
        // The operator can install in a Fonso's name.
        (AGENT, json!({"operator":true})),
        ("operator", json!({"operator":true})),
        ("local:unverified", json!({"local":true})),
    ] {
        let f = computer();
        let mut request = own(&f, 1);
        request.author = author.into();
        let attempt = file(&f, &request, caller);
        answer(&f, &attempt, InstallChoice::Approved);
        assert!(said(&f).is_empty(), "{author}");
    }

    let f = computer();
    let manifest = json!({"id":"weekly-digest","version":1,"purpose":"Sum up the week.",
        "explanation":"Runs on a schedule for each of its agents.",
        "trigger":{"schedule":{"interval":"1h"}}});
    f.rt.register_package("return 1;", &manifest.to_string())
        .unwrap();
    let author = json!({"scope":"head"});
    let attempt = file_as(&f, InstallKind::Package, "weekly-digest", 1, author, false);
    answer(&f, &attempt, InstallChoice::Declined);
    assert!(said(&f).is_empty(), "a package");
}

#[test]
fn an_approval_without_a_card_and_a_replaced_card_are_not_told() {
    let f = computer();
    approved_by_settings(&f, &own(&f, 1));
    assert!(said(&f).is_empty(), "the reply to the install says it");

    // The settings approve version 3 while the card of version 2 is open.
    let replaced = file(&f, &own(&f, 2), json!({"scope":"head"}));
    approved_by_settings(&f, &own(&f, 3));
    answer(&f, &replaced, InstallChoice::Approved);
    assert!(said(&f).is_empty(), "an approved version replaced it");

    let replaced = file(&f, &own(&f, 4), json!({"scope":"head"}));
    let newer = file(&f, &own(&f, 5), json!({"scope":"head"}));
    answer(&f, &replaced, InstallChoice::Expired);
    assert!(said(&f).is_empty(), "the card of a newer version is open");

    f.rt.store()
        .write(|tx| {
            crate::cards::finish_attempt(tx, newer.kind, &newer.card, "withdrawn", None, 1000)
        })
        .unwrap();
    answer(&f, &newer, InstallChoice::Declined);
    assert!(said(&f).is_empty(), "withdrawn");
}

#[test]
fn an_answer_that_prefrontal_cannot_read_about_is_not_told_later() {
    let f = computer();
    f.source.reads_owner_cards.store(false, Ordering::Relaxed);
    let attempt = file(&f, &own(&f, 1), json!({"scope":"head"}));
    answer(&f, &attempt, InstallChoice::Declined);
    f.source.reads_owner_cards.store(true, Ordering::Relaxed);
    answer(&f, &attempt, InstallChoice::Declined);
    assert!(said(&f).is_empty());
}

#[test]
fn an_expired_card_is_told_only_if_nobody_asks_again() {
    for came_along in [false, true] {
        let f = computer();
        let attempt = file(&f, &own_with_key(&f), json!({"scope":"head"}));
        if came_along {
            exec(
                &f,
                &format!(
                    r#"INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
                       SELECT flow_id,'{AGENT}','{CUT}',1,code_hash,'{{"state":"enabled"}}',1000 FROM installs"#
                ),
            );
        }
        answer(&f, &attempt, InstallChoice::Expired);
        assert!(said(&f).is_empty(), "a new card follows");

        // The vault says that the key is gone.
        let next = match f.rt.install_filing(InstallKind::Flow, NOTES, 1).unwrap() {
            Filing::Send(next) => next,
            other => panic!("{other:?}"),
        };
        let next = f.rt.claim_flow_card_renewal(&next, PROVIDER).unwrap();
        let next = next.unwrap();
        for _ in 0..2 {
            f.rt.end_flow_card_renewal(&next, "not_found").unwrap();
        }
        f.rt.recover_unprepared_install_attempts().unwrap();
        if came_along {
            assert!(said(&f).is_empty(), "the version is submitted again");
        } else {
            assert_eq!(said(&f), ["card_ended"]);
        }
    }
}

/// Only the card of a version that came with a move can be answered while its
/// agent leaves again. Every other open card keeps the agent here.
#[test]
fn an_answer_during_a_move_is_told_once_the_agent_stays_here() {
    for (end, messages) in [
        ("given up", vec!["approved"]),
        ("archived", vec!["approved"]),
        ("moved away", Vec::new()),
    ] {
        let f = computer();
        arrived(&f, NOTES, Some("Deploy notes"));
        let attempt = file(&f, &own(&f, 1), json!({"agent_id":AGENT}));
        exec(
            &f,
            &format!(
                "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES ('{AGENT}','frozen','next',1)"
            ),
        );
        answer(&f, &attempt, InstallChoice::Approved);
        assert!(said(&f).is_empty(), "{end}");

        let woken = || {
            std::pin::pin!(f.rt.store().overview_changes().outbox_changed())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        };
        woken();
        assert!(!woken());
        match end {
            "given up" => {
                exec(&f, "DELETE FROM agent_move_holds WHERE cut_id='next'");
                f.rt.agent_move_changed();
            }
            "archived" => {
                f.rt.archive_agent(AGENT, "next", "archive", |_, _| Ok(()))
                    .unwrap();
            }
            _ => {
                f.rt.release_agent(AGENT, "next", "away", |_, _| Ok(()))
                    .unwrap();
            }
        }
        assert!(woken(), "{end}: the publisher looks again");
        assert_eq!(said(&f), messages, "{end}");
    }
}
