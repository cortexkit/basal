use rusqlite::params;

use super::{owner_notices::restart, *};
use crate::agent_move::{
    self,
    waiting::{
        CANT_RUN_HERE, CARD_ENDED, NOT_READY, OTHER_CODE, PACKAGE_MISSING, Reason,
        SETTINGS_DONT_FIT,
    },
};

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
    crate::owner_cards::samples::check("waiting-after-move.json", &bodies[0]);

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
                    crate::owner_cards::UNSENT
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
