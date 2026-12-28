//! What Basal does by itself for the flows that came with a moved agent: it asks
//! for the approval of those that the agent wrote, lets instances of templates go
//! on, and says why a flow still waits.

use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use basal_core::agent_move::waiting::{CARD_ENDED, Due};
use basal_host::CardDecision;
use basal_host::install_settings::{InstallMode, InstallSettings};

use super::*;
use crate::ops::moved_flows::Looks;

const HOUR: i64 = 3_600_000;

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A flow that reports only to its own agent, as the approval settings can
/// approve it. An hourly one owes a run after a move; one that waits for events
/// needs no worker for the dry run on its card.
fn own_manifest(id: &str, trigger: Value) -> Value {
    json!({"id":id,"version":1,"purpose":"Watch over the queue",
        "explanation":"Exercises a moved flow for a test, without other effects.",
        "trigger":trigger,"audience":{"kind":"agent","id":AGENT},
        "sinks":[{"agent":"$audience","digest_max":"piggyback"}]})
}

fn hourly() -> Value {
    json!({"schedule":{"interval":"1h"}})
}

fn on_review() -> Value {
    json!({"events":[{"module":"plexus","name":"pull_request_review","version":1}]})
}

/// Installs `manifest` for the agent on `on` and approves it there.
fn wrote(on: &Computer, manifest: &Value) {
    let id = manifest["id"].as_str().unwrap();
    let installed = on
        .module
        .rt
        .install_for_owner(&InstallRequest {
            script: format!("return '{id}';"),
            author: AGENT.into(),
            loop_override: false,
            manifest: manifest.to_string(),
        })
        .unwrap();
    on.module
        .rt
        .approve(id, 1, &installed.code_hash, "source-card")
        .unwrap();
}

/// Moves the agent from `a` to `b`, and `a` gives its flows up.
fn moved(door: &FakeDoor, a: &Computer, b: &Computer, cut: &str) {
    move_agent(door, a, b, cut);
    a.sample("source", "agent_data.release", cut).unwrap();
}

fn two(tag: &str) -> (Arc<FakeDoor>, Computer, Computer) {
    let door = FakeDoor::new();
    let a = Computer::new(&format!("{tag}-a"), &door);
    let b = Computer::new(&format!("{tag}-b"), &door);
    (door, a, b)
}

fn settings(on: &Computer, own: InstallMode) {
    on.module.install_settings.apply(InstallSettings {
        self_install: Some(own),
        ..InstallSettings::default()
    });
}

/// The waiting flows with the code of the reason, in the order of their ids.
fn reasons(on: &Computer) -> Vec<String> {
    let mut all: Vec<_> = on
        .module
        .rt
        .waiting_after_move()
        .unwrap()
        .into_iter()
        .map(|moved| format!("{}:{}", moved.flow_id, moved.reason.code))
        .collect();
    all.sort();
    all
}

/// Waits until a card about `id` waits for the person, and approves it.
fn approved_by_card(on: &Computer, id: &str) {
    let waits = format!("{id}:waits_for_card");
    wait_for("the card is filed", || reasons(on) == [waits.as_str()]);
    let cards = on.consent.cards();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].flow_id, id);
    assert!(
        on.consent
            .decide(&cards[0].card_id, CardDecision::Approve, "operator")
    );
    assert!(reasons(on).is_empty());
    assert_eq!(flow_state(on, id), "enabled:-:1");
}

fn flow_state(on: &Computer, id: &str) -> String {
    on.sql(&format!(
        "SELECT state||':'||COALESCE(disabled_by,'-')||':'||COALESCE(approved_version,'-') FROM flows WHERE flow_id='{id}'"
    ))
    .remove(0)
}

fn listed(on: &Computer, id: &str) -> Value {
    let reply = on
        .module
        .handle(&on.agent(), "flow.list", json!({"flow_ids":[id]}))
        .unwrap();
    reply["flows"][0].clone()
}

/// `disabled` of the flow `id` in the reads of the apps: the overview and the
/// details.
fn shown_disabled(on: &Computer, id: &str) -> [Value; 2] {
    let read =
        |method: &str, params: Value| on.module.handle(&Caller::Operator, method, params).unwrap();
    let overview = read("flow.overview", json!({}));
    let rows = overview["flows"].as_array().unwrap();
    let row = rows.iter().find(|row| row["flow_id"] == id).unwrap();
    [
        row["disabled"].clone(),
        read("flow.details", json!({"flow_id":id}))["disabled"].clone(),
    ]
}

#[test]
fn a_moved_flow_goes_on_by_itself_where_the_settings_allow_it() {
    let (door, a, b) = two("own-allowed");
    wrote(&a, &own_manifest("own-hourly", hourly()));
    wrote(&a, &own_manifest("own-paused", hourly()));
    a.module
        .handle(
            &Caller::Operator,
            "flow.disable",
            json!({"flow_id":"own-paused","reason":"too loud"}),
        )
        .unwrap();
    settings(&b, InstallMode::Allow);
    moved(&door, &a, &b, CUT);
    b.module.rt.config().clock.advance(10 * HOUR + HOUR / 2);
    let pass = b.module.engine.pass().unwrap();
    wait_for("both flows are approved", || reasons(&b).is_empty());

    assert_eq!(flow_state(&b, "own-hourly"), "enabled:-:1");
    assert_eq!(
        flow_state(&b, "own-paused"),
        "disabled:operator:operator:1",
        "the person's own stop came along"
    );
    assert_eq!(
        b.sql("SELECT approval_kind||':'||approval_rule FROM installs ORDER BY flow_id"),
        ["policy:self", "policy:self"]
    );
    assert!(b.consent.cards().is_empty());
    // The engine wakes the approval worker before it ticks the scheduler.
    // Whichever tick first sees approval must admit the one catch-up run.
    let runs = b.module.rt.scheduler().unwrap().tick().unwrap();
    let mut admitted = runs.new_runs();
    admitted.extend(pass.admitted.iter().map(String::as_str));
    assert_eq!(admitted.len(), 1);
    assert_eq!(b.module.rt.run(admitted[0]).unwrap().flow_id, "own-hourly");
}

/// Released builds neither asked for this computer's approval nor told anybody. The
/// update that does so can come weeks after the move.
#[test]
fn a_moved_flow_that_waited_for_weeks_goes_on_from_the_start_that_asks() {
    let (door, a, b) = two("own-weeks");
    wrote(&a, &own_manifest("own-hourly", hourly()));
    settings(&b, InstallMode::Allow);
    moved(&door, &a, &b, CUT);
    b.exec(
        "UPDATE agent_move_pending SET checked_at=1,last_check='not approved here',retry_at=NULL",
    );
    b.module
        .rt
        .config()
        .clock
        .advance(20 * 24 * HOUR + HOUR / 2);
    // What every start does.
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    let pass = b.module.engine.pass().unwrap();
    assert!(pass.admitted.is_empty(), "no catch-up during approval");
    wait_for("the flow is approved", || reasons(&b).is_empty());
    assert_eq!(flow_state(&b, "own-hourly"), "enabled:-:1");
    let runs = || {
        let tick = b.module.rt.scheduler().unwrap().tick().unwrap();
        tick.new_runs().len()
    };
    assert_eq!(runs(), 0, "nothing is made up for");
    b.module.rt.config().clock.advance(HOUR);
    assert_eq!(runs(), 1);
}

#[test]
fn a_moved_flow_is_asked_about_once_in_the_name_of_its_fonso() {
    let (door, a, b) = two("own-asked");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    let untold = || b.module.rt.untold_arrivals().unwrap();
    assert_eq!(reasons(&b), ["own-review:not_checked"]);
    assert!(untold().is_empty(), "nobody has looked at it yet");
    b.module.engine.pass().unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    let arrivals = untold();
    assert_eq!(arrivals.len(), 1);
    assert_eq!(arrivals[0].id, CUT);
    assert_eq!(arrivals[0].waiting.len(), 1);

    let cards = b.consent.cards();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].fields["author"], AGENT);
    let request: Value =
        serde_json::from_str(&b.sql("SELECT request FROM install_cards").remove(0)).unwrap();
    assert_eq!(request["flow_install"]["author"], json!({"agent_id":AGENT}));
    let facts = request["facts"].as_array().unwrap();
    assert!(facts.contains(&json!({"label":"Author","value":"Moved agent"})));
    assert!(facts.contains(&json!({"label":"Came with a move",
        "value":"This automation ran on another computer. Approving it lets it run here too."})));

    // The Fonso reads the same reason in the list and when it tries to help.
    let why = "It came along when its Fonso moved here and doesn't run yet, because its approval card has no answer yet. The person finds the card under Approvals.";
    assert_eq!(listed(&b, "own-review")["disabled"]["reason"], why);
    assert_eq!(listed(&b, "own-review")["disabled"]["by"], "move");
    // Older apps use the reason. The code tells newer apps whether the person
    // still has to answer or the vault has yet to confirm a key.
    let waits = json!({"by":"move","code":"waits_for_card","reason":"moved_pending_approval",
        "causes":[{"code":"waiting_for_card","group":"wait"}]});
    assert_eq!(shown_disabled(&b, "own-review"), [waits.clone(), waits]);
    let refused = b
        .module
        .handle(&b.agent(), "flow.enable", json!({"flow_id":"own-review"}))
        .unwrap_err();
    assert_eq!(refused.code, "not_permitted");
    assert_eq!(
        refused.message,
        format!(
            "own-review can't be switched on yet. {} (WaitsAfterMove).",
            why.trim_end_matches('.')
        )
    );

    // The person says no. Neither a start nor later settings ask again.
    assert!(
        b.consent
            .decide(&cards[0].card_id, CardDecision::Reject, "operator")
    );
    assert_eq!(reasons(&b), ["own-review:declined"]);
    // Nothing waits for the person now, so the apps get the sentence.
    let declined = json!({"by":"move","code":"declined","reason":"It came along when its Fonso moved here and doesn't run yet, because you declined its approval. If you want it after all, ask its Fonso to install a new version of it.",
        "causes":[{"code":"approval_declined","group":"permission"}]});
    assert_eq!(
        shown_disabled(&b, "own-review"),
        [declined.clone(), declined]
    );
    settings(&b, InstallMode::Allow);
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    b.module.engine.pass().unwrap();
    assert_eq!(b.module.rt.waiting_after_move().unwrap()[0].due, Due::Never);
    assert_eq!(flow_state(&b, "own-review"), "disabled:move:-");
    assert_eq!(b.consent.raise_count(&cards[0].card_id), 1);
}

#[test]
fn a_moved_flow_is_asked_about_again_when_approvals_was_not_there() {
    let (door, a, b) = two("own-retry");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    b.consent.set_unavailable(true);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the first try failed", || {
        reasons(&b) == ["own-review:not_ready"]
    });
    b.consent.set_unavailable(false);
    wait_for("the card is filed after a pause", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    assert!(b.consent.decide(
        &b.consent.cards()[0].card_id,
        CardDecision::Approve,
        "operator"
    ));
    assert_eq!(flow_state(&b, "own-review"), "enabled:-:1");
    assert!(reasons(&b).is_empty());
}

#[test]
fn a_moved_flow_whose_folder_is_missing_says_so_and_goes_on_once_it_is_there() {
    let (door, a, b) = two("own-folder");
    let folder = std::fs::canonicalize(&a.dir).unwrap().join("notes");
    std::fs::create_dir(&folder).unwrap();
    // Windows writes a canonical path in a form that manifests don't take.
    let root = folder.to_str().unwrap().trim_start_matches(r"\\?\");
    let mut manifest = own_manifest("own-notes", hourly());
    manifest["fs"] = json!({"read":[root]});
    wrote(&a, &manifest);
    settings(&b, InstallMode::Allow);
    moved(&door, &a, &b, CUT);
    std::fs::remove_dir(&folder).unwrap();
    b.module.engine.pass().unwrap();
    wait_for("the missing folder is found", || {
        reasons(&b) == ["own-notes:cant_run_here"]
    });
    let why = listed(&b, "own-notes")["disabled"]["reason"]
        .as_str()
        .unwrap()
        .to_owned();
    let expected =
        format!("on this computer: fs.read names the folder {root}, which does not exist. Once");
    assert!(why.contains(&expected), "{why}");
    assert!(b.consent.cards().is_empty());

    // The settings can't waive the card of a flow that reads files.
    std::fs::create_dir(&folder).unwrap();
    approved_by_card(&b, "own-notes");
}

/// A module that isn't there can be on its way, so nothing is wrong with the flow.
/// If everything appears within minutes, the Fonso has nothing to do and hears
/// nothing.
#[test]
fn a_moved_flow_names_the_module_that_is_missing_and_goes_on_once_it_is_there() {
    let (door, a, b) = two("own-module");
    b.host.provide_core_capability(READS_CARDS);
    let mut asks = own_manifest("own-asks", hourly());
    asks["ops"] = json!([{"module":"plexus","op":"pr.get"}]);
    wrote(&a, &asks);
    wrote(&a, &own_manifest("own-review", on_review()));
    let folder = std::fs::canonicalize(&a.dir).unwrap().join("notes");
    std::fs::create_dir(&folder).unwrap();
    // Windows writes a canonical path in a form that manifests don't take.
    let mut notes = own_manifest("own-notes", hourly());
    notes["fs"] = json!({"read":[folder.to_str().unwrap().trim_start_matches(r"\\?\")]});
    wrote(&a, &notes);
    std::fs::remove_dir(&folder).unwrap();

    settings(&b, InstallMode::Allow);
    b.catalog.set_module_missing("plexus", true);
    b.catalog.name_module("plexus", "Service Connections");
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("all three were looked at", || {
        reasons(&b)
            == [
                "own-asks:not_ready",
                "own-notes:cant_run_here",
                "own-review:not_ready",
            ]
            && ["own-asks", "own-review"].iter().all(|id| {
                listed(&b, id)["disabled"]["reason"]
                    == "It came along when its Fonso moved here and doesn't run yet, because the module Service Connections isn't running on this computer. If it isn't installed here, it has to be; then this automation starts by itself."
            })
    });
    let waiting = b.module.rt.waiting_after_move().unwrap();
    for id in ["own-asks", "own-review"] {
        let reason = &waiting.iter().find(|row| row.flow_id == id).unwrap().reason;
        assert_eq!(
            serde_json::to_value(reason).unwrap(),
            json!({"code":"not_ready","module":"Service Connections"})
        );
        for disabled in shown_disabled(&b, id) {
            assert_eq!(
                disabled["causes"],
                json!([{"code":"module_not_running","group":"wait","values":{"module":{"id":"plexus"}}}])
            );
        }
    }

    b.catalog.set_module_missing("plexus", false);
    wait_for("two are approved by the settings", || {
        reasons(&b) == ["own-notes:cant_run_here"]
    });
    assert!(b.consent.cards().is_empty());
    assert!(messages(&b).is_empty());
    // The settings can't waive the card of a flow that reads files, so the Fonso
    // hears about this one.
    std::fs::create_dir(&folder).unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-notes:waits_for_card"]
    });
    wait_for("the message is queued", || !messages(&b).is_empty());
    let told = messages(&b);
    assert_eq!(told.len(), 1);
    assert_eq!(
        told[0]["flows"],
        json!([{"flow_id":"own-notes","title":"own-notes","reason":"waits_for_card"}])
    );
    approved_by_card(&b, "own-notes");
}

#[test]
fn a_flow_that_the_person_removed_before_the_move_is_not_asked_about() {
    let (door, a, b) = two("own-removed");
    wrote(&a, &own_manifest("own-review", on_review()));
    wrote(&a, &own_manifest("own-unwanted", on_review()));
    a.module
        .handle(
            &Caller::Operator,
            "flow.uninstall",
            json!({"flow_id":"own-unwanted"}),
        )
        .unwrap();
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the other flow's card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    assert_eq!(b.sql("SELECT flow_id FROM install_cards"), ["own-review"]);
}

#[test]
fn a_fonso_moves_on_while_its_card_is_open_and_the_next_computer_asks_itself() {
    let (door, a, b) = two("own-onward");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&a, InstallMode::Ask);
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });

    // Nobody answered the card that Basal filed by itself. It must not keep the
    // Fonso from going back.
    moved(&door, &b, &a, BACK);
    assert_eq!(b.sql("SELECT state FROM install_cards"), ["stale"]);
    assert_eq!(
        b.sql("SELECT CAST(COUNT(*) AS TEXT) FROM decision_withdrawals"),
        ["1"]
    );
    a.module.engine.pass().unwrap();
    wait_for("the first computer asks", || {
        reasons(&a) == ["own-review:waits_for_card"]
    });
    assert!(a.consent.decide(
        &a.consent.cards()[0].card_id,
        CardDecision::Approve,
        "operator"
    ));
    assert_eq!(flow_state(&a, "own-review"), "enabled:-:1");
}

#[test]
fn a_frozen_fonso_is_left_alone_until_its_move_is_given_up() {
    let (door, a, b) = two("own-frozen");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.sample("source", "agent_data.prepare", BACK).unwrap();
    b.module.engine.pass().unwrap();
    assert_eq!(b.module.rt.waiting_after_move().unwrap()[0].due, Due::Never);
    b.sample("source-abort", "agent_data.abort", BACK).unwrap();
    b.module.engine.pass().unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
}

#[test]
fn a_moved_flow_waits_for_the_approval_settings_before_it_asks() {
    let (door, a, b) = two("own-settings");
    wrote(&a, &own_manifest("own-review", on_review()));
    moved(&door, &a, &b, CUT);
    // Basal starts before the daemon has told it the settings.
    b.module.engine.pass().unwrap();
    wait_for("the settings are missed", || {
        reasons(&b) == ["own-review:not_ready"]
    });
    assert!(b.consent.cards().is_empty());
    settings(&b, InstallMode::Allow);
    wait_for("the flow is approved", || reasons(&b).is_empty());
    assert!(b.consent.cards().is_empty());
    assert_eq!(flow_state(&b, "own-review"), "enabled:-:1");
}

/// Builds that never asked for an approval by themselves left the flow with a
/// plain sentence in `last_check` and nothing that would look at it again.
#[test]
fn a_start_asks_about_a_flow_that_an_earlier_build_left_waiting() {
    let (door, a, b) = two("own-left");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.exec(
        "UPDATE agent_move_pending SET checked_at=1,last_check='not approved here',retry_at=NULL",
    );
    // What every start does.
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    b.module.engine.pass().unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
}

// Match the row written by core's retirement transaction. The attempt and
// its identity stay on the card even though its provider is detached.
fn retire_moved_card(on: &Computer) {
    on.exec(
        "UPDATE installs SET install_id='0123456789abcdef0123456789abcdef' WHERE flow_id='own-review';
         UPDATE install_cards SET state='refused', decided_by='basal', decided_at=1000000,
           rejected_reason='backup_restored', provider=NULL, request=NULL, statements=NULL,
           statements_expires_at_ms=NULL, disposition=NULL, retry_at=NULL, retry_failures=NULL,
           checked_at=NULL, send_result=CASE WHEN sending=1 THEN 'unknown' ELSE send_result END,
           sending=0 WHERE flow_id='own-review' AND version=1 AND state='pending'",
    );
}

#[test]
fn a_retired_moved_flow_waits_for_an_explicit_install() {
    let (door, a, b) = two("own-restored");
    let manifest = own_manifest("own-review", on_review());
    wrote(&a, &manifest);
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the card was filed before backup", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    let card_id = b.consent.cards()[0].card_id.clone();
    let old_id = b.sql("SELECT install_id FROM install_cards");
    retire_moved_card(&b);

    let check = |on: &Computer| {
        let waiting = on.module.rt.waiting_after_move().unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].reason.code, CARD_ENDED);
        assert_eq!(waiting[0].due, Due::Never);
        assert_eq!(flow_state(on, "own-review"), "disabled:move:-");
        assert_eq!(
            on.sql("SELECT state||':'||attempt FROM install_cards"),
            ["refused:1"]
        );
        assert_eq!(on.sql("SELECT install_id FROM install_cards"), old_id);
        assert_eq!(on.consent.raise_count(&card_id), 1);
    };

    // A previous look would ordinarily be retried, even without an engine
    // recheck. Run a pass directly so an assertion cannot outrun the worker.
    b.exec("UPDATE agent_move_pending SET checked_at=1,retry_at=NULL");
    pass(&b, TEN_MINUTES);
    check(&b);

    settings(&b, InstallMode::Allow);
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    b.module.engine.pass().unwrap();
    pass(&b, TEN_MINUTES);
    check(&b);

    b.sample("source", "agent_data.prepare", BACK).unwrap();
    b.sample("source-abort", "agent_data.abort", BACK).unwrap();
    b.module.engine.pass().unwrap();
    pass(&b, TEN_MINUTES);
    check(&b);

    let b = b.restart(&door);
    settings(&b, InstallMode::Allow);
    b.module.engine.pass().unwrap();
    pass(&b, TEN_MINUTES);
    check(&b);

    settings(&b, InstallMode::Ask);
    let reply = b
        .module
        .handle(
            &b.agent(),
            "flow.install",
            json!({"script":"return 'own-review';","manifest":manifest.to_string()}),
        )
        .unwrap();
    assert_eq!(reply["attempt"], 2, "{reply}");
    assert_eq!(reasons(&b), ["own-review:waits_for_card"]);
    assert_ne!(b.sql("SELECT install_id FROM install_cards"), old_id);
    assert_eq!(b.consent.raise_count(&card_id), 2);
}

#[test]
fn a_retired_moved_flow_is_looked_at_on_a_new_arrival_of_the_same_version() {
    let (door, a, b) = two("own-restored-arrival");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&a, InstallMode::Ask);
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the card was filed before backup", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    retire_moved_card(&b);

    moved(&door, &b, &a, BACK);
    a.module.engine.pass().unwrap();
    approved_by_card(&a, "own-review");
    assert_eq!(
        b.sql("SELECT rejected_reason FROM install_cards"),
        ["backup_restored"]
    );

    moved(&door, &a, &b, ABORTED);
    assert!(b.sql("SELECT state FROM install_cards").is_empty());
    let waiting = b.module.rt.waiting_after_move().unwrap();
    assert_eq!(waiting[0].version, 1);
    assert_eq!(waiting[0].arrival, ABORTED);
    b.module.engine.pass().unwrap();
    wait_for("the new arrival is submitted", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
}

const READS_CARDS: &str = "flow-owner-cards/v1";
const TEN_MINUTES: Duration = Duration::from_secs(600);

/// The messages to the Fonso, sent or not.
fn messages(on: &Computer) -> Vec<Value> {
    on.sql("SELECT body FROM outbox WHERE kind='flow.owner_cards' ORDER BY seq")
        .iter()
        .map(|body| serde_json::from_str(body).unwrap())
        .collect()
}

/// One pass of a worker that has just started and holds a message back for
/// `wait`. Returns when it would go on.
fn pass(on: &Computer, wait: Duration) -> Option<Instant> {
    Looks::new(wait).pass(&on.module.install_filer, &AtomicBool::new(false))
}

#[test]
fn a_fonso_gets_one_message_about_what_waits_after_its_move() {
    let (door, a, b) = two("own-told");
    b.host.provide_core_capability(READS_CARDS);
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the message is queued", || !messages(&b).is_empty());
    let told = messages(&b);
    assert_eq!(told.len(), 1);
    assert_eq!(
        told[0]["notice_id"],
        format!("{AGENT}:{CUT}:waiting_after_move")
    );
    assert_eq!(
        told[0]["flows"],
        json!([{"flow_id":"own-review","title":"own-review","reason":"waits_for_card"}])
    );

    // The person's answer gets its own notice, not another waiting summary.
    assert!(b.consent.decide(
        &b.consent.cards()[0].card_id,
        CardDecision::Reject,
        "operator"
    ));
    b.module.rt.recheck_moved_flows(None, None).unwrap();
    b.module.engine.pass().unwrap();
    pass(&b, Duration::ZERO);
    let messages = messages(&b);
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0], told[0]);
    assert_eq!(messages[1]["kind"], "declined");
    assert_eq!(messages[1]["agent_id"], AGENT);
    assert_eq!(
        messages[1]["flows"],
        json!([{"flow_id":"own-review","title":"own-review"}])
    );
}

#[test]
fn a_message_is_held_back_while_a_flow_may_still_go_on_by_itself() {
    let (door, a, b) = two("own-patient");
    b.host.provide_core_capability(READS_CARDS);
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    b.consent.set_unavailable(true);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the first try failed", || {
        reasons(&b) == ["own-review:not_ready"]
    });
    assert!(pass(&b, TEN_MINUTES).is_some());
    assert!(messages(&b).is_empty());
    // The time is over, and it still waits.
    pass(&b, Duration::ZERO);
    let told = messages(&b);
    assert_eq!(told.len(), 1);
    assert_eq!(told[0]["flows"][0]["reason"], "not_ready");
}

/// A look can end without a result although the flow still waits, for example
/// because its code is gone from the store. The Fonso hears of the others anyway.
#[test]
fn a_flow_without_a_result_does_not_keep_back_the_message() {
    let (door, a, b) = two("own-no-result");
    b.host.provide_core_capability(READS_CARDS);
    wrote(&a, &own_manifest("own-lost", on_review()));
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.exec("UPDATE installs SET code_hash=zeroblob(32) WHERE flow_id='own-lost'");
    b.module.engine.pass().unwrap();
    wait_for("both were looked at", || {
        b.module.rt.untold_arrivals().unwrap().len() == 1
            && reasons(&b) == ["own-lost:not_ready", "own-review:waits_for_card"]
    });
    pass(&b, Duration::ZERO);
    assert_eq!(messages(&b)[0]["flows"].as_array().unwrap().len(), 2);
}

#[test]
fn a_message_waits_a_while_for_a_prefrontal_that_can_read_it() {
    let (door, a, b) = two("own-unread");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    let now = Instant::now();
    let next = pass(&b, TEN_MINUTES).unwrap();
    assert!(next >= now + TEN_MINUTES, "nothing else is left to do");
    assert!(messages(&b).is_empty());
    b.host.provide_core_capability(READS_CARDS);
    assert_eq!(pass(&b, TEN_MINUTES), None);
    assert_eq!(messages(&b).len(), 1);
}

/// The person updates Basal first and prefrontal later. The daemon's new list of
/// modules wakes the worker, however long it would have slept.
#[test]
fn a_message_goes_out_when_prefrontal_is_updated_later() {
    let (door, a, b) = two("own-later");
    wrote(&a, &own_manifest("own-review", on_review()));
    settings(&b, InstallMode::Ask);
    moved(&door, &a, &b, CUT);
    b.module.engine.pass().unwrap();
    wait_for("the card is filed", || {
        reasons(&b) == ["own-review:waits_for_card"]
    });
    // The ten minutes are over, and nobody can read the message.
    let next = pass(&b, Duration::ZERO).unwrap();
    assert!(next > Instant::now() + TEN_MINUTES, "it stays untold");
    // The wake for a change of the list can come before the change can be read.
    assert!(
        next <= Instant::now() + Duration::from_secs(60 * 60),
        "it looks again within an hour"
    );
    assert!(messages(&b).is_empty());
    assert_eq!(b.module.rt.untold_arrivals().unwrap().len(), 1);

    b.host.provide_core_capability(READS_CARDS);
    wait_for("the message is queued", || messages(&b).len() == 1);
    assert_eq!(pass(&b, Duration::ZERO), None);
    assert_eq!(messages(&b).len(), 1);
}
