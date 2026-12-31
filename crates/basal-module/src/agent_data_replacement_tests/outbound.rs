use super::*;

pub(in super::super) fn stream_flows(door: &FakeDoor, cut: &str) -> agent_move::stream::Staged {
    let bytes = door.stream(&session_ref(AGENT, cut));
    for local in [
        MACHINE,
        "replacement.receipt",
        "replacement_stop:",
        "operator:replacement",
        "computer_replaced",
    ] {
        let needle = local.as_bytes();
        let found = bytes.windows(needle.len()).any(|part| part == needle);
        assert!(!found, "stream leaked {local}");
    }
    stream::decode(&bytes).unwrap()
}

fn assert_frame(staged: &stream::Staged, id: &str, actor: &str, reason: &str, at: i64) {
    let row = staged.of_kind("flow").find(|f| f["flow_id"] == id).unwrap();
    assert_eq!(row["state"], "disabled", "{id}");
    assert_eq!(row["schedule"]["state"], "disabled", "{id}");
    assert_eq!(row["disabled_by"], actor, "{id}");
    assert_eq!(row["disabled_reason"], reason, "{id}");
    assert_eq!(row["disabled_at"], at, "{id}");
}

fn visible_stop(on: &Computer, id: &str) -> Vec<String> {
    on.sql(&format!("SELECT json_array(state,disabled_by,disabled_reason,disabled_at) FROM flows WHERE flow_id='{id}'"))
}

fn assert_stop(on: &Computer, id: &str, actor: &str, reason: &str, at: i64) {
    assert_eq!(
        visible_stop(on, id),
        [json!(["disabled", actor, reason, at]).to_string()],
        "{id}"
    );
}

fn disable(on: &Computer, id: &str, actor: &str, reason: &str, at: i64) {
    on.exec(&format!("UPDATE flows SET state='disabled',disabled_by='{actor}',disabled_reason='{reason}',disabled_at={at} WHERE flow_id='{id}'"));
}

#[test]
fn restored_wait_reopens_its_prebackup_archive_and_travels_in_a_later_archive() {
    use basal_core::Store;
    use basal_core::restore_at_rest::{self, FinishDecision, Inputs};

    let door = FakeDoor::new();
    let source = Computer::new("restored-wait-archive-source", &door);
    let receiver = Computer::new("restored-wait-archive-receiver", &door);
    let hash = source.flow("f-key-pause");
    disable(&source, "f-key-pause", "basal", "grant_lost", 73);
    let refs = json!([{"ref_kind":REF_KIND,"ref":AGENT}]);
    let archive = |on: &Computer, cut: &str, reopen: &str| {
        let prepared = on.sample("source", "agent_data.prepare", cut).unwrap();
        on.sample("source", "agent_data.export", cut).unwrap();
        seal(&door, cut, &prepared);
        on.call(
            "agent_data.release",
            json!({"refs":refs,"cutId":cut,"archive":"fedcba9876543210fedcba9876543210"}),
        )
        .unwrap();
        seal(&door, reopen, &prepared);
    };
    let activate = |on: &Computer, cut: &str, reopen: &str| {
        for op in [Op::Import, Op::Activate] {
            on.call(
                op.method(),
                json!({"refs":refs,"cutId":reopen,"sourceCutId":cut}),
            )
            .unwrap();
        }
    };
    archive(&source, CUT, BACK);
    let source = source.restart_with(&door, true, None, |dir| {
        std::fs::remove_dir_all(dir.join("run-log")).unwrap();
        let path = dir.join("store.db");
        let staged = Store::open(&path, Durability::throwaway()).unwrap();
        let inputs = Inputs {
            run_id: "restored-archive",
            this_computer: false,
            restored_at_ms: 999_998,
            read_at_ms: 999_999,
        };
        restore_at_rest::prepare(&staged, inputs).unwrap();
        drop(staged);
        let held = Store::open_serving(&path, Durability::throwaway()).unwrap();
        restore_at_rest::finish(&held, inputs.run_id, FinishDecision::NoReview).unwrap();
    });
    // The release takes over the pause, so only a person's Resume ends it.
    let paused_at: i64 = source
        .sql("SELECT CAST(disabled_at AS TEXT) FROM flows WHERE flow_id='f-key-pause'")[0]
        .parse()
        .unwrap();
    let assert_wait = |on: &Computer| {
        assert_eq!(
            on.sql("SELECT flow_id||':'||version FROM restored_customs WHERE install_id IS NULL"),
            ["f-key-pause:1"]
        );
        assert!(on.sql("SELECT card_id FROM install_cards").is_empty());
        assert!(on.sql("SELECT CAST(approved_version AS TEXT) FROM flows WHERE approved_version IS NOT NULL").is_empty());
        assert_stop(on, "f-key-pause", "operator:restore", "restored", paused_at);
    };
    assert_wait(&source);
    activate(&source, CUT, BACK);
    assert_wait(&source);

    const AGAIN: &str = "dddddddddddddddddddddddddddddddd";
    const REOPEN_AGAIN: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    archive(&source, AGAIN, REOPEN_AGAIN);
    assert_wait(&source);
    assert_frame(
        &stream_flows(&door, AGAIN),
        "f-key-pause",
        "operator:restore",
        "restored",
        paused_at,
    );

    activate(&receiver, AGAIN, REOPEN_AGAIN);
    assert!(
        receiver
            .sql("SELECT flow_id FROM restored_customs")
            .is_empty()
    );
    assert_eq!(receiver.sql("SELECT disabled_by FROM flows"), ["move"]);
    assert_eq!(receiver.sql("SELECT state FROM schedules"), ["disabled"]);
    receiver
        .module
        .rt
        .approve("f-key-pause", 1, &hash, "receiver-card")
        .unwrap();
    assert_stop(
        &receiver,
        "f-key-pause",
        "operator:restore",
        "restored",
        paused_at,
    );
    assert_eq!(receiver.sql("SELECT state FROM schedules"), ["disabled"]);

    let source = source.restart(&door);
    activate(&source, AGAIN, REOPEN_AGAIN);
    assert_wait(&source);
}

#[test]
fn a_frozen_cut_reencodes_stopped_copies_as_ordinary_pauses_and_keeps_a_persons_stop() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-frozen-source", &door);
    let receiver = Computer::new("replacement-frozen-receiver", &door);
    let cases = [
        ("f-enabled", None),
        ("f-restore", Some(("operator:restore", "restored"))),
        ("f-persona", Some(("persona-off", "persona_off"))),
        ("f-grant", Some(("core", "grant_lost"))),
        ("f-fonso", Some(("agent:agent_0123456789abcdef", "paused"))),
        ("f-person", Some(("operator:local", "leave this off"))),
    ];
    let hashes = cases.map(|(id, stop)| {
        let hash = source.flow(id);
        if let Some((actor, reason)) = stop {
            disable(&source, id, actor, reason, 7);
        }
        hash
    });
    // The restart falls between the freeze and the checkpoint naming the bytes.
    source
        .module
        .rt
        .store()
        .write(|tx| {
            agent_move::freeze(tx, AGENT, CUT, 8)?.unwrap();
            Ok(())
        })
        .unwrap();
    assert!(source.sql("SELECT step FROM agent_move_cuts").is_empty());
    let source = source.reopen(&door, &decision());
    assert_eq!(source.sql("SELECT kind FROM agent_move_holds"), ["frozen"]);
    seal_move_from(&door, &source, CUT);
    receiver
        .sample("receiver", "agent_data.import", CUT)
        .unwrap();
    receiver
        .sample("receiver", "agent_data.activate", CUT)
        .unwrap();
    let staged = stream_flows(&door, CUT);
    let now = source.module.rt.config().clock.now_ms();

    assert_eq!(
        receiver.sql("SELECT flow_id FROM flows WHERE approved_version IS NOT NULL"),
        Vec::<String>::new()
    );
    assert_eq!(
        receiver
            .sql("SELECT flow_id FROM agent_move_pending ORDER BY flow_id")
            .len(),
        cases.len()
    );
    assert!(
        receiver
            .sql("SELECT key FROM meta WHERE key LIKE 'replacement%' ")
            .is_empty()
    );
    for ((id, _), hash) in cases.into_iter().zip(hashes) {
        let (actor, reason, at) = if id == "f-person" {
            ("operator:local", "leave this off", 7)
        } else {
            ("operator:operator", "paused", now)
        };
        assert_frame(&staged, id, actor, reason, at);
        receiver
            .module
            .rt
            .approve(id, 1, &hash, "receiver-card")
            .unwrap();
        assert_stop(&receiver, id, actor, reason, at);
    }
    assert_eq!(
        receiver.sql("SELECT state FROM schedules ORDER BY flow_id"),
        ["disabled"; 6]
    );
}

#[test]
fn a_sealed_checkpoint_survives_replacement_and_abort_keeps_the_local_stop() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-sealed-source", &door);
    source.flow("f-alpha");
    // Lose the upload before its reply so retry must actually open the payload.
    door.fail_next("session.admit");
    assert_eq!(
        code(source.sample("source-abort", "agent_data.prepare", CUT)),
        RefusalCode::Unavailable
    );
    let payload = source.module.agent_data.staging(CUT).join("payload");
    let bytes = std::fs::read(&payload).unwrap();
    assert_eq!(
        stream::decode(&bytes)
            .unwrap()
            .of_kind("flow")
            .next()
            .unwrap()["state"],
        "enabled"
    );
    let digest = hex(&Sha256::digest(&bytes));
    assert_eq!(
        source.sql("SELECT digest FROM agent_move_cuts WHERE step='prepared'"),
        [digest.as_str()]
    );

    let source = source.reopen(&door, &decision());
    assert_eq!(std::fs::read(&payload).unwrap(), bytes);
    let prepared = source
        .sample("source-abort", "agent_data.prepare", CUT)
        .unwrap();
    assert_eq!(prepared["items"][0]["digest"], digest);
    source
        .sample("source-abort", "agent_data.export", CUT)
        .unwrap();
    assert_eq!(door.stream(&session_ref(AGENT, CUT)), bytes);
    assert_eq!(source.sql("SELECT digest FROM agent_move_cuts"), [digest]);
    source
        .sample("source-abort", "agent_data.abort", CUT)
        .unwrap();
    assert!(source.sql("SELECT kind FROM agent_move_holds").is_empty());
    assert_stop(
        &source,
        "f-alpha",
        "operator:replacement",
        "computer_replaced",
        source.module.rt.config().clock.now_ms(),
    );
    assert_eq!(source.sql("SELECT state FROM schedules"), ["disabled"]);
    assert_eq!(stopped_keys(&source), ["replacement_stop:f-alpha"]);
}

#[test]
fn waiting_copies_keep_the_right_stop_onward_and_at_local_approval() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-waiting-source", &door);
    let waiting = Computer::new("replacement-waiting-local", &door);
    let onward = Computer::new("replacement-waiting-onward", &door);
    let cases = [
        "f-saved-enabled",
        "f-saved-person",
        "f-saved-fonso",
        "f-live-person",
    ];
    let hashes = cases.map(|id| source.flow(id));
    let fonso = format!("agent:{AGENT}");
    disable(
        &source,
        "f-saved-person",
        "operator:source",
        "leave this off",
        11,
    );
    disable(&source, "f-saved-fonso", &fonso, "paused by Fonso", 12);
    move_agent(&door, &source, &waiting, CUT);
    assert_eq!(
        waiting.sql("SELECT flow_id FROM agent_move_pending").len(),
        cases.len()
    );
    disable(
        &waiting,
        "f-live-person",
        "operator:local",
        "stopped here",
        13,
    );
    let waiting = waiting.reopen(&door, &decision());
    let now = waiting.module.rt.config().clock.now_ms();
    move_agent(&door, &waiting, &onward, BACK);
    let staged = stream_flows(&door, BACK);
    waiting
        .sample("source-abort", "agent_data.abort", BACK)
        .unwrap();

    for (id, hash) in cases.into_iter().zip(hashes) {
        let exported = match id {
            "f-saved-person" => ("operator:source", "leave this off", 11),
            "f-live-person" => ("operator:local", "stopped here", 13),
            _ => ("operator:operator", "paused", now),
        };
        let local = match id {
            "f-saved-enabled" => ("operator:replacement", "computer_replaced", now),
            "f-saved-fonso" => (fonso.as_str(), "paused by Fonso", 12),
            _ => exported,
        };
        assert_frame(&staged, id, exported.0, exported.1, exported.2);
        onward
            .module
            .rt
            .approve(id, 1, &hash, "onward-card")
            .unwrap();
        assert_stop(&onward, id, exported.0, exported.1, exported.2);
        waiting
            .module
            .rt
            .approve(id, 1, &hash, "local-card")
            .unwrap();
        assert_stop(&waiting, id, local.0, local.1, local.2);
    }
    for on in [&waiting, &onward] {
        assert_eq!(
            on.sql("SELECT state FROM schedules ORDER BY flow_id"),
            ["disabled"; 4]
        );
        assert!(on.sql("SELECT flow_id FROM agent_move_pending").is_empty());
    }
    assert_eq!(stopped_keys(&waiting).len(), 4);
    assert!(stopped_keys(&onward).is_empty());
}
