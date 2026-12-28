use super::*;

#[path = "agent_data_replacement_tests/arrival.rs"]
mod arrival;
#[path = "agent_data_replacement_tests/outbound.rs"]
mod outbound;

const MACHINE: &str = "fixture-replaced-computer";
const NEW_WORDS: &str = "The destination has automation data from before it was replaced. Moving this Fonso there could overwrite that data.";
const SINCE_CUT: &str = "this Fonso's automations changed on this computer since its last move";

pub(super) fn decision() -> ReplacementDecision {
    ReplacementDecision::from_registration(Some(MACHINE), Some(10))
        .unwrap()
        .unwrap()
}

fn stopped_keys(on: &Computer) -> Vec<String> {
    on.sql("SELECT key FROM meta WHERE key LIKE 'replacement_stop:%' ORDER BY key")
}

fn resume(on: &Computer, id: &str) {
    assert_eq!(
        on.module
            .handle(&Caller::Operator, "flow.enable", json!({"flow_id":id}))
            .unwrap()["changed"],
        true
    );
}

fn refused_move(on: &Computer, cut: &str) -> (String, String) {
    let response = on.sample("receiver", "agent_data.diverged", cut).unwrap();
    assert_eq!(response["refs"][0]["state"], "advanced");
    let error = allowed_refusal(
        on.sample("receiver", "agent_data.import", cut),
        Op::Import,
        RefusalCode::LocalAdvanced,
    );
    (
        response["refs"][0]["reason"].as_str().unwrap().into(),
        error.message,
    )
}

fn advanced_message(why: &str) -> String {
    format!("this computer's flows for agent {AGENT} have data the cut doesn't hold: {why}")
}

#[test]
fn replacement_changes_only_the_explanation_for_a_named_stopped_copy() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-named-source", &door);
    let receiver = Computer::new("replacement-named-receiver", &door);
    source.flow("f-old");
    seal_move_from(&door, &source, CUT);
    receiver.flow("f-old");
    receiver
        .exec("INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-old','count','4',1,1)");
    let before = refused_move(&receiver, CUT);
    assert!(before.0.contains("f-old"), "{before:?}");
    let receiver = receiver.reopen(&door, &decision());

    receiver.flow("f-post");
    assert_eq!(
        refused_move(&receiver, CUT),
        (NEW_WORDS.into(), advanced_message(NEW_WORDS))
    );
    assert_eq!(receiver.sql("SELECT value FROM kv"), ["4"]);
    assert!(
        receiver
            .sql("SELECT cut_id FROM agent_move_cuts")
            .is_empty()
    );

    resume(&receiver, "f-old");
    assert_eq!(refused_move(&receiver, CUT), before);
    assert_eq!(receiver.sql("SELECT value FROM kv"), ["4"]);

    let fresh = Computer::new("replacement-named-fresh", &door);
    fresh.flow("f-old");
    let fresh = fresh.reopen(&door, &decision());
    fresh.flow("f-post");
    fresh
        .exec("INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-post','count','8',1,1)");
    assert_eq!(stopped_keys(&fresh), ["replacement_stop:f-old"]);
    let (why, refusal) = refused_move(&fresh, CUT);
    assert!(why.contains("f-post"), "{why}");
    assert_eq!(refusal, advanced_message(&why));
    assert_eq!(fresh.sql("SELECT value FROM kv"), ["8"]);
}

#[test]
fn a_replaced_destination_accepts_an_unchanged_copy_but_refuses_after_a_run_ended() {
    for (tag, admitted, begun) in [
        ("idle", false, false),
        ("queued", true, false),
        ("begun", true, true),
    ] {
        let door = FakeDoor::new();
        let initial = Computer::new(&format!("replacement-{tag}-initial"), &door);
        let receiver = Computer::new(&format!("replacement-{tag}-receiver"), &door);
        let incoming = Computer::new(&format!("replacement-{tag}-incoming"), &door);
        let (alpha, beta) = initial.seed();
        move_agent(&door, &initial, &receiver, CUT);
        for (flow, hash) in [("f-alpha", alpha), ("f-beta", beta)] {
            receiver
                .module
                .rt
                .approve(flow, 1, &hash, "receiver-card")
                .unwrap();
        }
        incoming.seed();
        incoming.exec("UPDATE kv SET value='5',revision=5 WHERE flow_id='f-alpha'");
        seal_move_from(&door, &incoming, BACK);
        assert_eq!(
            receiver
                .sample("receiver", "agent_data.diverged", BACK)
                .unwrap(),
            json!({"refs":[{"state":"at_cut"}]})
        );
        let run = admitted.then(|| {
            let rt = &receiver.module.rt;
            let admitted = rt
                .admit_trigger(
                    "f-alpha",
                    "before-replacement",
                    basal_proto::JsonText::null(),
                )
                .unwrap();
            let id = admitted.run_id().unwrap().to_owned();
            if begun {
                rt.fixture_activation(&id)
                    .unwrap()
                    .script_started()
                    .unwrap();
            }
            id
        });
        let receiver = receiver.reopen(&door, &decision());
        if let Some(run) = run {
            let run = receiver.module.rt.run(&run).unwrap();
            assert_eq!(run.state, basal_core::RunState::Cancelled);
            assert_eq!(run.error_kind.as_deref(), Some("removed"));
            assert_eq!(receiver.sql("SELECT CAST(script_started AS TEXT) FROM run_history WHERE trigger_id='before-replacement'"), [if begun { "1" } else { "0" }]);
            assert_eq!(
                refused_move(&receiver, BACK),
                (NEW_WORDS.into(), advanced_message(NEW_WORDS)),
                "{tag}"
            );
            assert_eq!(receiver.sql("SELECT value FROM kv"), ["4"]);
            resume(&receiver, "f-alpha");
            assert_eq!(stopped_keys(&receiver), ["replacement_stop:f-beta"]);
            assert_eq!(
                refused_move(&receiver, BACK),
                (SINCE_CUT.into(), advanced_message(SINCE_CUT)),
                "{tag}"
            );
        } else {
            assert_eq!(
                receiver
                    .sample("receiver", "agent_data.diverged", BACK)
                    .unwrap(),
                json!({"refs":[{"state":"at_cut"}]})
            );
            receiver
                .sample("receiver", "agent_data.import", BACK)
                .unwrap();
            receiver
                .sample("receiver", "agent_data.activate", BACK)
                .unwrap();
            assert_eq!(receiver.sql("SELECT value FROM kv"), ["5"]);
            assert!(stopped_keys(&receiver).is_empty());
        }
    }
}
