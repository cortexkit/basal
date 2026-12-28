//! Archiving an agent and restoring it from the archive file: the archive
//! form of `release` on the source, and the receiver's steps carrying
//! `sourceCutId`, on the computer that wrote the archive and elsewhere.

use super::*;

/// The cut the archive was sealed under.
const ARCHIVE_CUT: &str = "ffffffffffffffffffffffffffffffff";
/// The restore's own cut, under which Entorhinal publishes the archive's
/// items again.
const RESTORE: &str = "abababababababababababababababab";
/// The archive file's id, distinct from both cuts.
const ARCHIVE_ID: &str = "fedcba9876543210fedcba9876543210";

/// Every flow row's enable, approval and removal state.
const FLOWS: &str = "SELECT flow_id||':'||state||':'||COALESCE(disabled_by,'-')||':'||COALESCE(disabled_reason,'-')||':'||removed||':'||COALESCE(approved_version,'-') FROM flows ORDER BY flow_id";
/// Every stored version's approval.
const INSTALLS: &str = "SELECT flow_id||':'||version||':'||state||':'||COALESCE(approval_ref,'-') FROM installs ORDER BY flow_id,version";
const SCHEDULES: &str = "SELECT flow_id||':'||state FROM schedules ORDER BY flow_id";
const KV: &str = "SELECT flow_id||':'||key||':'||value||':'||revision FROM kv ORDER BY flow_id,key";
const HOLDS: &str = "SELECT kind||':'||cut_id||':'||COALESCE(holder,'-') FROM agent_move_holds";

fn refs() -> Value {
    json!([{"ref_kind": REF_KIND, "ref": AGENT}])
}

fn archive_release(a: &Computer, cut: &str, archive: &str) -> Result<Value, ErrorBody> {
    a.call(
        "agent_data.release",
        json!({"refs": refs(), "cutId": cut, "archive": archive}),
    )
}

/// One of the receiver's steps of the restore, naming the archive's cut.
fn restore(a: &Computer, op: Op, source: &str) -> Result<Value, ErrorBody> {
    a.call(
        op.method(),
        json!({"refs": refs(), "cutId": RESTORE, "sourceCutId": source}),
    )
}

/// The rows a restore on the archiving computer must leave or bring back
/// exactly as they were.
fn snapshot(a: &Computer) -> Vec<Vec<String>> {
    [FLOWS, INSTALLS, SCHEDULES, KV]
        .iter()
        .map(|sql| a.sql(sql))
        .collect()
}

/// Archives the agent on `a` through the sample requests and the archive
/// form of `release`, then publishes the archive's items under the
/// restore's cut, as Entorhinal does when it reads the file back.
fn archive_agent(door: &FakeDoor, a: &Computer) -> Value {
    let prepared = a
        .sample("source", "agent_data.prepare", ARCHIVE_CUT)
        .unwrap();
    a.sample("source", "agent_data.export", ARCHIVE_CUT)
        .unwrap();
    seal(door, ARCHIVE_CUT, &prepared);
    assert_eq!(
        archive_release(a, ARCHIVE_CUT, ARCHIVE_ID).unwrap(),
        json!({"enforced": true})
    );
    seal(door, RESTORE, &prepared);
    prepared
}

fn assert_archived_refusal(error: crate::ops::OpError, what: &str) {
    assert_eq!(error.code, "agent_archived", "{what}");
    let mut detail = json!({"agent_id": AGENT, "archive_id": ARCHIVE_ID});
    if what == "flow.uninstall" {
        detail["causes"] = json!([{"code":"agent_archived","group":"wait","started":"no"}]);
    }
    assert_eq!(error.detail, Some(detail), "{what}");
    assert_eq!(
        error.message,
        format!(
            "agent {AGENT} is archived ({ARCHIVE_ID}); bring the Fonso back to change its flows"
        ),
        "{what}"
    );
}

/// The install may still fail here for reasons of its own (this harness has
/// no workers for its dry run), but never because the agent is held.
fn assert_not_held(result: Result<Value, crate::ops::OpError>) {
    if let Err(error) = result {
        assert!(
            !["agent_moving", "agent_moved", "agent_archived"].contains(&error.code.as_str()),
            "{error:?}"
        );
    }
}

fn flow_held(a: &Computer, flow: &str) -> bool {
    a.module
        .rt
        .store()
        .read(|c| basal_core::agent_move::flow_held(c, flow))
        .unwrap()
}

#[test]
fn replacement_leaves_the_existing_archive_sealed_and_its_local_reopen_off() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-archived-local", &door);
    source.seed();
    let prepared = archive_agent(&door, &source);
    let session = session_ref(AGENT, ARCHIVE_CUT);
    let bytes = door.stream(&session);
    let source = source.reopen(&door, &replacement_tests::decision());
    let imported = restore(&source, Op::Import, ARCHIVE_CUT).unwrap();
    assert_eq!(
        imported["items"][0]["digest"],
        prepared["items"][0]["digest"]
    );
    assert_eq!(door.stream(&session), bytes);
    restore(&source, Op::Activate, ARCHIVE_CUT).unwrap();
    assert!(source.sql(HOLDS).is_empty());
    assert_eq!(
        source.sql(FLOWS),
        [
            "f-alpha:disabled:operator:replacement:computer_replaced:0:1",
            "f-beta:disabled:operator:operator:paused:0:1"
        ]
    );
    assert_eq!(
        source.sql(SCHEDULES),
        ["f-alpha:disabled", "f-beta:disabled"]
    );
    assert_eq!(source.sql(KV), ["f-alpha:count:4:4"]);
}

#[test]
fn an_archive_prepared_after_replacement_brings_only_ordinary_pauses_elsewhere() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-archive-source", &door);
    let receiver = Computer::new("replacement-archive-receiver", &door);
    let (alpha, beta) = source.seed();
    source.exec("UPDATE flows SET disabled_by='operator:archive-author',disabled_reason='leave it off' WHERE flow_id='f-beta'");
    let source = source.reopen(&door, &replacement_tests::decision());
    archive_agent(&door, &source);
    restore(&receiver, Op::Import, ARCHIVE_CUT).unwrap();
    restore(&receiver, Op::Activate, ARCHIVE_CUT).unwrap();
    assert!(
        receiver
            .sql("SELECT key FROM meta WHERE key LIKE 'replacement%'")
            .is_empty()
    );
    assert_eq!(
        receiver.sql("SELECT flow_id FROM agent_move_pending ORDER BY flow_id"),
        ["f-alpha", "f-beta"]
    );
    receiver
        .module
        .rt
        .approve("f-alpha", 1, &alpha, "receiver-card")
        .unwrap();
    receiver
        .module
        .rt
        .approve("f-beta", 1, &beta, "receiver-card")
        .unwrap();
    assert_eq!(
        receiver.sql(FLOWS),
        [
            "f-alpha:disabled:operator:operator:paused:0:1",
            "f-beta:disabled:operator:archive-author:leave it off:0:1"
        ]
    );
    assert_eq!(
        receiver.sql("SELECT CAST(disabled_at AS TEXT) FROM flows WHERE flow_id='f-beta'"),
        ["5"]
    );
    assert_eq!(
        receiver.sql(SCHEDULES),
        ["f-alpha:disabled", "f-beta:disabled"]
    );
}

#[test]
fn an_archive_release_keeps_the_flows_frozen_and_refuses_changes_as_archived() {
    let door = FakeDoor::new();
    let a = Computer::new("archive-release", &door);
    a.seed();
    let before = snapshot(&a);
    archive_agent(&door, &a);

    // The rows stay exactly as they were; only the hold marks them archived.
    assert_eq!(snapshot(&a), before);
    assert_eq!(
        a.sql(HOLDS),
        [format!("archived:{ARCHIVE_CUT}:{ARCHIVE_ID}")]
    );
    assert!(flow_held(&a, "f-alpha") && flow_held(&a, "f-beta"));
    assert_eq!(a.sql("SELECT state FROM event_receipts"), ["refused"]);
    assert_eq!(
        a.sql(&format!(
            "SELECT step||' '||dropped FROM agent_move_cuts WHERE cut_id='{ARCHIVE_CUT}'"
        )),
        [r#"released {"discarded_at_release":1,"queued_event":1}"#]
    );
    assert!(!a.dir.join("agent-move").join(ARCHIVE_CUT).exists());

    // A repeat is answered as the first time; any other target is id_reused.
    assert_eq!(
        archive_release(&a, ARCHIVE_CUT, ARCHIVE_ID).unwrap(),
        json!({"enforced": true})
    );
    allowed_refusal(
        archive_release(&a, ARCHIVE_CUT, HOLDER_BOX),
        Op::Release,
        RefusalCode::IdReused,
    );
    allowed_refusal(
        a.sample("source", "agent_data.release", ARCHIVE_CUT),
        Op::Release,
        RefusalCode::IdReused,
    );
    assert_eq!(
        a.sample("source", "agent_data.status", ARCHIVE_CUT)
            .unwrap(),
        json!({"step": "released"})
    );
    allowed_refusal(
        a.sample("source", "agent_data.abort", ARCHIVE_CUT),
        Op::Abort,
        RefusalCode::InvalidState,
    );

    for (method, caller, params) in changes(&a) {
        assert_archived_refusal(
            a.module.handle(&caller, method, params).unwrap_err(),
            method,
        );
    }
    assert_archived_refusal(install_as_agent(&a, "f-new").unwrap_err(), "flow.install");
    assert_eq!(snapshot(&a), before);
    assert_eq!(
        a.sql(HOLDS),
        [format!("archived:{ARCHIVE_CUT}:{ARCHIVE_ID}")]
    );
}

#[test]
fn a_restore_on_the_archiving_computer_reopens_the_flows_as_they_were() {
    let door = FakeDoor::new();
    let a = Computer::new("restore-here", &door);
    a.seed();
    let before = snapshot(&a);
    // Approved and enabled, and approved but paused by the operator.
    assert_eq!(
        before[0],
        [
            "f-alpha:enabled:-:-:0:1",
            "f-beta:disabled:operator:operator:paused:0:1"
        ]
    );
    archive_agent(&door, &a);

    assert_eq!(
        a.sample("receiver", "agent_data.diverged", RESTORE)
            .unwrap(),
        json!({"refs": [{"state": "at_cut"}]})
    );
    let imported = restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
    assert_eq!(
        imported["items"][0]["sessionRef"],
        session_ref(AGENT, ARCHIVE_CUT)
    );
    // Import stages only: the agent is still archived.
    assert_eq!(snapshot(&a), before);
    assert_eq!(
        a.sql(HOLDS),
        [format!("archived:{ARCHIVE_CUT}:{ARCHIVE_ID}")]
    );

    assert_eq!(restore(&a, Op::Activate, ARCHIVE_CUT).unwrap(), json!({}));
    // Approvals intact, enable state and schedules as before the archive,
    // nothing waiting for approval, and the archived mark gone.
    assert_eq!(snapshot(&a), before);
    assert!(a.sql("SELECT flow_id FROM agent_move_pending").is_empty());
    assert!(a.sql(HOLDS).is_empty());
    assert!(!flow_held(&a, "f-alpha"));
    assert_eq!(
        a.sample("receiver", "agent_data.status", RESTORE).unwrap(),
        json!({"step": "activated"})
    );
    assert!(!a.dir.join("agent-move").join(RESTORE).exists());
    assert_eq!(restore(&a, Op::Activate, ARCHIVE_CUT).unwrap(), json!({}));
    assert_not_held(install_as_agent(&a, "f-new"));
    assert_eq!(
        a.module
            .handle(&a.agent(), "flow.disable", json!({"flow_id": "f-alpha"}))
            .map(|_| ())
            .map_err(|e| e.code),
        Ok(())
    );
}

#[test]
fn a_restore_here_still_works_after_the_history_retention_has_passed() {
    const RETENTION: i64 = 90 * 24 * 3_600_000;
    let door = FakeDoor::new();
    let a = Computer::new("restore-late", &door);
    a.seed();
    archive_agent(&door, &a);
    let sweep = || a.module.rt.prune(2 * RETENTION, RETENTION).unwrap().pruned;
    assert!(sweep().is_empty(), "the archived agent keeps its runs");
    restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
    assert!(sweep().is_empty());
    assert_eq!(restore(&a, Op::Activate, ARCHIVE_CUT).unwrap(), json!({}));
    assert_eq!(sweep(), ["run-a-1"], "retention goes on after the restore");
}

/// The archive hold names the cut that its rows belong to. Another cut that this
/// computer dated later, before its clock was put back, says nothing about them.
#[test]
fn a_restore_here_works_when_the_clock_was_put_back_before_the_archive() {
    let door = FakeDoor::new();
    let b = Computer::new("restore-clock-b", &door);
    let a = Computer::new("restore-clock-a", &door);
    b.seed();
    move_agent(&door, &b, &a, CUT);
    // The agent ran here after it arrived.
    a.exec(
        "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
           SELECT 'run-a-2','f-alpha',1,snapshot_id,'t2','schedule','{}',20,2,21,'succeeded',0,'{}',0,0,0,0,1,1,'done',0,0,2 FROM run_snapshots",
    );
    let before = snapshot(&a);
    archive_agent(&door, &a);
    // A build that dated cuts by the clock alone left these times behind.
    a.exec(&format!(
        "UPDATE agent_move_cuts SET updated_at=CASE cut_id WHEN '{CUT}' THEN 1000000 ELSE 700000 END"
    ));
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", RESTORE)
            .unwrap(),
        json!({"refs": [{"state": "at_cut"}]})
    );
    restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
    assert_eq!(restore(&a, Op::Activate, ARCHIVE_CUT).unwrap(), json!({}));
    assert_eq!(snapshot(&a), before);
    assert!(a.sql(HOLDS).is_empty());
}

#[test]
fn a_change_made_during_the_archive_still_refuses_the_restore() {
    let door = FakeDoor::new();
    let a = Computer::new("restore-changed", &door);
    a.seed();
    archive_agent(&door, &a);
    a.exec("UPDATE kv SET value='5',revision=5");
    assert_eq!(
        code(restore(&a, Op::Import, ARCHIVE_CUT)),
        RefusalCode::LocalAdvanced
    );
}

#[test]
fn an_archived_empty_agent_is_reopened_without_an_item() {
    let door = FakeDoor::new();
    let a = Computer::new("restore-empty", &door);
    let prepared = archive_agent(&door, &a);
    assert_eq!(prepared["items"], json!([]));
    assert_archived_refusal(install_as_agent(&a, "f-new").unwrap_err(), "flow.install");
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", RESTORE)
            .unwrap(),
        json!({"refs": [{"state": "at_cut"}]})
    );
    assert_eq!(
        restore(&a, Op::Import, ARCHIVE_CUT).unwrap(),
        json!({"items": []})
    );
    assert_eq!(restore(&a, Op::Activate, ARCHIVE_CUT).unwrap(), json!({}));
    assert!(a.sql(HOLDS).is_empty());
    assert_not_held(install_as_agent(&a, "f-new"));
}

#[test]
fn diverged_on_the_archiving_computer_follows_the_usual_rule_for_another_stream() {
    let door = FakeDoor::new();
    let a = Computer::new("restore-other-stream", &door);
    a.seed();
    let prepared = archive_agent(&door, &a);
    // The restore's cut carries the archived stream under another digest
    // than the one this computer kept: not this archive.
    let mut other = prepared.clone();
    other["items"][0]["digest"] = json!("0".repeat(64));
    seal(&door, RESTORE, &other);
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", RESTORE)
            .unwrap(),
        json!({"refs": [{"state": "advanced", "reason": NO_ITEM_REASON}]})
    );
    // A cut without the archived stream: the usual rule, a fork against
    // the flows still here.
    seal(&door, RESTORE, &json!({"items": []}));
    assert_eq!(
        a.sample("receiver", "agent_data.diverged", RESTORE)
            .unwrap(),
        json!({"refs": [{"state": "advanced", "reason": NO_ITEM_REASON}]})
    );
    // A cut the door can't read yet is retried within the step.
    let unsealed = "dddddddddddddddddddddddddddddddd";
    assert_eq!(
        code(a.sample("receiver", "agent_data.diverged", unsealed)),
        RefusalCode::CutNotReady
    );
}

#[test]
fn a_restore_elsewhere_writes_the_flows_waiting_for_local_approval() {
    let door = FakeDoor::new();
    let a = Computer::new("restore-source", &door);
    let b = Computer::new("restore-elsewhere", &door);
    a.seed();
    archive_agent(&door, &a);

    assert_eq!(
        b.sample("receiver", "agent_data.diverged", RESTORE)
            .unwrap(),
        json!({"refs": [{"state": "at_cut"}]})
    );
    let imported = restore(&b, Op::Import, ARCHIVE_CUT).unwrap();
    assert_eq!(imported["items"][0]["dropped"], json!({"queued_event": 1}));
    assert_eq!(restore(&b, Op::Activate, ARCHIVE_CUT).unwrap(), json!({}));
    // As on a move: approval doesn't come with the bytes.
    assert_eq!(
        b.sql("SELECT flow_id||':'||state||':'||disabled_by FROM flows ORDER BY flow_id"),
        ["f-alpha:disabled:move", "f-beta:disabled:move"]
    );
    assert_eq!(
        b.sql("SELECT flow_id||':'||state FROM installs ORDER BY flow_id"),
        ["f-alpha:validated", "f-beta:validated"]
    );
    assert_eq!(
        b.sql("SELECT flow_id||':'||cut_id FROM agent_move_pending ORDER BY flow_id"),
        [format!("f-alpha:{RESTORE}"), format!("f-beta:{RESTORE}")]
    );
    assert_eq!(b.sql(KV), a.sql(KV));
    assert!(b.sql(HOLDS).is_empty());
    // The archiving computer still holds its archived copy.
    assert_eq!(
        a.sql(HOLDS),
        [format!("archived:{ARCHIVE_CUT}:{ARCHIVE_ID}")]
    );
}

#[test]
fn abort_after_a_restore_import_leaves_the_archived_flows_as_they_were() {
    let door = FakeDoor::new();
    let a = Computer::new("restore-abort", &door);
    a.seed();
    archive_agent(&door, &a);
    let archived = (
        snapshot(&a),
        a.sql(HOLDS),
        a.sql("SELECT cut_id||':'||step||':'||COALESCE(fingerprint,'-') FROM agent_move_cuts ORDER BY cut_id"),
    );

    restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
    assert!(a.dir.join("agent-move").join(RESTORE).exists());
    assert_eq!(restore(&a, Op::Abort, ARCHIVE_CUT).unwrap(), json!({}));
    assert_eq!(restore(&a, Op::Abort, ARCHIVE_CUT).unwrap(), json!({}));
    assert_eq!(
        a.sample("receiver", "agent_data.status", RESTORE).unwrap(),
        json!({"step": "aborted"})
    );
    assert!(!a.dir.join("agent-move").join(RESTORE).exists());
    assert_eq!(
        (
            snapshot(&a),
            a.sql(HOLDS),
            a.sql(&format!(
                "SELECT cut_id||':'||step||':'||COALESCE(fingerprint,'-') FROM agent_move_cuts WHERE cut_id<>'{RESTORE}' ORDER BY cut_id"
            )),
        ),
        archived
    );
    assert_archived_refusal(install_as_agent(&a, "f-new").unwrap_err(), "flow.install");

    // An abort of a restore this computer never saw touches nothing either.
    let unseen = "dddddddddddddddddddddddddddddddd";
    assert_eq!(
        a.call(
            Op::Abort.method(),
            json!({"refs": refs(), "cutId": unseen, "sourceCutId": ARCHIVE_CUT})
        )
        .unwrap(),
        json!({})
    );
    assert_eq!(snapshot(&a), archived.0);
    assert_eq!(a.sql(HOLDS), archived.1);
}

#[test]
fn source_cut_id_is_refused_outside_import_activate_and_abort() {
    let door = FakeDoor::new();
    let a = Computer::new("source-cut-id", &door);
    a.seed();
    for op in [Op::Status, Op::Prepare, Op::Export, Op::Diverged] {
        let error = allowed_refusal(
            a.call(
                op.method(),
                json!({"refs": refs(), "cutId": CUT, "sourceCutId": ARCHIVE_CUT}),
            ),
            op,
            RefusalCode::InvalidRequest,
        );
        assert!(error.message.contains("sourceCutId"), "{op:?}: {error:?}");
    }
    let error = allowed_refusal(
        a.call(
            Op::Release.method(),
            json!({"refs": refs(), "cutId": CUT, "archive": ARCHIVE_ID, "sourceCutId": ARCHIVE_CUT}),
        ),
        Op::Release,
        RefusalCode::InvalidRequest,
    );
    assert!(error.message.contains("sourceCutId"), "{error:?}");
    // The refused prepare froze nothing.
    assert!(a.sql(HOLDS).is_empty());
    assert!(a.sql("SELECT cut_id FROM agent_move_cuts").is_empty());
}

/// Each new path refuses only with codes in its op's row of the contract.
#[test]
fn archive_and_restore_refusals_stay_in_each_ops_row() {
    let door = FakeDoor::new();
    let a = Computer::new("archive-refusals", &door);
    a.seed();
    allowed_refusal(
        archive_release(&a, ARCHIVE_CUT, ARCHIVE_ID),
        Op::Release,
        RefusalCode::CutUnknown,
    );
    let error = allowed_refusal(
        archive_release(&a, ARCHIVE_CUT, "FEDCBA9876543210FEDCBA9876543210"),
        Op::Release,
        RefusalCode::InvalidRequest,
    );
    assert!(error.message.contains("archive"), "{error:?}");
    let prepared = a
        .sample("source", "agent_data.prepare", ARCHIVE_CUT)
        .unwrap();
    allowed_refusal(
        archive_release(&a, ARCHIVE_CUT, ARCHIVE_ID),
        Op::Release,
        RefusalCode::InvalidState,
    );
    a.sample("source", "agent_data.export", ARCHIVE_CUT)
        .unwrap();
    seal(&door, ARCHIVE_CUT, &prepared);
    archive_release(&a, ARCHIVE_CUT, ARCHIVE_ID).unwrap();

    // Not published under the restore's cut yet: retried within the step.
    allowed_refusal(
        restore(&a, Op::Import, ARCHIVE_CUT),
        Op::Import,
        RefusalCode::CutNotReady,
    );
    allowed_refusal(
        restore(&a, Op::Activate, ARCHIVE_CUT),
        Op::Activate,
        RefusalCode::CutUnknown,
    );
    // Published without basal's stream: the flows still here are a fork.
    seal(&door, RESTORE, &json!({"items": []}));
    allowed_refusal(
        restore(&a, Op::Import, ARCHIVE_CUT),
        Op::Import,
        RefusalCode::LocalAdvanced,
    );
    seal(&door, RESTORE, &prepared);
    restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
    // A sourceCutId added on a repeat is another request.
    allowed_refusal(
        a.sample("receiver", "agent_data.import", RESTORE),
        Op::Import,
        RefusalCode::IdReused,
    );
    // Archived rows that changed behind the hold aren't reopened over.
    a.exec("UPDATE kv SET revision=9");
    allowed_refusal(
        restore(&a, Op::Activate, ARCHIVE_CUT),
        Op::Activate,
        RefusalCode::LocalAdvanced,
    );
    assert_eq!(
        a.sql(HOLDS),
        [format!("archived:{ARCHIVE_CUT}:{ARCHIVE_ID}")]
    );
    a.exec("UPDATE kv SET revision=4");
    restore(&a, Op::Activate, ARCHIVE_CUT).unwrap();
    allowed_refusal(
        restore(&a, Op::Abort, ARCHIVE_CUT),
        Op::Abort,
        RefusalCode::InvalidState,
    );
}

/// Gives the agent its own instance of the package that [`catalog_copy`] uses.
fn instance_beside_copy(a: &Computer) -> [String; 2] {
    let copy = catalog_copy(a);
    a.exec(&format!(
        "INSERT INTO flows(flow_id,owner,package,created_at) VALUES ('counter-own','{AGENT}','counter',1);
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES ('counter-own','{{\"zone\":\"UTC\"}}','[]',900000000);"
    ));
    let mut ids = [copy, "counter-own".to_owned()];
    ids.sort();
    ids
}

fn install_counter(a: &Computer) {
    a.exec(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
         VALUES ('counter',1,'counter','fixture',zeroblob(32),'return 1;','{}',1,'{}',1,1)",
    );
}

/// A persona's copy and the agent's own instance of the same package.
#[test]
fn a_copy_and_an_instance_of_one_package_are_restored_and_moved_together() {
    const PAIR: &str = "SELECT f.flow_id FROM flows f LEFT JOIN catalog_copies c USING(flow_id)
         WHERE COALESCE(c.removed_by,f.removed_by) IS NULL ORDER BY f.flow_id";
    let door = FakeDoor::new();
    let a = Computer::new("pair-a", &door);
    let ids = instance_beside_copy(&a);
    archive_agent(&door, &a);

    // On another computer the archive is written as on a move.
    let b = Computer::new("pair-b", &door);
    install_counter(&b);
    restore(&b, Op::Import, ARCHIVE_CUT).unwrap();
    restore(&b, Op::Activate, ARCHIVE_CUT).unwrap();
    assert_eq!(b.sql(PAIR), ids);
    assert_eq!(
        b.sql("SELECT flow_id||':'||params FROM template_instances"),
        [r#"counter-own:{"zone":"UTC"}"#]
    );

    // On this one the rows reopen, and the agent can move on afterwards.
    restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
    restore(&a, Op::Activate, ARCHIVE_CUT).unwrap();
    assert_eq!(a.sql(PAIR), ids);
    let c = Computer::new("pair-c", &door);
    install_counter(&c);
    move_agent(&door, &a, &c, CUT);
    assert_eq!(c.sql(PAIR), ids);
}

/// A copy that a receiver would refuse must not leave this computer, and the
/// agent goes on working here.
#[test]
fn a_cut_that_cannot_be_read_back_is_refused_and_lifts_the_freeze() {
    let door = FakeDoor::new();
    let a = Computer::new("unreadable", &door);
    a.flow("f-alpha");
    // The id is not the one that the package and the agent give a copy.
    a.exec(&format!(
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,event_seq)
           VALUES ('counter-wrong','counter','{AGENT}','on',1,1)"
    ));
    let refused = allowed_refusal(
        a.sample("source", "agent_data.prepare", ARCHIVE_CUT),
        Op::Prepare,
        RefusalCode::NotExportable,
    );
    assert!(
        refused.message.contains("counter-wrong"),
        "{}",
        refused.message
    );
    assert!(a.sql(HOLDS).is_empty());
    assert!(
        !door.calls().iter().any(|c| c.starts_with("session.")),
        "nothing was sent: {:?}",
        door.calls()
    );
}

/// A copy whose package was uninstalled during the archive ends when the agent
/// comes back, and its values go with it, even if the package is back by then.
#[test]
fn a_restore_here_says_which_copies_lost_their_data_meanwhile() {
    use basal_host::test_support::logs::CapturedLogs;

    const LOST: &str = "a moved catalog copy was dropped";
    // What an uninstall leaves on a held agent's copy, then the next install.
    const REPLACED: &str = "UPDATE catalog_installs SET installed=0;
         UPDATE catalog_copies SET detach_deferred='archived',detach_generation=2;
         UPDATE catalog_installs SET installed=1;";
    for (tag, before_import, after_import) in [
        ("kept", false, false),
        ("before", true, false),
        ("after", false, true),
    ] {
        let door = FakeDoor::new();
        let a = Computer::new(&format!("restore-copy-{tag}"), &door);
        install_counter(&a);
        let id = catalog_copy(&a);
        archive_agent(&door, &a);
        if before_import {
            a.exec(REPLACED);
        }
        let imported = restore(&a, Op::Import, ARCHIVE_CUT).unwrap();
        assert_eq!(
            imported["items"][0].get("dropped"),
            before_import.then(|| json!({"catalog_copy": 1})).as_ref(),
            "{tag}"
        );
        if after_import {
            a.exec(REPLACED);
        }
        let logs = CapturedLogs::new();
        assert_eq!(
            restore(&a, Op::Activate, ARCHIVE_CUT).unwrap(),
            json!({}),
            "{tag}"
        );
        let warned: Vec<String> = logs
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, fields)| fields.contains(LOST))
            .map(|(_, fields)| fields.to_string())
            .collect();
        drop(logs);
        assert_eq!(warned.len(), usize::from(after_import), "{tag}: {warned:?}");
        assert!(warned.iter().all(|fields| fields.contains(&id)));
        assert_eq!(
            a.sql("SELECT value FROM kv").is_empty(),
            before_import || after_import,
            "{tag}"
        );
    }
}
