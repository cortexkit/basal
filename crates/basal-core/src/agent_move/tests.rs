use std::{collections::BTreeMap, path::PathBuf};

use rusqlite::Connection;
use serde_json::{Value, json};

use super::restored_use::tests::seed_meta;
use super::*;
use crate::schema::MIGRATIONS;

#[path = "tests/replacement.rs"]
mod replacement;

pub(super) const AGENT: &str = "agent_0123456789abcdef";
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BACK: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// A store at `version`, with the run-log tables the one-time cutover adds
/// to every live store.
fn migrated_to(version: u32) -> Connection {
    let mut conn = crate::sqlite::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for migration in MIGRATIONS.iter().filter(|m| m.version <= version) {
        conn.execute_batch(migration.statements).unwrap();
    }
    let tx = conn.transaction().unwrap();
    crate::run_store_sql::install_schema(&tx).unwrap();
    crate::run_cutover::initialize_broca_fixture(&tx).unwrap();
    tx.commit().unwrap();
    conn
}

pub(super) fn migrated() -> Connection {
    migrated_to(u32::MAX)
}

fn hash(script: &str, manifest: &str) -> Vec<u8> {
    crate::ids::code_hash(script, manifest).to_vec()
}

/// Two flows of the agent (one enabled with a schedule, `kv`, history and a
/// queued event; one disabled by the operator), a template instance it
/// owns, and another agent's flow.
pub(super) fn populate(conn: &Connection) {
    let insert_install = |flow: &str, version: i64, state: &str, author: &str| {
        let script = format!("// {flow} v{version}\n");
        let manifest = format!(r#"{{"id":"{flow}","version":{version}}}"#);
        let approval = (state != "validated").then_some("core:card");
        conn.execute(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,approval_ref,installed_at,approved_at,approval_kind) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,10,?9,?10)",
            rusqlite::params![flow, version, hash(&script, &manifest), manifest, script, author, state, approval, approval.map(|_| 20), approval.map(|_| "card")],
        )
        .unwrap();
    };
    conn.execute_batch(&format!(
        "INSERT INTO flows(flow_id,owner,state,approved_version,created_at,first_approved_at) VALUES ('f-alpha','{AGENT}','enabled',1,5,20);
         INSERT INTO flows(flow_id,owner,state,approved_version,disabled_by,disabled_reason,disabled_at,created_at) VALUES ('f-beta','{AGENT}','disabled',1,'operator:operator','paused',30,6);
         INSERT INTO flows(flow_id,owner,state,approved_version,created_at) VALUES ('f-other','agent_other','enabled',1,7);
         INSERT INTO flows(flow_id,owner,state,approved_version,created_at,package,first_approved_at) VALUES ('remind-at_0011223344556677','{AGENT}','enabled',1,8,'remind-at',8);"
    ))
    .unwrap();
    insert_install("f-alpha", 1, "approved", AGENT);
    insert_install("f-alpha", 2, "validated", AGENT);
    insert_install("f-beta", 1, "approved", AGENT);
    insert_install("f-other", 1, "approved", "agent_other");
    let template_script = "// remind\n";
    let template_manifest = r#"{"id":"remind-at","version":1}"#;
    conn.execute(
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES ('remind-at',1,?1,?2,?3,1)",
        rusqlite::params![template_script, template_manifest, hash(template_script, template_manifest)],
    )
    .unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO install_tool_policies(flow_id,version,module,op,policy) VALUES ('f-alpha',1,'plexus','search','ordinary');
         INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,last_fired_ms,updated_at) VALUES ('f-alpha',1,'{{\"interval\":\"1m\"}}','active',0,120000,60000,60000);
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,seq) VALUES ('remind-at_0011223344556677','{{\"at\":\"x\"}}','[]',999999,1,2);
         INSERT INTO instance_generations(package,agent_id,generation,operation,version,reply) VALUES ('remind-at','{AGENT}',3,'ensure',1,'{{}}');
         INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-alpha','count','4',1,4),('f-other','count','9',1,1);
         INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES ('f-alpha','m.ev','k1','{{}}','backlog',50);"
    ))
    .unwrap();
    let script = "// f-alpha v1\n";
    let manifest = r#"{"id":"f-alpha","version":1}"#;
    conn.execute(
        "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest) VALUES (41,'f-alpha',1,?1,?2,?3)",
        rusqlite::params![hash(script, manifest), script, manifest],
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq,error_kind)
           VALUES ('run-src-1','f-alpha',1,41,'t1','schedule','{}',60,1,61,'failed',0,'{}',0,0,0,0,1,1,'done',0,0,1,'script_error');
         INSERT INTO run_calls(run_id,position,kind,class,module,op,args_digest,outcome,issued_at,detail)
           VALUES ('run-src-1',0,0,'query','plexus','search',zeroblob(32),'rejected',60,'{}');",
    )
    .unwrap();
}

fn tx(conn: &mut Connection) -> rusqlite::Transaction<'_> {
    conn.transaction().unwrap()
}

fn rows(conn: &Connection, sql: &str) -> Vec<String> {
    conn.prepare(sql)
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn migration_53_keeps_a_populated_v52_store() {
    let conn = migrated_to(52);
    populate(&conn);
    let tables = [
        "flows",
        "installs",
        "schedules",
        "kv",
        "template_instances",
        "run_history",
        "run_calls",
        "event_receipts",
    ];
    let dump = |conn: &Connection| -> Vec<Vec<String>> {
        tables
            .iter()
            .map(|t| {
                let mut stmt = conn.prepare(&format!("SELECT * FROM {t}")).unwrap();
                let width = stmt.column_count();
                let mut rows: Vec<String> = stmt
                    .query_map([], |r| {
                        Ok((0..width)
                            .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                            .collect::<Vec<_>>()
                            .join("|"))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                rows.sort();
                rows
            })
            .collect()
    };
    let before = dump(&conn);
    conn.execute_batch(
        MIGRATIONS
            .iter()
            .find(|m| m.version == 53)
            .unwrap()
            .statements,
    )
    .unwrap();
    assert_eq!(dump(&conn), before);
    assert_eq!(
        rows(
            &conn,
            "SELECT flow_id||'='||agent_id FROM agent_move_flow_agents ORDER BY flow_id"
        ),
        [
            format!("f-alpha={AGENT}"),
            format!("f-beta={AGENT}"),
            "f-other=agent_other".to_owned(),
            format!("remind-at_0011223344556677={AGENT}"),
        ]
    );
    assert!(rows(&conn, "SELECT flow_id FROM agent_move_held_flows").is_empty());
    assert_eq!(rows(&conn, "PRAGMA integrity_check"), ["ok"]);
    assert!(rows(&conn, "PRAGMA foreign_key_check").is_empty());
}

#[test]
fn an_unapproved_flow_belongs_to_its_single_author() {
    let conn = migrated();
    conn.execute_batch(&format!(
        "INSERT INTO flows(flow_id,created_at) VALUES ('draft',1),('shared',1);
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
           VALUES ('draft',1,zeroblob(32),'m','s','{AGENT}','validated',1),
                  ('shared',1,zeroblob(32),'m','s','{AGENT}','validated',1),
                  ('shared',2,zeroblob(32),'m','s','agent_other','validated',1);"
    ))
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT flow_id FROM agent_move_flow_agents"),
        ["draft"]
    );
}

#[test]
fn a_waiting_install_card_makes_the_agent_busy() {
    let mut conn = migrated();
    populate(&conn);
    // A newer version waits for its card beside the approved one: its
    // approval can't follow the move, so the cut waits for the answer.
    conn.execute_batch(
        "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at) SELECT 'c2','f-alpha',2,code_hash,author,'{}','pending',1 FROM installs WHERE flow_id='f-alpha' AND version=2",
    )
    .unwrap();
    let waiting = busy(&conn, AGENT).unwrap().unwrap();
    assert_eq!(waiting.code, "approval_open");
    assert!(
        waiting.reason.contains("f-alpha version 2"),
        "{}",
        waiting.reason
    );
    let t = tx(&mut conn);
    assert_eq!(
        freeze(&t, AGENT, CUT, 1).unwrap().unwrap_err().code,
        "approval_open"
    );
    assert_eq!(hold(&t, AGENT).unwrap(), None);
    t.execute(
        "UPDATE install_cards SET state='declined',decided_by='core:card'",
        [],
    )
    .unwrap();
    assert_eq!(
        busy(&t, AGENT).unwrap(),
        None,
        "an answered card no longer holds the move"
    );
}

#[test]
fn busy_reports_live_runs_and_open_decisions() {
    let mut conn = migrated();
    populate(&conn);
    assert_eq!(busy(&conn, AGENT).unwrap(), None);
    conn.execute_batch(
        "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at) VALUES ('d','reenable','f-beta',1,0,'{}','open',1)",
    )
    .unwrap();
    assert_eq!(busy(&conn, AGENT).unwrap().unwrap().code, "reconcile_open");
    assert_eq!(busy(&conn, "agent_other").unwrap(), None);
    let t = tx(&mut conn);
    assert_eq!(
        freeze(&t, AGENT, CUT, 1).unwrap().unwrap_err().code,
        "reconcile_open"
    );
    assert_eq!(hold(&t, AGENT).unwrap(), None);
}

#[test]
fn a_freeze_holds_every_flow_of_the_agent_and_abort_lifts_it() {
    let mut conn = migrated();
    populate(&conn);
    let t = tx(&mut conn);
    freeze(&t, AGENT, CUT, 1).unwrap().unwrap();
    assert!(flow_held(&t, "f-alpha").unwrap());
    assert!(flow_held(&t, "remind-at_0011223344556677").unwrap());
    assert!(!flow_held(&t, "f-other").unwrap());
    // A frozen schedule isn't due and doesn't wake the engine.
    let due = crate::schedule::tick::due_flows(
        &t,
        jiff::Timestamp::from_millisecond(10_000_000).unwrap(),
    )
    .unwrap();
    assert!(due.is_empty(), "{due:?}");
    lift(&t, AGENT, "cccccccccccccccccccccccccccccccc", 0).unwrap();
    assert!(
        flow_held(&t, "f-alpha").unwrap(),
        "another cut's abort lifts nothing"
    );
    lift(&t, AGENT, CUT, 0).unwrap();
    assert!(!flow_held(&t, "f-alpha").unwrap());
    let due = crate::schedule::tick::due_flows(
        &t,
        jiff::Timestamp::from_millisecond(10_000_000).unwrap(),
    )
    .unwrap();
    assert_eq!(due, ["f-alpha"]);
}

fn staged_from(conn: &Connection, cut: &str) -> Staged {
    let bytes = encode(conn, AGENT, cut).unwrap().unwrap();
    stream::decode(&bytes).unwrap()
}

#[test]
fn schedule_generation_does_not_change_frozen_move_bytes() {
    let mut conn = migrated_to(78);
    conn.execute_batch(include_str!("../run_cutover/restored_approvals_v79.sql"))
        .unwrap();
    populate(&conn);
    let frozen = tx(&mut conn);
    freeze(&frozen, AGENT, CUT, 1).unwrap().unwrap();
    let before = encode(&frozen, AGENT, CUT).unwrap().unwrap();
    frozen.commit().unwrap();
    conn.execute_batch(include_str!("../run_cutover/restore_undo_v79.sql"))
        .unwrap();
    assert_eq!(encode(&conn, AGENT, CUT).unwrap().unwrap(), before);
    assert_eq!(
        hold(&conn, AGENT).unwrap(),
        Some(Hold::Frozen { cut_id: CUT.into() })
    );
}

fn receiver() -> Connection {
    let conn = migrated();
    let template_script = "// remind\n";
    let template_manifest = r#"{"id":"remind-at","version":1}"#;
    conn.execute(
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES ('remind-at',1,?1,?2,?3,1)",
        rusqlite::params![template_script, template_manifest, hash(template_script, template_manifest)],
    )
    .unwrap();
    conn
}

#[test]
fn a_two_flow_agent_round_trips_with_kv_an_instance_and_history() {
    let source = migrated();
    populate(&source);
    let staged = staged_from(&source, CUT);
    assert_eq!(staged.agent, AGENT);
    assert_eq!(staged.cut_id, CUT);
    assert_eq!(
        staged.flow_ids(),
        ["f-alpha", "f-beta", "remind-at_0011223344556677"]
    );
    assert_eq!(
        staged.dropped(0),
        Some(BTreeMap::from([("queued_event".to_owned(), 1)]))
    );
    assert!(staged.flow_ids().iter().all(|f| f != "f-other"));

    let mut receiver = receiver();
    let t = tx(&mut receiver);
    let written = activate(&t, AGENT, CUT, &staged, 1000).unwrap().unwrap();
    t.commit().unwrap();
    assert_eq!(
        written,
        fingerprint(&source, AGENT).unwrap(),
        "the receiver holds what the cut held"
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT flow_id||':'||state||':'||COALESCE(disabled_by,'-')||':'||COALESCE(approved_version,'-') FROM flows ORDER BY flow_id"
        ),
        [
            "f-alpha:disabled:move:-",
            "f-beta:disabled:move:-",
            "remind-at_0011223344556677:disabled:move:1",
        ]
    );
    // Approval doesn't move: the approved version waits as validated.
    assert_eq!(
        rows(
            &receiver,
            "SELECT flow_id||':'||version||':'||state||':'||COALESCE(approval_ref,'-') FROM installs ORDER BY flow_id,version"
        ),
        [
            "f-alpha:1:validated:-",
            "f-alpha:2:validated:-",
            "f-beta:1:validated:-"
        ]
    );
    assert_eq!(
        rows(&receiver, "SELECT key||'='||value FROM kv"),
        ["count=4"]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT module||'.'||op||'='||policy FROM install_tool_policies"
        ),
        ["plexus.search=ordinary"]
    );
    assert_eq!(
        rows(&receiver, "SELECT state||':'||next_due_ms FROM schedules"),
        ["disabled:120000"]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT params||':'||seq||':'||current_version FROM template_instances"
        ),
        [r#"{"at":"x"}:2:1"#]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT package||':'||generation FROM instance_generations"
        ),
        ["remind-at:3"]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT run_id||':'||ended_at||':'||error_kind FROM run_history"
        ),
        ["run-src-1:61:script_error"]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT run_id||':'||module||'.'||op FROM run_calls"
        ),
        ["run-src-1:plexus.search"]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT flow_id||':'||version FROM agent_move_pending ORDER BY flow_id"
        ),
        ["f-alpha:1", "f-beta:1", "remind-at_0011223344556677:1"]
    );
    assert!(
        rows(&receiver, "SELECT * FROM event_receipts").is_empty(),
        "queued events stay behind"
    );
    assert_eq!(
        rows(&receiver, "PRAGMA foreign_key_check"),
        Vec::<String>::new()
    );

    // Approval here puts each flow back in its source's state; the schedule
    // keeps its moved due time, so `missed` covers the move.
    let t = tx(&mut receiver);
    assert!(lift_move(&t, "f-alpha", 2000).unwrap());
    assert!(lift_move(&t, "f-beta", 2000).unwrap());
    assert!(!lift_move(&t, "f-beta", 2000).unwrap());
    t.commit().unwrap();
    assert_eq!(
        rows(
            &receiver,
            "SELECT flow_id||':'||state||':'||COALESCE(disabled_by,'-') FROM flows WHERE package IS NULL ORDER BY flow_id"
        ),
        ["f-alpha:enabled:-", "f-beta:disabled:operator:operator"]
    );
    assert_eq!(
        rows(&receiver, "SELECT state||':'||next_due_ms FROM schedules"),
        ["active:120000"]
    );
}

#[test]
fn own_flow_self_moves_as_original_bytes_with_its_agent() {
    let source = migrated();
    populate(&source);
    let script = "return self.agent_id;";
    let manifest = json!({"id":"f-beta","version":1,"purpose":"Wake me.",
        "explanation":"Wake this agent.","trigger":{"schedule":{"interval":"1h"}},
        "sinks":[{"agent":"$self","digest_max":"wake"}]})
    .to_string();
    let catalog = basal_host::MockCatalog::standard();
    catalog.add_named_agent(AGENT, "Moved Fonso");
    crate::install::validate(
        &crate::Manifest::parse_ordinary(&manifest).unwrap(),
        AGENT,
        &catalog,
        &crate::authorize::ShellDenylist::default(),
        false,
    )
    .unwrap();
    let code = hash(script, &manifest);
    source
        .execute(
            "UPDATE installs SET script=?1,manifest=?2,code_hash=?3 WHERE flow_id='f-beta'",
            rusqlite::params![script, manifest, code],
        )
        .unwrap();
    let staged = staged_from(&source, CUT);
    let mut receiver = receiver();
    let t = tx(&mut receiver);
    activate(&t, AGENT, CUT, &staged, 1000).unwrap().unwrap();
    t.commit().unwrap();
    let moved: (String, String, Vec<u8>, String, Option<String>) = receiver.query_row(
        "SELECT i.script,i.manifest,i.code_hash,f.owner,f.package FROM installs i JOIN flows f USING(flow_id) WHERE f.flow_id='f-beta'",
        [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
    ).unwrap();
    assert_eq!(moved, (script.into(), manifest, code, AGENT.into(), None));
}

#[test]
fn release_tombstones_the_agent_and_a_move_back_replaces_it() {
    let mut source = migrated();
    populate(&source);
    let t = tx(&mut source);
    freeze(&t, AGENT, CUT, 1).unwrap().unwrap();
    let staged = staged_from(&t, CUT);
    // A card raised after the freeze (installs are refused while frozen, so
    // only a defensive case) is settled rather than left open.
    t.execute_batch(
        "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at) SELECT 'c1','f-alpha',2,code_hash,author,'{}','pending',1 FROM installs WHERE flow_id='f-alpha' AND version=2;
         INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES ('f-alpha','m.ev','k2','{}','backlog',60);",
    )
    .unwrap();
    let released = release(&t, AGENT, CUT, "holder-b", 100).unwrap();
    t.commit().unwrap();
    assert_eq!(
        released.flows,
        ["f-alpha", "f-beta", "remind-at_0011223344556677"]
    );
    // The event queued before the cut and the one queued during the freeze.
    assert_eq!(released.queued_events, 2);
    assert_eq!(
        hold(&source, AGENT).unwrap(),
        Some(Hold::Moved {
            cut_id: CUT.into(),
            holder: "holder-b".into()
        })
    );
    assert_eq!(
        rows(
            &source,
            "SELECT flow_id||':'||removed_by||':'||state FROM flows WHERE owner=(SELECT agent_id FROM agent_move_holds) ORDER BY flow_id"
        ),
        [
            "f-alpha:moved:holder-b:disabled",
            "f-beta:moved:holder-b:disabled",
            "remind-at_0011223344556677:moved:holder-b:disabled",
        ]
    );
    assert_eq!(
        rows(&source, "SELECT state FROM event_receipts"),
        ["refused", "refused"]
    );
    assert_eq!(rows(&source, "SELECT state FROM install_cards"), ["stale"]);
    assert_eq!(rows(&source, "SELECT state FROM schedules"), ["disabled"]);
    assert_eq!(
        local(&source, AGENT).unwrap(),
        Local::AtCut,
        "a tombstone holds nothing live"
    );

    // The agent runs on the other computer, gains a kv write, and moves back.
    let mut other = receiver();
    let t = tx(&mut other);
    activate(&t, AGENT, CUT, &staged, 200).unwrap().unwrap();
    t.execute("UPDATE kv SET value='5',revision=5 WHERE key='count'", [])
        .unwrap();
    t.commit().unwrap();
    let back = staged_from(&other, BACK);
    let t = tx(&mut source);
    activate(&t, AGENT, BACK, &back, 300).unwrap().unwrap();
    t.commit().unwrap();
    assert_eq!(
        hold(&source, AGENT).unwrap(),
        None,
        "the tombstone is replaced"
    );
    assert_eq!(
        rows(
            &source,
            "SELECT flow_id||':'||value FROM kv ORDER BY flow_id"
        ),
        ["f-alpha:5", "f-other:9"]
    );
    assert_eq!(
        rows(
            &source,
            "SELECT flow_id||':'||COALESCE(removed_by,'-')||':'||disabled_by FROM flows WHERE flow_id IN ('f-alpha','f-beta') ORDER BY flow_id"
        ),
        ["f-alpha:-:move", "f-beta:-:move"]
    );
    assert_eq!(
        rows(&source, "SELECT CAST(COUNT(*) AS TEXT) FROM install_cards"),
        ["0"]
    );
    assert_eq!(
        rows(&source, "SELECT run_id FROM run_history"),
        ["run-src-1"]
    );
    assert_eq!(
        rows(&source, "SELECT CAST(COUNT(*) AS TEXT) FROM run_snapshots"),
        ["1"]
    );
    assert_eq!(
        rows(&source, "PRAGMA foreign_key_check"),
        Vec::<String>::new()
    );
}

/// The trigger of a lifetime's setup run and the id of a lifecycle event are
/// made of these numbers, so neither may come twice on one computer.
#[test]
fn an_older_cut_never_lowers_an_instances_lifetime_or_event_number() {
    for (here, incoming, kept) in [
        ((3, 7), (1, 2), "3:7"),
        ((1, 2), (3, 7), "3:7"),
        ((3, 2), (1, 7), "3:7"),
    ] {
        let mut conn = migrated();
        populate(&conn);
        let numbers = |conn: &Connection, (incarnation, seq): (i64, i64)| {
            conn.execute(
                "UPDATE template_instances SET incarnation=?1,seq=?2",
                [incarnation, seq],
            )
            .unwrap();
        };
        numbers(&conn, incoming);
        let staged = staged_from(&conn, BACK);
        numbers(&conn, here);
        // This computer still owed the creation run of its own lifetime. The
        // incoming copy brings that lifetime's number, and its run is done.
        conn.execute(
            "INSERT INTO meta(key,value) VALUES('creation_missing:remind-at_0011223344556677',?1)",
            [here.0.to_string()],
        )
        .unwrap();
        let t = tx(&mut conn);
        freeze(&t, AGENT, CUT, 1).unwrap().unwrap();
        release(&t, AGENT, CUT, "holder-b", 100).unwrap();
        activate(&t, AGENT, BACK, &staged, 300).unwrap().unwrap();
        t.commit().unwrap();
        assert_eq!(
            rows(
                &conn,
                "SELECT incarnation||':'||seq FROM template_instances"
            ),
            [kept]
        );
        assert!(
            rows(
                &conn,
                "SELECT key FROM meta WHERE key LIKE 'creation_missing:%'"
            )
            .is_empty()
        );
    }
}

#[test]
fn a_moved_creation_marker_names_the_receivers_incarnation_after_its_floor() {
    let mut conn = migrated();
    populate(&conn);
    let flow = "remind-at_0011223344556677";
    let key = crate::templates::missing_creation_key(flow);
    conn.execute("INSERT INTO meta(key,value) VALUES(?1,'1')", [&key])
        .unwrap();
    let staged = staged_from(&conn, BACK);
    conn.execute("UPDATE template_instances SET incarnation=3,seq=7", [])
        .unwrap();

    let t = tx(&mut conn);
    freeze(&t, AGENT, CUT, 1).unwrap().unwrap();
    release(&t, AGENT, CUT, "holder-b", 100).unwrap();
    activate(&t, AGENT, BACK, &staged, 300).unwrap().unwrap();
    t.commit().unwrap();
    assert_eq!(
        rows(
            &conn,
            "SELECT incarnation||':'||seq FROM template_instances"
        ),
        ["3:7"]
    );
    let marker: String = conn
        .query_row("SELECT value FROM meta WHERE key=?1", [&key], |r| r.get(0))
        .unwrap();
    assert_eq!(marker, "3");

    let check_export = |source| {
        let again = staged_from(&conn, CUT);
        let instance = again.of_kind("instance").next().unwrap();
        assert_eq!(instance["incarnation"], 3);
        assert_eq!(instance["creation_missing"], source);
    };
    check_export(1);
    conn.execute(
        "UPDATE meta SET value='2:1' WHERE key=?1",
        [crate::templates::creation_source_key(flow)],
    )
    .unwrap();
    check_export(3);
    for bad in ["3", "3:0", "3:4", "3:not-a-number", "bad:1"] {
        conn.execute(
            "UPDATE meta SET value=?1 WHERE key=?2",
            params![bad, crate::templates::creation_source_key(flow)],
        )
        .unwrap();
        assert!(matches!(
            crate::templates::creation_source_incarnation(&conn, flow),
            Err(crate::CoreError::Corrupt(_))
        ));
    }
}

#[test]
fn a_flow_owned_by_someone_else_here_is_a_collision() {
    let source = migrated();
    populate(&source);
    let staged = staged_from(&source, CUT);
    let mut receiver = receiver();
    receiver
        .execute_batch(
            "INSERT INTO flows(flow_id,owner,created_at) VALUES ('f-beta','agent_other',1)",
        )
        .unwrap();
    assert_eq!(
        collision(&receiver, AGENT, &staged).unwrap(),
        Some(Collision {
            flow_id: "f-beta".into(),
            owner: Some("agent_other".into())
        })
    );
    let t = tx(&mut receiver);
    let refused = activate(&t, AGENT, CUT, &staged, 1).unwrap().unwrap_err();
    t.commit().unwrap();
    assert!(matches!(refused, ActivateRefusal::Collision(_)));
    assert_eq!(
        rows(&receiver, "SELECT flow_id FROM flows"),
        ["f-beta"],
        "nothing written"
    );
}

#[test]
fn a_live_local_copy_with_new_data_is_a_fork() {
    let source = migrated();
    populate(&source);
    let staged = staged_from(&source, CUT);
    let mut receiver = receiver();
    let t = tx(&mut receiver);
    activate(&t, AGENT, CUT, &staged, 1).unwrap().unwrap();
    // Record the imported cut's fingerprint, as the agent-data service does
    // after `activate`.
    save_cut(
        &t,
        &Cut {
            cut_id: CUT.into(),
            agent: Some(AGENT.into()),
            side: "receiver".into(),
            step: "activated".into(),
            refs: json!([]),
            session_ref: Some("0".repeat(32)),
            end_offset: None,
            digest: None,
            fingerprint: Some(fingerprint(&t, AGENT).unwrap()),
            dropped: None,
        },
        1,
    )
    .unwrap();
    t.commit().unwrap();
    assert_eq!(
        local(&receiver, AGENT).unwrap(),
        Local::AtCut,
        "matching the last cut"
    );
    receiver
        .execute_batch(
            "INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES ('f-alpha','new','1',1,1)",
        )
        .unwrap();
    assert_eq!(local(&receiver, AGENT).unwrap(), Local::Advanced);
    let before = rows(&receiver, "SELECT key FROM kv ORDER BY key");
    let t = tx(&mut receiver);
    assert_eq!(
        activate(&t, AGENT, BACK, &staged, 2).unwrap(),
        Err(ActivateRefusal::Advanced)
    );
    t.commit().unwrap();
    assert_eq!(rows(&receiver, "SELECT key FROM kv ORDER BY key"), before);
}

#[test]
fn the_latest_cut_counts_even_if_the_clock_was_put_back_before_it() {
    let mut conn = migrated();
    populate(&conn);
    let t = tx(&mut conn);
    // The earlier cut has the greater id and the later time on the clock.
    for (cut_id, fingerprint, now) in [
        (BACK, "an older state".to_owned(), 5_000),
        (CUT, fingerprint(&t, AGENT).unwrap(), 1_000),
    ] {
        save_cut(
            &t,
            &Cut {
                cut_id: cut_id.into(),
                agent: Some(AGENT.into()),
                side: "receiver".into(),
                step: "activated".into(),
                refs: json!([]),
                session_ref: Some("0".repeat(32)),
                end_offset: None,
                digest: None,
                fingerprint: Some(fingerprint),
                dropped: None,
            },
            now,
        )
        .unwrap();
    }
    assert_eq!(local(&t, AGENT).unwrap(), Local::AtCut);
}

#[test]
fn activate_refuses_a_live_run_on_an_at_cut_receiver() {
    let source = migrated();
    populate(&source);
    source
        .execute(
            "UPDATE kv SET value='5',revision=5 WHERE flow_id='f-alpha'",
            [],
        )
        .unwrap();
    let staged = staged_from(&source, BACK);
    let mut receiver = migrated();
    populate(&receiver);
    let t = tx(&mut receiver);
    save_cut(
        &t,
        &Cut {
            cut_id: CUT.into(),
            agent: Some(AGENT.into()),
            side: "receiver".into(),
            step: "activated".into(),
            refs: json!([]),
            session_ref: Some("0".repeat(32)),
            end_offset: None,
            digest: None,
            fingerprint: Some(fingerprint(&t, AGENT).unwrap()),
            dropped: None,
        },
        1,
    )
    .unwrap();
    t.execute_batch(
        "INSERT INTO live_runs(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance,snapshot_id)
         VALUES('run-live','f-alpha',1,'live','manual','{}',1,70,2,1,0,0,100,'{}','{}','[]',0,41)",
    )
    .unwrap();
    t.commit().unwrap();
    assert_eq!(local(&receiver, AGENT).unwrap(), Local::AtCut);

    let t = tx(&mut receiver);
    let before = t.total_changes();
    assert_eq!(
        activate(&t, AGENT, BACK, &staged, 2).unwrap(),
        Err(ActivateRefusal::Busy(Busy {
            code: "run_active",
            reason: "flow f-alpha has a run in progress".into(),
        }))
    );
    assert_eq!(t.total_changes(), before, "busy activate must not write");
    t.commit().unwrap();
    let kv = "SELECT value FROM kv WHERE flow_id='f-alpha' AND key='count'";
    assert_eq!(rows(&receiver, kv), ["4"]);

    let t = tx(&mut receiver);
    t.execute("DELETE FROM live_runs WHERE run_id='run-live'", [])
        .unwrap();
    activate(&t, AGENT, BACK, &staged, 3).unwrap().unwrap();
    t.commit().unwrap();
    assert_eq!(rows(&receiver, kv), ["5"]);
}

#[test]
fn a_refused_write_rolls_back_everything_it_wrote() {
    let source = migrated();
    populate(&source);
    let mut staged = staged_from(&source, CUT);
    // A history row whose snapshot the cut doesn't carry is refused after
    // the flows were already written.
    staged.records.retain(|r| r["kind"] != "snapshot");
    let mut receiver = receiver();
    let t = tx(&mut receiver);
    assert!(matches!(
        activate(&t, AGENT, CUT, &staged, 1).unwrap(),
        Err(ActivateRefusal::Rejected(_))
    ));
    t.commit().unwrap();
    assert_eq!(
        rows(&receiver, "SELECT CAST(COUNT(*) AS TEXT) FROM flows"),
        ["0"]
    );
    assert_eq!(
        rows(
            &receiver,
            "SELECT CAST(COUNT(*) AS TEXT) FROM agent_move_pending"
        ),
        ["0"]
    );
}

#[test]
fn cuts_and_replies_survive_as_rows() {
    let mut conn = migrated();
    let t = tx(&mut conn);
    let cut = Cut {
        cut_id: CUT.into(),
        agent: Some(AGENT.into()),
        side: "source".into(),
        step: "prepared".into(),
        refs: json!([{"ref_kind":"agent","ref":AGENT}]),
        session_ref: Some("0".repeat(32)),
        end_offset: Some(7),
        digest: Some("d".into()),
        fingerprint: None,
        dropped: Some(json!({"queued_event": 1})),
    };
    save_cut(&t, &cut, 1).unwrap();
    record_reply(&t, CUT, "prepare", &json!({"a":1}), &json!({"items":[]})).unwrap();
    record_reply(&t, CUT, "prepare", &json!({"a":2}), &json!({"other":true})).unwrap();
    t.commit().unwrap();
    assert_eq!(super::cut(&conn, CUT).unwrap(), Some(cut));
    assert_eq!(
        recorded_reply(&conn, CUT, "prepare").unwrap(),
        Some((json!({"a":1}), json!({"items":[]}))),
        "the first reply stands"
    );
    assert_eq!(
        recorded_reply(&conn, CUT, "export").unwrap(),
        None::<(Value, Value)>
    );
}

#[test]
fn a_second_cut_of_a_frozen_agent_is_busy() {
    let mut conn = migrated();
    populate(&conn);
    let t = tx(&mut conn);
    freeze(&t, AGENT, CUT, 1).unwrap().unwrap();
    freeze(&t, AGENT, CUT, 2).unwrap().unwrap();
    assert_eq!(
        freeze(&t, AGENT, BACK, 3).unwrap().unwrap_err().code,
        "move_in_progress"
    );
    assert_eq!(
        hold(&t, AGENT).unwrap(),
        Some(Hold::Frozen { cut_id: CUT.into() })
    );
}

#[test]
fn a_local_flow_the_incoming_copy_lacks_ends_removed() {
    let source = migrated();
    populate(&source);
    let staged = staged_from(&source, CUT);
    let mut receiver = receiver();
    // A tombstone of the agent here holds a flow the incoming copy lacks.
    receiver
        .execute_batch(&format!(
            "INSERT INTO flows(flow_id,owner,state,approved_version,disabled_by,disabled_reason,created_at,removed,removed_by)
               VALUES ('f-old','{AGENT}','disabled',1,'move','moved',1,1,'moved:holder-x');
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,approval_ref,installed_at)
               VALUES ('f-old',1,zeroblob(32),'m','s','{AGENT}','approved','core:card',1);
             INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES ('{AGENT}','moved','{BACK}','holder-x',1);"
        ))
        .unwrap();
    let t = tx(&mut receiver);
    activate(&t, AGENT, CUT, &staged, 500).unwrap().unwrap();
    t.commit().unwrap();
    assert_eq!(
        rows(
            &receiver,
            "SELECT state||':'||removed||':'||removed_by||':'||COALESCE(approved_version,'-') FROM flows WHERE flow_id='f-old'"
        ),
        ["disabled:1:moved:replaced:-"]
    );
    assert!(
        rows(
            &receiver,
            "SELECT version FROM installs WHERE flow_id='f-old'"
        )
        .is_empty()
    );
    // It is no longer one of the agent's live flows.
    assert_eq!(
        fingerprint(&receiver, AGENT).unwrap(),
        fingerprint(&source, AGENT).unwrap()
    );
}

#[test]
fn moved_runs_are_admitted_before_any_run_admitted_here() {
    let source = migrated();
    populate(&source);
    source
        .execute_batch("UPDATE run_history SET admit_seq=41")
        .unwrap();
    let staged = staged_from(&source, CUT);
    let mut receiver = receiver();
    receiver
        .execute_batch("INSERT INTO meta(key,value) VALUES('next_run','7') ON CONFLICT(key) DO UPDATE SET value='7'")
        .unwrap();
    let t = tx(&mut receiver);
    activate(&t, AGENT, CUT, &staged, 500).unwrap().unwrap();
    assert_eq!(crate::run_admission::next_sequence(&t).unwrap(), 42);
}

#[test]
fn a_history_row_the_store_refuses_is_a_refusal_not_a_silent_skip() {
    let source = migrated();
    populate(&source);
    let mut staged = staged_from(&source, CUT);
    for record in staged.records.iter_mut().filter(|r| r["kind"] == "history") {
        record.insert("state".into(), json!("not-a-run-state"));
    }
    let mut receiver = receiver();
    let t = tx(&mut receiver);
    assert!(matches!(
        activate(&t, AGENT, CUT, &staged, 1).unwrap(),
        Err(ActivateRefusal::Rejected(m)) if m.contains("run-src-1")
    ));
    t.commit().unwrap();
    assert_eq!(
        rows(&receiver, "SELECT CAST(COUNT(*) AS TEXT) FROM flows"),
        ["0"]
    );
}

/// `held` answers what the view answers, for flows with and without an owner,
/// any authors of their versions, and every kind of hold.
#[test]
fn held_finds_the_same_flows_as_the_view() {
    let conn = migrated();
    let agents = ["a", "b", "c"];
    let owners = [None, Some("a"), Some("b"), Some("operator")];
    // Authors of a flow's versions, oldest first; one flow has no version.
    let authors: [&[&str]; 8] = [
        &[],
        &["a"],
        &["a", "a"],
        &["a", "b"],
        &["b", "a", "b"],
        &["c"],
        &["operator"],
        &["operator", "a"],
    ];
    for (o, owner) in owners.iter().enumerate() {
        for (n, authors) in authors.iter().enumerate() {
            let flow = format!("flow-{o}-{n}");
            conn.execute(
                "INSERT INTO flows(flow_id,owner,created_at) VALUES (?1,?2,0)",
                rusqlite::params![flow, owner],
            )
            .unwrap();
            for (version, author) in (1..).zip(authors.iter()) {
                conn.execute(
                    "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                     VALUES (?1,?2,zeroblob(32),'{}','',?3,'validated',0)",
                    rusqlite::params![flow, version, author],
                )
                .unwrap();
            }
        }
    }
    let kinds = [None, Some("frozen"), Some("moved"), Some("archived")];
    let mut found = 0;
    for combination in 0..kinds.len().pow(3) {
        conn.execute("DELETE FROM agent_move_holds WHERE agent_id<>''", [])
            .unwrap();
        for (n, agent) in (0..).zip(agents) {
            if let Some(kind) = kinds[combination / kinds.len().pow(n) % kinds.len()] {
                conn.execute(
                    "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,?2,'cut',?3,0)",
                    rusqlite::params![agent, kind, (kind != "frozen").then_some("elsewhere")],
                )
                .unwrap();
            }
        }
        for which in ["TRUE", "hold.kind<>'moved'", "hold.kind<>'frozen'"] {
            let view = rows(
                &conn,
                &format!(
                    "SELECT flow_id FROM agent_move_held_flows hold WHERE {which} ORDER BY flow_id"
                ),
            );
            let direct = rows(
                &conn,
                &format!(
                    "SELECT f.flow_id FROM flows f WHERE {} ORDER BY f.flow_id",
                    held("f.flow_id", which)
                ),
            );
            assert_eq!(direct, view, "holds {combination}, {which}");
            found += direct.len();
        }
        let all = rows(&conn, "SELECT flow_id FROM flows ORDER BY flow_id");
        let view = rows(&conn, "SELECT flow_id FROM agent_move_held_flows");
        for flow in all {
            assert_eq!(flow_held(&conn, &flow).unwrap(), view.contains(&flow));
        }
    }
    assert!(found > 0);
    assert!(!flow_held(&conn, "unknown").unwrap());
}

/// The reads of a run and its calls are prepared once, not again for each run
/// of the history.
#[test]
fn encoding_prepares_no_statement_for_each_run() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let prepared = |runs: usize| {
        let mut conn = migrated();
        populate(&conn);
        let columns: Vec<String> = rows(&conn, "SELECT name FROM pragma_table_info('run_history')");
        let kept: Vec<_> = columns
            .iter()
            .filter(|name| *name != "run_id" && *name != "trigger_id")
            .map(String::as_str)
            .collect();
        let kept = kept.join(",");
        for n in 1..runs {
            conn.execute(
                &format!(
                    "INSERT INTO run_history(run_id,trigger_id,{kept})
                     SELECT run_id||?1,trigger_id||?1,{kept} FROM run_history ORDER BY rowid LIMIT 1"
                ),
                [format!("-{n}")],
            )
            .unwrap();
        }
        // SQLite asks for each column a statement reads while it prepares it.
        let reads = Arc::new(AtomicUsize::new(0));
        let counted = reads.clone();
        conn.authorizer(Some(move |context: AuthContext<'_>| {
            if let AuthAction::Read {
                table_name: "run_history" | "run_calls",
                ..
            } = context.action
            {
                counted.fetch_add(1, Ordering::Relaxed);
            }
            Authorization::Allow
        }))
        .unwrap();
        let bytes = encode(&conn, AGENT, CUT).unwrap().unwrap();
        (reads.load(Ordering::Relaxed), bytes.len())
    };
    let (few, short) = prepared(2);
    let (many, long) = prepared(40);
    assert!(long > short, "the runs are in the stream");
    assert_eq!(few, many);
}

pub(super) struct RestoreCopy(PathBuf);

impl RestoreCopy {
    pub(super) fn new() -> Self {
        use std::sync::Arc;

        let copy = Self(crate::test_support::timestamp_scratch(
            "agent-move",
            "restored",
        ));
        crate::run_cutover::Migration::new(
            Arc::new(copy.open()),
            copy.0.join("run-log"),
            Arc::new(crate::NoHooks),
        )
        .run()
        .unwrap();
        copy
    }

    pub(super) fn open(&self) -> crate::Store {
        crate::Store::open_serving(self.0.join("core.db"), crate::Durability::throwaway()).unwrap()
    }

    pub(super) fn prepare_and_simulate_release(
        &self,
        store: crate::Store,
        now: i64,
    ) -> crate::Store {
        use crate::restore_at_rest::{Inputs, prepare, programs_tests::simulate_release};

        // A backup carries the SQLite database state, not the live run log.
        drop(store);
        std::fs::remove_dir_all(self.0.join("run-log")).unwrap();
        let store = self.open();
        prepare(
            &store,
            Inputs {
                run_id: "arrival-at-a-restored-store",
                this_computer: true,
                restored_at_ms: now,
                read_at_ms: now,
            },
        )
        .unwrap();
        drop(store);
        let held = self.open();
        // Model the post-retirement released rows; this doesn't run retirement
        // or the review writer. The prepared stops and use marks stay as written.
        held.write(|tx| {
            tx.execute_batch(&format!(
                "UPDATE obligations SET state='settled',receipt_unknown=1,settled_at={now} WHERE state='unknown';
                 UPDATE decision_cards SET state='stale',answered_at={now} WHERE state='open';
                 UPDATE install_cards SET state='refused',decided_by='basal',decided_at={now} WHERE state='pending';"
            ))?;
            Ok(())
        }).unwrap();
        simulate_release(&held);
        drop(held);
        let released = self.open();
        assert!(matches!(
            released.restore_hold(),
            crate::RestoreHold::Absent
        ));
        released
    }
}

impl Drop for RestoreCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn restored_copy() -> (RestoreCopy, crate::Store) {
    let copy = RestoreCopy::new();
    let store = copy.open();
    store.write(|tx| {
        populate(tx);
        tx.execute_batch(
            "UPDATE template_instances SET incarnation=7,seq=19;
             INSERT INTO flows(flow_id,owner,created_at,state,disabled_by,disabled_reason,disabled_at,agent_retirement)
                 SELECT 'f-retired',owner,created_at,'disabled','agent_retired','agent_retired',100,'{}' FROM flows WHERE flow_id='f-alpha';
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 SELECT 'f-retired',version,code_hash,manifest,script,author,'validated',installed_at FROM installs WHERE flow_id='f-alpha' AND version=2;
             INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at)
                 SELECT 'copied-card','f-alpha',2,code_hash,author,'{}','pending',1 FROM installs WHERE flow_id='f-alpha' AND version=2;
             INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at)
                 VALUES ('copied-decision','reenable','f-beta',1,0,'{}','open',1);
             INSERT INTO obligations(run_id,position,state,audit_at,detail) VALUES ('run-src-1',0,'unknown',100,'{}');
             INSERT INTO package_approvals(package,version,code_hash,state,approval_ref)
                 SELECT package,version,code_hash,'approved','stay' FROM package_versions;
             INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
                 SELECT package,version,'item','local',code_hash,script,manifest,0,'[]',0,1 FROM package_versions;
             INSERT INTO persona_off(package,persona_id,off_by,off_at) VALUES ('remind-at','local:test','operator:operator',123);",
        )?;
        Ok(())
    }).unwrap();
    let store = copy.prepare_and_simulate_release(store, 10_000);
    (copy, store)
}

pub(super) fn empty_arrival() -> Staged {
    Staged {
        agent: AGENT.into(),
        cut_id: BACK.into(),
        counts: Default::default(),
        records: vec![],
    }
}

fn save_test_cut(tx: &Transaction, cut_id: &str, side: &str, step: &str, now: i64) -> Result<()> {
    save_cut(
        tx,
        &Cut {
            cut_id: cut_id.into(),
            agent: Some(AGENT.into()),
            side: side.into(),
            step: step.into(),
            refs: json!([]),
            session_ref: Some("0".repeat(32)),
            end_offset: None,
            digest: None,
            fingerprint: Some(fingerprint(tx, AGENT)?),
            dropped: None,
        },
        now,
    )
}

#[test]
fn restored_arrival_replaces_the_whole_old_set_full_or_empty() {
    let source = migrated();
    populate(&source);
    source
        .execute(
            "UPDATE flows SET owner='agent_elsewhere' WHERE flow_id='f-beta'",
            [],
        )
        .unwrap();
    let full = staged_from(&source, BACK);
    assert!(!full.flow_ids().contains(&"f-beta".into()));
    for (with_stream, staged) in [(true, full), (false, empty_arrival())] {
        let (copy, store) = restored_copy();
        store
            .write(|tx| {
                assert_eq!(
                    local(tx, AGENT)?,
                    Local::Advanced,
                    "the backup holds old history and kv"
                );
                assert_eq!(
                    local_for_arrival(tx, AGENT, ArrivalKind::Ordinary)?,
                    Local::Advanced
                );
                assert!(can_replace_restored(tx, AGENT, ArrivalKind::DirectMove)?);
                assert_eq!(
                    local_for_arrival(tx, AGENT, ArrivalKind::DirectMove)?,
                    Local::AtCut
                );
                assert_eq!(busy(tx, AGENT)?, None, "no copied work is still open");
                assert_eq!(
                    rows(tx, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
                    ["operator:restore"]
                );
                let before = encode(tx, AGENT, BACK)?;
                restored_use::mark_used_in_tx(tx, AGENT)?;
                seed_meta(tx, &format!("restore.home.wait:{AGENT}"), "restored")?;
                assert!(home_wait::contains(tx, AGENT)?);
                assert_eq!(
                    encode(tx, AGENT, BACK)?,
                    before,
                    "receiver-local restore evidence never travels"
                );
                restored_use::seed_unused_for_test(tx, AGENT)?;
                activate_for_arrival(tx, AGENT, BACK, &staged, 11_000, ArrivalKind::DirectMove)?
                    .unwrap();
                save_test_cut(tx, BACK, "receiver", "activated", 11_000)?;
                Ok(())
            })
            .unwrap();
        drop(store);
        copy.open().read(|c| {
            assert_eq!(restored_use::read(c, AGENT)?, None);
            assert!(!home_wait::contains(c, AGENT)?);
            assert_eq!(restored_use::read(c, "agent_other")?, Some(RestoreUse::Unused));
            assert_eq!(rows(c, "SELECT flow_id||':'||removed_by||':'||disabled_by FROM flows WHERE flow_id IN ('f-beta','f-retired') ORDER BY flow_id"),
                ["f-beta:moved:replaced:operator:operator", "f-retired:moved:replaced:move"]);
            assert!(rows(c, "SELECT flow_id FROM installs WHERE flow_id IN ('f-beta','f-retired')").is_empty());
            assert!(rows(c, "SELECT card_id FROM install_cards").is_empty());
            assert_eq!(rows(c, "SELECT version||':'||approval_ref FROM installs WHERE flow_id='f-other'"), ["1:core:card"]);
            assert_eq!(rows(c, "SELECT value FROM kv WHERE flow_id='f-other'"), ["9"]);
            assert_eq!(rows(c, "SELECT approval_ref FROM package_approvals"), ["stay"]);
            assert_eq!(rows(c, "SELECT item_id||':'||installed FROM catalog_installs"), ["item:1"]);
            assert_eq!(rows(c, "SELECT persona_id||':'||off_by||':'||off_at FROM persona_off"), ["local:test:operator:operator:123"]);
            assert_eq!(rows(c, "SELECT run_id FROM tombstones WHERE kind='trigger'"), ["run-src-1"]);
            if with_stream {
                assert_eq!(rows(c, "SELECT incarnation||':'||seq FROM template_instances"), ["7:19"]);
                assert_eq!(rows(c, "SELECT state FROM installs WHERE flow_id='f-alpha' AND version=1"), ["validated"]);
                assert_eq!(rows(c, "SELECT disabled_by||':'||disabled_reason FROM flows WHERE flow_id='f-alpha'"), ["move:moved_pending_approval"]);
                assert_eq!(rows(c, "SELECT json_extract(restore,'$.state') FROM agent_move_pending WHERE flow_id='f-alpha'"), ["enabled"]);
                assert_eq!(rows(c, "SELECT run_id FROM run_history"), ["run-src-1"]);
            } else {
                assert!(rows(c, "SELECT flow_id FROM template_instances").is_empty(), "an omitted instance has no floor");
                assert!(rows(c, "SELECT run_id FROM run_history").is_empty());
                assert_eq!(rows(c, "SELECT removed_by||':'||disabled_by FROM flows WHERE flow_id='f-alpha'"), ["moved:replaced:move"]);
            }
            Ok(())
        }).unwrap();
    }
}

const LIVE_RUN: &str = "INSERT INTO live_runs(run_id,flow_id,flow_version,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance,snapshot_id)
    VALUES('run-live','f-alpha',1,'live','manual','{}',1,70,2,1,0,0,100,'{}','{}','[]',0,41)";

#[test]
fn restored_arrival_checks_bad_value_used_and_each_busy_guard() {
    use restored_use::tests::use_records;

    let source = migrated();
    populate(&source);
    let (_copy, store) = restored_copy();
    for staged in [staged_from(&source, BACK), empty_arrival()] {
        for (code, sql) in [
            ("run_active", LIVE_RUN),
            (
                "reconcile_open",
                "UPDATE obligations SET state='unknown',receipt_unknown=0,settled_at=NULL",
            ),
            (
                "reconcile_open",
                "UPDATE decision_cards SET state='open',answered_at=NULL",
            ),
            (
                "approval_open",
                "UPDATE install_cards SET state='pending',decided_by=NULL,decided_at=NULL",
            ),
        ] {
            let result = store.write(|tx| {
                tx.execute(sql, [])?;
                let apply = || {
                    activate_for_arrival(tx, AGENT, BACK, &staged, 11_000, ArrivalKind::DirectMove)
                };
                let changes = tx.total_changes();
                assert!(
                    matches!(apply()?, Err(ActivateRefusal::Busy(b)) if b.code == code),
                    "{code}: {sql}"
                );
                assert_eq!(tx.total_changes(), changes);
                assert_eq!(restored_use::read(tx, AGENT)?, Some(RestoreUse::Unused));

                restored_use::mark_used_in_tx(tx, AGENT)?;
                let changes = tx.total_changes();
                assert_eq!(apply()?, Err(ActivateRefusal::Advanced));
                assert_eq!(tx.total_changes(), changes);
                assert_eq!(restored_use::read(tx, AGENT)?, Some(RestoreUse::Used));

                let key = format!("restore.agent.use:{AGENT}");
                seed_meta(tx, &key, "Used")?;
                let changes = tx.total_changes();
                assert!(matches!(apply(), Err(CoreError::Corrupt(_))));
                assert!(matches!(
                    local_for_arrival(tx, AGENT, ArrivalKind::DirectMove),
                    Err(CoreError::Corrupt(_))
                ));
                assert_eq!(tx.total_changes(), changes);
                assert_eq!(use_records(tx)?[&key], "Used");
                Err::<(), _>(CoreError::Invalid("rollback test cases".into()))
            });
            assert!(matches!(result, Err(CoreError::Invalid(s)) if s == "rollback test cases"));
        }
    }
}

#[test]
fn restored_arrival_used_overrides_a_matching_cut_or_no_live_flows() {
    let (_copy, store) = restored_copy();
    store.write(|tx| {
        save_test_cut(tx, CUT, "receiver", "activated", 10_001)?;
        assert_eq!(local(tx, AGENT)?, Local::AtCut);
        restored_use::mark_used_in_tx(tx, AGENT)?;
        assert_eq!(local(tx, AGENT)?, Local::Advanced, "the cut fingerprint still matches");
        tx.execute("UPDATE flows SET removed=1,removed_by='moved:test' WHERE owner=?1", [AGENT])?;
        assert!(!has_live_flows(tx, AGENT)?);
        for kind in [ArrivalKind::DirectMove, ArrivalKind::Ordinary] {
            assert_eq!(local_for_arrival(tx, AGENT, kind)?, Local::Advanced);
            let why = advance(tx, AGENT)?;
            assert_eq!(why.code, "local_changes_since_cut");
            assert_eq!(why.sentence(200), "This Fonso's automations were used on the destination computer after the backup was restored.");
        }
        Ok(())
    }).unwrap();
}

#[test]
fn restored_arrival_cannot_replace_a_matching_frozen_export() {
    let source = migrated();
    populate(&source);
    for staged in [staged_from(&source, BACK), empty_arrival()] {
        let (_copy, store) = restored_copy();
        store.write(|tx| {
            save_test_cut(tx, BACK, "receiver", "imported", 10_001)?;
            // Before the outbound freeze the unused record overrides history.
            assert!(can_replace_restored(tx, AGENT, ArrivalKind::DirectMove)?);
            freeze(tx, AGENT, CUT, 10_002)?.unwrap();
            assert_eq!(local_for_arrival(tx, AGENT, ArrivalKind::DirectMove)?, Local::Advanced);
            save_test_cut(tx, CUT, "source", "exported", 10_003)?;
            assert_eq!(local_for_arrival(tx, AGENT, ArrivalKind::DirectMove)?, Local::AtCut);
            assert!(!can_replace_restored(tx, AGENT, ArrivalKind::DirectMove)?);
            let cuts = (cut(tx, CUT)?, cut(tx, BACK)?);
            let changes = tx.total_changes();
            assert!(matches!(
                activate_for_arrival(tx, AGENT, BACK, &staged, 10_004, ArrivalKind::DirectMove)?,
                Err(ActivateRefusal::Busy(b)) if b.code == "move_in_progress"
            ));
            assert_eq!(tx.total_changes(), changes);
            assert_eq!((cut(tx, CUT)?, cut(tx, BACK)?), cuts);
            assert_eq!(hold(tx, AGENT)?, Some(Hold::Frozen { cut_id: CUT.into() }));
            assert_eq!(restored_use::read(tx, AGENT)?, Some(RestoreUse::Unused));

            lift(tx, AGENT, CUT, 10_005)?;
            assert!(can_replace_restored(tx, AGENT, ArrivalKind::DirectMove)?);
            activate_for_arrival(tx, AGENT, BACK, &staged, 10_006, ArrivalKind::DirectMove)?.unwrap();
            assert_eq!(restored_use::read(tx, AGENT)?, None);
            Ok(())
        }).unwrap();
    }
}

#[test]
fn restored_arrival_ordinary_activation_keeps_own_unused_scripts() {
    for kind in [ArrivalKind::Ordinary, ArrivalKind::DirectMove] {
        let copy = RestoreCopy::new();
        let store = copy.open();
        store.write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,owner,created_at) VALUES ('only-here',?1,1)", [AGENT])?;
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at) VALUES ('only-here',1,zeroblob(32),'{}','',?1,'validated',1)", [AGENT])?;
            Ok(())
        }).unwrap();
        let store = copy.prepare_and_simulate_release(store, 10_000);
        store
            .write(|tx| {
                if kind == ArrivalKind::DirectMove {
                    restored_use::clear_in_tx(tx, AGENT)?;
                }
                assert_eq!(local_for_arrival(tx, AGENT, kind)?, Local::Unused);
                activate_for_arrival(tx, AGENT, BACK, &empty_arrival(), 11_000, kind)?.unwrap();
                assert_eq!(rows(tx, "SELECT flow_id FROM installs"), ["only-here"]);
                assert_eq!(restored_use::read(tx, AGENT)?, None);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn restored_arrival_ordinary_activation_only_refuses_live_runs_as_busy() {
    for marked in [false, true] {
        let (_copy, store) = restored_copy();
        store
            .write(|tx| {
                if !marked {
                    restored_use::clear_in_tx(tx, AGENT)?;
                }
                save_test_cut(tx, CUT, "receiver", "activated", 10_001)?;
                tx.execute_batch(LIVE_RUN)?;
                assert!(
                    matches!(activate(tx, AGENT, BACK, &empty_arrival(), 10_002)?,
                Err(ActivateRefusal::Busy(b)) if b.code == "run_active")
                );
                tx.execute("DELETE FROM live_runs", [])?;
                tx.execute(
                    "UPDATE install_cards SET state='pending',decided_by=NULL,decided_at=NULL",
                    [],
                )?;
                tx.execute(
                    "UPDATE decision_cards SET state='open',answered_at=NULL",
                    [],
                )?;
                assert_eq!(busy(tx, AGENT)?.unwrap().code, "reconcile_open");
                activate(tx, AGENT, BACK, &empty_arrival(), 10_003)?.unwrap();
                assert_eq!(restored_use::read(tx, AGENT)?, None);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn restored_arrival_collision_and_staged_write_failure_keep_both_owners() {
    let source = migrated();
    populate(&source);
    let full = staged_from(&source, BACK);
    let mut broken = full.clone();
    broken.records.retain(|r| r["kind"] != "snapshot");
    source
        .execute("UPDATE flows SET owner=?1 WHERE flow_id='f-other'", [AGENT])
        .unwrap();
    let crossing = staged_from(&source, BACK);
    let (_copy, store) = restored_copy();
    store.write(|tx| {
        let marks = restored_use::tests::use_records(tx)?;
        let fingerprints = || Ok::<_, CoreError>((fingerprint(tx, AGENT)?, fingerprint(tx, "agent_other")?));
        let before = fingerprints()?;
        let changes = tx.total_changes();
        assert_eq!(activate_for_arrival(tx, AGENT, BACK, &crossing, 11_000, ArrivalKind::DirectMove)?,
            Err(ActivateRefusal::Collision(Collision { flow_id: "f-other".into(), owner: Some("agent_other".into()) })));
        assert_eq!(tx.total_changes(), changes);
        assert!(matches!(activate_for_arrival(tx, AGENT, BACK, &broken, 11_000, ArrivalKind::DirectMove)?,
            Err(ActivateRefusal::Rejected(message)) if message.contains("doesn't carry")));
        assert_eq!(fingerprints()?, before);
        assert_eq!(restored_use::tests::use_records(tx)?, marks);
        assert_eq!(rows(tx, "SELECT state FROM install_cards"), ["refused"]);
        assert_eq!(rows(tx, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"), ["operator:restore"]);
        Ok(())
    }).unwrap();
}

#[test]
fn restored_departure_only_clears_the_used_mark_on_commit() {
    for archives in [false, true] {
        let (copy, store) = restored_copy();
        store
            .write(|tx| {
                restored_use::mark_used_in_tx(tx, AGENT)?;
                seed_meta(tx, &format!("restore.home.wait:{AGENT}"), "restored")?;
                seed_meta(tx, "restore.home.wait:agent_other", "restored")?;
                freeze(tx, AGENT, CUT, 10_001)?.unwrap();
                assert!(home_wait::contains(tx, AGENT)?);
                lift(tx, AGENT, CUT, 10_002)?;
                assert!(home_wait::contains(tx, AGENT)?);
                assert_eq!(restored_use::read(tx, AGENT)?, Some(RestoreUse::Used));
                freeze(tx, AGENT, CUT, 10_003)?.unwrap();
                Ok(())
            })
            .unwrap();
        let deliver = |tx: &Transaction| {
            if archives {
                archive(tx, AGENT, CUT, "archive", 10_004)?;
            } else {
                release(tx, AGENT, CUT, "other-computer", 10_004)?;
            }
            assert_eq!(restored_use::read(tx, AGENT)?, None);
            assert!(!home_wait::contains(tx, AGENT)?);
            save_test_cut(tx, CUT, "source", "released", 10_004)?;
            Ok(())
        };
        let failed = store.write(|tx| {
            deliver(tx)?;
            Err::<(), _>(CoreError::Invalid("rollback departure".into()))
        });
        assert!(matches!(failed, Err(CoreError::Invalid(s)) if s == "rollback departure"));
        store
            .write(|tx| {
                assert_eq!(restored_use::read(tx, AGENT)?, Some(RestoreUse::Used));
                assert!(home_wait::contains(tx, AGENT)?);
                assert_eq!(hold(tx, AGENT)?, Some(Hold::Frozen { cut_id: CUT.into() }));
                assert_eq!(cut(tx, CUT)?, None);
                deliver(tx)
            })
            .unwrap();
        drop(store);
        copy.open()
            .read(|c| {
                assert_eq!(restored_use::read(c, AGENT)?, None);
                assert!(!home_wait::contains(c, AGENT)?);
                assert!(home_wait::contains(c, "agent_other")?);
                assert_eq!(
                    restored_use::read(c, "agent_other")?,
                    Some(RestoreUse::Unused)
                );
                let stop = if archives { "operator:restore" } else { "move" };
                assert_eq!(
                    rows(c, "SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
                    [stop]
                );
                assert_eq!(
                    rows(c, "SELECT disabled_by FROM flows WHERE flow_id='f-beta'"),
                    ["operator:operator"]
                );
                assert_eq!(cut(c, CUT)?.unwrap().step, "released");
                assert_eq!(local(c, AGENT)?, Local::AtCut);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn restored_archive_reopen_clears_a_wait_only_for_the_matching_hold() {
    let (_copy, store) = restored_copy();
    store
        .write(|tx| {
            archive(tx, AGENT, CUT, "archive", 10_004)?;
            seed_meta(tx, &format!("restore.home.wait:{AGENT}"), "restored")?;
            assert!(!reopen(tx, AGENT, BACK, 10_005)?);
            assert!(home_wait::contains(tx, AGENT)?);
            assert!(reopen(tx, AGENT, CUT, 10_005)?);
            assert!(!home_wait::contains(tx, AGENT)?);
            Ok(())
        })
        .unwrap();
}
