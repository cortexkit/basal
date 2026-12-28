use std::{collections::BTreeSet, path::Path, sync::Arc};

use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use rusqlite::{Connection, Transaction, params, types::Value as SqlValue};
use serde_json::json;

use super::{finish, withdraw};
use crate::restore_at_rest::{
    Inputs,
    binding::Evidence,
    interrupted::tests::dump,
    load_binding, prepare,
    programs_tests::simulate_release,
    retire_requests,
    stopped::tests::{run, schedule},
};
use crate::{
    Config, CoreError, Durability, NoHooks, Runtime, Store, agent_move,
    catalog_consumer::{ActiveReconcile, Commit, Root},
    packages::{PackageReconciler, instance_id},
    runtime_authorization_regressions::{TestRuntime, connection},
};

mod origin;

const PACKAGE: &str = "restore-detach";
const SERVING: &str = "serving";
const ABSENT: &str = "absent";
const COLLISION: &str = "collision";
const ARCHIVED: &str = "archived";
const MOVED: &str = "moved";
const RELEASE_AT: i64 = 20_000;

fn catalog(rt: &Runtime, generation: i64, version: Option<u32>) -> Commit {
    let root = version.map(|version| {
        rt.prepare_catalog_root(Root {
            item_id: format!("item-{version}"),
            incarnation: "fixture".into(),
            catalog_semver: format!("{version}.0.0"),
            archive_sha256: "00".repeat(32),
            package: PACKAGE.into(),
            version,
            script: "return 1;".into(),
            manifest: json!({
                "id":PACKAGE,"version":version,"state_epoch":1,
                "purpose":"Test restored removals.",
                "explanation":"A scheduled flow used by an individual agent.",
                "trigger":{"schedule":{"interval":"1h"}},"status":[SERVING],
            })
            .to_string(),
        })
        .unwrap()
    });
    let commit = rt
        .commit_catalog_generation(
            rt.catalog_progress().unwrap().committed,
            &format!("generation-{generation}"),
            root.as_slice(),
            &[],
        )
        .unwrap();
    if root.is_none() {
        assert!(matches!(
            rt.reconcile_active_catalog(
                rt.catalog_progress().unwrap().committed,
                &Default::default(),
                None
            )
            .unwrap(),
            ActiveReconcile::Complete
        ));
    }
    commit
}

fn ensure(rt: &Runtime, agent: &str) -> String {
    let reply = rt
        .ensure_catalog_instance(
            PackageReconciler::Core,
            PACKAGE,
            agent,
            1,
            Default::default(),
        )
        .unwrap();
    assert_eq!(reply["state"], "pending");
    reply["card_id"].as_str().unwrap().into()
}

fn file_answer(rt: &Runtime, id: &str) -> InstallAnswer {
    rt.store()
        .write(|tx| {
            let (subject, version, code_hash, attempt) = tx.query_row(
            "UPDATE catalog_copy_cards SET provider='cingulate',request_id=card_id,binding='{}',
                 send_result='filed',had_statements=1 WHERE card_id=?1
             RETURNING flow_id,version,lower(hex(code_hash)),attempt",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
            Ok(InstallAnswer {
                kind: InstallKind::Flow,
                elicitation_id: id.into(),
                dedup_key: None,
                subject,
                version,
                code_hash,
                binding: json!({}),
                attempt,
                choice: InstallChoice::Approved,
                presence_verified: true,
            })
        })
        .unwrap()
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

fn received_backlog(tx: &Transaction<'_>, flow: &str) -> crate::Result<()> {
    tx.execute(
        "INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at)
         VALUES (?1,'fixture','event','{}','backlog',1)",
        [flow],
    )?;
    Ok(())
}

pub(in crate::restore_at_rest) fn stage(source: &Store) -> Store {
    let path = source
        .read(|conn| {
            let root = Path::new(conn.path().unwrap())
                .parent()
                .unwrap()
                .join("placed");
            std::fs::create_dir(&root).unwrap();
            let path = root.join("core.db");
            conn.execute("VACUUM INTO ?1", [path.to_str().unwrap()])?;
            Ok(path)
        })
        .unwrap();
    let staged = Store::open(&path, Durability::throwaway()).unwrap();
    prepare(
        &staged,
        Inputs {
            run_id: "restored-detach",
            this_computer: true,
            restored_at_ms: 10_000,
            read_at_ms: 1,
        },
    )
    .unwrap();
    drop(staged);
    Store::open_serving(path, Durability::throwaway()).unwrap()
}

pub(in crate::restore_at_rest) fn deferred_backup() -> (TestRuntime, InstallAnswer) {
    let f = TestRuntime::new();
    let rt = &f.rt;
    for agent in [SERVING, ABSENT, COLLISION, ARCHIVED] {
        f.catalog.add_agent(agent);
    }
    catalog(rt, 1, Some(1));
    let serving = file_answer(rt, &ensure(rt, SERVING));
    let path = basal_host::DecisionPath::Consent("cingulate".into());
    assert!(rt.answer_install_on(&path, &serving).unwrap());
    catalog(rt, 2, Some(2));
    let update = rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT card_id FROM catalog_copy_cards WHERE state='pending'",
                [],
                |row| row.get::<_, String>(0),
            )?)
        })
        .unwrap();
    let old_answer = file_answer(rt, &update);
    for agent in [ABSENT, COLLISION, ARCHIVED] {
        ensure(rt, agent);
    }
    let serving = instance_id(PACKAGE, SERVING);
    let collision = instance_id(PACKAGE, COLLISION);
    rt.store().write(|tx| {
        for agent in [SERVING, ABSENT, COLLISION] {
            agent_move::freeze(tx, agent, &format!("cut-{agent}"), 1)?.unwrap();
        }
        tx.execute("INSERT INTO agent_move_holds VALUES (?1,'archived','saved','archive-id',1)", [ARCHIVED])?;
        tx.execute(
            "INSERT INTO flows(flow_id,package,owner,approved_version,created_at)
             VALUES (?1,?2,'other-owner',2,1)",
            params![collision, PACKAGE],
        )?;
        schedule(tx, &collision, r#"{"interval":"1h"}"#, None, true);
        for flow in [&serving, &collision] {
            tx.execute("INSERT INTO kv(flow_id,key,value,bytes,revision) VALUES (?1,'counter','42',2,1)", [flow])?;
        }
        assert_eq!(count(tx, "SELECT count(*) FROM schedules"), 2);
        Ok(())
    }).unwrap();
    catalog(rt, 3, None);
    rt.store().read(|conn| {
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE detach_deferred='moving' AND detach_generation=3"), 3);
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE detach_deferred='archived' AND detach_generation=3"), 1);
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE version=1 AND serving_had_statements=1 AND serving_install_id IS NOT NULL AND update_version=2"), 1);
        Ok(())
    }).unwrap();
    (f, old_answer)
}

const LOCAL: &[&str] = &[
    "catalog_copies",
    "catalog_copy_cards",
    "flows",
    "kv",
    "schedules",
    "event_receipts",
];
const UNTOUCHED: &[&str] = &[
    "outbox",
    "catalog_use_calls",
    "catalog_copy_cards",
    "catalog_copy_history",
    "revoked_install_ids",
    "agent_move_holds",
];

fn rows(conn: &Connection, tables: &[&str]) -> Vec<Vec<Vec<SqlValue>>> {
    tables.iter().map(|table| dump(conn, table)).collect()
}

fn retire_and_finish(tx: &Transaction<'_>) -> crate::Result<()> {
    let Evidence::Held(binding) = load_binding(tx)? else {
        panic!("expected a held store")
    };
    retire_requests::retire(tx, &binding)?;
    let before = rows(tx, UNTOUCHED);
    let uses = agent_move::restored_use::tests::use_records(tx)?;
    finish(tx, &BTreeSet::new(), RELEASE_AT)?;
    assert_eq!(rows(tx, UNTOUCHED), before);
    assert_eq!(agent_move::restored_use::tests::use_records(tx)?, uses);
    Ok(())
}

#[test]
fn restored_detach_finishes_after_retirement_without_rearming_on_reinstall() {
    let (source, old_answer) = deferred_backup();
    let store = stage(source.rt.store());
    let serving = instance_id(PACKAGE, SERVING);
    let collision = instance_id(PACKAGE, COLLISION);
    let before = store
        .write(|tx| {
            assert_eq!(
                count(
                    tx,
                    "SELECT count(*) FROM agent_move_holds WHERE kind='frozen'"
                ),
                0
            );
            assert_eq!(
                count(
                    tx,
                    "SELECT count(*) FROM agent_move_holds WHERE kind='archived'"
                ),
                1
            );
            // Check the detach's waiting-receipt cleanup independently of preparation's sweep.
            received_backlog(tx, &serving)?;
            received_backlog(tx, &collision)?;
            let before = rows(tx, LOCAL);
            assert!(
                matches!(finish(tx, &BTreeSet::new(), RELEASE_AT), Err(CoreError::Corrupt(message))
            if message.contains("pending card remains"))
            );
            assert_eq!(rows(tx, LOCAL), before);
            Ok(before)
        })
        .unwrap();
    let original_seq = store
        .read(|conn| {
            Ok(count(
                conn,
                "SELECT sum(intent_seq) FROM catalog_copies WHERE detach_deferred='moving'",
            ))
        })
        .unwrap();

    let rollback = store.write(|tx| {
        retire_and_finish(tx)?;
        assert_eq!(
            count(tx, "SELECT count(*) FROM catalog_copies WHERE intent='off'"),
            3
        );
        Err::<(), _>(CoreError::Invalid("rollback release test".into()))
    });
    assert!(
        matches!(rollback, Err(CoreError::Invalid(message)) if message == "rollback release test")
    );
    assert_eq!(store.read(|conn| Ok(rows(conn, LOCAL))).unwrap(), before);
    store.write(retire_and_finish).unwrap();
    assert!(crate::restore_at_rest::origin_tests::revokes(&store).is_empty());

    let finished = store.read(|conn| {
        assert_eq!(count(conn, "SELECT sum(intent_seq) FROM catalog_copies WHERE intent='off'"), original_seq + 3);
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE intent='off' AND removed_by='catalog'
             AND detach_deferred IS NULL AND detach_generation IS NULL AND version IS NULL
             AND approved_card_id IS NULL AND approved_via IS NULL AND serving_install_id IS NULL
             AND serving_had_statements=0 AND kv_epoch IS NULL AND update_version IS NULL
             AND update_code IS NULL AND first_use_code IS NULL AND declined_card_id IS NULL
             AND declined_generation IS NULL"), 3);
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE agent_id='archived'
             AND intent='on' AND detach_deferred='archived' AND detach_generation=3"), 1);
        assert_eq!(count(conn, "SELECT count(*) FROM flows"), 2);
        assert_eq!(conn.query_row(
            "SELECT removed_at FROM flows WHERE flow_id=?1 AND removed=1 AND removed_by='catalog' AND approved_version IS NULL",
            [&serving], |r| r.get::<_, i64>(0),
        )?, RELEASE_AT);
        assert_eq!(conn.query_row(
            "SELECT approved_version FROM flows WHERE flow_id=?1 AND removed=0 AND owner='other-owner'",
            [&collision], |r| r.get::<_, i64>(0),
        )?, 2);
        for table in ["kv", "schedules"] {
            assert_eq!(conn.query_row(&format!("SELECT flow_id FROM {table}"), [], |r| r.get::<_, String>(0))?, collision);
            assert_eq!(count(conn, &format!("SELECT count(*) FROM {table}")), 1);
        }
        for (flow, state) in [(&serving, "refused"), (&collision, "backlog")] {
            assert_eq!(conn.query_row("SELECT state FROM event_receipts WHERE flow_id=?1", [flow], |r| r.get::<_, String>(0))?, state);
        }
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copy_cards WHERE state='refused' AND rejected_reason='backup_restored'"), 4);
        Ok(rows(conn, LOCAL))
    }).unwrap();
    store
        .write(|tx| finish(tx, &BTreeSet::new(), RELEASE_AT + 1))
        .unwrap();
    assert_eq!(store.read(|conn| Ok(rows(conn, LOCAL))).unwrap(), finished);

    // Model the completed release for the ordinary Catalog reconciler.
    simulate_release(&store);
    let path = store
        .read(|conn| Ok(conn.path().unwrap().to_owned()))
        .unwrap();
    drop(store);
    let rt = Runtime::new(
        Arc::new(Store::open_serving(path, Durability::throwaway()).unwrap()),
        Arc::new(basal_host::mock::MockHost::new()),
        source.catalog.clone(),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .unwrap();
    assert!(matches!(
        catalog(&rt, 4, Some(3)),
        Commit::Applied {
            reserved_cards: false,
            ..
        }
    ));
    rt.answer_install_on(
        &basal_host::DecisionPath::Consent("cingulate".into()),
        &old_answer,
    )
    .unwrap();
    rt.store().read(|conn| {
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copy_cards"), 5);
        assert_eq!(count(conn, "SELECT count(*) FROM flows WHERE owner='serving' AND (removed=0 OR approved_version IS NOT NULL)"), 0);
        assert_eq!(count(conn, "SELECT count(*) FROM schedules JOIN flows USING (flow_id) WHERE owner='serving'"), 0);
        assert_eq!(count(conn, "SELECT count(*) FROM catalog_copies WHERE intent='off' AND version IS NULL"), 3);
        Ok(())
    }).unwrap();
}

#[test]
fn restored_detach_rejects_an_owned_live_run_without_changing_any_copy() {
    let mut conn = connection();
    let tx = conn.transaction().unwrap();
    tx.execute_batch(
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,detach_deferred,detach_generation) VALUES
             ('a-ready','pkg','ready','on',1,'moving',2),
             ('z-live','pkg','running','on',1,'moving',2);
         INSERT INTO flows(flow_id,package,owner,approved_version,created_at)
             VALUES ('z-live','pkg','running',1,1);",
    ).unwrap();
    run(&tx, "z-live", 2_000, "{}", "{}", true);
    let before = rows(&tx, &["catalog_copies", "flows", "live_runs"]);
    assert!(
        matches!(finish(&tx, &BTreeSet::new(), RELEASE_AT), Err(CoreError::Corrupt(message))
        if message.contains("live run remains") && message.contains("z-live"))
    );
    assert_eq!(rows(&tx, &["catalog_copies", "flows", "live_runs"]), before);
}

#[test]
fn restored_withdrawal_refuses_remaining_live_runs_and_cards() {
    let mut conn = connection();
    let tx = conn.transaction().unwrap();
    tx.execute_batch(
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq) VALUES
             ('busy','pkg','agent','on',1);
         INSERT INTO flows(flow_id,package,owner,approved_version,created_at)
             VALUES ('busy','pkg','agent',1,1);
         INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,
                                        install_id,intent_seq,state,created_at)
             VALUES ('busy',1,1,'card','ensure',zeroblob(32),'install',1,'pending',1);",
    )
    .unwrap();
    let before = rows(&tx, LOCAL);
    assert!(
        matches!(withdraw(&tx, "pkg", 2, &BTreeSet::new(), RELEASE_AT),
        Err(CoreError::Corrupt(message)) if message == "pending card remains for Catalog withdrawal of busy")
    );
    assert_eq!(rows(&tx, LOCAL), before);

    tx.execute("DELETE FROM catalog_copy_cards", []).unwrap();
    run(&tx, "busy", 2_000, "{}", "{}", true);
    let before = rows(&tx, LOCAL);
    assert!(
        matches!(withdraw(&tx, "pkg", 2, &BTreeSet::new(), RELEASE_AT),
        Err(CoreError::Corrupt(message)) if message == "live run remains for Catalog withdrawal of busy")
    );
    assert_eq!(rows(&tx, LOCAL), before);
}

#[test]
fn restored_detach_leaves_held_and_unrelated_intents_untouched() {
    let mut conn = connection();
    let tx = conn.transaction().unwrap();
    tx.execute_batch(
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,detach_deferred,detach_generation) VALUES
             ('held-moved','pkg','moved','on',4,'moving',2),
             ('held-frozen','pkg','frozen','on',4,'moving',2),
             ('archive','pkg','saved','on',4,'archived',2),
             ('missing-generation','pkg','incomplete','on',4,'moving',NULL),
             ('ordinary','pkg','unrelated','on',4,NULL,NULL);
         INSERT INTO agent_move_holds VALUES ('frozen','frozen','unfinished',NULL,1);",
    ).unwrap();
    tx.execute(
        "INSERT INTO agent_move_holds VALUES (?1,'moved','sent','other-computer',1)",
        [MOVED],
    )
    .unwrap();
    let before = rows(&tx, LOCAL);
    finish(&tx, &BTreeSet::new(), RELEASE_AT).unwrap();
    assert_eq!(rows(&tx, LOCAL), before);
}
