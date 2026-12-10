use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use basal_core::schema::{MIGRATIONS, NAMESPACE};
use basal_core::{Durability, Store};
use cortexkit_store::{SqliteStore, open_sqlite};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "basal-approval-migrations-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn db(&self) -> PathBuf {
        self.0.join("store.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_test_store(path: &Path) -> SqliteStore {
    basal_core::sqlite::initialize().unwrap();
    open_sqlite(&StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })
    .unwrap()
}

fn v55(path: &Path) -> SqliteStore {
    let store = open_test_store(path);
    let chain = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 55)];
    assert_eq!(store.migrate(NAMESPACE, chain).unwrap().recorded, 55);
    store
}

#[test]
fn decision_presence_migrates_a_filed_v71_card_without_requiring_presence() {
    let dir = TempDir::new();
    let store = open_test_store(&dir.db());
    let v71 = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 71)];
    let v72 = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 72)];
    assert_eq!(store.migrate(NAMESPACE, v71).unwrap().recorded, 71);
    store.with_conn(|conn| {
        conn.execute_batch("INSERT INTO decision_cards
            (dedup_key,kind,flow_id,version,instance,card,state,created_at,consent_path,raised_revision,elicitation_id)
            VALUES ('reenable:legacy:1','reenable','legacy',1,1,'{}','open',10,'consent:cingulate',1,'el_legacy');")?;
        Ok(())
    }).unwrap();
    assert_eq!(store.migrate(NAMESPACE, v72).unwrap().recorded, 72);
    let snapshot = |store: &SqliteStore| {
        store.with_conn(|conn| {
            let cookie = conn.pragma_query_value(None, "schema_version", |r| r.get::<_, i64>(0))?;
            let row = conn.query_row("SELECT require_presence, state, elicitation_id, consent_path FROM decision_cards", [], |r| {
                Ok((r.get::<_,bool>(0)?, r.get::<_,String>(1)?, r.get::<_,String>(2)?, r.get::<_,String>(3)?))
            })?;
            Ok((cookie, row))
        }).unwrap()
    };
    let migrated = snapshot(&store);
    assert_eq!(
        migrated.1,
        (
            false,
            "open".into(),
            "el_legacy".into(),
            "consent:cingulate".into()
        )
    );
    drop(store);
    let reopened = open_test_store(&dir.db());
    assert_eq!(reopened.migrate(NAMESPACE, v72).unwrap().recorded, 72);
    assert_eq!(snapshot(&reopened), migrated);
}

#[test]
fn catalog_pin_fresh_store_reaches_latest_schema() {
    let dir = TempDir::new();
    let store = Store::open(dir.db(), Durability::throwaway()).unwrap();
    store
        .read(|conn| {
            assert!(rows(conn, "SELECT require_presence FROM decision_cards").is_empty());
            assert!(
                rows(
                    conn,
                    "SELECT catalog_semver, archive_sha256 FROM catalog_installs"
                )
                .is_empty()
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    assert_eq!(
        open_test_store(&dir.db())
            .migrate(NAMESPACE, &[])
            .unwrap()
            .recorded,
        MIGRATIONS.last().unwrap().version
    );
}

#[test]
fn package_supersede_upgrades_populated_v73_store() {
    let dir = TempDir::new();
    let raw = open_test_store(&dir.db());
    let v73 = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 73)];
    assert_eq!(raw.migrate(NAMESPACE, v73).unwrap().recorded, 73);
    raw.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO package_owners(package,owner) VALUES ('remind-at','reserved:prefrontal');
             INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
               VALUES ('remind-at',1,'return 1','{}',zeroblob(32),1);
             INSERT INTO package_approvals(package,version,code_hash,state)
               VALUES ('remind-at',1,zeroblob(32),'approved');",
        )?;
        Ok(())
    })
    .unwrap();
    drop(raw);
    let store = Store::open(dir.db(), Durability::throwaway()).unwrap();
    store
        .read(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT o.owner,o.superseded_by,a.state FROM package_owners o
                     JOIN package_approvals a USING(package) WHERE o.package='remind-at'",
                    [],
                    |row| Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, String>(2)?
                    )),
                )?,
                ("reserved:prefrontal".into(), None, "approved".into()),
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_pin_upgrades_populated_v72_store_without_fabricating_identity() {
    let dir = TempDir::new();
    let raw = open_test_store(&dir.db());
    let v72 = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 72)];
    assert_eq!(raw.migrate(NAMESPACE, v72).unwrap().recorded, 72);
    let installs =
        "SELECT package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,
        op_kinds,connect_refs,generation,installed,revoked_at,catalog_observed_at_ms
        FROM catalog_installs ORDER BY version";
    let generation = "SELECT committed,committed_id,acked FROM catalog_generation";
    let before = raw.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,
                 manifest,state_epoch,op_kinds,generation,installed,revoked_at,catalog_observed_at_ms)
             VALUES ('acme--task',1,'@acme/task','pin',zeroblob(32),'return 1','{}',0,'[]',4,0,200,201),
                    ('acme--task',2,'@acme/task','pin',zeroblob(32),'return 2','{}',1,'[]',5,1,NULL,NULL);
             UPDATE catalog_generation SET committed=5,committed_id='generation:task',acked=4;",
        )?;
        Ok((rows(conn, installs), rows(conn, generation)))
    }).unwrap();
    drop(raw);
    let store = Store::open(dir.db(), Durability::throwaway()).unwrap();
    store
        .read(|conn| {
            assert_eq!((rows(conn, installs), rows(conn, generation)), before);
            assert_eq!(
                rows(
                    conn,
                    "SELECT catalog_semver, archive_sha256 FROM catalog_installs ORDER BY version"
                ),
                [
                    vec![Value::Null, Value::Null],
                    vec![Value::Null, Value::Null]
                ],
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_card_approval_migrates_v67_without_changing_package_approval() {
    let dir = TempDir::new();
    let store = v55(&dir.db());
    let at = MIGRATIONS.partition_point(|m| m.version < 68);
    assert_eq!(MIGRATIONS[at].version, 68);
    assert_eq!(
        store
            .migrate(NAMESPACE, &MIGRATIONS[..at])
            .unwrap()
            .recorded,
        67
    );
    let conn = Connection::open(dir.db()).unwrap();
    conn.execute_batch("INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
          VALUES ('watch',1,'return 1','{}',zeroblob(32),1);
        INSERT INTO package_approvals(package,version,code_hash,state,install_id,approval_kind,approval_ref)
          VALUES ('watch',1,zeroblob(32),'approved','watch-v1','card','old-card');").unwrap();
    assert_eq!(
        store
            .migrate(NAMESPACE, &MIGRATIONS[..=at])
            .unwrap()
            .recorded,
        68
    );
    let stored: (String, String, String) = conn.query_row(
        "SELECT state,approval_kind,approval_ref FROM package_approvals WHERE package='watch' AND version=1",
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).unwrap();
    assert_eq!(
        stored,
        ("approved".into(), "card".into(), "old-card".into())
    );
    let proofs: i64 = conn
        .query_row(
            "SELECT count(*) FROM package_catalog_card_approvals",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(proofs, 0);
}

const LEGACY_APPROVALS: &str = r#"
INSERT INTO meta(key,value) VALUES('store_id','0123456789abcdef');
INSERT INTO flows(flow_id,owner,created_at,approved_version,state,disabled_by,disabled_reason,disabled_at)
VALUES ('plain','agent_a',10,3,'disabled','core','old-reason',70),
       ('operator-disabled','operator',20,NULL,'disabled','operator','operator-reason',80),
       ('cardless',NULL,30,NULL,'enabled',NULL,NULL,NULL);
INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,loop_override,state,installed_at,
                     approved_at,approval_ref,approval_kind,approval_rule,
                     install_check_error,revoked_at,revoked_reason)
VALUES ('plain',1,zeroblob(32),'{}','1','agent_a',0,'validated',10,NULL,NULL,NULL,NULL,'old-check',NULL,NULL),
       ('plain',2,zeroblob(32),'{}','2','agent_a',1,'superseded',11,30,'c2','card',NULL,NULL,NULL,NULL),
       ('plain',3,zeroblob(32),'{}','3','agent_a',0,'approved',12,31,'policy:self','policy','self',NULL,NULL,NULL),
       ('plain',4,zeroblob(32),'{}','4','agent_a',0,'superseded',13,32,'legacy','unknown',NULL,NULL,50,'revoked-here'),
       ('plain',5,zeroblob(32),'{}','5','agent_a',0,'superseded',14,33,'legacy',NULL,NULL,NULL,NULL,NULL),
       ('plain',6,zeroblob(32),'{}','6','agent_a',0,'validated',15,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
       ('plain',7,zeroblob(32),'{}','7','agent_a',0,'validated',16,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
       ('cardless',1,zeroblob(32),'{}','8','agent_a',0,'validated',17,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
WITH cards(version,state) AS (VALUES (1,'pending'),(2,'approved'),(3,'rejected'),(4,'rejected'),
                                     (5,'stale'),(6,'declined'),(7,'expired'))
INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,decided_at,
                          attempt,rejected_reason,disposition,install_id,retry_at,retry_failures,checked_at)
SELECT 'c'||version,'plain',version,zeroblob(32),'agent_a','{"prompt":"keep"}',state,
       CASE WHEN version<>1 THEN 'core' END,version,CASE WHEN version<>1 THEN 42 END,
       CASE WHEN version<>5 THEN version+10 END,CASE WHEN version=3 THEN 'provider refusal' END,
       CASE WHEN version=2 THEN 'opened' END,CASE WHEN version NOT IN (4,5) THEN 'id-'||version END,
       CASE WHEN version=1 THEN 17 END,CASE WHEN version=1 THEN 2 END,CASE WHEN version=1 THEN 16 END
FROM cards;
INSERT INTO install_tool_policies(flow_id,version,module,op,policy)
VALUES ('plain',2,'model','summarize','classify'),('cardless',1,'test','read','legacy_ordinary');
INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES('agent_a','frozen','move-1',NULL,1);
"#;

const LEGACY_INSTANCES: &str = r#"
WITH versions(version) AS (VALUES (1),(2),(3),(4),(5),(6),(7))
INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
SELECT 'pack',version,'return 1','{}',zeroblob(32),1 FROM versions;
INSERT INTO flows(flow_id,owner,created_at,approved_version,package)
VALUES ('instance','agent_a',1,2,'pack'), ('instance-other','agent_b',1,2,'pack');
INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
VALUES ('instance',4,'operator',40), ('instance',6,'operator',30);
INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
VALUES ('instance',1,zeroblob(32),'return 1','{}'), ('instance',3,zeroblob(32),'return 1','{}'),
       ('instance',5,zeroblob(32),'return 1','{}');
"#;

const RUN_LOG_WORK: &str = r#"
DROP VIEW runs_with_snapshots;
DROP VIEW journal_with_payloads;
DROP TABLE mailbox;
DROP TABLE journal_payloads;
DROP TABLE event_body_journal;
DROP TABLE call_audit;
DROP TABLE activations;
DROP TABLE journal;
DROP TABLE runs;
INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,
                      admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,
                      self_input,params_input,grant_guards,end_instance)
SELECT 'old-live',flow_id,flow_version,snapshot_id,'fire-1','manual','{}',0,1,1,1,1,0,999,'{}','{}','{}',0
FROM run_snapshots WHERE flow_version=1;
INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,
                        admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,
                        tokens_charged,cost_microusd,broken,activation_count,script_started,
                        phase,deadline_exempt,history_lost,commit_seq)
SELECT 'history-'||flow_version,flow_id,flow_version,snapshot_id,'fire-'||flow_version,'manual','{}',
       1,flow_version,2,'failed',0,'{}',1,0,0,0,1,1,'complete',0,0,1
FROM run_snapshots WHERE flow_version IN (3,5);
INSERT INTO obligations(run_id,position,state,audit_at,detail,receipt_unknown,settled_at)
VALUES ('history-3',0,'unknown',2,'{}',0,NULL), ('history-5',0,'settled',2,'{}',1,3);
"#;

const LEGACY_RUN_WORK: &str = r#"
INSERT INTO runs(run_id,flow_id,flow_version,trigger_id,attempt,trigger,snapshot_id,code_hash,state,admitted_at,ended_at)
SELECT 'legacy-'||flow_version,flow_id,flow_version,'fire-'||flow_version,0,'{}',snapshot_id,code_hash,
       CASE WHEN flow_version=1 THEN 'suspended' ELSE 'failed' END,1,CASE WHEN flow_version<>1 THEN 2 END
FROM run_snapshots;
INSERT INTO journal(run_id,position,kind_code,module,op,args_digest,idempotency_key,class,dispatch,attempts,
                    issued_generation,args_bytes)
VALUES ('legacy-3',0,0,'module','op',zeroblob(32),'call-3','mutation','sent',1,0,2),
       ('legacy-5',0,0,'module','op',zeroblob(32),'call-5','mutation','sent',1,0,2);
INSERT INTO journal_payloads(run_id,position,args) VALUES ('legacy-3',0,'{}'),('legacy-5',0,'{}');
INSERT INTO mailbox(run_id,position,settlement,value,payload_hash,source,arrived_generation)
VALUES ('legacy-5',0,'fulfilled','{}',zeroblob(32),'completion',0);
"#;

fn rows(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut statement = conn.prepare(sql).unwrap();
    let width = statement.column_count();
    statement
        .query_map([], |row| (0..width).map(|i| row.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn assert_instance_backfill(conn: &Connection) {
    let mut select = conn
        .prepare(
            "SELECT flow_id,version,install_id FROM instance_install_ids ORDER BY flow_id,version",
        )
        .unwrap();
    let versions = select
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        versions
            .iter()
            .map(|(id, v, _)| (id.as_str(), *v))
            .collect::<Vec<_>>(),
        [
            ("instance", 1),
            ("instance", 2),
            ("instance", 3),
            ("instance", 4),
            ("instance", 6),
            ("instance-other", 2)
        ],
    );
    assert!(
        versions
            .iter()
            .all(|(_, _, id)| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
    );
    let distinct: std::collections::BTreeSet<_> = versions.iter().map(|(_, _, id)| id).collect();
    assert_eq!(distinct.len(), versions.len());
    assert_eq!(
        rows(
            conn,
            "SELECT seq,install_id FROM revoked_install_ids ORDER BY seq"
        ),
        [
            vec![1.into(), versions[4].2.clone().into()],
            vec![2.into(), versions[3].2.clone().into()]
        ],
    );
}

fn import_done(conn: &Connection) -> Option<String> {
    conn.query_row(
        "SELECT value FROM meta WHERE key='approvals_import_done'",
        [],
        |r| r.get(0),
    )
    .optional()
    .unwrap()
}

#[test]
fn approval_migrations_preserve_v55_rows_on_a_copy() {
    let source = TempDir::new();
    let copy = TempDir::new();
    let legacy = v55(&source.db());
    let preserved = legacy
        .with_conn(|conn| {
            conn.execute_batch(LEGACY_APPROVALS)?;
            conn.execute_batch(LEGACY_INSTANCES)?;
            conn.execute_batch(basal_core::run_store_sql::DDL)?;
            conn.execute_batch(RUN_LOG_WORK)?;
            conn.execute(
                "INSERT INTO meta(key,value) VALUES('migration_phase','done')",
                [],
            )?;
            let mut preserved = Vec::new();
            for (table, key) in [
                ("installs", "flow_id,version"),
                ("install_cards", "card_id"),
                ("install_tool_policies", "flow_id,version,module,op"),
                ("flows", "flow_id"),
                ("agent_move_held_flows", "flow_id"),
                ("instance_revocations", "flow_id,version"),
                ("package_versions", "package,version"),
            ] {
                let fields: String = conn.query_row(
                    "SELECT group_concat(name) FROM pragma_table_info(?1)",
                    [table],
                    |r| r.get(0),
                )?;
                let sql = format!("SELECT {fields} FROM {table} ORDER BY {key}");
                let values = rows(conn, &sql);
                assert!(!values.is_empty(), "fixture should seed {table}");
                preserved.push((sql, values));
            }
            Ok(preserved)
        })
        .unwrap();
    drop(legacy);
    std::fs::copy(source.db(), copy.db()).unwrap();
    let store = Store::open(copy.db(), Durability::default()).unwrap();
    assert_eq!(store.store_id(), "0123456789abcdef");
    store.read(|conn| {
        for (sql, before) in &preserved {
            assert_eq!(&rows(conn, sql), before, "changed legacy values: {sql}");
        }
        assert!(rows(conn, "PRAGMA foreign_key_check").is_empty());
        assert_eq!(rows(conn, "SELECT value FROM meta WHERE key='identity_epoch'"), [vec!["0".to_owned().into()]]);
        assert_eq!(import_done(conn), None);
        let install_ids: Vec<Option<String>> = conn.prepare("SELECT install_id FROM installs ORDER BY flow_id,version")?
            .query_map([], |row| row.get(0))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(install_ids.iter().map(|id| id.as_deref()).collect::<Vec<_>>(),
            [None, Some("id-1"), Some("id-2"), Some("id-3"), None, None, Some("id-6"), Some("id-7")]);
        assert_eq!(rows(conn, "SELECT version,state,code_hash,approval_kind,attempt,install_id FROM package_approvals ORDER BY version"),
            (1..=7).map(|version| vec![Value::Integer(version), "pending".to_owned().into(), vec![0;32].into(), Value::Null, Value::Null, Value::Null]).collect::<Vec<_>>());
        assert!(rows(conn, "SELECT * FROM package_cards").is_empty());
        assert_instance_backfill(conn);
        Ok(())
    }).unwrap();
}

#[test]
fn approval_migrations_backfill_instance_work_before_run_log_cutover() {
    let dir = TempDir::new();
    let legacy = v55(&dir.db());
    legacy
        .with_conn(|conn| {
            conn.execute_batch(LEGACY_INSTANCES)?;
            conn.execute_batch(LEGACY_RUN_WORK)
        })
        .unwrap();
    drop(legacy);
    let store = Store::open(dir.db(), Durability::default()).unwrap();
    store
        .read(|conn| {
            assert_instance_backfill(conn);
            Ok(())
        })
        .unwrap();
}

#[test]
fn approval_migrations_keep_empty_upgrade_pending() {
    let dir = TempDir::new();
    drop(v55(&dir.db()));
    for _ in 0..2 {
        let store = Store::open(dir.db(), Durability::default()).unwrap();
        store
            .read(|conn| {
                assert_eq!(import_done(conn), None);
                assert!(rows(conn, "SELECT flow_id FROM flows").is_empty());
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn approval_migrations_store_new_states_and_enforce_unique_install_ids() {
    let dir = TempDir::new();
    let legacy = v55(&dir.db());
    legacy
        .with_conn(|conn| {
            conn.execute_batch(LEGACY_APPROVALS)?;
            conn.execute_batch(LEGACY_INSTANCES)
        })
        .unwrap();
    drop(legacy);
    let store = Store::open(dir.db(), Durability::default()).unwrap();
    store.write(|tx| {
        tx.execute_batch(r#"
            UPDATE installs SET state='approved',approval_kind='import',approval_ref='import' WHERE flow_id='cardless';
            UPDATE installs SET approval_rule='workspace' WHERE flow_id='plain' AND version=3;
            UPDATE install_cards SET state='withdrawn',decided_by='basal' WHERE flow_id='plain' AND version=1;
            UPDATE install_cards SET state='refused' WHERE flow_id='plain' AND version=3;
            UPDATE package_approvals SET install_id='package-1',attempt=5,
                catalog_values='{"name":"demo","version":"1.2.0","abilities":[]}',catalog_held=1,
                catalog='{"status":"stale"}',catalog_observed_at_ms=40
            WHERE package='pack' AND version=1;
            INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at,attempt,
                                      install_id,request_id,dedup_key,binding,request,statements,
                                      statements_expires_at_ms,sending,send_result)
            VALUES ('pack',1,'package-card-1',zeroblob(32),'operator','{}','pending',1,5,'package-1',
                    'request-1','dedup-1','{}','{}','[]',100,1,'unknown'),
                   ('pack',2,'package-card-2',zeroblob(32),'operator','{}','pending',1,1,NULL,
                    'request-2','dedup-2','{}','{}','[]',100,0,'filed');
        "#)?;
        for sql in [
            "UPDATE installs SET install_id='id-1' WHERE flow_id='cardless'",
            "UPDATE installs SET install_id='package-1' WHERE flow_id='cardless'",
            "UPDATE installs SET install_id=(SELECT install_id FROM instance_install_ids WHERE flow_id='instance' AND version=2) WHERE flow_id='cardless'",
            "UPDATE package_approvals SET install_id='id-1' WHERE package='pack' AND version=2",
            "UPDATE package_approvals SET install_id=(SELECT install_id FROM instance_install_ids WHERE flow_id='instance' AND version=2) WHERE package='pack' AND version=2",
            "UPDATE instance_install_ids SET install_id='package-1' WHERE flow_id='instance' AND version=2",
            "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES ('instance',7,'id-1')",
            "INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at) VALUES ('pack',1,'duplicate-version',zeroblob(32),'operator','{}','pending',1)",
        ] {
            let error = tx.execute(sql, []).unwrap_err();
            assert_eq!(error.sqlite_error_code(), Some(rusqlite::ErrorCode::ConstraintViolation), "{sql}: {error}");
        }
        assert_eq!(rows(tx, "SELECT approval_kind,approval_ref FROM installs WHERE flow_id='cardless'"),
            [vec!["import".to_owned().into(), "import".to_owned().into()]]);
        assert_eq!(rows(tx, "SELECT approval_rule FROM installs WHERE flow_id='plain' AND version=3"),
            [vec!["workspace".to_owned().into()]]);
        assert_eq!(rows(tx, "SELECT state FROM install_cards WHERE version IN (1,3) ORDER BY version"),
            [vec!["withdrawn".to_owned().into()],vec!["refused".to_owned().into()]]);
        assert_eq!(rows(tx, "SELECT attempt,sending,send_result FROM package_cards ORDER BY version"),
            [vec![5.into(),1.into(),"unknown".to_owned().into()], vec![1.into(),0.into(),"filed".to_owned().into()]]);
        Ok(())
    }).unwrap();
}

#[test]
fn owed_refile_migration_preserves_populated_v60_approvals_and_revocation_events() {
    let dir = TempDir::new();
    let store = v55(&dir.db());
    store
        .with_conn(|conn| {
            conn.execute_batch(LEGACY_APPROVALS)?;
            conn.execute_batch(LEGACY_INSTANCES)?;
            Ok(())
        })
        .unwrap();
    let v60 = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 60)];
    assert_eq!(store.migrate(NAMESPACE, v60).unwrap().recorded, 60);
    let snapshots = [
        "SELECT * FROM installs ORDER BY flow_id,version",
        "SELECT * FROM install_cards ORDER BY card_id",
        "SELECT * FROM package_approvals ORDER BY package,version",
        "SELECT * FROM instance_install_ids ORDER BY flow_id,version",
        "SELECT * FROM revoked_install_ids ORDER BY seq",
        "SELECT * FROM flow_version_event_outbox ORDER BY position",
        "SELECT value FROM meta WHERE key='identity_epoch'",
    ];
    let expected = store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO flow_version_event_outbox(flow_id,version,seq,body,retry_at)
            VALUES('plain',4,1,'{}',100);",
            )?;
            Ok(snapshots.map(|sql| {
                let values = rows(conn, sql);
                assert!(!values.is_empty(), "fixture is empty: {sql}");
                values
            }))
        })
        .unwrap();
    let latest = MIGRATIONS.last().unwrap().version;
    assert_eq!(
        store.migrate(NAMESPACE, MIGRATIONS).unwrap().recorded,
        latest
    );
    store
        .with_conn(|conn| {
            assert_eq!(snapshots.map(|sql| rows(conn, sql)), expected);
            assert!(rows(conn, "SELECT * FROM owed_card_refiles").is_empty());
            conn.execute("INSERT INTO owed_card_refiles(kind,id,version,attempt,install_id,enrolled_at_ms,reason) VALUES ('flow','plain',4,3,'install-id',100,'newest')", [])?;
            assert_eq!(rows(conn, "SELECT reason FROM owed_card_refiles"), [vec!["newest".to_owned().into()]]);
            assert!(conn.execute("UPDATE owed_card_refiles SET reason='unknown'", []).is_err());
            assert!(rows(conn, "SELECT * FROM retired_agent_confirmations").is_empty());
            conn.execute("INSERT INTO retired_agent_confirmations(agent_id,status,merged_into,confirmed_at_ms) VALUES ('retired','retired',NULL,21),('merged','merged','active',22)", [])?;
            assert!(conn.execute("UPDATE retired_agent_confirmations SET merged_into=NULL WHERE agent_id='merged'", []).is_err());
            assert!(conn.execute("UPDATE retired_agent_confirmations SET merged_into='active' WHERE agent_id='retired'", []).is_err());
            assert!(conn.execute("UPDATE retired_agent_confirmations SET status='live' WHERE agent_id='retired'", []).is_err());
            assert_eq!(import_done(conn), None);
            Ok(())
        })
        .unwrap();
}
