use super::*;
use crate::schema::{CHAIN, MIGRATIONS, NAMESPACE, program_version};
use crate::{Config, Durability, NoHooks, Runtime, Store};
use serde_json::json;
use std::sync::Arc;

fn initial_meta() -> Meta {
    Meta {
        store_id: "11223344556677889900aabbccddeeff".into(),
        log_epoch: 7,
        log_hwm: EpochLsn {
            log_epoch: 7,
            lsn: Lsn {
                sequence: 3,
                offset: 512,
            },
        },
        commit_seq: 20,
        gc_floor: GcFloor {
            log_epoch: 7,
            first_retained: 3,
            predecessor: Some(SegmentEnd {
                lsn: Lsn {
                    sequence: 2,
                    offset: 8192,
                },
                crc: 1234,
            }),
            synced_lsn: Lsn {
                sequence: 3,
                offset: 512,
            },
            live_starts: BTreeMap::from([(
                "run-live".into(),
                Lsn {
                    sequence: 3,
                    offset: 128,
                },
            )]),
        },
        migration_phase: "create".into(),
    }
}

fn legacy() -> Connection {
    let conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    for m in MIGRATIONS {
        conn.execute_batch(m.statements).unwrap();
    }
    conn
}

#[test]
fn pack_binding_migration_preserves_existing_approvals() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    let index = MIGRATIONS.iter().position(|m| m.version == 69).unwrap();
    let (earlier, from_v69) = MIGRATIONS.split_at(index);
    for m in earlier {
        conn.execute_batch(m.statements).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
         VALUES ('pack',1,'return 1','{}',zeroblob(32),9);
         INSERT INTO package_approvals(package,version,code_hash,state)
         VALUES ('pack',1,zeroblob(32),'approved');
         INSERT INTO package_catalog_card_approvals(package,version,agent_id,card_id)
         VALUES ('pack',1,'agent','approved-card');",
    )
    .unwrap();

    conn.execute_batch(from_v69[0].statements).unwrap();
    let approval: (String, String, i64) = conn
        .query_row(
            "SELECT a.state,c.card_id,(SELECT COUNT(*) FROM package_pack_bindings)
             FROM package_approvals a JOIN package_catalog_card_approvals c USING(package,version)
             WHERE a.package='pack' AND a.version=1 AND c.agent_id='agent'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(approval, ("approved".into(), "approved-card".into(), 0));
    conn.execute_batch(
        "INSERT INTO package_pack_bindings VALUES ('pack',1,'','{}'), ('pack',1,'agent','{}');",
    )
    .unwrap();
    assert!(matches!(
        conn.execute("INSERT INTO package_pack_bindings VALUES ('pack',2,'','{}')", []),
        Err(rusqlite::Error::SqliteFailure(e, _))
            if e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY
    ));
}

#[test]
fn retired_pack_table_is_dropped_on_upgrade_and_not_recreated() {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

    let dir = crate::test_support::timestamp_scratch("run-store-sql", "retire-pack-table");
    let path = dir.join("core.db");
    crate::sqlite::initialize().unwrap();
    let descriptor = StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    };
    let old = cortexkit_store::open_sqlite(&descriptor).unwrap();
    let end = MIGRATIONS.iter().position(|m| m.version == 69).unwrap();
    old.migrate(crate::schema::NAMESPACE, &MIGRATIONS[..=end])
        .unwrap();

    let package_tables = |conn: &Connection| {
        conn.prepare(
            "SELECT name, rootpage, sql FROM sqlite_schema
             WHERE type='table' AND name GLOB 'package*'
               AND name <> 'package_pack_bindings' ORDER BY name",
        )?
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()
    };
    let expected_tables = old
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
                 VALUES ('sample',1,'return 1','{}',zeroblob(32),9);
                 INSERT INTO package_approvals(package,version,code_hash,state)
                 VALUES ('sample',1,zeroblob(32),'approved');
                 INSERT INTO package_catalog_card_approvals(package,version,agent_id,card_id)
                 VALUES ('sample',1,'agent','approved-card');
                 INSERT INTO package_pack_bindings VALUES ('sample',1,'agent','{}');",
            )?;
            package_tables(conn)
        })
        .unwrap();
    drop(old);

    let check = |store: &cortexkit_store::SqliteStore| {
        store
            .with_conn(|conn| {
                let objects: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema
                     WHERE tbl_name='package_pack_bindings' OR sql LIKE '%package_pack_bindings%'",
                    [],
                    |r| r.get(0),
                )?;
                assert_eq!(objects, 0);
                assert_eq!(package_tables(conn)?, expected_tables);
                let row: (String, String, String) = conn.query_row(
                    "SELECT v.script,a.state,c.card_id FROM package_versions v
                     JOIN package_approvals a USING(package,version)
                     JOIN package_catalog_card_approvals c USING(package,version)
                     WHERE v.package='sample' AND v.version=1 AND c.agent_id='agent'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
                assert_eq!(
                    row,
                    ("return 1".into(), "approved".into(), "approved-card".into())
                );
                conn.pragma_query_value(None, "schema_version", |r| r.get::<_, i64>(0))
            })
            .unwrap()
    };
    // The following migration refuses this fixture's scoped approval, so stop
    // at v70 to verify what the pack-binding migration itself preserves.
    let upgrade = || {
        let store = cortexkit_store::open_sqlite(&descriptor).unwrap();
        let v70 = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 70)];
        assert_eq!(
            store
                .migrate(crate::schema::NAMESPACE, v70)
                .unwrap()
                .recorded,
            70
        );
        check(&store)
    };
    let schema_cookie = upgrade();
    assert_eq!(upgrade(), schema_cookie);
    std::fs::remove_dir_all(dir).unwrap();
}

fn populated_v70(path: &std::path::Path) -> Connection {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

    crate::sqlite::initialize().unwrap();
    let old = cortexkit_store::open_sqlite(&StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })
    .unwrap();
    let chain = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 70)];
    assert_eq!(
        old.migrate(crate::schema::NAMESPACE, chain)
            .unwrap()
            .recorded,
        70
    );
    old.with_conn(|c| {
        c.execute_batch(
            "INSERT INTO meta(key,value) VALUES ('store_id','0123456789abcdef');
             INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
             VALUES ('watch',1,'return 1','{}',zeroblob(32),9), ('watch',2,'return 2','{}',zeroblob(32),10),
                    ('other',1,'return 3','{}',zeroblob(32),11);
             INSERT INTO package_approvals(package,version,code_hash,state,install_id)
             VALUES ('watch',1,zeroblob(32),'approved','watch-v1'),
                    ('watch',2,zeroblob(32),'pending','watch-v2'),
                    ('other',1,zeroblob(32),'approved','other-v1');
             INSERT INTO flows(flow_id,owner,created_at,approved_version,package)
             VALUES ('watch_copy','agent',15,1,'watch'), ('other_copy','agent',16,1,'other');",
        )
    })
    .unwrap();
    drop(old);
    crate::sqlite::open(path).unwrap()
}

fn schema_number(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT max(version) FROM cortexkit_schema_version",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn catalog_migration_75_preserves_populated_v74_card_approval() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    let (earlier, from_v75) = MIGRATIONS.split_at(MIGRATIONS.partition_point(|m| m.version < 75));
    assert_eq!(earlier.last().unwrap().version, 74);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
         VALUES ('watch',1,'item','fixture',zeroblob(32),'return 1;','{}',0,'[]',1,1);
         INSERT INTO flows(flow_id,owner,created_at,approved_version,package)
         VALUES ('watch_copy','agent',15,1,'watch');
         INSERT INTO catalog_copies(flow_id,agent_id,package,intent,intent_seq,version,approved_card_id,serving_install_id)
         VALUES ('watch_copy','agent','watch','on',1,1,'original-card','original-install');
         INSERT INTO catalog_copy_history(flow_id,seq,version,code_hash,via,card_id,install_id,requested_by,requested_at,decided_at,state)
         VALUES ('watch_copy',1,1,zeroblob(32),'card','original-card','original-install','agent',15,16,'approved');",
    ).unwrap();
    let mut before = store_contents(&conn);
    before.remove("sqlite_schema");
    before.get_mut("catalog_copies").unwrap()[0].push(rusqlite::types::Value::Null);
    assert_eq!(from_v75[0].version, 75);
    conn.execute_batch(from_v75[0].statements).unwrap();
    let mut after = store_contents(&conn);
    after.remove("sqlite_schema");
    assert_eq!(after, before);
    let approval: Option<String> = conn
        .query_row("SELECT approved_via FROM catalog_copies", [], |r| r.get(0))
        .unwrap();
    assert_eq!(approval, None);
}

#[test]
fn ensure_params_migration_76_preserves_populated_v75_copies() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    let (earlier, from_v76) = MIGRATIONS.split_at(MIGRATIONS.partition_point(|m| m.version < 76));
    assert_eq!(earlier.last().unwrap().version, 75);
    assert_eq!(from_v76[0].version, 76);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO flows(flow_id,owner,created_at,approved_version,package)
         VALUES ('built_in_copy','agent',15,1,'built-in'), ('catalog_copy','agent',15,2,'catalog');
         INSERT INTO catalog_copies(flow_id,agent_id,package,intent,intent_seq,version,approved_via)
         VALUES ('catalog_copy','agent','catalog','on',1,2,'catalog_install');",
    )
    .unwrap();
    let mut before = store_contents(&conn);
    before.remove("sqlite_schema");
    for table in ["flows", "catalog_copies"] {
        for row in before.get_mut(table).unwrap() {
            row.push(rusqlite::types::Value::Null);
        }
    }
    conn.execute_batch(from_v76[0].statements).unwrap();
    let mut after = store_contents(&conn);
    after.remove("sqlite_schema");
    assert_eq!(after, before);
}

#[test]
fn flow_reply_migration_77_preserves_a_populated_v76_store() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    let (earlier, from_v77) = MIGRATIONS.split_at(MIGRATIONS.partition_point(|m| m.version < 77));
    assert_eq!(earlier.last().unwrap().version, 76);
    assert_eq!(from_v77[0].version, 77);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO flows(flow_id,owner,created_at) VALUES ('flow','agent',15);
         INSERT INTO flow_tool_calls(carrier,call_key,agent,result)
         VALUES ('broca','answered','agent','{\"Ok\":{}}'), ('broca','unanswered','agent',NULL);",
    )
    .unwrap();
    let mut before = store_contents(&conn);
    before.remove("sqlite_schema");
    for row in before.get_mut("flow_tool_calls").unwrap() {
        row.push(rusqlite::types::Value::Integer(0));
    }
    conn.execute_batch(from_v77[0].statements).unwrap();
    let mut after = store_contents(&conn);
    after.remove("sqlite_schema");
    assert_eq!(after, before);
}

#[test]
fn restored_programs_migration_79_preserves_a_populated_v78_store() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    let (earlier, from_v79) = MIGRATIONS.split_at(MIGRATIONS.partition_point(|m| m.version < 79));
    assert_eq!(earlier.last().unwrap().version, 78);
    assert_eq!(from_v79[0].version, 79);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO codemode_tool_calls(carrier,call_key,run_id,scope,custodian)
         VALUES ('carrier','key','old-run','{}','agent');
         INSERT INTO codemode_scopes(run_id,request) VALUES ('old-scope','{}');
         INSERT INTO codemode_late_acks(custodian,through_seq) VALUES ('agent',50);
         INSERT INTO flows(flow_id,owner,created_at,approved_version) VALUES ('ordinary','agent',15,1);
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
         VALUES ('ordinary',1,zeroblob(32),'{}','return 1;','agent','approved',15,'approval');
         INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,last_fired_ms,updated_at)
         VALUES ('ordinary',1,'{}','active',0,120000,60000,60000);
         INSERT INTO schedule_fires(seq,flow_id,trigger_id,version,due_ms,payload,planned_at)
         VALUES (27,'ordinary','due',1,60000,'{}',60000);",
    )
    .unwrap();
    seed_migration_catalog_install(&conn).unwrap();
    let mut before = store_contents(&conn);
    before.remove("sqlite_schema");
    expect_checked_catalog_installs(&mut before);
    before.get_mut("schedules").unwrap()[0].push(rusqlite::types::Value::Integer(1));
    before.get_mut("schedule_fires").unwrap()[0].push(rusqlite::types::Value::Null);
    conn.execute_batch(from_v79[0].statements).unwrap();
    let mut after = store_contents(&conn);
    after.remove("sqlite_schema");
    assert_eq!(after.remove("restored_programs"), Some(vec![]));
    assert_eq!(after.remove("local_install_ids"), Some(vec![]));
    assert_eq!(after.remove("restored_customs"), Some(vec![]));
    assert_eq!(after.remove("exchanged_requests"), Some(vec![]));
    remove_empty_undo_tables(&mut after);
    assert_eq!(after, before);
    for (table, key) in [
        ("restored_programs", "run_id"),
        ("local_install_ids", "install_id"),
        ("restored_customs", "flow_id"),
    ] {
        assert_eq!(
            conn.query_row(
                "SELECT wr FROM pragma_table_list WHERE name=?1",
                [table],
                |r| r.get::<_, i64>(0),
            )
            .unwrap(),
            1,
            "the primary key must own the table's storage"
        );
        assert_eq!(
            conn.query_row(
                "SELECT type, \"notnull\", pk FROM pragma_table_info(?1) WHERE name=?2",
                [table, key],
                |r| Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?
                )),
            )
            .unwrap(),
            ("TEXT".into(), 1, 1)
        );
    }
}

fn remove_empty_undo_tables(snapshot: &mut StoreContents) {
    for table in [
        "undo_use",
        "undo_tracking",
        "undo_removals",
        "undo_ended_attempts",
        "undo_copied_installs",
        "undo_exchanges",
        "undo_denials",
        "undo_denied_runs",
        "undo_transfer_authority",
        "undo_schedule_skips",
        "undo_regrant_guards",
    ] {
        assert_eq!(snapshot.remove(table), Some(vec![]), "{table}");
    }
}

#[test]
fn catalog_local_check_migration_79_on_a_new_store() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "catalog-local-check");
    let path = dir.join("store.db");
    drop(Store::open(&path, Durability::throwaway()).unwrap());
    let conn = crate::sqlite::open(&path).unwrap();
    assert_eq!(schema_number(&conn), 79);
    conn.execute_batch(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed,revoked_at)
         VALUES ('archive',1,'item','fixture',zeroblob(32),'return 1;','{}',0,'[]',1,0,NULL),
                ('quiet',1,'item','fixture',zeroblob(32),'return 1;','{}',0,'[]',1,1,NULL),
                ('revoked',1,'item','fixture',zeroblob(32),'return 1;','{}',0,'[]',1,0,15),
                ('watch',1,'item','fixture',zeroblob(32),'return 1;','{}',0,'[]',1,0,NULL),
                ('watch',2,'item','fixture',zeroblob(32),'return 2;','{}',0,'[]',2,1,NULL);
         UPDATE catalog_installs SET awaiting_local_check=1
         WHERE package='archive' OR (package='watch' AND version=2);",
    )
    .unwrap();

    let checked = conn
        .prepare("SELECT package,version,awaiting_local_check FROM checked_catalog_installs ORDER BY package,version")
        .unwrap()
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        checked,
        [
            ("quiet".into(), 1, 0),
            ("revoked".into(), 1, 0),
            ("watch".into(), 1, 0)
        ]
    );

    for (flag, constraint) in [
        (None, rusqlite::ffi::SQLITE_CONSTRAINT_NOTNULL),
        (Some(-1), rusqlite::ffi::SQLITE_CONSTRAINT_CHECK),
        (Some(2), rusqlite::ffi::SQLITE_CONSTRAINT_CHECK),
    ] {
        assert!(matches!(
            conn.execute("UPDATE catalog_installs SET awaiting_local_check=?1 WHERE package='quiet'", [flag]),
            Err(rusqlite::Error::SqliteFailure(e, _)) if e.extended_code == constraint
        ));
    }

    let plan: String = conn
        .query_row(
            "EXPLAIN QUERY PLAN SELECT package FROM catalog_installs
             WHERE installed=1 AND awaiting_local_check=1 AND revoked_at IS NULL",
            [],
            |r| r.get(3),
        )
        .unwrap();
    assert!(plan.contains("catalog_installs_waiting"), "{plan}");
    drop(conn);
    std::fs::remove_dir_all(dir).unwrap();
}

fn seed_migration_catalog_install(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
         VALUES ('watch',1,'item','fixture',zeroblob(32),'return 1;','{}',0,'[]',1,1);",
    )
}

fn expect_checked_catalog_installs(snapshot: &mut StoreContents) {
    for row in snapshot.get_mut("catalog_installs").unwrap() {
        row.push(rusqlite::types::Value::Integer(0));
    }
}

fn v78_chain() -> cortexkit_store::MarkedChain<'static> {
    let chain = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 78)];
    assert_eq!(chain.last().unwrap().version, 78);
    cortexkit_store::MarkedChain::new(chain, &[])
}

fn v77_migrations() -> &'static [cortexkit_store::Migration] {
    let chain = &MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version <= 77)];
    assert_eq!(chain.last().unwrap().version, 77);
    chain
}

fn open_migration_store(path: &std::path::Path) -> cortexkit_store::SqliteStore {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

    crate::sqlite::initialize().unwrap();
    cortexkit_store::open_sqlite(&StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })
    .unwrap()
}

#[test]
fn ongoing_marker_v78_upgrades_populated_store_unchanged() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "ongoing-marker-upgrade");
    let path = dir.join("store.db");
    let old = open_migration_store(&path);
    assert_eq!(
        old.migrate(crate::schema::NAMESPACE, v77_migrations())
            .unwrap()
            .recorded,
        77
    );
    old.with_conn_fenced(|conn| {
        conn.execute_batch(crate::schema::CODEMODE_CATALOGS)?;
        conn.execute_batch(
            "INSERT INTO meta(key,value) VALUES ('store_id','0123456789abcdef');
             INSERT INTO flows(flow_id,owner,created_at,package,approved_version)
             VALUES ('watch_copy','agent',15,'watch',1);
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,seq,current_version)
             VALUES ('watch_copy','{\"project\":\"sample\"}','[]',900000,1,1);
             INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at)
             VALUES ('watch_copy',1,'flow_instance_created','{\"expires_at\":900000}',15);
             INSERT INTO flow_tool_calls(carrier,call_key,agent,result,saved_at)
             VALUES ('broca','answered','agent','{\"Ok\":{}}',15);",
        )?;
        seed_migration_catalog_install(conn)
    })
    .unwrap();
    let observer = crate::sqlite::open(&path).unwrap();
    assert_eq!(schema_number(&observer), 77);
    let mut before = store_contents(&observer);
    before.remove("cortexkit_schema_version").unwrap();
    drop(old);

    let watch_store = open_migration_store(&path);
    watch_store.migrate_marked(NAMESPACE, v78_chain()).unwrap();
    let outcome = v78_chain().check(&observer, NAMESPACE).unwrap();
    assert_eq!(outcome.migrated.recorded, 78);
    assert_eq!(outcome.needed, Some(78));
    let mut after = store_contents(&observer);
    after.remove("cortexkit_schema_version").unwrap();
    assert_and_remove_needed(&mut after, 78);
    assert_eq!(after, before);
    drop(watch_store);

    // A v78 reader must refuse the store: it would not wait for the person
    // to review the restored automations before starting work.
    let store = Store::open(&path, Durability::throwaway()).unwrap();
    let outcome = CHAIN.check(&observer, NAMESPACE).unwrap();
    assert_eq!(outcome.migrated.recorded, 79);
    assert_eq!(outcome.needed, Some(79));
    assert!(!v78_chain().check(&observer, NAMESPACE).unwrap().can_serve());
    let mut after = store_contents(&observer);
    after.remove("cortexkit_schema_version").unwrap();
    assert_and_remove_needed(&mut after, 79);
    assert_eq!(after.remove("restored_programs"), Some(vec![]));
    assert_eq!(after.remove("local_install_ids"), Some(vec![]));
    assert_eq!(after.remove("restored_customs"), Some(vec![]));
    assert_eq!(after.remove("exchanged_requests"), Some(vec![]));
    remove_empty_undo_tables(&mut after);
    let schema = after.get_mut("sqlite_schema").unwrap();
    schema.retain(
        |row| !matches!(&row[2], rusqlite::types::Value::Text(table) if table.starts_with("undo_")),
    );
    let rows = schema.len();
    schema.retain(|row| {
        !matches!(&row[1], rusqlite::types::Value::Text(name)
            if matches!(name.as_str(), "restored_programs" | "local_install_ids" | "local_install_ids_restored" |
                "checked_catalog_installs" | "catalog_installs_waiting" | "restored_customs" |
                "restored_customs_ordinary_pin" | "restored_customs_immutable_pin" |
                "exchanged_requests" | "exchanged_requests_expiry"))
    });
    assert_eq!(schema.len() + 10, rows);
    expect_checked_catalog_installs(&mut before);
    let catalog_schema = before
        .get_mut("sqlite_schema")
        .unwrap()
        .iter_mut()
        .find(|row| matches!(&row[1], rusqlite::types::Value::Text(name) if name == "catalog_installs"))
        .unwrap();
    let rusqlite::types::Value::Text(sql) = &mut catalog_schema[4] else {
        panic!("missing catalog_installs schema SQL");
    };
    *sql = sql.replacen(
        "archive_sha256 TEXT",
        "archive_sha256 TEXT, awaiting_local_check INTEGER NOT NULL DEFAULT 0 CHECK (awaiting_local_check IN (0,1))",
        1,
    );
    let columns = [
        (
            "schedules",
            ", generation INTEGER NOT NULL DEFAULT 1 CHECK (typeof(generation) = 'integer' AND generation > 0)",
        ),
        (
            "schedule_fires",
            ", generation INTEGER CHECK (generation IS NULL OR (typeof(generation) = 'integer' AND generation > 0))",
        ),
    ];
    for row in after.get_mut("sqlite_schema").unwrap() {
        for (table, column) in columns {
            if matches!(&row[1], rusqlite::types::Value::Text(name) if name == table) {
                let rusqlite::types::Value::Text(sql) = &mut row[4] else {
                    panic!("missing {table} schema SQL");
                };
                assert!(sql.contains(column), "missing {table} generation: {sql}");
                *sql = sql.replacen(column, "", 1);
            }
        }
    }
    assert_eq!(after, before);
    drop(store);
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn earlier_private_79_refuses_before_loading_restore_evidence_without_changes() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "earlier-private-79");
    let path = dir.join("store.db");
    let mut migrations = MIGRATIONS[..MIGRATIONS.partition_point(|m| m.version < 79)].to_vec();
    migrations.push(cortexkit_store::Migration {
        version: 79,
        statements: include_str!("run_cutover/restored_approvals_v79.sql"),
    });
    let old = open_migration_store(&path);
    old.migrate_marked(
        NAMESPACE,
        cortexkit_store::MarkedChain::new(&migrations, &[]),
    )
    .unwrap();
    drop(old);
    let observer = crate::sqlite::open(&path).unwrap();
    observer
        .execute_batch(
            "INSERT INTO meta(key,value) VALUES ('restore.at_rest','unreadable'),
               ('restore.local_initialization','unreadable');
         INSERT INTO flows(flow_id,owner,created_at) VALUES ('old','agent',15);",
        )
        .unwrap();
    assert_eq!(schema_number(&observer), 79);
    let before = store_contents(&observer);
    assert!(matches!(
        Store::open(&path, Durability::throwaway()),
        Err(CoreError::Corrupt(message)) if message.contains("Undo layout for undo_use")
    ));
    assert_eq!(store_contents(&observer), before);
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ongoing_marker_v78_exceeds_v77_supported_schema() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "ongoing-marker-floor");
    let path = dir.join("store.db");
    open_migration_store(&path)
        .migrate_marked(NAMESPACE, v78_chain())
        .unwrap();

    let chain = v77_migrations();
    let old = open_migration_store(&path);
    // The old unmarked opener refused every store ahead of its chain.
    let outcome = old.migrate(NAMESPACE, chain).unwrap();
    assert_eq!(outcome.recorded, 78);
    assert!(outcome.recorded > chain.last().unwrap().version);
    let observer = crate::sqlite::open(&path).unwrap();
    let marked_v77 = cortexkit_store::MarkedChain::new(chain, &[]);
    assert!(!marked_v77.check(&observer, NAMESPACE).unwrap().can_serve());
    drop(observer);
    drop(old);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn marked_store_reopens_after_a_harmless_newer_migration() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "marked-ahead");
    let path = dir.join("store.db");
    drop(Store::open(&path, Durability::throwaway()).unwrap());
    let observer = crate::sqlite::open(&path).unwrap();
    record_newer_migration(&observer);
    observer
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS cortexkit_schema_needed (namespace TEXT PRIMARY KEY, version INTEGER NOT NULL);
             INSERT OR REPLACE INTO cortexkit_schema_needed VALUES ('basal_core', 79);
             CREATE TABLE future_data (value TEXT NOT NULL);
             INSERT INTO future_data VALUES ('preserve me');",
        )
        .unwrap();
    let before = store_contents(&observer);

    drop(Store::open(&path, Durability::throwaway()).unwrap());

    assert_eq!(store_contents(&observer), before);
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn marked_store_refuses_ahead_without_a_known_needed_version() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "marked-refused");
    let path = dir.join("store.db");
    drop(Store::open(&path, Durability::throwaway()).unwrap());
    let observer = crate::sqlite::open(&path).unwrap();
    record_newer_migration(&observer);
    for (case, sql) in [
        (
            "unknown needed version",
            "UPDATE cortexkit_schema_needed SET version = (
                 SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace = 'basal_core'
             ) WHERE namespace = 'basal_core';",
        ),
        (
            "unreadable needed version",
            "UPDATE cortexkit_schema_needed SET version = 'unknown' WHERE namespace = 'basal_core';",
        ),
        (
            "missing needed row",
            "DELETE FROM cortexkit_schema_needed WHERE namespace = 'basal_core';",
        ),
        (
            "missing needed table",
            "DROP TABLE cortexkit_schema_needed;",
        ),
    ] {
        observer.execute_batch(sql).unwrap();
        let before = store_contents(&observer);
        assert!(
            matches!(
                Store::open(&path, Durability::throwaway()),
                Err(crate::CoreError::Store(_)
                    | crate::CoreError::StoreFault {
                        kind: crate::error::StoreFault::Newer(_),
                        ..
                    }),
            ),
            "opened a newer store with {case}"
        );
        assert_eq!(
            store_contents(&observer),
            before,
            "changed a store with {case}"
        );
    }
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

fn record_newer_migration(conn: &Connection) {
    conn.execute(
        "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES (?1, ?2, 0)",
        (NAMESPACE, program_version() + 1),
    )
    .unwrap();
}

type StoreContents = BTreeMap<String, Vec<Vec<rusqlite::types::Value>>>;

fn store_contents(conn: &Connection) -> StoreContents {
    let names = conn
        .prepare(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name<>'cortexkit_fence' ORDER BY name",
        )
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    // The shared store advances its writer lease on reopen. Compare the schema
    // and migrated data, not the lease counter.
    names
        .into_iter()
        .chain(["sqlite_schema".into()])
        .map(|name| {
            let quoted = name.replace('"', "\"\"");
            let mut query = conn
                .prepare(&format!("SELECT * FROM \"{quoted}\""))
                .unwrap();
            let columns = query.column_count();
            let rows = query
                .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            (name, rows)
        })
        .collect()
}

fn assert_and_remove_needed(snapshot: &mut StoreContents, version: u32) {
    use rusqlite::types::Value::{Integer, Null, Text};

    let table = Text("cortexkit_schema_needed".into());
    assert_eq!(
        snapshot.remove("cortexkit_schema_needed").unwrap(),
        [vec![Text(NAMESPACE.into()), Integer(version.into())]]
    );
    let objects: Vec<_> = snapshot
        .get_mut("sqlite_schema")
        .unwrap()
        .extract_if(.., |row| row[2] == table)
        // Compare type, name, owning table and SQL, not the physical root page.
        .map(|row| {
            (
                row[0].clone(),
                row[1].clone(),
                row[2].clone(),
                row[4].clone(),
            )
        })
        .collect();
    assert_eq!(
        objects,
        [
            (
                Text("table".into()),
                table.clone(),
                table.clone(),
                Text("CREATE TABLE cortexkit_schema_needed (namespace TEXT PRIMARY KEY, version INTEGER NOT NULL)".into()),
            ),
            (
                Text("index".into()),
                Text("sqlite_autoindex_cortexkit_schema_needed_1".into()),
                table,
                Null,
            ),
        ]
    );
}

#[test]
fn catalog_migration_71_refuses_scoped_approval_unchanged() {
    assert_catalog_migration_refusal(
        "scoped-approval",
        "INSERT INTO package_catalog_card_approvals(package,version,agent_id,card_id)
         VALUES ('watch',1,'agent','approved-card');",
        "legacy catalog data prevents migration 71: package_catalog_card_approvals=1",
    );
}

#[test]
fn catalog_migration_71_refuses_legacy_version_without_scoped_approval_unchanged() {
    assert_catalog_migration_refusal(
        "legacy-version",
        "UPDATE package_approvals SET catalog_values='{}' WHERE package='watch' AND version=1;",
        "legacy catalog data prevents migration 71: package_approvals=1, package_versions=2, flows=1",
    );
}

fn assert_catalog_migration_refusal(tag: &str, seed: &str, message: &str) {
    let dir = crate::test_support::timestamp_scratch("catalog-migration", tag);
    let path = dir.join("core.db");
    let observer = populated_v70(&path);
    observer.execute_batch(seed).unwrap();
    let before = store_contents(&observer);
    let refuse = || {
        let Err(error) = Store::open(&path, Durability::throwaway()) else {
            panic!("migration accepted legacy catalog data");
        };
        assert!(error.to_string().contains(message), "{error}");
        assert_eq!(schema_number(&observer), 70);
    };

    refuse();
    let marked = store_contents(&observer);
    let mut after = marked.clone();
    // The full migrator records the current requirement before attempting v71.
    assert_and_remove_needed(&mut after, 70);
    assert_eq!(after, before, "refusal changed more than the mark");

    refuse();
    assert_eq!(
        store_contents(&observer),
        marked,
        "refusal changed an already marked store"
    );
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn catalog_migration_71_upgrades_populated_store_and_reopens_unchanged() {
    let dir = crate::test_support::timestamp_scratch("catalog-migration", "ordinary");
    let path = dir.join("core.db");
    let observer = populated_v70(&path);
    let store = Store::open(&path, Durability::throwaway()).unwrap();
    assert_eq!(
        schema_number(&observer),
        MIGRATIONS.last().unwrap().version as i64
    );
    let objects = observer
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND (name LIKE 'catalog_%' OR name='package_catalog_card_approvals') ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        objects,
        [
            "catalog_copies",
            "catalog_copy_cards",
            "catalog_copy_history",
            "catalog_ensure_generations",
            "catalog_generation",
            "catalog_installs",
            "catalog_run_installs",
            "catalog_tool_policies",
            "catalog_use_calls"
        ]
    );
    let incarnation: (String, bool, Option<String>) = observer
        .query_row(
            "SELECT type, \"notnull\", dflt_value FROM pragma_table_info('catalog_installs')
             WHERE name='incarnation'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(incarnation, ("TEXT".into(), true, None));
    let committed_id: (String, bool, Option<String>) = observer
        .query_row(
            "SELECT type, \"notnull\", dflt_value FROM pragma_table_info('catalog_generation')
             WHERE name='committed_id'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(committed_id, ("TEXT".into(), false, None));
    let ensure_generation: (String, bool, Option<String>) = observer
        .query_row(
            "SELECT type, \"notnull\", dflt_value FROM pragma_table_info('catalog_copy_cards')
             WHERE name='ensure_generation'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(ensure_generation, ("INTEGER".into(), false, None));
    let use_order: (i64, i64) = observer
        .query_row(
            "SELECT use_rev,synced_rev FROM catalog_generation",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(use_order, (0, 0));
    let ordinary: (String, String, String, u32) = observer
        .query_row(
            "SELECT v.script,a.state,a.install_id,f.approved_version FROM package_versions v
         JOIN package_approvals a USING(package,version) JOIN flows f ON f.package=v.package
         WHERE f.flow_id='watch_copy' AND v.version=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        ordinary,
        ("return 1".into(), "approved".into(), "watch-v1".into(), 1)
    );
    drop(store);
    let before = store_contents(&observer);
    let reopened = Store::open(&path, Durability::throwaway()).unwrap();
    assert_eq!(
        store_contents(&observer),
        before,
        "reopen changed the store"
    );
    drop(reopened);
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn install_card_retry_migration_preserves_populated_store() {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

    let migration = MIGRATIONS
        .iter()
        .position(|m| m.statements.contains("install_cards ADD COLUMN retry_at"))
        .expect("install card retry migration");
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "install-card-upgrade");
    let path = dir.join("core.db");
    crate::sqlite::initialize().unwrap();
    let old = cortexkit_store::open_sqlite(&StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })
    .unwrap();
    old.migrate(crate::schema::NAMESPACE, &MIGRATIONS[..migration])
        .unwrap();
    let root_page = |c: &Connection| {
        c.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='install_cards'",
            [],
            |r| r.get::<_, i64>(0),
        )
    };
    let page = old
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO flows(flow_id,state,created_at) VALUES ('flow','enabled',5);
                 INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
                 VALUES ('flow',1,zeroblob(32),'{}','return 1;','agent','validated',9),
                        ('flow',2,zeroblob(32),'{}','return 2;','agent','validated',10);
                 INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,attempt,install_id)
                 VALUES ('c1','flow',1,zeroblob(32),'agent','{}','pending',12,7,'request-1');
                 INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,attempt,install_id,decided_by,decided_at)
                 VALUES ('c2','flow',2,zeroblob(32),'agent','{}','declined',13,8,'request-2','core:card',20);",
            )?;
            root_page(c)
        })
        .unwrap();
    old.migrate(crate::schema::NAMESPACE, &MIGRATIONS[..=migration])
        .unwrap();
    old.with_conn(|c| {
        assert_eq!(root_page(c)?, page);
        let rows = c
            .prepare(
                "SELECT json_array(card_id,version,state,created_at,attempt,install_id,decided_at,
                                   retry_at,retry_failures,checked_at)
                 FROM install_cards ORDER BY version",
            )?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            rows,
            [
                r#"["c1",1,"pending",12,7,"request-1",null,null,null,null]"#,
                r#"["c2",2,"declined",13,8,"request-2",20,null,null,null]"#,
            ]
        );
        Ok(())
    })
    .unwrap();
    drop(old);
    std::fs::remove_dir_all(dir).unwrap();
}

fn fixture() -> Connection {
    let mut conn = legacy();
    let tx = conn.transaction().unwrap();
    create_test_schema(&tx, &initial_meta()).unwrap();
    tx.execute(
        "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
        VALUES (1,'flow',2,?1,'return 1','{}')",
        [[42u8; 32].as_slice()],
    )
    .unwrap();
    tx.commit().unwrap();
    conn
}

fn id(run_id: &str) -> RunIdentity {
    RunIdentity {
        run_id: run_id.into(),
        flow_id: "flow".into(),
        flow_version: 2,
        code_hash: [42; 32],
        snapshot_id: 1,
    }
}

fn admission(run_id: &str) -> LiveRun {
    LiveRun {
        run_id: run_id.into(),
        flow_id: "flow".into(),
        flow_version: 2,
        trigger_id: "fire-9".into(),
        trigger_kind: "schedule".into(),
        trigger: json!({"scheduled_at": 100}),
        attempt: 1,
        admitted_at: 105,
        admit_seq: 9,
        admit_lsn: EpochLsn {
            log_epoch: 7,
            lsn: Lsn {
                sequence: 3,
                offset: 512,
            },
        },
        deadline_ms: 60000,
        self_input: json!({"instance_id":"instance"}),
        params_input: json!({"limit":2}),
        grant_guards: json!([{"grant":"g"}]),
        template_incarnation: Some(5),
        end_instance: true,
    }
}

fn summary(run_id: &str) -> RunHistory {
    RunHistory {
        run_id: run_id.into(),
        flow_id: "flow".into(),
        flow_version: 2,
        trigger_id: "fire-9".into(),
        trigger_kind: "schedule".into(),
        trigger: json!({"scheduled_at":100}),
        admitted_at: 105,
        admit_seq: 9,
        first_claim_at: Some(110),
        ended_at: 200,
        state: RunState::Failed,
        error_kind: Some("worker".into()),
        error_detail: Some("stopped".into()),
        result: Some(json!({"partial":true})),
        result_size: 16,
        call_counts: json!({"class":{"query":2,"mutation":1},"outcome":{"fulfilled":2,"unknown":1}}),
        writes_sent: 1,
        tokens_charged: 100,
        cost_microusd: 2500,
        broken: 2,
        activation_count: 3,
        script_started: true,
        phase: "script".into(),
        deadline_exempt: true,
        history_lost: false,
        commit_seq: 21,
    }
}

fn late(run_id: &str, position: u64) -> Obligation {
    Obligation {
        run_id: run_id.into(),
        position,
        handle: Some("host-handle".into()),
        state: ObligationState::Open,
        audit_at: 130,
        detail: json!({"frozen_request":{"x":1},"reservation":{"tokens":25},
            "window":100,"usage":null,"cost":null}),
        receipt: None,
        settled_at: None,
    }
}

fn detail(run_id: &str) -> RunCall {
    RunCall {
        run_id: run_id.into(),
        position: 4,
        kind: CallKind::Op {
            module: "remote".into(),
            op: "read".into(),
        },
        class: StoredClass::Query,
        args_digest: [23; 32],
        outcome: CallOutcome::Rejected,
        error_code: Some("unavailable".into()),
        issued_at: 120,
        arrived_at: Some(130),
        released_at: Some(140),
        detail: json!({"args":{"x":"é"},"frozen_request":{"x":1},
            "value":{"error":"unavailable"},"handle":"host-handle","usage":{"tokens":5},
            "cost":2,"refusal_detail":"provider unavailable","delivery_order":3,
            "idempotency_key":"key","attempts":2,"dispatch":"accepted"}),
    }
}

fn finished(conn: &mut Connection, run_id: &str) {
    let tx = conn.transaction().unwrap();
    insert_history(&tx, &summary(run_id), &id(run_id)).unwrap();
    tx.commit().unwrap();
}

#[test]
fn production_open_keeps_the_legacy_schema_and_meta() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "production");
    let store = Store::open(dir.join("core.db"), Durability::throwaway()).unwrap();
    store
        .read(|conn| {
            for name in [
                "package_pack_bindings",
                "live_runs",
                "run_history",
                "run_identities",
                "obligations",
                "run_calls",
                "run_log_segments",
            ] {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)",
                    [name],
                    |r| r.get(0),
                )?;
                assert!(!exists, "production created {name}");
            }
            for name in [
                "runs",
                "journal",
                "journal_payloads",
                "mailbox",
                "run_snapshots",
                "broca_calls",
            ] {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)",
                    [name],
                    |r| r.get(0),
                )?;
                assert!(exists, "production removed {name}");
            }
            let keys: i64 = conn.query_row(
                "SELECT COUNT(*) FROM meta WHERE key IN
            ('log_epoch','log_hwm','commit_seq','gc_floor','migration_phase')",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(keys, 0);
            assert!(!meta_value(conn, "store_id")?.is_empty());
            let broca_sql: String = conn.query_row(
                "SELECT sql FROM sqlite_schema WHERE name='broca_calls'",
                [],
                |r| r.get(0),
            )?;
            assert!(broca_sql.contains("REFERENCES journal"));
            let required_reason: bool = conn.query_row(
                "SELECT [notnull] FROM pragma_table_info('owed_card_refiles') WHERE name='reason' AND type='TEXT'",
                [], |row| row.get(0),
            )?;
            assert!(required_reason);
            let without_rowid: bool = conn.query_row(
                "SELECT wr FROM pragma_table_list WHERE name='retired_agent_confirmations'",
                [], |row| row.get(0),
            )?;
            assert!(without_rowid);
            Ok(())
        })
        .unwrap();
    assert!(!dir.join("run-log").exists());
    drop(store);
    // The production open applied the whole chain: the store records the
    // newest migration.
    crate::sqlite::initialize().unwrap();
    let reopened = cortexkit_store::open_sqlite(&cortexkit_store_types::StorageDescriptor {
        module_id: "basal".into(),
        storage_namespace: "core".into(),
        isolation: cortexkit_store_types::Isolation::Module,
        backend: cortexkit_store_types::StorageBackend::Sqlite {
            path: dir.join("core.db").to_string_lossy().into_owned(),
        },
    })
    .unwrap();
    assert_eq!(
        reopened
            .migrate(crate::schema::NAMESPACE, &[])
            .unwrap()
            .recorded,
        MIGRATIONS.last().unwrap().version
    );
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

fn seed_completion_history(store: &Store) {
    store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO run_snapshots(snapshot_id,flow_id,flow_version,code_hash,script,manifest)
                 VALUES (1,'flow',1,zeroblob(32),'return 1','{}');
                 WITH finished(run_id,admit_seq,ended_at,state) AS (VALUES
                    ('newer-cancelled',3,20,'cancelled'),
                    ('oldest',1,30,'cancelled'),
                    ('same-admit-a',2,30,'failed'),
                    ('same-admit-b',2,30,'succeeded'))
                 INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,
                    trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,result_size,call_counts,
                    writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,
                    phase,deadline_exempt,history_lost,commit_seq)
                 SELECT run_id,'flow',1,1,run_id,'manual','null',0,admit_seq,ended_at,state,0,'{}',
                    0,0,0,0,0,0,'done',0,0,1 FROM finished;",
            )?;
            Ok(())
        })
        .unwrap();
}

fn assert_completion_history_plan(store: &Store) {
    // Match basal-module's phone_flows::last_runs (overview and details).
    let sql = "SELECT ended_at,state FROM run_history WHERE flow_id=?1 ORDER BY ended_at DESC,admit_seq DESC,run_id DESC LIMIT 1";
    store
        .read(|conn| {
            let last: (i64, String) =
                conn.query_row(sql, ["flow"], |r| Ok((r.get(0)?, r.get(1)?)))?;
            assert_eq!(last, (30, "succeeded".into()));
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(["flow"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter().any(|step| step.starts_with("SEARCH ")
                    && step.contains("run_history_flow_ended (flow_id=?)")),
                "expected an indexed flow lookup: {plan:?}"
            );
            assert!(
                !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                "unexpected sort in last-run lookup: {plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn run_history_completion_index_on_fresh_run_log() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "fresh-completion-history");
    let store = Arc::new(Store::open(dir.join("core.db"), Durability::throwaway()).unwrap());
    crate::run_cutover::Migration::new(store.clone(), dir.join("run-log"), Arc::new(NoHooks))
        .run()
        .unwrap();
    seed_completion_history(&store);
    assert_completion_history_plan(&store);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn run_history_completion_index_on_reopen() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "reopen-completion-history");
    let path = dir.join("core.db");
    let store = Arc::new(Store::open(&path, Durability::throwaway()).unwrap());
    crate::run_cutover::Migration::new(store.clone(), dir.join("run-log"), Arc::new(NoHooks))
        .run()
        .unwrap();
    seed_completion_history(&store);
    // Leave a populated run-log store with the index inventory of an older build.
    store
        .write(|tx| {
            tx.execute_batch("DROP INDEX IF EXISTS run_history_flow_ended")?;
            Ok(())
        })
        .unwrap();
    drop(store);

    let store = Arc::new(Store::open(&path, Durability::throwaway()).unwrap());
    let recovered =
        Runtime::recover_hosts(store.clone(), Arc::new(NoHooks), &Config::default()).unwrap();
    assert_completion_history_plan(&store);
    drop(recovered);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The engine looks for waiting outbox rows of one kind on every pass. The
/// index that keeps this cheap is also added to stores of older builds.
#[test]
fn waiting_outbox_rows_are_found_by_index_on_reopen() {
    let dir = crate::test_support::timestamp_scratch("run-store-sql", "outbox-waiting");
    let path = dir.join("core.db");
    let store = Arc::new(Store::open(&path, Durability::throwaway()).unwrap());
    crate::run_cutover::Migration::new(store.clone(), dir.join("run-log"), Arc::new(NoHooks))
        .run()
        .unwrap();
    drop(store);

    let store = Arc::new(Store::open(&path, Durability::throwaway()).unwrap());
    let recovered =
        Runtime::recover_hosts(store.clone(), Arc::new(NoHooks), &Config::default()).unwrap();
    for sql in [
        "SELECT seq,body FROM outbox WHERE kind='refusal_committed' AND delivered_at IS NULL AND bus_published_at IS NULL ORDER BY seq LIMIT 128",
        "SELECT MIN(retry_at) FROM outbox WHERE kind='k' AND delivered_at IS NULL AND bus_published_at IS NULL",
    ] {
        let plan = store
            .read(|conn| {
                Ok(conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([], |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .unwrap();
        assert!(
            plan.len() == 1 && plan[0].contains("outbox_waiting (kind=?)"),
            "{plan:?}"
        );
    }
    drop(recovered);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn migration_65_preserves_populated_v64_instances_without_a_maker() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    let at = MIGRATIONS.iter().position(|m| m.version == 65).unwrap();
    let (earlier, from_v65) = MIGRATIONS.split_at(at);
    assert_eq!(earlier.last().unwrap().version, 64);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        r#"INSERT INTO flows(flow_id,owner,approved_version,created_at,package) VALUES
             ('template-copy','agent_test',1,5,'template'),
             ('package-copy','agent_test',1,6,'package');
         INSERT INTO template_instances(flow_id,params,expires_at,current_version,grant_guards)
             VALUES ('template-copy','{"count":2}',100,1,'[]');"#,
    )
    .unwrap();

    conn.execute_batch(from_v65[0].statements).unwrap();
    let mut statement = conn
        .prepare(
            "SELECT flow_id,owner,package,t.params,f.made_by FROM flows f
             LEFT JOIN template_instances t USING(flow_id) ORDER BY flow_id",
        )
        .unwrap();
    let preserved: Vec<serde_json::Value> = statement
        .query_map([], |r| {
            Ok(json!([
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
            ]))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        preserved,
        [
            json!(["package-copy", "agent_test", "package", null, null]),
            json!([
                "template-copy",
                "agent_test",
                "template",
                "{\"count\":2}",
                null
            ]),
        ]
    );
    assert!(
        !conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn migration_66_preserves_populated_v65_persona_bindings_without_a_title() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    let at = MIGRATIONS.iter().position(|m| m.version == 66).unwrap();
    let (earlier, from_v66) = MIGRATIONS.split_at(at);
    assert_eq!(earlier.last().unwrap().version, 65);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        r#"INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
             VALUES ('watch',1,zeroblob(32),'{}','return 1',1);
           INSERT INTO package_approvals(package,version,code_hash,state,approval_kind,approval_rule)
             VALUES ('watch',1,zeroblob(32),'approved','policy','persona');
           INSERT INTO package_personas(package,version,persona_id,digest,source,op_kinds)
             VALUES ('watch',1,'daily',printf('%064d',0),'{"kind":"person"}','[]');
           INSERT INTO flows(flow_id,created_at,package,approved_version,persona_id)
             VALUES ('watch-copy',2,'watch',1,'daily');
           INSERT INTO persona_off(package,persona_id,off_by,off_at)
             VALUES ('watch','daily','operator',3);"#,
    )
    .unwrap();

    let snapshot = || -> String {
        conn.query_row(
            "SELECT json_array(p.package,p.version,p.persona_id,p.digest,p.source,p.op_kinds,
                               p.reason,p.grew,a.state,a.approval_kind,a.approval_rule,
                               f.flow_id,o.off_by,o.off_at)
             FROM package_personas p JOIN package_approvals a USING(package,version)
             JOIN flows f ON f.package=p.package AND f.approved_version=p.version AND f.persona_id=p.persona_id
             JOIN persona_off o ON o.package=p.package AND o.persona_id=p.persona_id",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let before = snapshot();
    conn.execute_batch(from_v66[0].statements).unwrap();
    assert_eq!(snapshot(), before);
    assert_eq!(
        conn.query_row("SELECT title FROM package_personas", [], |r| r
            .get::<_, Option<String>>(0))
            .unwrap(),
        None
    );
}

#[test]
fn migration_63_adds_a_nullable_codemode_target_to_populated_v62() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    let at = MIGRATIONS.iter().position(|m| m.version == 63).unwrap();
    let (earlier, from_v63) = MIGRATIONS.split_at(at);
    let migration = &from_v63[0];
    assert_eq!(earlier.last().unwrap().version, 62);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    // Populate v62 directly. Starting a program now marks the restored store
    // as used, but the undo_use table did not exist in v62.
    conn.execute_batch(
        "INSERT INTO codemode_runs(run_id,agent_id,program,catalog,catalog_digest,
             limits,scope,deadline_ms,status,admitted_at)
         VALUES('old-run','agent','return 1','[]',printf('%064d',0),'{}','{}',10,'running',1);
         INSERT INTO codemode_calls(run_id,position,tool,idempotency_key,input_bytes,
             intent_at,entered_at,outcome)
         VALUES('old-run',0,'echo','old-run:0',5,2,2,'pending');",
    )
    .unwrap();

    conn.execute_batch(migration.statements).unwrap();
    let row = conn
        .query_row(
            "SELECT tool, intent_at, entered_at, outcome, target_provider FROM codemode_calls
         WHERE run_id='old-run' AND position=0",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(row, ("echo".into(), 2, 2, "pending".into(), None));
    assert!(
        !conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn migration_64_keeps_populated_v63_holds_and_admits_archived_ones() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    let at = MIGRATIONS.iter().position(|m| m.version == 64).unwrap();
    let (earlier, from_v64) = MIGRATIONS.split_at(at);
    assert_eq!(earlier.last().unwrap().version, 63);
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        "INSERT INTO flows(flow_id,owner,created_at) VALUES ('f-a','agent_a',1),('f-b','agent_b',1),('f-c','agent_c',1);
         INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES
           ('agent_a','frozen','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',NULL,5),
           ('agent_b','moved','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','holder-b',6);",
    )
    .unwrap();
    let rows = |sql: &str| {
        conn.prepare(sql)
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let holds =
        "SELECT json_array(agent_id,kind,cut_id,holder,at) FROM agent_move_holds ORDER BY agent_id";
    let held =
        "SELECT json_array(flow_id,agent_id,kind) FROM agent_move_held_flows ORDER BY flow_id";
    let before = (rows(holds), rows(held));
    assert_eq!(before.0.len(), 2);
    assert_eq!(before.1.len(), 2);

    conn.execute_batch(from_v64[0].statements).unwrap();
    assert_eq!((rows(holds), rows(held)), before);
    // An archive hold names its archive id where a move names the holder.
    conn.execute_batch(
        "INSERT INTO agent_move_holds VALUES ('agent_c','archived','cccccccccccccccccccccccccccccccc','fedcba9876543210fedcba9876543210',7)",
    )
    .unwrap();
    assert_eq!(
        rows(held).last().unwrap(),
        r#"["f-c","agent_c","archived"]"#
    );
    for refused in [
        "('agent_d','archived','d',NULL,8)",
        "('agent_d','moved','d',NULL,8)",
        "('agent_d','frozen','d','holder',8)",
        "('agent_d','gone','d',NULL,8)",
    ] {
        assert!(
            conn.execute_batch(&format!("INSERT INTO agent_move_holds VALUES {refused}"))
                .is_err(),
            "{refused}"
        );
    }
    let without_rowid: bool = conn
        .query_row(
            "SELECT wr FROM pragma_table_list WHERE name='agent_move_holds'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(without_rowid);
    // The v53 table had no index besides its primary key; neither has this one.
    assert!(
        rows(
            "SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='agent_move_holds' AND sql IS NOT NULL"
        )
        .is_empty()
    );
    assert!(
        !conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn migration_54_preserves_v53_late_feeds_and_indexes_due_probes() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    for migration in MIGRATIONS.iter().filter(|migration| migration.version < 54) {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch(
        r#"INSERT INTO codemode_late_results VALUES
           (4,'reserved:broca','{"kind":"result"}','live',100,0),
           (7,'reserved:prefrontal','{"kind":"expired"}','expired',10,1);
         INSERT INTO codemode_late_acks VALUES ('reserved:broca',3);"#,
    )
    .unwrap();
    let rows = |sql: &str| {
        conn.prepare(sql)
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let feeds = "SELECT json_array(seq,custodian,entry,event_id,settled_at,expired) FROM codemode_late_results ORDER BY seq";
    let acks = "SELECT json_array(custodian,through_seq) FROM codemode_late_acks";
    let before = (rows(feeds), rows(acks));
    conn.execute_batch(
        MIGRATIONS
            .iter()
            .find(|m| m.version == 54)
            .unwrap()
            .statements,
    )
    .unwrap();
    assert_eq!((rows(feeds), rows(acks)), before);
    let page_plan: String = conn
        .query_row(
            "EXPLAIN QUERY PLAN SELECT seq,entry FROM codemode_late_results
             WHERE custodian='reserved:broca' AND seq>3 ORDER BY seq LIMIT 100",
            [],
            |r| r.get(3),
        )
        .unwrap();
    assert!(
        page_plan.contains("codemode_late_by_custodian"),
        "{page_plan}"
    );
    for predicate in [
        "expired=0 AND settled_at<=100",
        "expired IN (0,1) AND settled_at<=100",
    ] {
        let sql = format!(
            "EXPLAIN QUERY PLAN SELECT EXISTS (SELECT 1 FROM codemode_late_results WHERE {predicate})"
        );
        let plan = conn
            .prepare(&sql)
            .unwrap()
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter().any(|step| step.contains("SEARCH")
                && step.contains("codemode_late_by_deadline")
                && step.contains("settled_at<?")),
            "{plan:?}"
        );
    }
}

#[test]
fn identity_and_admission_roundtrip_use_the_full_id() {
    let mut conn = fixture();
    let run_id = "run-store-7-random";
    let tx = conn.transaction().unwrap();
    insert_live(&tx, &admission(run_id), &id(run_id)).unwrap();
    tx.commit().unwrap();
    assert_eq!(identity(&conn, run_id).unwrap(), Some(id(run_id)));
    assert_eq!(live(&conn, run_id).unwrap(), Some(admission(run_id)));
    assert_eq!(identity(&conn, "run-store-7").unwrap(), None);
    assert_eq!(live(&conn, "run-store-7").unwrap(), None);
    let tx = conn.transaction().unwrap();
    let mut mismatch = id("different");
    mismatch.code_hash = [8; 32];
    assert!(matches!(
        insert_live(&tx, &admission("different"), &mismatch),
        Err(CoreError::Invalid(_))
    ));
    assert!(insert_live(&tx, &admission(run_id), &id(run_id)).is_err());
    let mut orphan = admission("missing");
    let mut missing = id("missing");
    missing.snapshot_id = 999;
    assert!(insert_live(&tx, &orphan, &missing).is_err());
    orphan.run_id = run_id.into();
    orphan.flow_version = 3;
    assert!(insert_live(&tx, &orphan, &id(run_id)).is_err());
}

#[test]
fn terminal_summary_replaces_admission_and_retains_identity() {
    let mut conn = fixture();
    let tx = conn.transaction().unwrap();
    insert_live(&tx, &admission("run"), &id("run")).unwrap();
    assert_eq!(next_commit_seq(&tx).unwrap(), 21);
    finish_live(&tx, &summary("run")).unwrap();
    tx.commit().unwrap();
    assert_eq!(live(&conn, "run").unwrap(), None);
    assert_eq!(identity(&conn, "run").unwrap(), Some(id("run")));
    assert_eq!(history(&conn, "run").unwrap(), Some(summary("run")));
    assert_eq!(history(&conn, "other").unwrap(), None);
    let tx = conn.transaction().unwrap();
    assert!(matches!(
        finish_live(&tx, &summary("missing")),
        Err(CoreError::NoSuchRun(_))
    ));
}

#[test]
fn staged_schema_preserves_control_rows_and_uses_payload_appropriate_btrees() {
    let mut conn = legacy();
    conn.execute_batch(
        "INSERT INTO trigger_inbox VALUES('flow','trigger',1,'run',10);
        INSERT INTO tombstones VALUES('trigger','key','run',20);
        INSERT INTO rate_windows VALUES('flow',100,0,3,4,1);
         INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
         VALUES('flow',1,'{}','active',0,100,0);
         INSERT INTO schedule_fires(seq,flow_id,trigger_id,version,due_ms,payload,planned_at)
         VALUES(17,'flow','fire',1,100,'{}',0), (21,'flow','consumed',1,200,'{}',0);
        DELETE FROM schedule_fires WHERE seq=21;",
    )
    .unwrap();
    let tx = conn.transaction().unwrap();
    create_test_schema(&tx, &initial_meta()).unwrap();
    tx.commit().unwrap();
    for (table, columns, expected) in [
        (
            "trigger_inbox",
            "json_array(flow_id,trigger_id,attempt,run_id,admitted_at)",
            "[\"flow\",\"trigger\",1,\"run\",10]",
        ),
        (
            "tombstones",
            "json_array(kind,key,run_id,pruned_at)",
            "[\"trigger\",\"key\",\"run\",20]",
        ),
        (
            "rate_windows",
            "json_array(flow_id,window_ms,window_start,runs,dispatches,saturated)",
            "[\"flow\",100,0,3,4,1]",
        ),
        (
            "schedules",
            "json_array(flow_id,version,spec,state,anchor_ms,next_due_ms,last_fired_ms,updated_at)",
            "[\"flow\",1,\"{}\",\"active\",0,100,null,0]",
        ),
        (
            "schedule_fires",
            "json_array(seq,flow_id,trigger_id,version,due_ms,payload,planned_at)",
            "[17,\"flow\",\"fire\",1,100,\"{}\",0]",
        ),
    ] {
        assert_eq!(
            conn.query_row(&format!("SELECT {columns} FROM {table}"), [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            expected,
            "{table}"
        );
    }
    assert_eq!(meta_value(&conn, "next_run").unwrap(), "22");
    assert_eq!(
        conn.query_row(
            "SELECT type FROM sqlite_schema WHERE name='run_identities'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "view"
    );
    for (table, without_rowid) in [
        ("live_runs", true),
        ("trigger_inbox", true),
        ("tombstones", true),
        ("rate_windows", true),
        ("schedules", true),
        ("run_log_segments", true),
        ("run_history", false),
        ("run_calls", false),
        ("obligations", false),
        ("schedule_fires", false),
        ("run_snapshots", false),
    ] {
        assert_eq!(
            conn.query_row(
                "SELECT wr FROM pragma_table_list WHERE name=?1",
                [table],
                |r| r.get::<_, bool>(0)
            )
            .unwrap(),
            without_rowid,
            "{table}"
        );
    }
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM sqlite_sequence WHERE name='schedule_fires'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn call_detail_roundtrips_only_for_non_successful_available_history() {
    let mut conn = fixture();
    for (i, state) in [
        RunState::Failed,
        RunState::EngineMismatch,
        RunState::Cancelled,
    ]
    .into_iter()
    .enumerate()
    {
        let run_id = format!("failed-{i}");
        let tx = conn.transaction().unwrap();
        let mut history = summary(&run_id);
        history.state = state;
        insert_history(&tx, &history, &id(&run_id)).unwrap();
        insert_call(&tx, &detail(&run_id)).unwrap();
        tx.commit().unwrap();
        assert_eq!(call(&conn, &run_id, 4).unwrap(), Some(detail(&run_id)));
        let listed: (String, String, String, String, String, i64) = conn.query_row(
            "SELECT class,module,op,outcome,error_code,issued_at FROM run_calls WHERE run_id=?1",
            [&run_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).unwrap();
        assert_eq!(
            listed,
            (
                "query".into(),
                "remote".into(),
                "read".into(),
                "rejected".into(),
                "unavailable".into(),
                120
            )
        );
    }
    assert_eq!(call(&conn, "failed-0", 999).unwrap(), None);
    let tx = conn.transaction().unwrap();
    for (run_id, state, lost) in [
        ("success", RunState::Succeeded, false),
        ("lost", RunState::Cancelled, true),
    ] {
        let mut row = summary(run_id);
        row.state = state;
        row.history_lost = lost;
        row.result = None;
        insert_history(&tx, &row, &id(run_id)).unwrap();
        assert!(matches!(
            insert_call(&tx, &detail(run_id)),
            Err(CoreError::Invalid(_))
        ));
        assert_eq!(history(&tx, run_id).unwrap().unwrap().result, None);
    }
}

#[test]
fn settled_receipts_survive_redelivery_without_changes() {
    let mut conn = fixture();
    finished(&mut conn, "run");
    let tx = conn.transaction().unwrap();
    insert_obligation(&tx, &late("run", 4)).unwrap();
    tx.commit().unwrap();
    assert_eq!(obligation(&conn, "run", 4).unwrap(), Some(late("run", 4)));
    let tx = conn.transaction().unwrap();
    assert_eq!(
        settle_obligation(
            &tx,
            "run",
            4,
            Some("host-handle"),
            Receipt::Value([7; 32]),
            210
        )
        .unwrap(),
        SettleResult::Settled
    );
    tx.commit().unwrap();
    let mut expected = late("run", 4);
    expected.state = ObligationState::Settled;
    expected.receipt = Some(Receipt::Value([7; 32]));
    expected.settled_at = Some(210);
    expected.detail = Value::Null;
    assert_eq!(obligation(&conn, "run", 4).unwrap(), Some(expected.clone()));
    let tx = conn.transaction().unwrap();
    for (handle, receipt, result) in [
        (
            Some("host-handle"),
            Receipt::Value([7; 32]),
            SettleResult::Duplicate,
        ),
        (
            Some("host-handle"),
            Receipt::Unknown,
            SettleResult::Duplicate,
        ),
        (
            Some("host-handle"),
            Receipt::Value([8; 32]),
            SettleResult::Conflict,
        ),
        (
            Some("other-handle"),
            Receipt::Value([7; 32]),
            SettleResult::Conflict,
        ),
        (None, Receipt::Value([7; 32]), SettleResult::Conflict),
    ] {
        assert_eq!(
            settle_obligation(&tx, "run", 4, handle, receipt, 999).unwrap(),
            result
        );
    }
    assert!(!mark_obligation_unknown(&tx, "run", 4).unwrap());
    assert_eq!(
        settle_obligation(&tx, "run", 99, None, Receipt::Unknown, 999).unwrap(),
        SettleResult::Missing
    );
    tx.commit().unwrap();
    assert_eq!(obligation(&conn, "run", 4).unwrap(), Some(expected));
}

#[test]
fn unknown_obligation_retains_an_unknown_settlement_receipt() {
    let mut conn = fixture();
    finished(&mut conn, "run");
    let tx = conn.transaction().unwrap();
    let mut row = late("run", 0);
    row.handle = None;
    insert_obligation(&tx, &row).unwrap();
    assert!(mark_obligation_unknown(&tx, "run", 0).unwrap());
    row.state = ObligationState::Unknown;
    assert_eq!(obligation(&tx, "run", 0).unwrap(), Some(row.clone()));
    assert_eq!(
        settle_obligation(&tx, "run", 0, None, Receipt::Unknown, 220).unwrap(),
        SettleResult::Settled
    );
    tx.commit().unwrap();
    row.state = ObligationState::Settled;
    row.receipt = Some(Receipt::Unknown);
    row.settled_at = Some(220);
    row.detail = Value::Null;
    assert_eq!(obligation(&conn, "run", 0).unwrap(), Some(row));
    let tx = conn.transaction().unwrap();
    assert_eq!(
        settle_obligation(&tx, "run", 0, None, Receipt::Unknown, 230).unwrap(),
        SettleResult::Duplicate
    );
    assert_eq!(
        settle_obligation(&tx, "run", 0, None, Receipt::Value([1; 32]), 230).unwrap(),
        SettleResult::Conflict
    );
}

#[test]
fn history_pruning_removes_receipts_calls_and_identity_together() {
    let mut conn = fixture();
    finished(&mut conn, "run");
    let tx = conn.transaction().unwrap();
    insert_obligation(&tx, &late("run", 4)).unwrap();
    insert_call(&tx, &detail("run")).unwrap();
    assert!(!prune_history(&tx, "run").unwrap());
    assert_eq!(
        settle_obligation(
            &tx,
            "run",
            4,
            Some("host-handle"),
            Receipt::Value([9; 32]),
            220
        )
        .unwrap(),
        SettleResult::Settled
    );
    tx.commit().unwrap();
    assert!(identity(&conn, "run").unwrap().is_some());
    assert!(obligation(&conn, "run", 4).unwrap().is_some());
    let tx = conn.transaction().unwrap();
    assert!(prune_history(&tx, "run").unwrap());
    tx.commit().unwrap();
    assert_eq!(history(&conn, "run").unwrap(), None);
    assert_eq!(identity(&conn, "run").unwrap(), None);
    assert_eq!(obligation(&conn, "run", 4).unwrap(), None);
    assert_eq!(call(&conn, "run", 4).unwrap(), None);
}

#[test]
fn metadata_roundtrips_and_normal_updates_are_monotonic_and_epoch_qualified() {
    let mut conn = fixture();
    let initial = initial_meta();
    assert_eq!(meta(&conn).unwrap(), initial);
    let tx = conn.transaction().unwrap();
    let newer = EpochLsn {
        log_epoch: 7,
        lsn: Lsn {
            sequence: 4,
            offset: 100,
        },
    };
    advance_log_hwm(&tx, newer).unwrap();
    advance_log_hwm(&tx, initial.log_hwm).unwrap();
    assert_eq!(next_commit_seq(&tx).unwrap(), 21);
    assert_eq!(next_commit_seq(&tx).unwrap(), 22);
    assert!(
        advance_log_hwm(
            &tx,
            EpochLsn {
                log_epoch: 8,
                ..newer
            }
        )
        .is_err()
    );
    tx.commit().unwrap();
    let expected = Meta {
        log_hwm: newer,
        commit_seq: 22,
        ..initial
    };
    assert_eq!(meta(&conn).unwrap(), expected);
    let tx = conn.transaction().unwrap();
    let inconsistent = Meta {
        log_epoch: 8,
        ..expected.clone()
    };
    assert!(write_meta(&tx, &inconsistent).is_err());
    assert_eq!(meta(&tx).unwrap(), expected);
}

#[test]
fn segments_reserve_promote_and_reclaim_in_epoch_order() {
    let mut conn = fixture();
    let tx = conn.transaction().unwrap();
    reserve_segment(&tx, 7, 4).unwrap();
    reserve_segment(&tx, 7, 3).unwrap();
    reserve_segment(&tx, 6, 4).unwrap();
    assert!(reserve_segment(&tx, 7, 4).is_err());
    tx.commit().unwrap();
    assert_eq!(
        segments(&conn, 7).unwrap(),
        vec![
            Segment {
                log_epoch: 7,
                seq: 3,
                state: SegmentState::Reserved
            },
            Segment {
                log_epoch: 7,
                seq: 4,
                state: SegmentState::Reserved
            },
        ]
    );
    let tx = conn.transaction().unwrap();
    let watermark = EpochLsn {
        log_epoch: 7,
        lsn: Lsn {
            sequence: 4,
            offset: 256,
        },
    };
    assert!(promote_segment(&tx, watermark).unwrap());
    assert!(promote_segment(&tx, watermark).unwrap());
    assert!(
        !promote_segment(
            &tx,
            EpochLsn {
                lsn: Lsn {
                    sequence: 99,
                    offset: 0
                },
                ..watermark
            }
        )
        .unwrap()
    );
    tx.commit().unwrap();
    assert_eq!(segments(&conn, 7).unwrap()[1].state, SegmentState::Active);
    assert_eq!(segments(&conn, 6).unwrap()[0].state, SegmentState::Reserved);
    assert_eq!(meta(&conn).unwrap().log_hwm, watermark);
    let tx = conn.transaction().unwrap();
    let mut state = meta(&tx).unwrap();
    state.gc_floor.first_retained = 4;
    state.gc_floor.predecessor = Some(SegmentEnd {
        lsn: Lsn {
            sequence: 3,
            offset: 8192,
        },
        crc: 5678,
    });
    state.gc_floor.synced_lsn = watermark.lsn;
    write_meta(&tx, &state).unwrap();
    assert_eq!(remove_segments_before(&tx, 7, 4).unwrap(), 1);
    tx.commit().unwrap();
    assert_eq!(
        segments(&conn, 7).unwrap(),
        vec![Segment {
            log_epoch: 7,
            seq: 4,
            state: SegmentState::Active
        }]
    );
    assert_eq!(segments(&conn, 6).unwrap().len(), 1);
    assert_eq!(meta(&conn).unwrap(), state);
}

#[test]
fn a_rolled_back_terminal_bundle_keeps_admission_and_watermark() {
    let mut conn = fixture();
    let tx = conn.transaction().unwrap();
    insert_live(&tx, &admission("run"), &id("run")).unwrap();
    tx.commit().unwrap();
    {
        let tx = conn.transaction().unwrap();
        finish_live(&tx, &summary("run")).unwrap();
        insert_call(&tx, &detail("run")).unwrap();
        insert_obligation(&tx, &late("run", 4)).unwrap();
        next_commit_seq(&tx).unwrap();
        advance_log_hwm(
            &tx,
            EpochLsn {
                log_epoch: 7,
                lsn: Lsn {
                    sequence: 9,
                    offset: 300,
                },
            },
        )
        .unwrap();
        tx.rollback().unwrap();
    }
    assert_eq!(live(&conn, "run").unwrap(), Some(admission("run")));
    assert_eq!(identity(&conn, "run").unwrap(), Some(id("run")));
    assert_eq!(history(&conn, "run").unwrap(), None);
    assert_eq!(call(&conn, "run", 4).unwrap(), None);
    assert_eq!(obligation(&conn, "run", 4).unwrap(), None);
    assert_eq!(meta(&conn).unwrap(), initial_meta());
}

#[test]
fn batched_obligations_store_the_same_rows_and_receipts_as_one_at_a_time() {
    let rows: Vec<_> = (0..6u64)
        .map(|position| {
            let mut row = late("run", position);
            if position % 3 != 2 {
                row.state = ObligationState::Settled;
                row.detail = Value::Null;
                row.settled_at = Some(200 + position as i64);
                row.receipt = Some(if position % 3 == 0 {
                    Receipt::Value([position as u8; 32])
                } else {
                    Receipt::Unknown
                });
            }
            row
        })
        .collect();
    let stored = |conn: &Connection| {
        let receipts: Option<String> = conn
            .query_row(
                "SELECT receipts FROM run_history WHERE run_id='run'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let rows: Vec<_> = (0..6)
            .map(|p| obligation(conn, "run", p).unwrap())
            .collect();
        (receipts, rows)
    };
    let mut single = fixture();
    finished(&mut single, "run");
    let tx = single.transaction().unwrap();
    for row in &rows {
        insert_obligation(&tx, row).unwrap();
    }
    tx.commit().unwrap();
    let mut batched = fixture();
    finished(&mut batched, "run");
    let tx = batched.transaction().unwrap();
    insert_obligations(&tx, "run", &rows).unwrap();
    tx.commit().unwrap();
    assert_eq!(stored(&batched), stored(&single));
    assert!(stored(&batched).1.iter().all(Option::is_some));

    // The batch refuses what single inserts refuse: a position already held
    // as a receipt or an open obligation, a repeat inside the batch, a
    // receipt for a run without history, and rows of another run.
    let tx = batched.transaction().unwrap();
    assert!(insert_obligations(&tx, "run", &rows[0..1]).is_err());
    assert!(insert_obligations(&tx, "run", &rows[2..3]).is_err());
    let fresh = late("run", 9);
    assert!(insert_obligations(&tx, "run", &[fresh.clone(), fresh]).is_err());
    let mut missing = rows[0].clone();
    missing.run_id = "missing".into();
    assert!(insert_obligations(&tx, "missing", &[missing]).is_err());
    assert!(insert_obligations(&tx, "run", &[late("other", 1)]).is_err());
}

#[test]
fn schema_rejects_incomplete_receipts_invalid_history_and_overflow() {
    let mut conn = fixture();
    finished(&mut conn, "run");
    let tx = conn.transaction().unwrap();
    let mut receipt = late("run", 4);
    receipt.state = ObligationState::Settled;
    assert!(insert_obligation(&tx, &receipt).is_err());
    receipt.settled_at = Some(200);
    assert!(insert_obligation(&tx, &receipt).is_err());
    receipt.receipt = Some(Receipt::Value([5; 32]));
    insert_obligation(&tx, &receipt).unwrap();
    assert!(
        tx.execute(
            "INSERT INTO obligations(run_id,position,state,audit_at,detail,value_hash,receipt_unknown,settled_at) VALUES('run',99,'settled',100,'{}',zeroblob(32),1,200)",
            []
        )
        .is_err()
    );
    assert!(
        tx.execute("DELETE FROM run_snapshots WHERE snapshot_id=1", [])
            .is_err()
    );
    assert!(
        tx.execute("UPDATE run_history SET run_id=NULL WHERE run_id='run'", [])
            .is_err()
    );
    assert!(insert_obligation(&tx, &late("missing", 1)).is_err());
    assert!(reserve_segment(&tx, 7, u64::MAX).is_err());
    let mut row = summary("invalid");
    row.state = RunState::Running;
    assert!(insert_history(&tx, &row, &id("invalid")).is_err());
    row.state = RunState::Failed;
    row.error_detail = Some("é".repeat(4097));
    assert!(insert_history(&tx, &row, &id("invalid")).is_err());
    row.error_detail = Some("é".repeat(4096));
    row.result = Some(Value::Null);
    insert_history(&tx, &row, &id("invalid")).unwrap();
    assert_eq!(history(&tx, "invalid").unwrap(), Some(row));
    assert!(
        tx.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query([])
            .unwrap()
            .next()
            .unwrap()
            .is_none()
    );
}

#[test]
fn settled_receipts_share_history_and_late_settlement_moves_atomically() {
    let mut conn = fixture();
    finished(&mut conn, "run");
    let open = late("run", 7);
    let tx = conn.transaction().unwrap();
    insert_obligation(&tx, &open).unwrap();
    tx.commit().unwrap();

    let tx = conn.transaction().unwrap();
    assert_eq!(
        settle_obligation(
            &tx,
            "run",
            7,
            open.handle.as_deref(),
            Receipt::Value([7; 32]),
            300
        )
        .unwrap(),
        SettleResult::Settled
    );
    assert_eq!(
        tx.query_row(
            "SELECT count(*) FROM obligations WHERE run_id='run'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        tx.query_row(
            "SELECT count(*) FROM run_history, json_each(receipts) WHERE run_id='run'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    tx.rollback().unwrap();
    assert_eq!(obligation(&conn, "run", 7).unwrap(), Some(open.clone()));
    assert_eq!(
        conn.query_row(
            "SELECT receipts FROM run_history WHERE run_id='run'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "{}"
    );

    let tx = conn.transaction().unwrap();
    settle_obligation(
        &tx,
        "run",
        7,
        open.handle.as_deref(),
        Receipt::Value([7; 32]),
        300,
    )
    .unwrap();
    tx.commit().unwrap();
    let mut expected = open;
    expected.state = ObligationState::Settled;
    expected.receipt = Some(Receipt::Value([7; 32]));
    expected.settled_at = Some(300);
    expected.detail = Value::Null;
    assert_eq!(obligation(&conn, "run", 7).unwrap(), Some(expected));
    assert_eq!(
        conn.query_row("SELECT count(*) FROM obligations", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let tx = conn.transaction().unwrap();
    assert!(prune_history(&tx, "run").unwrap());
    tx.commit().unwrap();
    assert_eq!(obligation(&conn, "run", 7).unwrap(), None);
}

#[test]
fn consent_filing_migration_preserves_cards_and_owes_existing_cursor_ack() {
    let conn = crate::sqlite::open_in_memory().unwrap();
    for migration in MIGRATIONS.iter().filter(|migration| migration.version < 59) {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn.execute_batch("INSERT INTO flows(flow_id,created_at) VALUES('existing',1);
        INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,loop_override,state,installed_at,install_id)
          VALUES('existing',1,zeroblob(32),'{}','return 1;','operator',0,'validated',1,'original');
        INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,attempt,install_id)
          VALUES('card:existing','existing',1,zeroblob(32),'operator','{}','pending',1,3,'original');
        INSERT INTO decision_answer_cursors(consent_path,cursor) VALUES('consent:cingulate',17);").unwrap();
    conn.execute_batch(
        MIGRATIONS
            .iter()
            .find(|m| m.version == 59)
            .unwrap()
            .statements,
    )
    .unwrap();
    let migrated: (i64, String, Option<String>) = conn
        .query_row(
            "SELECT attempt,install_id,provider FROM install_cards WHERE card_id='card:existing'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(migrated, (3, "original".into(), None));
    let cursor: (i64, bool) = conn.query_row("SELECT cursor,ack_pending FROM decision_answer_cursors WHERE consent_path='consent:cingulate'", [],
        |row| Ok((row.get(0)?,row.get(1)?))).unwrap();
    assert_eq!(cursor, (17, true));
}
