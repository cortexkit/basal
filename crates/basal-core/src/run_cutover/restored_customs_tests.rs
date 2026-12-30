use rusqlite::{Connection, Error, ffi};

use super::{MIGRATIONS, check_restored_customs_layout};
use crate::CoreError;

fn migrated_store() -> Connection {
    let conn = crate::sqlite::open_in_memory().unwrap();
    for migration in MIGRATIONS {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn
}

#[test]
fn restored_customs_pin_only_an_exact_ordinary_install() {
    let conn = migrated_store();
    conn.execute_batch(
        "INSERT INTO flows(flow_id,created_at,package,approved_version) VALUES
             ('ordinary',1,NULL,1), ('other',1,NULL,1), ('missing',1,NULL,NULL),
             ('package',1,'pack',1), ('template',1,NULL,1), ('catalog',1,NULL,1);
         INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
             VALUES ('template','{}','[]',10,1);
         INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq)
             VALUES ('catalog','item','agent','off',0);
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
             SELECT flow_id,1,zeroblob(32),'{}','return 1;','agent','approved',1,'approval'
             FROM flows WHERE flow_id<>'missing';
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
             VALUES ('ordinary',9,CAST('11111111111111111111111111111111' AS BLOB),'{}','return 9;','agent','validated',2);",
    )
    .unwrap();

    for (flow, version, hash) in [
        ("ordinary", 9, [0_u8; 32]),
        ("ordinary", 1, [1; 32]),
        ("ordinary", 2, [0; 32]),
        ("missing", 1, [0; 32]),
        ("package", 1, [0; 32]),
        ("template", 1, [0; 32]),
        ("catalog", 1, [0; 32]),
    ] {
        assert!(
            matches!(
                conn.execute(
                    "INSERT INTO restored_customs(flow_id,version,code_hash,origin)
                     VALUES (?1,?2,?3,'another_computer')",
                    (flow, version, hash.as_slice()),
                ),
                Err(Error::SqliteFailure(code, Some(message))) if code.extended_code == ffi::SQLITE_CONSTRAINT_TRIGGER
                    && message == "restored custom must pin its own ordinary install"
            ),
            "unexpected result for {flow} v{version}"
        );
    }

    let insert = "INSERT INTO restored_customs(flow_id,version,code_hash,origin)
                  VALUES ('ordinary',1,zeroblob(32),?1)";
    for (sql, args, constraint) in [
        (
            "INSERT INTO restored_customs(flow_id,version,code_hash) VALUES ('ordinary',1,zeroblob(32))",
            None,
            ffi::SQLITE_CONSTRAINT_NOTNULL,
        ),
        (insert, Some("unknown"), ffi::SQLITE_CONSTRAINT_CHECK),
    ] {
        assert!(matches!(
            conn.execute(sql, rusqlite::params_from_iter(args)),
            Err(Error::SqliteFailure(code, _)) if code.extended_code == constraint
        ));
    }
    conn.execute(insert, ["another_computer"]).unwrap();
    let read = || {
        conn.query_row(
            "SELECT flow_id,version,code_hash,install_id,revision FROM restored_customs",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap()
    };
    assert_eq!(
        read(),
        (
            String::from("ordinary"),
            1_i64,
            vec![0_u8; 32],
            None::<String>,
            0_i64
        )
    );

    for sql in [
        "UPDATE restored_customs SET flow_id='other'",
        "UPDATE restored_customs SET version=9",
        "UPDATE restored_customs SET code_hash=CAST('11111111111111111111111111111111' AS BLOB)",
    ] {
        assert!(
            matches!(
                conn.execute(sql, []),
                Err(Error::SqliteFailure(code, Some(message))) if code.extended_code == ffi::SQLITE_CONSTRAINT_TRIGGER
                    && message == "restored custom pin is immutable"
            ),
            "unexpected result for {sql}"
        );
    }
    conn.execute_batch(
        "UPDATE restored_customs SET install_id='attempt', revision=revision+1;
         DELETE FROM installs WHERE flow_id='ordinary' AND version=9;",
    )
    .unwrap();
    assert_eq!(
        read(),
        ("ordinary".into(), 1, vec![0; 32], Some("attempt".into()), 1)
    );

    conn.execute(
        "DELETE FROM installs WHERE flow_id='ordinary' AND version=1",
        [],
    )
    .unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM restored_customs", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn restored_customs_layout_requires_columns_and_guards_on_the_table() {
    for damage in [
        "DROP TABLE restored_customs; CREATE VIEW restored_customs AS SELECT 1;",
        "ALTER TABLE restored_customs RENAME COLUMN revision TO unrelated;",
        "ALTER TABLE restored_customs DROP COLUMN origin;",
        "DROP TRIGGER restored_customs_ordinary_pin;",
        "DROP TRIGGER restored_customs_immutable_pin;
         CREATE TRIGGER restored_customs_immutable_pin BEFORE UPDATE ON flows BEGIN SELECT 1; END;",
    ] {
        let conn = migrated_store();
        check_restored_customs_layout(&conn).unwrap();
        conn.execute_batch(damage).unwrap();
        assert!(
            matches!(
                check_restored_customs_layout(&conn),
                Err(CoreError::Corrupt(_))
            ),
            "accepted {damage}"
        );
    }
}

#[test]
fn restored_customs_layout_refuses_incomplete_undo_layout() {
    for damage in [
        "DROP TABLE undo_use",
        "DROP TABLE undo_tracking",
        "DROP TABLE undo_removals",
        "DROP TABLE undo_ended_attempts",
        "ALTER TABLE undo_ended_attempts DROP COLUMN catalog",
        "DROP INDEX undo_ended_attempts_unknown",
        "DROP TABLE undo_copied_installs",
        "DROP TABLE undo_exchanges",
        "DROP TABLE undo_denials",
        "DROP TABLE undo_denied_runs",
        "DROP TABLE undo_transfer_authority",
        "DROP TABLE undo_schedule_skips",
        "DROP TABLE undo_regrant_guards",
        "ALTER TABLE undo_removals RENAME COLUMN digest TO other",
        "ALTER TABLE schedules DROP COLUMN generation",
        "ALTER TABLE schedule_fires DROP COLUMN generation",
        "DROP INDEX local_install_ids_restored; ALTER TABLE local_install_ids DROP COLUMN origin",
        "DROP INDEX local_install_ids_restored",
        "DROP INDEX undo_denials_install_scope; CREATE INDEX undo_denials_install_scope ON undo_denials(scope)",
        "DROP INDEX undo_removals_seq",
        "DROP INDEX undo_denied_runs_run",
        "DROP TRIGGER undo_regrant_guard_ordinary",
        "DROP TRIGGER undo_regrant_guard_immutable;
         CREATE TRIGGER undo_regrant_guard_immutable BEFORE UPDATE ON undo_regrant_guards BEGIN SELECT 1; END;",
    ] {
        let conn = migrated_store();
        conn.execute_batch(damage).unwrap();
        assert!(
            matches!(check_restored_customs_layout(&conn), Err(CoreError::Corrupt(_))),
            "accepted {damage}"
        );
    }
}

#[test]
fn exchanged_requests_layout_requires_the_table_constraints_and_expiry_index() {
    for (damage, object) in [
        ("DROP TABLE exchanged_requests", "exchanged_requests"),
        (
            "ALTER TABLE exchanged_requests RENAME COLUMN expires_at TO other",
            "exchanged_requests",
        ),
        (
            "DROP TABLE exchanged_requests;
             CREATE TABLE exchanged_requests (
                 kind TEXT NOT NULL, digest BLOB NOT NULL, expires_at INTEGER NOT NULL,
                 PRIMARY KEY (kind, digest)
             ) STRICT, WITHOUT ROWID;
             CREATE INDEX exchanged_requests_expiry ON exchanged_requests(expires_at);",
            "exchanged_requests",
        ),
        (
            "DROP INDEX exchanged_requests_expiry",
            "exchanged_requests_expiry",
        ),
    ] {
        let conn = migrated_store();
        check_restored_customs_layout(&conn).unwrap();
        conn.execute_batch(damage).unwrap();
        let expected = format!(
            "incompatible schema 79: missing or changed exchanged request layout for {object}"
        );
        assert!(
            matches!(check_restored_customs_layout(&conn), Err(CoreError::Corrupt(reason)) if reason == expected),
            "accepted {damage}"
        );
    }
}

#[test]
fn undo_layout_indexes_the_admission_and_schedule_predicates() {
    let conn = migrated_store();
    for (query, expected) in [
        (
            "EXPLAIN QUERY PLAN SELECT 1 FROM undo_denials WHERE install_id=?1
             AND (scope='all_versions' OR (scope='one_version' AND scope_version=?2))",
            "undo_denials_install_scope",
        ),
        (
            "EXPLAIN QUERY PLAN SELECT 1 FROM undo_schedule_skips WHERE flow_id=?1 AND through_ms>=?2",
            "PRIMARY KEY (flow_id=?)",
        ),
    ] {
        let plan: String = conn.query_row(query, ("fixture", 1), |r| r.get(3)).unwrap();
        assert!(plan.contains(expected), "{plan}");
    }
}

#[test]
fn undo_skip_projection_searches_the_skip_primary_key() {
    let conn = migrated_store();
    let projection = crate::templates::undo_skip_is_reminder_sql();
    let plan = conn
        .prepare(&format!(
            "EXPLAIN QUERY PLAN SELECT {projection} FROM flows f
             LEFT JOIN template_instances t ON t.flow_id=f.flow_id"
        ))
        .unwrap()
        .query_map([], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line == "SEARCH undo_schedule_skips USING PRIMARY KEY (flow_id=?)"),
        "{plan:?}"
    );
}

#[test]
fn undo_layout_requires_disjoint_keys_and_exact_explicit_scopes() {
    let conn = migrated_store();
    let insert = "INSERT INTO undo_removals(seq,exchange_id,position,flow_id,install_id,scope,scope_version,version,catalog,retirement,disposition,digest)
                  VALUES (?1,?2,?3,'flow','install',?4,?5,2,0,1,?6,zeroblob(32))";
    let local = (
        Some(1),
        None::<&str>,
        None::<i64>,
        "one_version",
        Some(2),
        "waiting",
    );
    let transferred = (
        None::<i64>,
        Some("previous"),
        Some(1),
        "one_version",
        Some(2),
        "confirmed",
    );
    let denial = (
        None::<i64>,
        None::<&str>,
        None::<i64>,
        "all_versions",
        None::<i64>,
        "denial_only",
    );
    assert_eq!(conn.execute(insert, local).unwrap(), 1);
    assert_eq!(conn.execute(insert, transferred).unwrap(), 1);
    assert_eq!(conn.execute(insert, denial).unwrap(), 1);
    assert!(conn.execute(insert, local).is_err());
    assert!(conn.execute(insert, transferred).is_err());
    assert!(conn.execute(insert, denial).is_err());
    for bad in [
        (
            Some(2),
            Some("previous"),
            Some(2),
            "one_version",
            Some(2),
            "waiting",
        ),
        (
            None,
            Some("previous"),
            None,
            "one_version",
            Some(2),
            "waiting",
        ),
        (Some(2), None, None, "one_version", None, "waiting"),
        (Some(2), None, None, "one_version", Some(0), "waiting"),
        (Some(2), None, None, "one_version", Some(3), "waiting"),
        (Some(2), None, None, "all_versions", Some(2), "waiting"),
        (Some(2), None, None, "all_versions", None, "denial_only"),
    ] {
        assert!(conn.execute(insert, bad).is_err(), "accepted {bad:?}");
    }
}
