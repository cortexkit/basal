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
                    "INSERT INTO restored_customs(flow_id,version,code_hash) VALUES (?1,?2,?3)",
                    (flow, version, hash.as_slice()),
                ),
                Err(Error::SqliteFailure(code, Some(message))) if code.extended_code == ffi::SQLITE_CONSTRAINT_TRIGGER
                    && message == "restored custom must pin its own ordinary install"
            ),
            "unexpected result for {flow} v{version}"
        );
    }

    conn.execute_batch(
        "INSERT INTO restored_customs(flow_id,version,code_hash) VALUES ('ordinary',1,zeroblob(32));",
    )
    .unwrap();
    let read = || {
        conn.query_row("SELECT * FROM restored_customs", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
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
