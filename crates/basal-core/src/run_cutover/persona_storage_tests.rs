use super::MIGRATIONS;
use rusqlite::{Connection, types::Value};

#[test]
fn v62_adds_persona_storage_without_rewriting_existing_rows() {
    let mut db = crate::sqlite::open_in_memory().unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    let v62 = MIGRATIONS.iter().position(|m| m.version == 62).unwrap();
    let (previous, from_v62) = MIGRATIONS.split_at(v62);
    assert_eq!(previous.last().unwrap().version, 61);
    for migration in previous {
        db.execute_batch(migration.statements).unwrap();
    }
    db.execute_batch(
        "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
         VALUES ('watch',1,zeroblob(32),'{}','return 1',1),
                ('watch',2,zeroblob(32),'{}','return 2',2),
                ('digest',1,zeroblob(32),'{}','return 3',3);
         INSERT INTO package_approvals(package,version,code_hash,state,approval_kind,approval_rule)
         VALUES ('watch',1,zeroblob(32),'approved','policy','existing'),
                ('watch',2,zeroblob(32),'pending',NULL,NULL),
                ('digest',1,zeroblob(32),'declined',NULL,NULL);
         INSERT INTO package_cards(package,version,card_id,code_hash,author,card,state,created_at)
         VALUES ('watch',2,'card-id',zeroblob(32),'operator','{}','pending',4);
         INSERT INTO flows(flow_id,created_at,package,approved_version)
         VALUES ('instance',5,'watch',1);
         INSERT INTO instance_generations(package,agent_id,generation,operation,version,reply)
         VALUES ('watch','agent_a',7,'ensure',1,'{}'),
                ('watch','agent_b',2,'remove',NULL,'{}');",
    )
    .unwrap();

    let tables: Vec<String> = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let snapshot = |db: &Connection, after_v62| {
        tables
            .iter()
            .map(|name| {
                let mut schema: (String, i64) = db
                    .query_row(
                        "SELECT sql,rootpage FROM sqlite_schema WHERE name=?1 AND type='table'",
                        [name],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
                let mut stmt = db.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
                let mut columns = stmt.column_count();
                if after_v62 && name == "flows" {
                    assert_eq!(stmt.column_name(columns - 1).unwrap(), "persona_id");
                    columns -= 1;
                    schema.0 = schema.0.replace(", persona_id TEXT", "");
                }
                let rows = stmt
                    .query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
                    .unwrap()
                    .collect::<Result<Vec<Vec<Value>>, _>>()
                    .unwrap();
                (schema, rows)
            })
            .collect::<Vec<_>>()
    };
    let before = snapshot(&db, false);
    let tx = db.transaction().unwrap();
    tx.execute_batch(from_v62[0].statements).unwrap();
    tx.commit().unwrap();
    assert_eq!(snapshot(&db, true), before);
    assert!(
        db.query_row(
            "SELECT persona_id IS NULL FROM flows WHERE flow_id='instance'",
            [],
            |row| row.get::<_, bool>(0)
        )
        .unwrap()
    );
    let owners = db
        .prepare("SELECT package,owner FROM package_owners ORDER BY package")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        owners,
        [
            ("digest".to_owned(), "reserved:prefrontal".to_owned()),
            ("watch".to_owned(), "reserved:prefrontal".to_owned()),
        ],
    );

    let primary_key = |table| {
        db.prepare("SELECT name FROM pragma_table_info(?1) WHERE pk>0 ORDER BY pk")
            .unwrap()
            .query_map([table], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(primary_key("instance_generations"), ["package", "agent_id"]);
    assert_eq!(
        primary_key("package_personas"),
        ["package", "version", "persona_id"]
    );
    assert_eq!(primary_key("persona_off"), ["package", "persona_id"]);
    assert_eq!(primary_key("package_owners"), ["package"]);
    assert!(
        !db.prepare(
            "SELECT 1 FROM sqlite_schema s, pragma_table_info(s.name) c
             WHERE s.name IN ('package_personas','persona_off','package_owners')
               AND c.name='project_id'",
        )
        .unwrap()
        .exists([])
        .unwrap()
    );

    let digest = "a".repeat(64);
    let source = r#"{"kind":"module","module":"prefrontal"}"#;
    let op_kinds = r#"[{"module":"board","op":"get","kind":"query"}]"#;
    db.execute_batch(
        "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
         VALUES ('watch',3,zeroblob(32),'{}','return 4',6);",
    )
    .unwrap();
    let bind_persona = |id| {
        db.execute(
            "INSERT INTO package_personas(package,version,persona_id,digest,source,op_kinds)
             VALUES ('watch',3,?1,?2,?3,?4)",
            [id, digest.as_str(), source, op_kinds],
        )
    };
    assert_eq!(
        bind_persona("daily")
            .unwrap_err()
            .sqlite_error()
            .unwrap()
            .extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY,
    );
    db.execute_batch(
        "INSERT INTO package_approvals(package,version,code_hash,state,approval_kind,approval_rule)
         VALUES ('watch',3,zeroblob(32),'approved','policy','persona');",
    )
    .unwrap();
    bind_persona("daily").unwrap();
    bind_persona("weekly").unwrap();
    assert_eq!(
        bind_persona("daily")
            .unwrap_err()
            .sqlite_error()
            .unwrap()
            .extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY,
    );
    let approval: String = db
        .query_row(
            "SELECT json_array(state,approval_kind,approval_rule,persona_id,digest,
                               json(source),json(op_kinds),reason,json(grew))
             FROM package_approvals JOIN package_personas USING (package,version)
              WHERE package='watch' AND version=3 AND persona_id='daily'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        approval,
        format!(
            r#"["approved","policy","persona","daily","{digest}",{source},{op_kinds},null,null]"#
        ),
    );
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}
