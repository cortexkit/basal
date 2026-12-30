use basal_host::install_settings::InstallMode::{Allow, Ask};
use rusqlite::ToSql;

use super::*;
use LocalInstallSettings::{Absent, Invalid, NoStore, Valid};

fn write_record(conn: &Connection, value: impl ToSql) {
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
        (IMPORTED_INSTALL_SETTINGS_KEY, value),
    )
    .unwrap();
}

fn write_settings(conn: &Connection, settings: &InstallSettings) {
    write_record(conn, serde_json::to_string(settings).unwrap());
}

#[tokio::test]
async fn local_install_settings_supports_all_checked_layouts() {
    for version in [77, 78, 79] {
        let run = RunFixture::new(Phase::Place);
        let expected = InstallSettings {
            self_install: Some(Ask),
            workspace: Some(Allow),
            persona: Some(Ask),
            net_hosts: Some(vec!["fixture.example".into(), "another.example".into()]),
        };
        let writer = Connection::open(seed_store(&run.data)).unwrap();
        set_layout(&writer, version);
        write_settings(&writer, &expected);
        drop(writer);

        let locked = lock(&run).await;
        let before = snapshot(&run.data);
        let unused_scratch = run.root.path().join("unused-scratch");
        assert!(
            locked.local_install_settings(&unused_scratch).unwrap() == Valid(expected),
            "ledger version {version}",
        );
        assert_eq!(snapshot(&run.data), before);
        assert!(!unused_scratch.exists());
    }
}

#[tokio::test]
async fn local_install_settings_reads_only_the_destination() {
    let run = RunFixture::new(Phase::Place);
    let unused_scratch = run.root.path().join("unused-scratch");
    let local = InstallSettings {
        workspace: Some(Ask),
        net_hosts: Some(vec![]),
        ..Default::default()
    };
    for folder in [&run.handoff, &run.undo] {
        let writer = Connection::open(seed_store(folder)).unwrap();
        write_settings(
            &writer,
            &InstallSettings {
                workspace: Some(Allow),
                net_hosts: Some(vec!["not-local.example".into()]),
                ..Default::default()
            },
        );
    }
    let locked = lock(&run).await;
    let handoff = snapshot(&run.handoff);
    let undo = snapshot(&run.undo);
    assert!(matches!(
        locked.local_install_settings(&unused_scratch),
        Ok(NoStore)
    ));
    assert!(!run.data.exists());
    fs::create_dir(&run.data).unwrap();
    assert!(matches!(
        locked.local_install_settings(&unused_scratch),
        Ok(NoStore)
    ));

    let remnant = run.data.join("remnant");
    fs::write(&remnant, b"not an empty destination").unwrap();
    assert_unreadable(locked.local_install_settings(&unused_scratch));
    fs::remove_dir_all(&run.data).unwrap();

    let path = seed_store(&run.data);
    let writer = Connection::open(&path).unwrap();
    writer
        .execute("INSERT INTO meta VALUES ('unrelated', 'not JSON')", [])
        .unwrap();
    drop(writer);
    assert!(matches!(
        locked.local_install_settings(&unused_scratch),
        Ok(Absent)
    ));
    let writer = Connection::open(path).unwrap();
    write_settings(&writer, &local);
    drop(writer);

    let data = snapshot(&run.data);
    assert!(locked.local_install_settings(&unused_scratch).unwrap() == Valid(local));
    assert_eq!(snapshot(&run.data), data);
    assert_eq!(snapshot(&run.handoff), handoff);
    assert_eq!(snapshot(&run.undo), undo);
    assert!(!unused_scratch.exists());
}

#[tokio::test]
async fn local_install_settings_rejects_non_place_phases() {
    for phase in [Phase::Here, Phase::Check, Phase::Undo] {
        let run = RunFixture::new(phase);
        let locked = lock(&run).await;
        let unused_scratch = run.root.path().join("unused-scratch");
        for error in [
            locked
                .local_install_settings(&unused_scratch)
                .err()
                .unwrap(),
            locked
                .check_local_loss_and_settings(NOW, &unused_scratch, &Absent)
                .unwrap_err(),
        ] {
            assert_eq!(error.code(), codes::RUN_UNKNOWN);
        }
        assert!(!run.data.exists());
        assert!(!unused_scratch.exists());
    }
}

#[tokio::test]
async fn local_install_settings_distinguishes_invalid_records_from_store_failures() {
    let run = RunFixture::new(Phase::Place);
    let path = seed_store(&run.data);
    let locked = lock(&run).await;
    let scratch = scratch(&run);
    for text in [
        "",
        "not JSON fixture.example",
        r#"{"workspace":"fixture.example"}"#,
        r#"{"workspace":"ask","fixture.example":true}"#,
        r#"{"workspace":"ask","workspace":"allow"}"#,
        r#"{"net_hosts":[12]}"#,
        r#"{"net_hosts":[]} {}"#,
        r#"["ask"]"#,
        "null",
    ] {
        let writer = Connection::open(&path).unwrap();
        write_record(&writer, text);
        drop(writer);

        assert!(matches!(
            locked.local_install_settings(scratch.path()),
            Ok(Invalid)
        ));
        let error = locked
            .check_local_loss_and_settings(NOW, scratch.path(), &Absent)
            .unwrap_err();
        assert_eq!(error.kind(), RestoreErrorKind::HereUnreadable);
        assert_eq!(error.code(), codes::HERE_UNREADABLE);
        assert!(error.refusal().here_now.is_empty());
        let mut wire = Vec::new();
        error.refusal().write_to(&mut wire).unwrap();
        assert!(!String::from_utf8(wire).unwrap().contains("fixture.example"));
        assert!(!format!("{error:?} {error}").contains("fixture.example"));
    }

    let writer = Connection::open(&path).unwrap();
    write_record(&writer, &b"{}"[..]);
    drop(writer);
    assert!(matches!(
        locked.local_install_settings(scratch.path()),
        Ok(Invalid)
    ));
    locked
        .check_local_loss_and_settings(NOW, scratch.path(), &Invalid)
        .unwrap();

    let writer = Connection::open(path).unwrap();
    writer
        .execute(
            "UPDATE meta SET value = CAST(X'FF' AS TEXT) WHERE key = ?1",
            [IMPORTED_INSTALL_SETTINGS_KEY],
        )
        .unwrap();
    drop(writer);
    assert!(matches!(
        locked.local_install_settings(scratch.path()),
        Ok(Invalid)
    ));

    for sql in [
        "UPDATE cortexkit_owner SET module_id = 'foreign'",
        "UPDATE cortexkit_schema_version SET version = 80 WHERE namespace = 'basal_core' AND version = 79",
        "DROP TABLE meta",
        "ALTER TABLE meta RENAME TO meta_rows; CREATE VIEW meta AS SELECT * FROM meta_rows",
        "ALTER TABLE meta RENAME COLUMN value TO other_value",
        "ALTER TABLE meta RENAME TO old_meta; CREATE TABLE meta AS SELECT * FROM old_meta;
         INSERT INTO meta SELECT * FROM old_meta",
    ] {
        let run = RunFixture::new(Phase::Place);
        let writer = Connection::open(seed_store(&run.data)).unwrap();
        write_record(&writer, "{}");
        writer.execute_batch(sql).unwrap();
        drop(writer);
        let locked = lock(&run).await;
        assert_unreadable(locked.local_install_settings(scratch.path()));
    }
}

#[tokio::test]
async fn local_install_settings_reads_open_and_crash_closed_wal() {
    for open in [true, false] {
        let mut run = RunFixture::new(Phase::Place);
        let producer = if open {
            run.data.clone()
        } else {
            run.root.path().join("producer")
        };
        let main_only = InstallSettings {
            self_install: Some(Allow),
            ..Default::default()
        };
        let expected = InstallSettings {
            self_install: Some(Ask),
            net_hosts: Some(vec![]),
            ..Default::default()
        };
        let writer = Connection::open(seed_store(&producer)).unwrap();
        writer.pragma_update(None, "journal_mode", "WAL").unwrap();
        writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        write_settings(&writer, &main_only);
        let busy: i64 = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(busy, 0);
        write_settings(&writer, &expected);
        flow(&writer, PRIVATE_FLOW, Some("local:owner"));

        let _open_writer = if open {
            Some(writer)
        } else {
            // Leave a committed WAL on disk without a writer to checkpoint it.
            fs::create_dir(&run.data).unwrap();
            for file in [STORE_FILE, WAL_FILE] {
                assert!(fs::copy(producer.join(file), run.data.join(file)).unwrap() > 0);
            }
            drop(writer);
            None
        };

        let main = open_immutable(&run.data.join(STORE_FILE)).unwrap();
        let stale: String = main
            .query_row(
                "SELECT value FROM meta WHERE key = ?1",
                [IMPORTED_INSTALL_SETTINGS_KEY],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stale, serde_json::to_string(&main_only).unwrap());
        drop(main);

        run.reply["plan"]["modules"][0]["lost_here"] =
            json!([
                LostHere::from_all("automations", vec![opaque_id(PRIVATE_FLOW)], None).unwrap()
            ]);
        sign_plan(&mut run.reply);
        let locked = lock(&run).await;
        let before = snapshot(&run.data);
        let expected = Valid(expected);
        assert!(locked.local_install_settings(scratch(&run).path()).unwrap() == expected);
        locked
            .check_local_loss_and_settings(NOW, scratch(&run).path(), &expected)
            .unwrap();
        assert_eq!(snapshot(&run.data), before);
    }
}

#[tokio::test]
async fn check_local_loss_and_settings_refuses_changed_settings_with_the_same_ids() {
    let mut run = RunFixture::new(Phase::Place);
    let path = seed_store(&run.data);
    let writer = Connection::open(&path).unwrap();
    flow(&writer, PRIVATE_FLOW, Some("local:owner"));
    drop(writer);
    run.reply["plan"]["modules"][0]["lost_here"] =
        json!([LostHere::from_all("automations", vec![opaque_id(PRIVATE_FLOW)], None).unwrap()]);
    sign_plan(&mut run.reply);

    let locked = lock(&run).await;
    let scratch = scratch(&run);
    let expected = locked.local_install_settings(scratch.path()).unwrap();
    let here = locked.local_inventory(NOW, scratch.path()).unwrap();
    assert!(matches!(expected, Absent));
    locked
        .check_local_loss_and_settings(NOW, scratch.path(), &expected)
        .unwrap();

    let new = InstallSettings {
        net_hosts: Some(vec![]),
        ..Default::default()
    };
    let writer = Connection::open(&path).unwrap();
    write_settings(&writer, &new);
    drop(writer);
    assert_eq!(locked.local_inventory(NOW, scratch.path()).unwrap(), here);
    locked.check_local_loss(NOW, scratch.path()).unwrap();
    assert_unreadable(locked.check_local_loss_and_settings(NOW, scratch.path(), &expected));
    let new = Valid(new);
    locked
        .check_local_loss_and_settings(NOW, scratch.path(), &new)
        .unwrap();

    let writer = Connection::open(path).unwrap();
    flow(&writer, "unconfirmed-flow", Some("local:owner"));
    drop(writer);
    let error = locked
        .check_local_loss_and_settings(NOW, scratch.path(), &new)
        .unwrap_err();
    assert_eq!(error.code(), codes::PLAN_CHANGED);
    assert_eq!(
        error.refusal().here_now,
        vec![HereNow::from_all("automations", vec![opaque_id("unconfirmed-flow")], None).unwrap()]
    );
}
