use std::sync::Arc;

use basal_core::install_policy::{IMPORTED_INSTALL_SETTINGS_KEY, PolicyIntake};
use basal_core::restore_at_rest::{self, FinishDecision, FinishOutcome};
use basal_core::{Clock, Config, InstallRequest, Manifest, NoHooks, Runtime};
use basal_host::catalog::MockCatalog;
use basal_host::install_settings::{
    InstallMode, InstallSettings, WorkspaceAuthority, WorkspaceCheck,
};
use basal_host::mock::MockHost;
use rusqlite::types::{ToSqlOutput, ValueRef};
use rusqlite::{Connection, OptionalExtension, ToSql};

use super::super::super::test_support::seed_store;
use super::*;

const BACKUP: &str = r#"{"self":"allow","net_hosts":["backup.example"]}"#;
const LOCAL: &str =
    r#"{"self":"allow","workspace":"ask","persona":"ask","net_hosts":["local.example"]}"#;
const DAMAGED: &str = "broken policy for damaged.example";
const MARKER: &str = "invalid imported approval settings";
const AUTHOR: &str = "fixture-installer";

#[derive(Clone, Copy)]
struct Record(ValueRef<'static>);

impl ToSql for Record {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(self.0))
    }
}

fn write_record(conn: &Connection, value: ValueRef<'static>) {
    conn.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2)",
        (IMPORTED_INSTALL_SETTINGS_KEY, Record(value)),
    )
    .unwrap();
}

fn read_record(path: &Path) -> Option<(String, Vec<u8>)> {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT typeof(value), CAST(value AS BLOB) FROM meta WHERE key = ?1",
            [IMPORTED_INSTALL_SETTINGS_KEY],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .unwrap()
}

fn settings_fixture(this_computer: bool, value: ValueRef<'static>) -> HandoffFixture {
    let (main, lease) = converted_store_pair(|store| {
        store
            .write(|tx| {
                write_record(tx, value);
                Ok(())
            })
            .unwrap();
    });
    let f = HandoffFixture::with_files(Phase::Place, this_computer, None, &main, &lease);
    private_dir(f.run.undo.clone());
    f
}

async fn place_settings(run: &RunFixture) {
    let locked = lock(run).await;
    let staged = stage(run, &locked);
    run_place(run, &locked, &staged, &inventory(run))
        .await
        .unwrap();
}

#[tokio::test]
async fn fresh_place_stages_approval_settings_from_the_leaving_store() {
    for own in [false, true] {
        for (case, outgoing, expected) in [
            ("no store", None, own.then_some(BACKUP)),
            ("absent", Some(None), None),
            (
                "valid",
                Some(Some(ValueRef::Text(LOCAL.as_bytes()))),
                Some(LOCAL),
            ),
            (
                "damaged text",
                Some(Some(ValueRef::Text(DAMAGED.as_bytes()))),
                Some(MARKER),
            ),
            ("non-text", Some(Some(ValueRef::Blob(b"{}"))), Some(MARKER)),
        ] {
            let f = settings_fixture(own, ValueRef::Text(BACKUP.as_bytes()));
            let run = &f.run;
            if let Some(record) = outgoing {
                let conn = Connection::open(seed_store(&run.data)).unwrap();
                if let Some(value) = record {
                    write_record(&conn, value);
                }
            }
            let locked = lock(run).await;
            let staged = stage(run, &locked);
            let expected = expected.map(|text| ("text".into(), text.as_bytes().to_vec()));
            assert_eq!(
                read_record(staged.store_path()),
                expected,
                "staged {case}, same computer: {own}"
            );
            run_place(run, &locked, &staged, &inventory(run))
                .await
                .unwrap();
            assert_eq!(read_record(&run.data.join(STORE_FILE)), expected);
        }
    }
}

#[tokio::test]
async fn fresh_place_refuses_approval_settings_changed_after_staging_before_any_move() {
    let f = settings_fixture(true, ValueRef::Text(BACKUP.as_bytes()));
    let run = &f.run;
    let path = seed_store(&run.data);
    let locked = lock(run).await;
    let staged = stage(run, &locked);
    write_record(
        &Connection::open(path).unwrap(),
        ValueRef::Text(LOCAL.as_bytes()),
    );
    let unchanged = trees(run, &staged);

    let error = run_place(run, &locked, &staged, &inventory(run))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::PlanChanged);
    let refusal = error.refusal();
    assert_eq!(refusal.code, "plan_changed");
    assert!(refusal.sentence.contains("Make a new restore plan"));
    let shown = format!("{} {error:?}", refusal.sentence);
    assert!(!shown.contains("local.example") && !shown.contains("backup.example"));
    assert_eq!(trees(run, &staged), unchanged);
}

fn start_runtime(run: &RunFixture) -> Runtime {
    let path = run.data.join(STORE_FILE);
    {
        let held = Store::open_serving(&path, disk::sqlite_durability()).unwrap();
        assert_eq!(
            restore_at_rest::finish(&held, RUN_ID, FinishDecision::NoReview).unwrap(),
            FinishOutcome::Recorded { receipt: None },
        );
    }
    let store = Store::open_serving(&path, disk::sqlite_durability()).unwrap();
    let catalog = MockCatalog::standard();
    catalog.add_agent(AUTHOR);
    Runtime::new(
        Arc::new(store),
        Arc::new(MockHost::new()),
        Arc::new(catalog),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(4_000_000_000),
            ..Default::default()
        },
    )
    .unwrap()
}

struct NoWorkspace;

impl WorkspaceAuthority for NoWorkspace {
    fn verify(&self, _: &str, _: &str) -> WorkspaceCheck {
        panic!("a self-install must not ask about workspace membership");
    }
}

fn check_install(
    rt: &Runtime,
    id: &str,
    host: &str,
    current: InstallSettings,
    expected: Option<&str>,
) {
    let manifest = json!({
        "id": id, "version": 1,
        "purpose": "Report to its installer", "explanation": "A settings test flow.",
        "trigger": {"schedule":{"interval":"1h"}},
        "audience": {"kind":"agent", "id":AUTHOR},
        "sinks": [{"agent":"$audience", "digest_max":"piggyback"}],
        "net": {"fetch":[{"host":host}]},
    })
    .to_string();
    let policy = PolicyIntake::read(
        &Manifest::parse_ordinary(&manifest).unwrap(),
        AUTHOR,
        Some(current),
        &NoWorkspace,
    );
    let result = rt.install_with_policy(
        &InstallRequest {
            script: "return 1;".into(),
            manifest,
            author: AUTHOR.into(),
            loop_override: false,
        },
        &policy,
    );
    if expected.is_some() {
        result.unwrap();
    } else {
        assert!(matches!(result, Err(basal_core::InstallError::Store(_))));
    }
    let recorded: Option<String> = rt
        .store()
        .read(|conn| {
            Ok(conn
                .query_row("SELECT state FROM installs WHERE flow_id = ?1", [id], |r| {
                    r.get(0)
                })
                .optional()?)
        })
        .unwrap();
    assert_eq!(recorded.as_deref(), expected, "install {id}");
}

#[tokio::test]
async fn fresh_place_approval_settings_keep_local_choices_but_not_foreign_ones() {
    for local_record in [None, Some(LOCAL)] {
        let f = settings_fixture(false, ValueRef::Text(BACKUP.as_bytes()));
        let conn = Connection::open(seed_store(&f.run.data)).unwrap();
        if let Some(text) = local_record {
            write_record(&conn, ValueRef::Text(text.as_bytes()));
        }
        drop(conn);
        place_settings(&f.run).await;
        let rt = start_runtime(&f.run);

        check_install(
            &rt,
            "only-in-backup",
            "backup.example",
            InstallSettings::default(),
            Some("validated"),
        );
        let local_decision = if local_record.is_some() {
            "approved"
        } else {
            "validated"
        };
        check_install(
            &rt,
            "local-host",
            "local.example",
            InstallSettings::default(),
            Some(local_decision),
        );
        let current = InstallSettings {
            self_install: Some(InstallMode::Allow),
            net_hosts: Some(vec!["backup.example".into()]),
            ..Default::default()
        };
        check_install(
            &rt,
            "current-allow",
            "backup.example",
            current.clone(),
            Some("approved"),
        );
        check_install(
            &rt,
            "current-ask",
            "backup.example",
            InstallSettings {
                self_install: Some(InstallMode::Ask),
                ..current
            },
            Some("validated"),
        );
    }
}

#[tokio::test]
async fn fresh_place_approval_settings_damage_never_grants_an_install() {
    for (own, backup, outgoing, expected) in [
        (
            false,
            ValueRef::Text(BACKUP.as_bytes()),
            Some(DAMAGED),
            Some("validated"),
        ),
        (
            true,
            ValueRef::Text(DAMAGED.as_bytes()),
            None,
            Some("validated"),
        ),
        (true, ValueRef::Blob(b"not text"), None, None),
        (true, ValueRef::Text(b"\xff"), None, None),
    ] {
        let f = settings_fixture(own, backup);
        if let Some(value) = outgoing {
            let conn = Connection::open(seed_store(&f.run.data)).unwrap();
            write_record(&conn, ValueRef::Text(value.as_bytes()));
        }
        place_settings(&f.run).await;
        if own {
            let (kind, bytes) = match backup {
                ValueRef::Text(bytes) => ("text", bytes),
                ValueRef::Blob(bytes) => ("blob", bytes),
                _ => unreachable!(),
            };
            assert_eq!(
                read_record(&f.run.data.join(STORE_FILE)),
                Some((kind.into(), bytes.to_vec()))
            );
        }
        let rt = start_runtime(&f.run);
        check_install(
            &rt,
            "damaged-policy",
            "allowed.example",
            InstallSettings {
                self_install: Some(InstallMode::Allow),
                net_hosts: Some(vec!["allowed.example".into()]),
                ..Default::default()
            },
            expected,
        );
    }
}
