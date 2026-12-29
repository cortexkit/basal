use super::*;
use crate::cards::{FilingAttempt, FilingOrigin};
use crate::restore_at_rest::home_wait::refresh::tests::confirm_only_owner;
use crate::restore_at_rest::origin_tests::{proofs, revokes};
use crate::restore_at_rest::{FinishDecision, FinishOutcome, finish};
use crate::secret_revocation;
use basal_host::transport::WireError;
use std::path::{Path, PathBuf};

const RUN: &str = "retained-targets";
const CASES: [(InstallKind, &str, &str); 3] = [
    (InstallKind::Flow, "flow-no-card", "copied-without-card"),
    (
        InstallKind::Package,
        "package-withdrawn",
        "old-package-withdrawn",
    ),
    (
        InstallKind::Flow,
        "flow-different",
        "different-flow-different",
    ),
];

fn seed_targets(tx: &Transaction<'_>) -> Result<()> {
    let (kind, id, install_id) = CASES[0];
    fixtures::seed_target(tx, kind, "no-card", id, Some(install_id))?;
    fixtures::seed_attempt(tx, InstallKind::Package, "withdrawn")?;
    fixtures::seed_attempt(tx, InstallKind::Flow, "different")?;
    tx.execute_batch(
        "UPDATE flows SET approved_version=1 WHERE flow_id='flow-different';
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,
                              approval_ref,approved_at,approval_kind,install_id)
             SELECT flow_id,1,CAST(printf('%032d', 1) AS BLOB),manifest,script,author,'approved',1,
                    'original-approval',3,'card','original-approved-install'
             FROM installs WHERE flow_id='flow-different';
         INSERT INTO install_cards(flow_id,version,card_id,code_hash,author,card,state,created_at,
                                   attempt,install_id,decided_by,decided_at)
             SELECT flow_id,version,'original-card',code_hash,author,'{}','approved',1,
                    1,install_id,'operator',3
             FROM installs WHERE flow_id='flow-different' AND version=1;",
    )?;
    Ok(())
}

fn prepare_run(store: &Store, run_id: &str) {
    prepare(
        store,
        Inputs {
            run_id,
            this_computer: true,
            restored_at_ms: 10_000,
            read_at_ms: 20_000,
        },
    )
    .unwrap();
}

fn release(held: &Store, run_id: &str) {
    assert!(matches!(
        finish(held, run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { .. }
    ));
}

fn restore(f: &mut Fixture) {
    prepare_run(f.store(), RUN);
    drop(f.take_reopened());
    release(&open(f), RUN);
}

fn runtime_at(store: Store, host: Arc<MockHost>) -> Runtime {
    Runtime::new(
        Arc::new(store),
        host,
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(NOW),
            ..Config::default()
        },
    )
    .unwrap()
}

fn runtime(f: &Fixture, host: Arc<MockHost>) -> Runtime {
    runtime_at(open(f), host)
}

fn target(store: &Store, kind: InstallKind, id: &str, version: u32) -> Row {
    let (table, key) = match kind {
        InstallKind::Flow => ("installs", "flow_id"),
        InstallKind::Package => ("package_approvals", "package"),
        InstallKind::CatalogCopy => unreachable!(),
    };
    snapshot(store, table)
        .into_iter()
        .find(|row| row[key] == text(id) && row["version"] == SqlValue::Integer(version.into()))
        .unwrap()
}

fn card(store: &Store, kind: InstallKind, id: &str, version: u32) -> Option<Row> {
    let (table, key) = cards::table(kind);
    snapshot(store, table)
        .into_iter()
        .find(|row| row[key] == text(id) && row["version"] == SqlValue::Integer(version.into()))
}

fn confirm_before_filing(rt: &Runtime, flow: &str) {
    let before = dump_entire_store(rt.store());
    assert!(matches!(
        rt.begin_install_filing(
            InstallKind::Flow,
            flow,
            VERSION,
            PROVIDER,
            &json!({}),
            FilingOrigin::Basal,
        )
        .unwrap(),
        Filing::Idle
    ));
    assert_unchanged(&before, &dump_entire_store(rt.store()), &[]);
    confirm_only_owner(rt, AGENT);
}

fn begin(rt: &Runtime, kind: InstallKind, id: &str) -> FilingAttempt {
    let Filing::Send(attempt) = rt
        .begin_install_filing(kind, id, VERSION, PROVIDER, &json!({}), FilingOrigin::Basal)
        .unwrap()
    else {
        panic!("expected a send for {kind:?} {id}");
    };
    attempt
}

#[test]
fn new_filing_rotates_retained_ids_without_changing_approval_history() {
    let mut f = Fixture::new(RUN);
    f.store().write(seed_targets).unwrap();
    let original_approved = target(f.store(), InstallKind::Flow, "flow-different", 1);
    let original_card = card(f.store(), InstallKind::Flow, "flow-different", 1).unwrap();
    let original_package = card(
        f.store(),
        InstallKind::Package,
        "package-withdrawn",
        VERSION,
    )
    .unwrap();
    let original_targets = CASES.map(|(kind, id, _)| target(f.store(), kind, id, VERSION));

    restore(&mut f);
    let host = Arc::new(MockHost::new());
    let rt = runtime(&f, host.clone());
    let store = rt.store();
    rt.recover_unprepared_install_attempts().unwrap();
    assert!(rt.restored_cards_to_send().unwrap().is_empty());
    assert_eq!(host.total_sends(), 0);
    assert!(proofs(store).is_empty());
    assert!(card(store, InstallKind::Flow, "flow-no-card", VERSION).is_none());
    assert_eq!(
        card(store, InstallKind::Flow, "flow-different", VERSION).unwrap()["state"],
        text("refused")
    );
    let mut original_package = original_package;
    set(&mut original_package, "provider", SqlValue::Null);
    assert_eq!(
        card(store, InstallKind::Package, "package-withdrawn", VERSION).unwrap(),
        original_package
    );
    for (kind, id, _) in CASES {
        assert!(matches!(
            rt.install_filing(kind, id, VERSION).unwrap(),
            Filing::New
        ));
    }
    assert_eq!(
        CASES.map(|(kind, id, _)| target(store, kind, id, VERSION)),
        original_targets
    );
    let prior_card = card(store, InstallKind::Flow, "flow-different", 1).unwrap();
    for field in [
        "install_id",
        "card_id",
        "code_hash",
        "state",
        "decided_by",
        "decided_at",
    ] {
        assert_eq!(prior_card[field], original_card[field], "{field}");
    }
    let prior_flows = snapshot(store, "flows");

    confirm_before_filing(&rt, "flow-no-card");
    let mut minted = Vec::new();
    for ((kind, id, copied), mut prior_target) in CASES.into_iter().zip(original_targets) {
        assert_eq!(prior_target["install_id"], text(copied));
        let prior_card = card(store, kind, id, VERSION);
        let attempt = begin(&rt, kind, id);
        assert_ne!(
            attempt.install_id, copied,
            "{id} reused the copied target ID"
        );
        assert_eq!(
            attempt.card.install_id.as_deref(),
            Some(attempt.install_id.as_str())
        );
        assert!(attempt.request.is_none());
        set(&mut prior_target, "install_id", text(&attempt.install_id));
        if kind == InstallKind::Package {
            set(
                &mut prior_target,
                "attempt",
                SqlValue::Integer(i64::from(ATTEMPT + 1)),
            );
        }
        assert_eq!(target(store, kind, id, VERSION), prior_target);
        let current_card = card(store, kind, id, VERSION).unwrap();
        if let Some(prior_card) = prior_card {
            assert_eq!(current_card["card_id"], prior_card["card_id"]);
            assert_ne!(current_card["install_id"], prior_card["install_id"]);
            assert_eq!(attempt.attempt, ATTEMPT + 1);
        } else {
            assert_eq!(attempt.attempt, 1);
        }
        minted.push(attempt.install_id);
    }
    minted.sort();
    assert_eq!(proofs(store), minted);
    assert_eq!(
        target(store, InstallKind::Flow, "flow-different", 1),
        original_approved
    );
    assert_eq!(
        card(store, InstallKind::Flow, "flow-different", 1).unwrap(),
        prior_card
    );
    assert_eq!(snapshot(store, "flows"), prior_flows);
    assert!(revokes(store).is_empty());
}

#[test]
fn live_attempt_and_new_retry_keep_a_proven_package_target() {
    let mut f = Fixture::new("retry-proven-package-target");
    let (kind, id, _) = CASES[1];
    f.store()
        .write(|tx| fixtures::seed_attempt(tx, kind, "withdrawn"))
        .unwrap();
    restore(&mut f);
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let initial = begin(&rt, kind, id);
    assert_eq!(proofs(rt.store()), [initial.install_id.as_str()]);

    let request = json!({"dedup_key": "live-package", "binding": {"attempt": initial.attempt, "install_id": initial.install_id}});
    assert!(rt.store_install_request(&initial, &request, &[]).unwrap());
    let before = dump_entire_store(rt.store());
    let live = begin(&rt, kind, id);
    assert_eq!(live.install_id, initial.install_id);
    assert_eq!(live.attempt, initial.attempt);
    assert_eq!(live.request.unwrap()["dedup_key"], "live-package");
    assert_unchanged(&before, &dump_entire_store(rt.store()), &[]);

    assert!(rt.mark_install_sending(&initial).unwrap().is_some());
    assert!(
        rt.finish_install_send(&initial, &Err(WireError::NeverSent("not running".into())))
            .unwrap()
    );
    assert!(matches!(
        rt.install_filing(kind, id, VERSION).unwrap(),
        Filing::New
    ));
    let retry = begin(&rt, kind, id);
    assert_eq!(retry.install_id, initial.install_id);
    assert_eq!(retry.attempt, initial.attempt + 1);
    assert_eq!(retry.card.card_id, initial.card.card_id);
    assert!(retry.request.is_none());
    assert_eq!(
        target(rt.store(), kind, id, VERSION)["install_id"],
        text(&retry.install_id)
    );
    assert_eq!(proofs(rt.store()), [retry.install_id]);
}

#[test]
fn ordinary_filing_keeps_retained_targets_without_proofs() {
    let mut f = Fixture::new("ordinary-retained-targets");
    f.store().write(seed_targets).unwrap();
    drop(f.take_reopened());
    let rt = runtime(&f, Arc::new(MockHost::new()));
    for (kind, id, retained) in CASES[..2].iter().copied() {
        let attempt = begin(&rt, kind, id);
        assert_eq!(attempt.install_id, retained);
        assert_eq!(
            target(rt.store(), kind, id, VERSION)["install_id"],
            text(retained)
        );
    }
    assert!(proofs(rt.store()).is_empty());
}

#[test]
fn recording_a_card_keeps_a_copied_target_and_mints_only_a_missing_id() {
    let mut f = Fixture::new("record-retained-target");
    let (kind, id, copied) = CASES[0];
    f.store()
        .write(|tx| {
            fixtures::seed_target(tx, kind, "no-card", id, Some(copied))?;
            fixtures::seed_target(tx, kind, "no-card", "flow-no-id", None)
        })
        .unwrap();
    restore(&mut f);
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let store = rt.store();
    assert!(matches!(
        store.write(|tx| cards::record(tx, id, VERSION, &[0; 32], AGENT, "{}", NOW)),
        Err(crate::CoreError::RestoreHomePending)
    ));
    assert!(card(store, kind, id, VERSION).is_none());
    assert!(proofs(store).is_empty());
    confirm_only_owner(&rt, AGENT);
    let record = |id| {
        store
            .write(|tx| cards::record(tx, id, VERSION, &[0; 32], AGENT, "{}", NOW))
            .unwrap()
    };
    let recorded = record(id);
    assert_eq!(recorded.install_id.as_deref(), Some(copied));
    assert_eq!(target(store, kind, id, VERSION)["install_id"], text(copied));
    assert!(proofs(store).is_empty());

    let minted = record("flow-no-id").install_id.unwrap();
    assert_eq!(
        target(store, kind, "flow-no-id", VERSION)["install_id"],
        text(&minted)
    );
    assert_eq!(
        record("flow-no-id").install_id.as_deref(),
        Some(minted.as_str())
    );
    assert_eq!(proofs(store), [minted]);
}

fn fork(f: &Fixture, store: &Store, dir: &str) -> PathBuf {
    let path = f.root().join(dir).join("core.db");
    std::fs::create_dir(path.parent().unwrap()).unwrap();
    store
        .read(|conn| {
            conn.execute("VACUUM INTO ?1", [path.to_str().unwrap()])?;
            Ok(())
        })
        .unwrap();
    path
}

fn serving(path: &Path) -> Store {
    let store = Store::open_serving(path, Durability::throwaway()).unwrap();
    store.set_clock(Clock::manual(NOW));
    store
}

fn restore_fork(path: &Path, run_id: &str) {
    let store = Store::open(path, Durability::throwaway()).unwrap();
    prepare_run(&store, run_id);
    assert!(proofs(&store).is_empty());
    drop(store);
    release(&serving(path), run_id);
}

fn materialize_instance(store: &Store, id: &str) -> String {
    store
        .write(|tx| {
            tx.execute(
            "INSERT INTO flows(flow_id,package,owner,created_at,state,disabled_by,approved_version)
             VALUES (?1,'keyed-instance',?2,1,'disabled','operator',1)",
            rusqlite::params![id, AGENT],
        )?;
            crate::packages::materialize_version(tx, id, 1, NOW)?;
            Ok(tx.query_row(
                "SELECT install_id FROM instance_install_ids WHERE flow_id=?1 AND version=1",
                [id],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

#[test]
fn release_mints_a_cleanup_id_that_survives_restart_but_not_another_restore() {
    let f = Fixture::new("release-minted-cleanup-id");
    let ordinary = f.store();
    let kind = InstallKind::Flow;
    let flow = "flow-filed";
    let historical = "approved-history-id";
    ordinary.write(|tx| {
        fixtures::seed_attempt(tx, kind, "filed")?;
        tx.execute_batch(
            r#"UPDATE installs SET manifest='{"id":"flow-filed","version":2,"purpose":"Test grant cleanup",
                "trigger":{"schedule":{"interval":"1h"}},"secrets":[]}' WHERE flow_id='flow-filed';
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,
                                  approval_ref,approved_at,approval_kind,install_id)
                SELECT flow_id,1,code_hash,json_set(manifest,'$.version',1),script,author,'approved',1,
                       'original-approval',3,'card','approved-history-id' FROM installs;
             INSERT INTO install_cards(flow_id,version,card_id,code_hash,author,card,state,created_at,
                                       attempt,install_id,decided_by,decided_at)
                SELECT flow_id,1,'history-card',code_hash,author,'{}','approved',1,
                       1,install_id,'operator',3 FROM installs WHERE version=1;
             UPDATE flows SET approved_version=1 WHERE flow_id='flow-filed';
             INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                VALUES ('keyed-instance',1,zeroblob(32),
                    '{"id":"keyed-instance","version":1,"purpose":"Test instance cleanup",
                      "trigger":{"schedule":{"interval":"1h"}},
                      "secrets":[{"provider":"demo","target":{"origin":"https://api.example"}}]}',
                    'return 1',1);"#,
        )?;
        Ok(())
    }).unwrap();
    let copied_instance = materialize_instance(ordinary, "copied-instance");
    let first = fork(&f, ordinary, "first-restore");
    let cleanup = |store: &Store, instances: &[&str]| {
        store
            .write(|tx| {
                secret_revocation::enqueue(tx, flow, None, false, NOW)?;
                for id in instances {
                    assert!(crate::install::revoke(tx, id, 1, "test cleanup", NOW)?);
                }
                Ok(())
            })
            .unwrap();
        let mut ids = revokes(store);
        ids.sort();
        ids
    };
    let mut ordinary_ids = [historical, "old-flow-filed", copied_instance.as_str()];
    ordinary_ids.sort();
    assert_eq!(cleanup(ordinary, &["copied-instance"]), ordinary_ids);
    assert!(proofs(ordinary).is_empty());

    restore_fork(&first, "first-origin-restore");
    let rt = runtime_at(serving(&first), Arc::new(MockHost::new()));
    let store = rt.store();
    let [release_id]: [String; 1] = proofs(store).try_into().unwrap();
    assert_ne!(release_id, "old-flow-filed");
    assert_eq!(
        target(store, kind, flow, VERSION)["install_id"],
        text(&release_id)
    );
    assert_eq!(
        card(store, kind, flow, VERSION).unwrap()["install_id"],
        text("old-flow-filed")
    );
    confirm_before_filing(&rt, flow);
    assert_eq!(begin(&rt, kind, flow).install_id, release_id);
    assert_eq!(proofs(store), [release_id.as_str()]);
    assert_eq!(target(store, kind, flow, 1)["install_id"], text(historical));
    let fresh_instance = materialize_instance(store, "fresh-instance");
    let mut local_ids = [release_id.as_str(), fresh_instance.as_str()];
    local_ids.sort();
    assert_eq!(proofs(store), local_ids);
    let instances = ["copied-instance", "fresh-instance"];
    let second = fork(&f, store, "second-restore");
    assert_eq!(cleanup(store, &instances), local_ids);

    restore_fork(&second, "second-origin-restore");
    let restored_again = serving(&second);
    assert!(!proofs(&restored_again).contains(&release_id));
    assert_eq!(
        card(&restored_again, kind, flow, VERSION).unwrap()["install_id"],
        text(&release_id)
    );
    assert!(cleanup(&restored_again, &instances).is_empty());
}
