use super::*;
use crate::{
    Clock, Config, Durability, NoHooks, Runtime,
    install::{InstallError, approved},
    restore_at_rest::{
        FinishDecision, FinishOutcome, Inputs, ReleaseChoice, RestoredCustomOrigin, finish,
        interrupted::tests::dump,
        review::Finding,
        stopped::tests::{one_shot, schedule},
    },
};
use basal_host::{MockCatalog, mock::MockHost};
use rusqlite::Connection;

const OWN: Inputs<'static> = Inputs {
    this_computer: true,
    ..INPUTS
};
const WAITING: [&str; 5] = [
    "bad-flow",
    "bad-json",
    "bad-version",
    "refused",
    "unavailable",
];

fn open(fixture: &Fixture, inputs: Inputs<'_>) -> Store {
    let store =
        Store::open_serving(fixture.root().join("core.db"), Durability::throwaway()).unwrap();
    store.set_clock(Clock::manual(inputs.read_at_ms));
    store
}

fn submit(store: &Store, run: &str, choice: ReleaseChoice, review: &Review, findings: &[Finding]) {
    assert!(matches!(
        finish(
            store,
            run,
            FinishDecision::Reviewed {
                review_id: review.review_id(),
                choice,
                findings,
            },
        )
        .unwrap(),
        FinishOutcome::Recorded { .. }
    ));
}

fn waits(conn: &Connection) -> Result<Vec<(String, RestoredCustomOrigin)>> {
    Ok(conn
        .prepare("SELECT flow_id,origin FROM restored_customs ORDER BY flow_id")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn granted(flow: &str) -> Call {
    script(
        flow,
        &["key"],
        Ok(json!({"items":[item("key", "granted", RECORD)]})),
    )
}

fn seed_review(tx: &Transaction<'_>) -> Result<()> {
    for flow in [
        "confirmed",
        "grant-loss",
        "missed",
        "refused",
        "unavailable",
    ] {
        save(tx, flow, &["key"], Some(json!([grant("key")])))?;
    }
    save(tx, "keyless", &[], None)?;
    for (flow, kind, pause, keys) in [
        ("copy", "catalog", None, &["key"][..]),
        ("package", "package", None, &["key"][..]),
        ("template", "template", None, &["key"][..]),
        ("paused-keyed", "own", Some("operator:person"), &["key"][..]),
        ("paused-keyless", "own", Some("operator:person"), &[][..]),
    ] {
        add_flow(tx, flow, kind, pause, false);
        own_payload(tx, flow, SCRIPT, &manifest(flow, keys).to_string())?;
    }
    let mut bad_version = manifest("bad-version", &[]);
    bad_version["version"] = json!(1);
    for (flow, text) in [
        ("bad-flow", manifest("different", &[]).to_string()),
        ("bad-json", "{".to_owned()),
        ("bad-version", bad_version.to_string()),
    ] {
        add_flow(tx, flow, "own", None, false);
        own_payload(tx, flow, SCRIPT, &text)?;
    }
    tx.execute(
        "INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,
                                      run_id,version,state,next_poll_at,lost_at)
         VALUES ('grant-loss','provider','lost-permission','Permission',0,'run',2,'stopped',1,1)",
        [],
    )?;
    let spec = one_shot(OWN.restored_at_ms - 1);
    schedule(tx, "missed", &spec, Some(OWN.restored_at_ms - 1), false);
    Ok(())
}

#[test]
fn own_release_waits_only_for_held_ordinary_flows_with_unproven_saved_keys() {
    for choice in [ReleaseChoice::SwitchBackOn, ReleaseChoice::KeepAllOff] {
        let mut fixture = Fixture::new("own-key-release");
        fixture.store().write(seed_review).unwrap();
        let summary = prepare(fixture.store(), OWN).unwrap();
        assert_eq!(summary.reminders.len(), 1);
        assert_eq!(summary.reminders[0].flow_id, "missed");
        drop(fixture.take_reopened());
        let held = open(&fixture, OWN);
        let snapshot = read_store(&held).unwrap().unwrap();
        let vault = Vault::new([
            granted("confirmed"),
            granted("grant-loss"),
            granted("missed"),
            script(
                "refused",
                &["key"],
                Ok(json!({"items":[item("key", "ended", RECORD)]})),
            ),
            script(
                "unavailable",
                &["key"],
                Err(WireError::TimedOut("no reply".into())),
            ),
        ]);
        let (shown, findings) = review(&held, &snapshot, &vault);
        vault.assert_finished(5);
        assert_eq!(
            shown
                .would_resume()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["confirmed", "keyless"]
        );
        for flow in ["confirmed", "grant-loss", "missed"] {
            assert!(shown.key_confirmed(flow), "{flow}");
        }
        let cards = held.read(|conn| Ok(dump(conn, "install_cards"))).unwrap();
        submit(&held, OWN.run_id, choice, &shown, &findings);
        drop(held);

        let rt = Runtime::new(
            Arc::new(open(&fixture, OWN)),
            Arc::new(MockHost::new()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            Config {
                clock: Clock::manual(OWN.read_at_ms),
                ..Config::default()
            },
        )
        .unwrap();
        rt.store()
            .read(|conn| {
                assert_eq!(
                    waits(conn)?,
                    WAITING.map(|id| (id.into(), RestoredCustomOrigin::OwnComputer))
                );
                assert_eq!(dump(conn, "install_cards"), cards);
                for flow in WAITING {
                    assert!(approved(conn, flow)?.is_none(), "{flow}");
                    let paused_with_copied_id = conn.query_row(
                        "SELECT f.state='disabled' AND i.install_id=f.flow_id AND i.revoked_at IS NULL
                         FROM flows f JOIN installs i USING(flow_id) WHERE f.flow_id=?1",
                        [flow],
                        |row| row.get::<_, bool>(0),
                    )?;
                    assert!(paused_with_copied_id, "{flow}");
                }
                for flow in [
                    "confirmed",
                    "grant-loss",
                    "keyless",
                    "missed",
                    "paused-keyed",
                    "paused-keyless",
                ] {
                    assert!(approved(conn, flow)?.is_some(), "{flow}");
                    let expected = choice == ReleaseChoice::SwitchBackOn
                        && matches!(flow, "confirmed" | "keyless");
                    assert_eq!(
                        conn.query_row(
                            "SELECT state='enabled' FROM flows WHERE flow_id=?1",
                            [flow],
                            |row| row.get::<_, bool>(0),
                        )?,
                        expected,
                        "{flow}"
                    );
                }
                Ok(())
            })
            .unwrap();
        for flow in ["bad-flow", "bad-json", "bad-version"] {
            let target = rt.restored_resume_target(flow).unwrap().unwrap();
            match rt.validate_restored_resume(&target) {
                Err(InstallError::Manifest(_)) if flow == "bad-json" => {}
                Err(InstallError::HashMismatch { .. }) if flow != "bad-json" => {}
                _ => panic!("Resume did not reject the saved manifest of {flow}"),
            }
        }
        let after_resume = rt
            .store()
            .read(|conn| Ok(dump(conn, "install_cards")))
            .unwrap();
        assert_eq!(after_resume, cards);
    }
}

#[test]
fn own_release_distinguishes_unconfirmed_keys_from_unconfirmed_residence() {
    let mut fixture = Fixture::new("own-key-release-carried");
    fixture
        .store()
        .write(|tx| {
            save(tx, "no-home", &["key"], Some(json!([grant("key")])))?;
            save(tx, "no-key-answer", &["key"], Some(json!([grant("key")])))
        })
        .unwrap();
    prepare(fixture.store(), OWN).unwrap();
    let later = Inputs {
        run_id: "own-key-release-later",
        restored_at_ms: OWN.restored_at_ms + 1,
        ..OWN
    };
    let carried = prepare(fixture.store(), later).unwrap();
    assert_eq!(carried.counts.flows_held, 0);
    assert_eq!(carried.counts.flows_still_held, 2);
    drop(fixture.take_reopened());

    let held = open(&fixture, later);
    let snapshot = read_store(&held).unwrap().unwrap();
    let mut vault = Vault::new([
        granted("no-home"),
        script(
            "no-key-answer",
            &["key"],
            Err(WireError::TimedOut("no reply".into())),
        ),
    ]);
    vault.here = false;
    let (shown, findings) = review(&held, &snapshot, &vault);
    vault.assert_finished(2);
    assert!(shown.would_resume().is_empty());
    assert!(shown.key_confirmed("no-home"));
    assert!(!shown.key_confirmed("no-key-answer"));
    submit(
        &held,
        later.run_id,
        ReleaseChoice::SwitchBackOn,
        &shown,
        &findings,
    );
    held.read(|conn| {
        assert_eq!(
            waits(conn)?,
            [("no-key-answer".into(), RestoredCustomOrigin::OwnComputer)]
        );
        assert!(approved(conn, "no-home")?.is_some());
        Ok(())
    })
    .unwrap();
}
