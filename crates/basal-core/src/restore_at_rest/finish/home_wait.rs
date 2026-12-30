use std::time::{Duration, Instant};

use basal_host::transport::{Transport, WireError};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

use super::{
    FinishDecision, FinishOutcome, INPUTS, Join, REVIEW_ID, ReleaseChoice, add_flow, check_repeat,
    finish, finish_unchanged, keyless_manifest, open, restart, review,
};
use crate::{
    Clock, Result, Store, agent_move,
    restore_at_rest::{home_wait, interrupted::tests::Fixture, prepare},
};

struct Homes {
    sharing_disabled: bool,
}

impl Transport for Homes {
    fn catalog(&self) -> std::result::Result<Value, WireError> {
        panic!("unexpected catalog read")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> std::result::Result<Value, WireError> {
        panic!("unexpected unbounded read")
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> std::result::Result<Value, WireError> {
        panic!("unexpected tool call")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        _: Duration,
    ) -> std::result::Result<Value, WireError> {
        assert_eq!(module, "entorhinal");
        Ok(match op {
            "agent.where_many" => {
                assert_eq!(params, json!({"agentIds": ["away", "here", "unclaimed"]}));
                json!({"agents": [
                    {"agent_id":"here", "known":true, "stale":false, "status":"held_here", "epoch":7},
                    {"agent_id":"away", "known":true, "stale":false, "status":"held_elsewhere", "epoch":9},
                    {"agent_id":"unclaimed", "known":true, "stale":false, "status":"unclaimed", "epoch":0, "holder":null}
                ]})
            }
            "identity_log.status" => {
                assert_eq!(params, json!({}));
                json!({"state": if self.sharing_disabled { "disabled" } else { "enabled" }})
            }
            _ => panic!("unexpected management call {op}"),
        })
    }
}

pub(super) fn waits(conn: &Connection) -> Result<Vec<(String, String)>> {
    Ok(conn
        .prepare(
            "SELECT substr(key,length('restore.home.wait:')+1),value
                  FROM meta WHERE key GLOB 'restore.home.wait:*' ORDER BY key",
        )?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn assert_waits(store: &Store, agents: &[&str], run: &str) {
    let expected: Vec<_> = agents
        .iter()
        .map(|agent| (agent.to_string(), run.to_owned()))
        .collect();
    assert_eq!(store.read(waits).unwrap(), expected);
}

fn reviewed_backup() -> Fixture {
    let f = Fixture::new("finish-home-wait-review");
    f.store().write(|tx| {
        for (flow, owner) in [
            ("away", Some("away")), ("here", None), ("local", None),
            ("operator", Some("operator")), ("unclaimed", Some("unclaimed")),
        ] {
            add_flow(tx, flow, "own", None, false);
            let manifest = keyless_manifest(flow, r#"{"interval":"1h"}"#);
            review::own_payload(tx, flow, "return 1;", &manifest)?;
            tx.execute("UPDATE flows SET owner=?2 WHERE flow_id=?1", params![flow, owner])?;
            tx.execute("UPDATE installs SET author=?2 WHERE flow_id=?1",
                params![flow, if flow == "local" { "local:author" } else { flow }])?;
        }
        add_flow(tx, "paused", "own", Some("operator:person"), false);
        tx.execute_batch(
            "UPDATE flows SET owner='paused' WHERE flow_id='paused';
             INSERT INTO flows(flow_id,package,owner,state,disabled_by,created_at)
               VALUES ('detached-copy','pkg','detached','disabled','operator:person',1);
             INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,detach_deferred,detach_generation)
               VALUES ('detached-copy','pkg','detached','on',1,'moving',2),
                      ('intent-only','pkg','intent-only','on',1,NULL,NULL);
             INSERT INTO agent_move_holds VALUES ('detached','frozen','unfinished',NULL,1);",
        )?;
        Ok(())
    }).unwrap();
    f
}

#[test]
fn release_waits_for_exactly_the_prepared_owners_not_proven_by_the_review() {
    for choice in [ReleaseChoice::KeepAllOff, ReleaseChoice::SwitchBackOn] {
        for sharing_disabled in [false, true] {
            let mut f = reviewed_backup();
            assert_waits(f.store(), &[], INPUTS.run_id);
            prepare(f.store(), INPUTS).unwrap();
            // First use is not proof of residence, nor does it remove an owner
            // from the inventory captured by preparation.
            f.store()
                .write(|tx| agent_move::restored_use::mark_used_in_tx(tx, "paused"))
                .unwrap();
            drop(f.take_reopened());
            let store = open(f.root()).unwrap();
            store.set_clock(Clock::manual(INPUTS.read_at_ms));
            let gather = || {
                let snapshot = review::read_store(&store).unwrap().unwrap();
                let findings = snapshot.gather(
                    &Homes { sharing_disabled },
                    Instant::now() + Duration::from_secs(30),
                    |_| review::Checks {
                        facts_digest: [1; 32],
                        permission: review::Permission::Cleared,
                        key_confirmed: false,
                        replacement: review::Replacement::NotRequired,
                    },
                );
                let Join::Review(review) = snapshot.join(&findings).unwrap() else {
                    panic!("expected a current review");
                };
                (review, findings)
            };
            let (page, _) = gather();
            let (_, findings) = gather();
            let mut proven_flows = vec!["here", "local", "operator"];
            if sharing_disabled {
                proven_flows.push("unclaimed");
            }
            assert_eq!(
                page.would_resume()
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                proven_flows
            );
            let reviewed = |review_id| FinishDecision::Reviewed {
                review_id,
                choice,
                findings: &findings,
            };
            assert_eq!(
                finish_unchanged(&store, INPUTS.run_id, reviewed(REVIEW_ID)).unwrap(),
                FinishOutcome::Changed
            );
            assert_waits(&store, &[], INPUTS.run_id);
            assert!(matches!(
                finish(&store, INPUTS.run_id, reviewed(page.review_id())).unwrap(),
                FinishOutcome::Recorded { receipt: Some(_) }
            ));

            let mut waiting = vec!["away", "detached", "intent-only", "paused"];
            if !sharing_disabled {
                waiting.push("unclaimed");
            }
            assert_waits(&store, &waiting, INPUTS.run_id);
            store
                .read(|conn| {
                    assert!(conn.query_row(
                        "SELECT removed=1 AND removed_by='catalog' AND approved_version IS NULL
                     FROM flows WHERE flow_id='detached-copy'",
                        [],
                        |row| row.get::<_, bool>(0),
                    )?);
                    assert!(conn.query_row(
                        "SELECT state='disabled' AND disabled_by='operator:person'
                                AND disabled_at=99 AND approved_version=2
                         FROM flows WHERE flow_id='paused'",
                        [],
                        |row| row.get::<_, bool>(0),
                    )?);
                    assert_eq!(
                        agent_move::restored_use::read(conn, "paused")?,
                        Some(agent_move::restored_use::State::Used)
                    );
                    assert_eq!(agent_move::hold(conn, "away")?, None);
                    assert_eq!(agent_move::cut_busy(conn, "away", INPUTS.read_at_ms)?, None);
                    assert!(!home_wait::contains(conn, "operator")?);
                    assert!(!home_wait::contains(conn, "local:author")?);
                    let enabled: Vec<_> = restart::enabled(conn)?.into_iter().collect();
                    assert_eq!(
                        enabled,
                        if choice == ReleaseChoice::SwitchBackOn {
                            proven_flows
                        } else {
                            vec![]
                        }
                    );
                    Ok(())
                })
                .unwrap();
            drop(store);

            let reopened = open(f.root()).unwrap();
            assert_waits(&reopened, &waiting, INPUTS.run_id);
            // Once cleared, a wait must not be recreated by replaying the release.
            reopened
                .write(|tx| home_wait::clear_in_tx(tx, "detached"))
                .unwrap();
            assert!(matches!(
                check_repeat(&reopened, INPUTS.run_id, reviewed(page.review_id())),
                FinishOutcome::Repeat { .. }
            ));
            waiting.retain(|agent| *agent != "detached");
            assert_waits(&reopened, &waiting, INPUTS.run_id);
        }
    }
}

#[test]
fn a_second_backup_replaces_waits_only_at_a_new_preparation_and_release() {
    let mut f = Fixture::new("finish-home-wait-second-backup");
    f.store()
        .write(|tx| {
            add_flow(tx, "paused", "own", Some("operator:person"), false);
            tx.execute_batch(
                "UPDATE flows SET owner='first-owner' WHERE flow_id='paused';
             INSERT INTO meta VALUES ('restore.home.wait;neighbour','keep');",
            )?;
            Ok(())
        })
        .unwrap();
    assert!(prepare(f.store(), INPUTS).unwrap().held_flow_ids.is_empty());
    drop(f.take_reopened());
    let first = open(f.root()).unwrap();
    assert_eq!(
        finish(&first, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    assert_waits(&first, &["first-owner"], INPUTS.run_id);
    drop(first);

    f.reopen(INPUTS.read_at_ms);
    assert_waits(f.store(), &["first-owner"], INPUTS.run_id);
    f.store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET owner='second-owner' WHERE flow_id='paused'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let second = super::Inputs {
        run_id: "second-backup",
        ..INPUTS
    };
    let summary = prepare(f.store(), second).unwrap();
    assert_waits(f.store(), &[], second.run_id);
    // A held retry must not run preparation's cleanup again, even if a wait
    // row is present in the staged data.
    f.store()
        .write(|tx| {
            agent_move::restored_use::tests::seed_meta(
                tx,
                "restore.home.wait:retry-probe",
                INPUTS.run_id,
            )
        })
        .unwrap();
    let writes = f.store().write_transactions_for_test();
    assert_eq!(prepare(f.store(), second).unwrap(), summary);
    assert_eq!(f.store().write_transactions_for_test(), writes);
    assert_waits(f.store(), &["retry-probe"], INPUTS.run_id);
    f.store()
        .write(|tx| home_wait::clear_in_tx(tx, "retry-probe"))
        .unwrap();
    drop(f.take_reopened());
    let reopened = open(f.root()).unwrap();
    assert_eq!(
        finish(&reopened, second.run_id, FinishDecision::NoReview).unwrap(),
        FinishOutcome::Recorded { receipt: None }
    );
    assert_waits(&reopened, &["second-owner"], second.run_id);
    reopened
        .read(|conn| {
            assert_eq!(
                super::binding::meta(conn, "restore.home.wait;neighbour")?.as_deref(),
                Some("keep")
            );
            Ok(())
        })
        .unwrap();
}
