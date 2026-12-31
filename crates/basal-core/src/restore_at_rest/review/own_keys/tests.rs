use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use basal_host::{catalog_snapshot::CatalogSnapshot, transport::WireError};
use rusqlite::Transaction;
use serde_json::json;

use super::*;
use crate::restore_at_rest::{
    interrupted::tests::Fixture,
    prepare,
    review::{
        Join, Recompute, Review, candidates::tests::INPUTS, own_payload, read_store, recompute,
    },
    stopped::tests::add_flow,
};

mod composed;
mod release;

const SCRIPT: &str = "return 1;";
const RECORD: &str = "fixture-grant-record";
// {"id":"fixture-grant-record","kind":"fleet-grant/v1"}
const RECORD_B64: &str = "eyJpZCI6ImZpeHR1cmUtZ3JhbnQtcmVjb3JkIiwia2luZCI6ImZsZWV0LWdyYW50L3YxIn0";

fn manifest(flow: &str, keys: &[&str]) -> Value {
    let mut value = json!({"id":flow,"version":2,"purpose":"Report on a project",
        "explanation":"Checks the project's jobs once an hour.",
        "trigger":{"schedule":{"interval":"1h"}},
        "audience":{"kind":"agent","id":"agent-a"},
        "sinks":[{"agent":"$audience","digest_max":"piggyback"}]});
    if !keys.is_empty() {
        value["secrets"] = json!(
            keys.iter()
                .map(|name| json!({"name":name,"credential":name,
            "target":{"scheme":"https","host":"x.test","path":"/"},"methods":["GET"]}))
                .collect::<Vec<_>>()
        );
    }
    value
}

fn save(tx: &Transaction<'_>, flow: &str, keys: &[&str], statements: Option<Value>) -> Result<()> {
    add_flow(tx, flow, "own", None, false);
    own_payload(tx, flow, SCRIPT, &manifest(flow, keys).to_string())?;
    if let Some(statements) = statements {
        tx.execute(
            "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,
                   decided_by,created_at,decided_at,install_id,statements)
             SELECT 'card-' || flow_id,flow_id,version,code_hash,author,'{}','approved',
                   'operator',1,2,install_id,?2 FROM installs WHERE flow_id=?1",
            params![flow, statements.to_string()],
        )?;
    }
    Ok(())
}

fn grant(name: &str) -> Value {
    json!({"fleet_key":{"kind":"grant","name":name},
        "grant":{"record_b64url":RECORD_B64}})
}

fn item(name: &str, state: &str, record: &str) -> Value {
    json!({"name":name,"kind":"grant","state":state,"record_id":record})
}

fn script(flow: &str, keys: &[&str], reply: std::result::Result<Value, WireError>) -> Call {
    let hash = ids::hex(&ids::code_hash(SCRIPT, &manifest(flow, keys).to_string()));
    Call {
        identity: json!({"flow_install_id":flow,"flow_version":2,"flow_code_hash":hash}),
        reply,
    }
}

struct Call {
    identity: Value,
    reply: std::result::Result<Value, WireError>,
}

struct Vault {
    calls: Mutex<VecDeque<Call>>,
    provides: bool,
    catalog_reads: AtomicUsize,
    max_timeout: Duration,
    wait_out_timeout: bool,
    fast_flow: Option<&'static str>,
    here: bool,
}

impl Vault {
    fn new(calls: impl IntoIterator<Item = Call>) -> Self {
        Self {
            calls: Mutex::new(calls.into_iter().collect()),
            provides: true,
            catalog_reads: AtomicUsize::new(0),
            max_timeout: Duration::from_secs(1),
            wait_out_timeout: false,
            fast_flow: None,
            here: true,
        }
    }

    fn assert_finished(&self, reads: usize) {
        assert!(
            self.calls.lock().unwrap().is_empty(),
            "missing status calls"
        );
        assert_eq!(self.catalog_reads.load(Ordering::Relaxed), reads);
    }
}

impl Transport for Vault {
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        crate::run_store::lock_order::assert_lock_free();
        self.catalog_reads.fetch_add(1, Ordering::Relaxed);
        let provides = self.provides.then_some("secret-flow-install-status/v1");
        Some(
            CatalogSnapshot::from_value(json!({"modules":[{"module_id":"claustrum",
                "capabilities":{"provides":provides.into_iter().collect::<Vec<_>>()},"ops":[],"events":[]}]}))
                .unwrap(),
        )
    }

    fn catalog(&self) -> std::result::Result<Value, WireError> {
        panic!("the review must use the cached capability")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> std::result::Result<Value, WireError> {
        panic!("unbounded management call")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
    ) -> std::result::Result<Value, WireError> {
        crate::run_store::lock_order::assert_lock_free();
        if op == "agent.where_many" {
            assert_eq!(module, "entorhinal");
            assert_eq!(params, json!({"agentIds":["agent-a"]}));
            return Ok(if self.here {
                json!({"agents":[{"agent_id":"agent-a","known":true,"stale":false,
                    "status":"held_here","epoch":1}]})
            } else {
                json!({"agents":[]})
            });
        }
        assert_eq!((module, op), ("claustrum", "secret.flow_install_status"));
        assert!(!timeout.is_zero() && timeout <= self.max_timeout);
        let call = {
            let mut calls = self.calls.lock().unwrap();
            let index = calls
                .iter()
                .position(|call| call.identity == params)
                .expect("unexpected status call");
            calls.remove(index).unwrap()
        };
        if self.wait_out_timeout && params["flow_install_id"].as_str() != self.fast_flow {
            std::thread::sleep(timeout);
        }
        call.reply
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> std::result::Result<Value, WireError> {
        panic!("a restore review must not use a key")
    }
}

fn hold(store: &Store) {
    prepare(
        store,
        crate::restore_at_rest::Inputs {
            this_computer: true,
            ..INPUTS
        },
    )
    .unwrap();
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[test]
fn cached_answers_expire_even_after_a_repeat_read() {
    let fixture = Fixture::new("own-key-cache-expiry");
    let store = fixture.store();
    store
        .write(|tx| {
            for flow in ["first", "second"] {
                save(tx, flow, &["key"], Some(json!([grant("key")])))?;
            }
            Ok(())
        })
        .unwrap();
    hold(store);
    let snapshot = read_store(store).unwrap().unwrap();
    let cache = OwnKeyCache::default();
    let silence = |flow| script(flow, &["key"], Err(WireError::TimedOut("no reply".into())));
    let vault = Vault::new([
        script(
            "first",
            &["key"],
            Ok(json!({"items":[item("key", "granted", RECORD)]})),
        ),
        silence("second"),
    ]);
    let first = snapshot
        .own_computer_checks(store, &vault, deadline(), &cache)
        .unwrap();
    assert_eq!(first.iter().filter(|(_, row)| row.key_confirmed).count(), 1);
    vault.assert_finished(2);
    let completed_at = cache.0.lock().unwrap().as_ref().unwrap().completed_at;

    let vault = Vault::new([]);
    let repeat = snapshot
        .own_computer_checks(store, &vault, deadline(), &cache)
        .unwrap();
    assert_eq!(
        repeat.iter().filter(|(_, row)| row.key_confirmed).count(),
        1
    );
    vault.assert_finished(0);
    let mut entry = cache.0.lock().unwrap();
    let saved = entry.as_mut().unwrap();
    assert_eq!(saved.completed_at, completed_at);
    saved.completed_at = completed_at.map(|at| at - CACHE_LIFETIME);
    drop(entry);

    let vault = Vault::new([silence("first"), silence("second")]);
    let checks = snapshot
        .own_computer_checks(store, &vault, deadline(), &cache)
        .unwrap();
    vault.assert_finished(2);
    assert!(
        checks
            .iter()
            .all(|(_, check)| check.permission == Permission::Unavailable)
    );
}

fn checks(store: &Store, snapshot: &Snapshot, vault: &Vault) -> BTreeMap<[u8; 32], Checks> {
    snapshot
        .own_computer_checks(store, vault, deadline(), &OwnKeyCache::default())
        .unwrap()
        .into_iter()
        .collect()
}

fn review(
    store: &Store,
    snapshot: &Snapshot,
    vault: &Vault,
) -> (Review, Vec<super::super::Finding>) {
    let mut checks = checks(store, snapshot, vault);
    let findings = snapshot.gather(vault, deadline(), |row| checks.remove(&row.digest).unwrap());
    assert!(checks.is_empty());
    let Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("review rejected")
    };
    (review, findings)
}

#[test]
fn exact_records_for_every_key_are_required() {
    let fixture = Fixture::new("own-key-records");
    let store = fixture.store();
    let keys = ["zed", "ant"];
    store
        .write(|tx| {
            save(
                tx,
                "keyed",
                &keys,
                Some(json!([grant("ant"), grant("zed")])),
            )?;
            save(tx, "wrong-card", &["ant"], Some(json!([grant("ant")])))?;
            tx.execute(
                "UPDATE install_cards SET install_id='previous-install' WHERE flow_id='wrong-card'",
                [],
            )?;
            save(
                tx,
                "no-record",
                &["ant"],
                Some(json!([{"fleet_key":{"kind":"grant","name":"ant"}}])),
            )?;
            save(
                tx,
                "credential",
                &["ant"],
                Some(json!([{"fleet_key":{"kind":"credential","name":"ant"}}])),
            )?;
            Ok(())
        })
        .unwrap();
    hold(store);
    let snapshot = read_store(store).unwrap().unwrap();

    let vault = |second: Option<Value>| {
        Vault::new([
            script(
                "credential",
                &["ant"],
                Ok(json!({"items":[
                    {"name":"ant","kind":"credential","state":"granted","record_id":RECORD}
                ]})),
            ),
            script(
                "keyed",
                &keys,
                Ok(json!({"items":
                    Some(item("ant", "granted", RECORD)).into_iter().chain(second).collect::<Vec<_>>()
                })),
            ),
            script(
                "no-record",
                &["ant"],
                Ok(json!({"items":[item("ant", "granted", RECORD)]})),
            ),
            script(
                "wrong-card",
                &["ant"],
                Ok(json!({"items":[item("ant", "granted", RECORD)]})),
            ),
        ])
    };
    let complete = vault(Some(item("zed", "granted", RECORD)));
    let before = store.burst_reads_for_test().0;
    let result = checks(store, &snapshot, &complete);
    assert_eq!(store.burst_reads_for_test().0 - before, 1);
    complete.assert_finished(4);
    for row in snapshot.candidates() {
        let check = &result[&row.digest];
        let confirmed = row.flow_id == "keyed";
        assert_eq!(check.key_confirmed, confirmed, "{}", row.flow_id);
        assert_eq!(
            check.permission,
            if confirmed {
                Permission::Cleared
            } else {
                Permission::Refused
            }
        );
        assert_eq!(check.replacement, Replacement::NotRequired);
    }
    for bad in [
        None,
        Some(item("zed", "ended", RECORD)),
        Some(item("zed", "pending", RECORD)),
        Some(item("zed", "granted", "foreign")),
    ] {
        let vault = vault(bad);
        let result = checks(store, &snapshot, &vault);
        let row = snapshot
            .candidates()
            .find(|row| row.flow_id == "keyed")
            .unwrap();
        assert_eq!(result[&row.digest].permission, Permission::Refused);
        assert!(!result[&row.digest].key_confirmed);
        vault.assert_finished(4);
    }
}

#[test]
fn unreadable_or_mismatched_manifests_are_refused_without_status_calls() {
    let fixture = Fixture::new("own-key-manifests");
    let store = fixture.store();
    store
        .write(|tx| {
            for flow in [
                "unreadable",
                "wrong-version",
                "wrong-flow",
                "absent",
                "keyless",
            ] {
                save(tx, flow, &[], None)?;
            }
            Ok(())
        })
        .unwrap();
    hold(store);
    store
        .write(|tx| {
            let mut unreadable = manifest("unreadable", &[]);
            unreadable["trigger"]["schedule"] = json!("bad schedule shape");
            let mut wrong_version = manifest("wrong-version", &[]);
            wrong_version["version"] = json!(1);
            for (flow, content) in [
                ("unreadable", unreadable),
                ("wrong-flow", manifest("different", &[])),
                ("wrong-version", wrong_version),
            ] {
                let content = content.to_string();
                let hash = ids::code_hash(SCRIPT, &content);
                tx.execute(
                    "UPDATE installs SET manifest=?2,code_hash=?3 WHERE flow_id=?1",
                    params![flow, content, hash.as_slice()],
                )?;
            }
            tx.execute(
                "UPDATE flows SET approved_version=NULL WHERE flow_id='absent'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let snapshot = read_store(store)
        .expect("keep the unreadable manifest in the review")
        .unwrap();
    let vault = Vault::new([]);
    let result = checks(store, &snapshot, &vault);
    for row in snapshot.candidates() {
        assert_eq!(
            result[&row.digest].permission,
            match row.flow_id {
                "absent" => Permission::Unavailable,
                "keyless" => Permission::Cleared,
                "unreadable" => Permission::Unreadable,
                _ => Permission::Refused,
            }
        );
        assert_eq!(result[&row.digest].replacement, Replacement::NotRequired);
    }
    vault.assert_finished(0);
}

#[test]
fn wire_errors_share_unavailable_facts_without_masking_answered_rows() {
    let fixture = Fixture::new("own-key-wire");
    let store = fixture.store();
    store
        .write(|tx| {
            for flow in ["first", "second", "third"] {
                save(tx, flow, &["key"], Some(json!([grant("key")])))?;
            }
            save(tx, "z-keyless", &[], None)
        })
        .unwrap();
    hold(store);
    let snapshot = read_store(store).unwrap().unwrap();
    let run = |vault: &Vault, catalog_reads, cleared| {
        let result = checks(store, &snapshot, vault);
        vault.assert_finished(catalog_reads);
        for row in snapshot.candidates() {
            let check = &result[&row.digest];
            if row.flow_id == "z-keyless" || (row.flow_id == "third" && cleared) {
                assert_eq!(check.permission, Permission::Cleared);
            } else {
                assert_eq!(check.permission, Permission::Unavailable);
                assert_eq!(check.facts_digest, [0; 32]);
                assert!(!check.key_confirmed);
            }
        }
    };

    let mut unsupported = Vault::new([]);
    unsupported.provides = false;
    run(&unsupported, 3, false);
    for error in [
        WireError::TimedOut("one".into()),
        WireError::NeverSent("two".into()),
        WireError::Unknown("three".into()),
    ] {
        run(
            &Vault::new(
                ["first", "second", "third"].map(|flow| script(flow, &["key"], Err(error.clone()))),
            ),
            3,
            false,
        );
    }
    run(
        &Vault::new([
            script(
                "first",
                &["key"],
                Ok(json!({"error":{"code":"locked","message":"not a fact"}})),
            ),
            script("second", &["key"], Ok(json!({"items":"not a list"}))),
            script(
                "third",
                &["key"],
                Ok(json!({"items":[item("key", "granted", RECORD)]})),
            ),
        ]),
        3,
        true,
    );

    let mut almost_expired = Vault::new(
        ["first", "second", "third"]
            .map(|flow| script(flow, &["key"], Err(WireError::TimedOut("cutoff".into())))),
    );
    almost_expired.max_timeout = Duration::from_millis(500);
    snapshot
        .own_computer_checks(
            store,
            &almost_expired,
            Instant::now() + REVIEW_RESERVE + almost_expired.max_timeout,
            &OwnKeyCache::default(),
        )
        .unwrap();
    almost_expired.assert_finished(3);
    let expired = Vault::new([]);
    let result = snapshot
        .own_computer_checks(
            store,
            &expired,
            Instant::now() + REVIEW_RESERVE,
            &OwnKeyCache::default(),
        )
        .unwrap();
    expired.assert_finished(0);
    assert_eq!(
        result
            .iter()
            .filter(|(_, row)| row.permission == Permission::Cleared)
            .count(),
        1
    );
}

#[test]
fn a_large_review_keeps_early_answers_and_completes_at_the_chain_limit() {
    let fixture = Fixture::new("own-key-batch");
    let store = fixture.store();
    store
        .write(|tx| {
            let statements = json!([grant("key")]);
            for index in 0..299 {
                save(
                    tx,
                    &format!("keyed-{index:03}"),
                    &["key"],
                    Some(statements.clone()),
                )?;
            }
            save(tx, "z-keyless", &[], None)
        })
        .unwrap();
    hold(store);
    let snapshot = read_store(store).unwrap().unwrap();
    assert_eq!(snapshot.held_count(), 300);
    let scripted = |index: usize| {
        script(
            &format!("keyed-{index:03}"),
            &["key"],
            if index == 0 {
                Ok(json!({"items":[item("key", "granted", RECORD)]}))
            } else {
                Err(WireError::TimedOut("no reply".into()))
            },
        )
    };
    let mut vault = Vault::new((0..BATCH_SIZE).map(scripted));
    vault.wait_out_timeout = true;
    // Let one answer arrive immediately while the other lookups use the rest
    // of this read's budget.
    vault.fast_flow = Some("keyed-000");

    let cache = OwnKeyCache::default();
    let budget = REVIEW_RESERVE + Duration::from_millis(750);
    assert!(matches!(
        snapshot.own_computer_checks(store, &vault, Instant::now() + budget, &cache),
        Err(CoreError::Unavailable(_))
    ));
    vault.assert_finished(BATCH_SIZE);

    cache.0.lock().unwrap().as_mut().unwrap().started_at -= Duration::from_secs(61);
    let mut vault = Vault::new((BATCH_SIZE..2 * BATCH_SIZE).map(scripted));
    vault.wait_out_timeout = true;
    assert!(matches!(
        snapshot.own_computer_checks(store, &vault, Instant::now() + budget, &cache),
        Err(CoreError::Unavailable(_))
    ));
    vault.assert_finished(BATCH_SIZE);

    cache.0.lock().unwrap().as_mut().unwrap().started_at -= Duration::from_secs(59);
    let vault = Vault::new([]);
    let batch = snapshot
        .own_computer_checks(store, &vault, deadline(), &cache)
        .unwrap();
    vault.assert_finished(0);
    assert_eq!(batch.len(), 300);
    let mut by_digest: BTreeMap<_, _> = batch.into_iter().collect();
    let findings = snapshot.gather(&vault, deadline(), |row| {
        let check = by_digest.remove(&row.digest).unwrap();
        if matches!(row.flow_id, "z-keyless" | "keyed-000") {
            assert_eq!(check.permission, Permission::Cleared);
        } else {
            assert_eq!(check.permission, Permission::Unavailable);
            assert!(!check.key_confirmed);
        }
        check
    });
    assert!(by_digest.is_empty());
    let Join::Review(review) = snapshot.join(&findings).unwrap() else {
        panic!("review rejected")
    };
    assert_eq!(review.would_resume().len(), 2);
    assert!(review.would_resume().contains("z-keyless"));
    assert!(review.would_resume().contains("keyed-000"));

    // The projected review is immediately reusable even though the first
    // vault answer is older than its lifetime outside a chain.
    assert_eq!(
        snapshot
            .own_computer_checks(store, &vault, deadline(), &cache)
            .unwrap()
            .iter()
            .filter(|(_, row)| row.key_confirmed)
            .count(),
        1
    );
    vault.assert_finished(0);
}

#[test]
fn refusals_after_the_call_deadline_do_not_start_another_batch() {
    let fixture = Fixture::new("own-key-late-refusal");
    let store = fixture.store();
    store
        .write(|tx| {
            for index in 0..=BATCH_SIZE {
                save(
                    tx,
                    &format!("keyed-{index:03}"),
                    &["key"],
                    Some(json!([grant("key")])),
                )?;
            }
            Ok(())
        })
        .unwrap();
    hold(store);
    let snapshot = read_store(store).unwrap().unwrap();
    let mut vault = Vault::new((0..BATCH_SIZE).map(|index| {
        script(
            &format!("keyed-{index:03}"),
            &["key"],
            Err(WireError::Refused {
                code: "locked".into(),
                message: String::new(),
            }),
        )
    }));
    vault.wait_out_timeout = true;

    let result = snapshot.own_computer_checks(
        store,
        &vault,
        Instant::now() + REVIEW_RESERVE + Duration::from_millis(750),
        &OwnKeyCache::default(),
    );
    vault.assert_finished(BATCH_SIZE);
    assert!(matches!(result, Err(CoreError::Unavailable(_))));
}

#[test]
fn raw_vault_facts_change_the_review_and_stale_a_choice_even_if_the_permission_does_not_change() {
    let fixture = Fixture::new("own-key-revision");
    let store = fixture.store();
    store
        .write(|tx| save(tx, "flow", &["key"], Some(json!([grant("key")]))))
        .unwrap();
    hold(store);
    let snapshot = read_store(store).unwrap().unwrap();
    let run = |items: Vec<Value>| {
        let vault = Vault::new([script("flow", &["key"], Ok(json!({"items":items})))]);
        let result = review(store, &snapshot, &vault);
        vault.assert_finished(1);
        result
    };
    let recomputed = |old: &Review, findings: &[super::super::Finding]| {
        store
            .write(|tx| recompute(store, tx, old.review_id(), findings))
            .unwrap()
    };

    let (granted, _) = run(vec![item("key", "granted", RECORD)]);
    assert!(granted.would_resume().contains("flow"));
    let mut same_item = item("key", "granted", RECORD);
    same_item["request_id"] = json!("ignored");
    same_item["bound"] = json!(true);
    let (same, same_findings) = run(vec![same_item]);
    assert_eq!(granted.review_id(), same.review_id());
    assert!(matches!(
        recomputed(&granted, &same_findings),
        Recompute::Current(_)
    ));

    let (ended, ended_findings) = run(vec![item("key", "ended", RECORD)]);
    assert_ne!(granted.review_id(), ended.review_id());
    assert!(matches!(
        recomputed(&granted, &ended_findings),
        Recompute::Stale
    ));

    let (foreign_a, _) = run(vec![item("key", "granted", "foreign-a")]);
    let (foreign_b, foreign_b_findings) = run(vec![item("key", "granted", "foreign-b")]);
    for review in [&foreign_a, &foreign_b] {
        assert_eq!(
            review.row("flow").unwrap()["causes"][0]["code"],
            "restore_permission_needed"
        );
    }
    assert_ne!(foreign_a.review_id(), foreign_b.review_id());
    assert!(matches!(
        recomputed(&foreign_a, &foreign_b_findings),
        Recompute::Stale
    ));

    store
        .write(|tx| {
            tx.execute("UPDATE install_cards SET statements=NULL", [])?;
            Ok(())
        })
        .unwrap();
    let grant = item("key", "granted", RECORD);
    let credential = json!({"name":"key","kind":"credential","state":"pending"});
    let (unknown_kind, _) = run(vec![grant.clone(), credential.clone()]);
    let (reordered, _) = run(vec![credential.clone(), grant.clone()]);
    assert_eq!(unknown_kind.review_id(), reordered.review_id());
    let (missing_item, _) = run(vec![grant]);
    assert_ne!(unknown_kind.review_id(), missing_item.review_id());
    let mut empty_record = credential.clone();
    empty_record["record_id"] = json!("");
    let (absent_record, _) = run(vec![credential]);
    let (present_record, _) = run(vec![empty_record]);
    assert_ne!(absent_record.review_id(), present_record.review_id());
    for review in [unknown_kind, missing_item, absent_record, present_record] {
        assert_eq!(
            review.row("flow").unwrap()["causes"][0]["code"],
            "restore_permission_needed"
        );
    }
}

#[test]
fn key_confirmation_survives_unconfirmed_residence_and_local_ineligibility() {
    let fixture = Fixture::new("own-key-independent");
    let store = fixture.store();
    store
        .write(|tx| {
            for flow in ["denied", "ineligible", "no-home"] {
                save(tx, flow, &["key"], Some(json!([grant("key")])))?;
            }
            Ok(())
        })
        .unwrap();
    hold(store);
    store
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET revoked_at=9 WHERE flow_id='ineligible'",
                [],
            )?;
            crate::restore_at_rest::undo::denial::fixture_denial(tx, "denied", "denied", 2, false)?;
            Ok(())
        })
        .unwrap();
    let snapshot = read_store(store).unwrap().unwrap();
    assert!(
        !snapshot
            .candidates()
            .find(|row| row.flow_id == "ineligible")
            .unwrap()
            .locally_eligible
    );
    let mut vault = Vault::new(["denied", "ineligible", "no-home"].map(|flow| {
        script(
            flow,
            &["key"],
            Ok(json!({"items":[item("key", "granted", RECORD)]})),
        )
    }));
    vault.here = false;
    let (shown, findings) = review(store, &snapshot, &vault);
    vault.assert_finished(3);
    assert!(
        findings
            .iter()
            .all(|finding| finding.permission == Permission::Unavailable)
    );
    let Recompute::Current(rechecked) = store
        .write(|tx| recompute(store, tx, shown.review_id(), &findings))
        .unwrap()
    else {
        panic!("the review should be current")
    };
    for result in [&shown, &rechecked] {
        assert!(result.would_resume().is_empty());
        assert!(result.key_confirmed("no-home"));
        assert!(result.key_confirmed("ineligible"));
        assert!(result.key_confirmed("denied"));
    }
}
