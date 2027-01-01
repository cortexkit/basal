use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};

use super::*;
use crate::mail_notices::Source;
use crate::store::Durability;

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
const LATEST_MS: i64 = 253_402_300_799_999;

struct Db(PathBuf);

impl Db {
    fn new(tag: &str) -> Self {
        Self(crate::test_support::timestamp_scratch(
            "mail-notice-record",
            tag,
        ))
    }

    fn open(&self) -> Store {
        Store::open(self.0.join("core.db"), Durability::throwaway()).unwrap()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let result = std::fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

fn live(id: &str) -> Record {
    Record::live(
        AssignmentIdentity {
            assignment_id: id.to_owned(),
            agent_id: "agent".into(),
            source: Source::AppleMail,
            computer_id: "computer".into(),
            module_id: "module".into(),
        },
        9.into(),
    )
}

fn pending(
    record: &Record,
    revision: Revision,
    position: String,
    batch_ref: String,
) -> PendingBatch {
    let batch_id = batch_id(
        &record.identity,
        BatchTuple {
            revision,
            position: &position,
            batch_ref: &batch_ref,
        },
    );
    PendingBatch {
        revision,
        position,
        batch_ref,
        batch_id,
        time: BatchTime::CheckedAt(0),
        fingerprint: Some("f".repeat(64)),
        acceptance_recorded: false,
        disposition: None,
    }
}

fn intent(id: &str) -> Record {
    let mut record = live(id);
    let batch = pending(&record, record.revision, "next".into(), "ref".into());
    record.state.work_mut().unwrap().phase = Phase::Intent { batch };
    record
}

fn insert(store: &Store, key: &str, value: &str) {
    store
        .write(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES (?1, ?2)",
                params![key, value],
            )?;
            Ok(())
        })
        .unwrap();
}

fn raw(store: &Store, id: &str) -> Option<String> {
    store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT value FROM meta WHERE key = ?1",
                    [format!("mail_notice:{id}")],
                    |row| row.get(0),
                )
                .optional()?)
        })
        .unwrap()
}

#[test]
fn startup_scan_retries_until_success_then_does_not_read_again() {
    let db = Db::new("startup");
    let store = db.open();
    let live = live("α");
    let json = serde_json::to_string(&live).unwrap();
    insert(&store, "mail_notice:α", &json);
    for key in [
        "mail_notice-α",
        "mail_notice;α",
        "mailXnotice:α",
        "Mail_notice:α",
    ] {
        insert(&store, key, "not a record");
    }
    store.cut();
    let mut records = Records::default();
    assert_eq!(records.load(&store), Err(RecordError::StoreUnavailable));
    assert_eq!(records.row("α"), CachedRow::NotLoaded);
    drop(store);

    let store = db.open();
    let reads = store.burst_reads_for_test().0;
    records.load(&store).unwrap();
    assert_eq!(store.burst_reads_for_test().0, reads + 1);
    assert_eq!(records.assignment_ids().collect::<Vec<_>>(), ["α"]);
    assert_eq!(records.row("α"), CachedRow::Ready(&live));
    let writes = store.write_transactions_for_test();
    records.commit(&store, live, 0).unwrap();
    assert_eq!(store.write_transactions_for_test(), writes);
    insert(&store, "mail_notice:later", "not a record");
    records.load(&store).unwrap();
    assert_eq!(store.burst_reads_for_test().0, reads + 1);
    assert_eq!(records.row("later"), CachedRow::Missing);
}

#[test]
fn largest_fields_and_exact_byte_limit_round_trip() {
    let db = Db::new("max-record");
    let store = db.open();
    let id = "\\".repeat(256);
    let mut record = live(&id);
    record.identity.agent_id = id.clone();
    record.identity.computer_id = id.clone();
    record.identity.module_id = id.clone();
    record.revision = u64::MAX.into();
    let mut batch = pending(&record, record.revision, id.clone(), id.clone());
    batch.time = BatchTime::CheckedAt(LATEST_MS);
    batch.acceptance_recorded = true;
    batch.disposition = Some(Disposition::Accepted);
    record.state = RowState::AbsenceFence {
        work: Work {
            safe_position: Some("/".repeat(256)),
            reset_pending: true,
            phase: Phase::Accepted {
                batch,
                obsolete: true,
            },
        },
    };
    record.debits = (0..20)
        .map(|i| Debit {
            batch_id: format!("{i:064x}"),
            accepted_at_ms: LATEST_MS - i,
        })
        .collect();
    let mut records = Records::default();
    records.load(&store).unwrap();
    records.commit(&store, record.clone(), 0).unwrap();
    let mut json = raw(&store, &id).unwrap();
    assert!(json.len() < MAX_RECORD_BYTES);
    assert!(json.contains(r#""revision":"18446744073709551615""#));
    assert_eq!(Record::decode(&id, json.as_bytes()), Some(record.clone()));
    json.push_str(&" ".repeat(MAX_RECORD_BYTES - json.len()));
    insert(&store, &format!("mail_notice:{id}"), &json);
    let mut reopened = Records::default();
    reopened.load(&store).unwrap();
    assert_eq!(reopened.row(&id), CachedRow::Ready(&record));

    json.push(' ');
    insert(&store, &format!("mail_notice:{id}"), &json);
    let mut reopened = Records::default();
    reopened.load(&store).unwrap();
    assert_eq!(reopened.row(&id), CachedRow::Malformed);
    assert_eq!(
        reopened.commit(&store, record.clone(), 0),
        Err(RecordError::RowNotWritable)
    );
    assert_eq!(
        reopened.delete_absent(&store, &id, LATEST_MS),
        Err(RecordError::RowNotWritable)
    );
    assert_eq!(raw(&store, &id).unwrap(), json);

    record.identity.agent_id.push('x');
    assert_eq!(
        records.commit(&store, record, 0),
        Err(RecordError::InvalidRecord)
    );
    assert!(matches!(records.row(&id), CachedRow::Ready(_)));
}

#[test]
fn absence_writes_only_identity_revision_and_current_debits() {
    let db = Db::new("absent");
    let store = db.open();
    let mut records = Records::default();
    records.load(&store).unwrap();
    let mut absent = live("absent");
    absent.state = RowState::Absent {};
    let recent = Debit {
        batch_id: "a".repeat(64),
        accepted_at_ms: 1,
    };
    absent.debits = vec![
        Debit {
            batch_id: "b".repeat(64),
            accepted_at_ms: 0,
        },
        recent.clone(),
    ];
    records.commit(&store, absent.clone(), DAY_MS).unwrap();
    let json: Value = serde_json::from_str(&raw(&store, "absent").unwrap()).unwrap();
    assert_eq!(
        json,
        json!({
            "version": 1,
            "identity": {
                "assignment_id": "absent", "agent_id": "agent", "source": "apple_mail",
                "computer_id": "computer", "module_id": "module",
            },
            "revision": "9",
            "state": {"state": "absent"},
            "debits": [{"batch_id": recent.batch_id, "accepted_at_ms": 1}],
        })
    );
    absent.debits = vec![recent];
    let mut restarted = Records::default();
    restarted.load(&store).unwrap();
    assert_eq!(restarted.row("absent"), CachedRow::Ready(&absent));
    assert_eq!(
        restarted.delete_absent(&store, "absent", DAY_MS),
        Err(RecordError::RowNotWritable)
    );
    restarted
        .delete_absent(&store, "absent", DAY_MS + 1)
        .unwrap();
    assert_eq!(restarted.row("absent"), CachedRow::Missing);
    assert_eq!(raw(&store, "absent"), None);
}

#[test]
fn malformed_rows_are_isolated_and_never_reread_or_mutated() {
    let db = Db::new("malformed");
    let store = db.open();
    let mut bad = Vec::new();
    type Tamper = fn(&mut Value);
    let cases: &[(&str, Tamper)] = &[
        ("version", |r| r["version"] = json!(2)),
        ("wrong-key", |r| {
            r["identity"]["assignment_id"] = json!("other")
        }),
        ("source", |r| {
            r["identity"]["source"] = json!("secret-provider")
        }),
        ("control", |r| r["identity"]["computer_id"] = json!("id\n")),
        ("revision-noncanonical", |r| r["revision"] = json!("09")),
        ("revision-nonstring", |r| r["revision"] = json!(9)),
        ("safe-position", |r| {
            r["state"]["work"]["safe_position"] = json!("\n")
        }),
        ("position-already-acknowledged", |r| {
            r["state"]["work"]["safe_position"] = json!("next")
        }),
        ("debit-without-acceptance", |r| {
            let id = r["state"]["work"]["phase"]["batch"]["batch_id"].clone();
            r["debits"] = json!([{"batch_id": id, "accepted_at_ms": 1}]);
        }),
        ("idle-tuple", |r| {
            r["state"]["work"]["phase"]["phase"] = json!("idle")
        }),
        ("absent-work", |r| r["state"]["state"] = json!("absent")),
        ("no-fingerprint", |r| {
            r["state"]["work"]["phase"]["batch"]["fingerprint"] = Value::Null
        }),
        ("no-checked-at", |r| {
            r["state"]["work"]["phase"]["batch"]["time"] = json!({"first_observed_at_ms": 0})
        }),
        ("time-out-of-range", |r| {
            r["state"]["work"]["phase"]["batch"]["time"] = json!({"checked_at_ms": -1})
        }),
        ("bad-hash", |r| {
            r["state"]["work"]["phase"]["batch"]["batch_id"] = json!("f".repeat(64))
        }),
        ("bad-batch-ref", |r| {
            r["state"]["work"]["phase"]["batch"]["batch_ref"] = json!("x".repeat(257))
        }),
        ("intent-accepted", |r| {
            r["state"]["work"]["phase"]["batch"]["acceptance_recorded"] = json!(true)
        }),
        ("accepted-without-proof", |r| {
            let phase = &mut r["state"]["work"]["phase"];
            phase["phase"] = json!("accepted");
            phase["obsolete"] = json!(false);
        }),
        ("closing-accepted", |r| {
            let phase = &mut r["state"]["work"]["phase"];
            phase["phase"] = json!("closing");
            phase["batch"]["acceptance_recorded"] = json!(true);
        }),
        ("closing-old-revision", |r| {
            r["revision"] = json!("10");
            r["state"]["work"]["phase"]["phase"] = json!("closing");
        }),
        ("previous-same-revision", |r| {
            r["state"]["work"]["phase"]["phase"] = json!("previous")
        }),
        ("previous-safe-position", |r| {
            r["revision"] = json!("10");
            r["state"]["work"]["phase"]["phase"] = json!("previous");
            r["state"]["work"]["safe_position"] = json!("safe");
        }),
        ("live-disposition", |r| {
            r["state"]["work"]["phase"]["batch"]["disposition"] = json!("discard")
        }),
        ("disposition-no-proof", |r| {
            r["state"]["state"] = json!("edit_fence");
            r["state"]["work"]["phase"]["batch"]["disposition"] = json!("accepted");
        }),
        ("duplicate-debits", |r| {
            let debit = json!({"batch_id": "0".repeat(64), "accepted_at_ms": 1});
            r["debits"] = json!([debit, debit]);
        }),
        ("too-many-debits", |r| {
            r["debits"] = json!(
                (0..21)
                    .map(|i| json!({
                        "batch_id": format!("{i:064x}"), "accepted_at_ms": 1,
                    }))
                    .collect::<Vec<_>>()
            );
        }),
        ("impossible-time", |r| {
            r["debits"] = json!([{"batch_id": "0".repeat(64), "accepted_at_ms": LATEST_MS + 1}]);
        }),
        ("address-not-a-fact", |r| {
            r["address"] = json!("synthetic@example.invalid")
        }),
    ];
    for (id, tamper) in cases {
        let mut value = serde_json::to_value(intent(id)).unwrap();
        tamper(&mut value);
        bad.push((*id, value.to_string()));
    }
    bad.push(("decode-error", "[raw secret -- not JSON".into()));
    for (id, value) in &bad {
        insert(&store, &format!("mail_notice:{id}"), value);
    }
    store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO meta VALUES ('mail_notice:bad-utf8', CAST(X'ff' AS TEXT));",
            )?;
            Ok(())
        })
        .unwrap();
    let good = live("healthy");
    insert(
        &store,
        "mail_notice:healthy",
        &serde_json::to_string(&good).unwrap(),
    );

    let mut records = Records::default();
    records.load(&store).unwrap();
    let reads = store.burst_reads_for_test().0;
    let writes = store.write_transactions_for_test();
    for (id, _) in &bad {
        assert_eq!(records.row(id), CachedRow::Malformed, "{id}");
        assert_eq!(records.reload(&store, id), Ok(CachedRow::Malformed));
        assert_eq!(
            records.commit(&store, live(id), 0),
            Err(RecordError::RowNotWritable)
        );
        assert_eq!(
            records.delete_absent(&store, id, 0),
            Err(RecordError::RowNotWritable)
        );
    }
    assert_eq!(records.row("bad-utf8"), CachedRow::Malformed);
    assert_eq!(records.row("healthy"), CachedRow::Ready(&good));
    assert_eq!(records.row("other"), CachedRow::Missing);
    assert_eq!(store.burst_reads_for_test().0, reads);
    assert_eq!(store.write_transactions_for_test(), writes);
    for (id, value) in bad {
        assert_eq!(raw(&store, id).as_ref(), Some(&value));
    }
}

#[test]
fn previous_tuple_preserves_its_older_revision_and_age_basis() {
    let db = Db::new("previous");
    let store = db.open();
    let mut records = Records::default();
    records.load(&store).unwrap();
    let mut record = live("previous");
    let mut batch = pending(&record, 7.into(), "next".into(), "ref".into());
    batch.time = BatchTime::FirstObservedAt(27);
    batch.fingerprint = None;
    batch.disposition = Some(Disposition::Discard);
    record.state.work_mut().unwrap().phase = Phase::Previous { batch };
    records.commit(&store, record.clone(), 27).unwrap();
    let mut restarted = Records::default();
    restarted.load(&store).unwrap();
    assert_eq!(restarted.row("previous"), CachedRow::Ready(&record));
}

#[test]
fn rolled_back_intent_drops_the_cached_row_until_exact_reload() {
    let db = Db::new("rollback");
    let store = db.open();
    let mut records = Records::default();
    records.load(&store).unwrap();
    let before = live("cut");
    records.commit(&store, before.clone(), 0).unwrap();
    let original = raw(&store, "cut").unwrap();
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER fail_notice AFTER UPDATE ON meta WHEN NEW.key = 'mail_notice:cut'
             BEGIN SELECT RAISE(ABORT, 'diagnostic must not leave the Store boundary'); END;",
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        records.commit(&store, intent("cut"), 0),
        Err(RecordError::StoreUnavailable)
    );
    assert_eq!(records.row("cut"), CachedRow::NeedsReload);
    assert_eq!(raw(&store, "cut").unwrap(), original);
    assert_eq!(
        records.commit(&store, before.clone(), 0),
        Err(RecordError::RowNotWritable)
    );
    assert_eq!(
        records.delete_absent(&store, "cut", 0),
        Err(RecordError::RowNotWritable)
    );
    let reads = store.burst_reads_for_test().0;
    records.load(&store).unwrap();
    assert_eq!(records.row("cut"), CachedRow::NeedsReload);
    assert_eq!(store.burst_reads_for_test().0, reads);
    assert_eq!(records.reload(&store, "cut"), Ok(CachedRow::Ready(&before)));
    assert_eq!(store.burst_reads_for_test().0, reads + 1);
}

#[test]
fn reload_rejects_malformed_values_but_can_confirm_a_missing_row() {
    let db = Db::new("reload-validation");
    let store = db.open();
    let mut records = Records::default();
    records.load(&store).unwrap();
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER fail_notice AFTER INSERT ON meta WHEN NEW.key LIKE 'mail_notice:%'
             BEGIN SELECT RAISE(ABORT, 'write not committed'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    for id in ["missing", "malformed"] {
        assert_eq!(
            records.commit(&store, live(id), 0),
            Err(RecordError::StoreUnavailable)
        );
        assert_eq!(records.row(id), CachedRow::NeedsReload);
    }
    store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER fail_notice")?;
            Ok(())
        })
        .unwrap();
    insert(
        &store,
        "mail_notice:malformed",
        &serde_json::to_string(&live("other")).unwrap(),
    );
    assert_eq!(
        records.reload(&store, "malformed"),
        Ok(CachedRow::Malformed)
    );
    assert_eq!(records.reload(&store, "missing"), Ok(CachedRow::Missing));
    records.commit(&store, live("missing"), 0).unwrap();
    assert_eq!(records.row("missing"), CachedRow::Ready(&live("missing")));
}

fn cut_during_commit(store: &Arc<Store>) {
    let owner = Arc::downgrade(store);
    store
        .with_writer_for_test(|conn| {
            conn.commit_hook(Some(move || {
                owner.upgrade().unwrap().cut();
                false // Allow SQLite to commit; Store::write still reports the interruption afterward.
            }))
        })
        .unwrap();
}

fn check_committed_cut(before: Record, after: Record) {
    let db = Db::new("committed-cut");
    let store = Arc::new(db.open());
    let mut records = Records::default();
    records.load(&store).unwrap();
    records.commit(&store, before, 0).unwrap();
    cut_during_commit(&store);

    let id = after.identity.assignment_id.as_str();
    assert_eq!(
        records.commit(&store, after.clone(), 0),
        Err(RecordError::StoreUnavailable)
    );
    assert!(store.is_cut());
    assert_eq!(records.row(id), CachedRow::NeedsReload);
    assert_eq!(
        records.reload(&store, id),
        Err(RecordError::StoreUnavailable)
    );
    assert_eq!(records.row(id), CachedRow::NeedsReload);
    drop(store);

    let reopened = db.open();
    assert_eq!(records.reload(&reopened, id), Ok(CachedRow::Ready(&after)));
    let mut restarted = Records::default();
    restarted.load(&reopened).unwrap();
    assert_eq!(restarted.row(id), CachedRow::Ready(&after));
}

#[test]
fn intent_can_commit_even_when_store_write_reports_failure() {
    check_committed_cut(live("cut-intent"), intent("cut-intent"));
}

#[test]
fn acceptance_and_its_original_debit_survive_a_committed_write_error() {
    let before = intent("cut-acceptance");
    let mut after = before.clone();
    let work = after.state.work_mut().unwrap();
    let mut batch = work.phase.batch().unwrap().clone();
    batch.acceptance_recorded = true;
    after.debits.push(Debit {
        batch_id: batch.batch_id.clone(),
        accepted_at_ms: 123,
    });
    work.phase = Phase::Accepted {
        batch,
        obsolete: false,
    };
    check_committed_cut(before, after);
}
