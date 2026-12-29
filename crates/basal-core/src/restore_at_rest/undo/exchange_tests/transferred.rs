use super::*;

use basal_host::transport::WireError;
use basal_proto::JsonText;

use crate::admission::Admission;
use crate::restore_at_rest::undo::denial;
use crate::secret_revocation;

use super::super::queue_version_cleanup;
use super::copied::{approve_local, seed_keyed};

const B: Inputs<'static> = Inputs {
    run_id: "replacement-b",
    restored_at_ms: PLACED + 100,
    read_at_ms: PLACED + 101,
    ..PLACEMENT
};

fn request(id: &str) -> serde_json::Value {
    json!({"flow_install_id":id,"flow_version":1})
}

fn ack() -> serde_json::Value {
    json!({"status":"revoked","grants":0})
}

#[test]
fn exchange_nested_restores_keep_colliding_sequences_dispositions_and_scope_separate() {
    let original = Disk::new("nested-original");
    let vault = Arc::new(Vault::default());
    let original_rt = original.runtime(&vault, 1_000);
    populate(original_rt.store());
    let a = Disk::backup(original_rt.store(), "nested-a");
    drop(original_rt);
    a.prepare(PLACEMENT, ReleaseChoice::KeepAllOff);

    let rt_a = a.runtime(&vault, PLACED + 2);
    let b = Disk::backup(rt_a.store(), "nested-b");
    // The branches allocate from the same inherited outbox cursor, but their
    // revoked installations are unrelated. Do not copy A's new jobs into B.
    let from_a =
        ["a-one", "a-two", "a-three"].map(|flow| queue_version_cleanup(rt_a.store(), flow));
    for (id, _) in &from_a {
        vault.expect(request(id), Ok(ack()));
    }
    rt_a.drain_secret_revocations().unwrap();
    drop(rt_a);

    b.prepare(B, ReleaseChoice::KeepAllOff);
    let rt_b = b.runtime(&vault, B.read_at_ms + 1);
    let from_b = ["b-confirmed", "b-failed", "b-waiting"]
        .map(|flow| queue_version_cleanup(rt_b.store(), flow));
    for ((a_id, a_seq), (b_id, b_seq)) in from_a.iter().zip(&from_b) {
        assert_eq!(a_seq, b_seq);
        assert_ne!(a_id, b_id);
    }
    approve_local(&rt_b, "b-local", 1);
    vault.expect(request(&from_b[0].0), Ok(ack()));
    vault.expect(
        request(&from_b[1].0),
        Err(WireError::Refused {
            code: "not_found".into(),
            message: "synthetic missing grant".into(),
        }),
    );
    vault.expect(
        request(&from_b[2].0),
        Err(WireError::TimedOut("synthetic timeout".into())),
    );
    rt_b.drain_secret_revocations().unwrap();
    vault.assert_done();
    drop(rt_b);

    let b_back = b.capture(B, UNDONE - 1);
    let dispositions = [
        RemovalDisposition::Confirmed,
        RemovalDisposition::DefiniteFailure,
        RemovalDisposition::Waiting,
    ];
    assert_eq!(b_back.effects.replacement_use(), ReplacementUse::Used);
    assert_eq!(b_back.effects.removals().len(), dispositions.len());
    for ((record, (id, seq)), disposition) in b_back
        .effects
        .removals()
        .iter()
        .zip(&from_b)
        .zip(dispositions)
    {
        assert_eq!(
            (&record.install_id, &record.source, record.disposition),
            (id, &RemovalSource::LocalJob { seq: *seq }, disposition)
        );
    }
    assert_eq!(
        a.capture(PLACEMENT, UNDONE - 1).effects.replacement_use(),
        ReplacementUse::Unused
    );
    a.apply("undo-b", B, UNDONE - 1, &b_back);

    let a_back = a.capture(PLACEMENT, UNDONE);
    assert_eq!(a_back.effects.replacement_use(), ReplacementUse::Used);
    let records = a_back.effects.removals();
    assert_eq!(records.len(), 6);
    for (id, seq) in &from_a {
        let record = records.iter().find(|r| r.install_id == *id).unwrap();
        assert_eq!(record.disposition, RemovalDisposition::Confirmed);
        assert_eq!(record.source, RemovalSource::LocalJob { seq: *seq });
    }
    for (position, ((id, _), disposition)) in from_b.iter().zip(dispositions).enumerate() {
        let record = records.iter().find(|r| r.install_id == *id).unwrap();
        assert_eq!(record.disposition, disposition);
        assert_eq!(
            record.scope,
            RemovalScope::OneVersion {
                version: 1.try_into().unwrap()
            }
        );
        if disposition == RemovalDisposition::Waiting {
            assert!(matches!(record.source, RemovalSource::LocalJob { seq } if seq > from_a[2].1));
        } else {
            assert_eq!(
                record.source,
                RemovalSource::Transferred {
                    exchange_id: "undo-b".into(),
                    position: position.try_into().unwrap(),
                }
            );
        }
    }
    original.apply("undo-a", PLACEMENT, UNDONE, &a_back);
    let returned = original.runtime(&vault, UNDONE);
    returned
        .store()
        .read(|c| {
            for record in records {
                assert!(denial::is_denied(c, &record.install_id, 1)?);
                assert!(!denial::is_denied(c, &record.install_id, 2)?);
            }
            Ok(())
        })
        .unwrap();
    vault.expect(request(&from_b[2].0), Ok(ack()));
    returned.drain_secret_revocations().unwrap();
    returned.drain_secret_revocations().unwrap();
    vault.assert_done();
}

#[test]
fn exchange_retries_a_replacement_only_retirement_across_restart_and_new_preparation() {
    let original = Disk::new("retry-original");
    let vault = Arc::new(Vault::default());
    let rt = original.runtime(&vault, 1_000);
    let copied_id = seed_keyed(rt.store(), "copied-keys");
    let replacement = Disk::backup(rt.store(), "retry-replacement");
    // An ordinary queued removal for the copied id is independent of the
    // incoming denial-only evidence and is still pending when backed up.
    rt.enqueue_secret_install_cleanup("copied-keys", 1).unwrap();
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE outbox SET retry_at=?1 WHERE kind='secret.revoke_flow_grants'",
                [UNDONE + 50_000],
            )?;
            Ok(())
        })
        .unwrap();
    let unrelated_id = seed_keyed(rt.store(), "same-flow");
    let Admission::Admitted { run_id } = rt
        .admit_trigger("same-flow", "local-live", JsonText::null())
        .unwrap()
    else {
        panic!("expected a live run under the unrelated id");
    };
    drop(rt);

    replacement.prepare(PLACEMENT, ReleaseChoice::KeepAllOff);
    let outgoing = replacement.runtime(&vault, PLACED + 2);
    assert!(outgoing.uninstall_flow("copied-keys").unwrap());
    let replacement_id = seed_keyed(outgoing.store(), "same-flow");
    assert_ne!(replacement_id, unrelated_id);
    outgoing
        .store()
        .write(|tx| secret_revocation::retire_approved(tx, "same-flow", PLACED + 2))
        .unwrap();
    drop(outgoing);

    let handoff = replacement.capture(PLACEMENT, UNDONE);
    original.apply("retry", PLACEMENT, UNDONE, &handoff);
    let returned = original.runtime(&vault, UNDONE);
    returned
        .store()
        .read(|c| {
            assert!(denial::is_denied(c, &copied_id, 1)?);
            assert!(denial::is_denied(c, &replacement_id, 1)?);
            assert!(!denial::is_denied(c, &unrelated_id, 1)?);
            assert!(!denial::is_run_denied(c, &run_id)?);
            assert!(crate::run_readers::retirement_busy(c, "same-flow", 1)?);
            assert!(!c.query_row(
                "SELECT EXISTS(SELECT 1 FROM local_install_ids WHERE install_id=?1)",
                [&replacement_id],
                |r| r.get::<_, bool>(0),
            )?);
            Ok(())
        })
        .unwrap();

    vault.expect(
        request(&replacement_id),
        Err(WireError::TimedOut("synthetic timeout".into())),
    );
    returned.drain_secret_revocations().unwrap();
    vault.assert_done();
    drop(returned);
    let now = UNDONE + 10_000;
    let restarted = original.runtime(&vault, now);

    let donor = Disk::backup(restarted.store(), "after-undo-donor");
    let next = Inputs {
        restored_at_ms: now,
        read_at_ms: now + 1,
        ..B
    };
    donor.prepare(next, ReleaseChoice::KeepAllOff);
    let donated = donor.runtime(&vault, now + 2);
    donated.drain_secret_revocations().unwrap();
    assert!(donor.capture(next, now + 2).effects.removals().is_empty());
    drop(donated);

    vault.expect(request(&replacement_id), Ok(ack()));
    restarted.drain_secret_revocations().unwrap();
    restarted.drain_secret_revocations().unwrap();
    vault.assert_done();

    restarted.config().clock.set(UNDONE + 50_000);
    vault.expect(request(&copied_id), Ok(ack()));
    restarted.drain_secret_revocations().unwrap();
    vault.assert_done();
}
