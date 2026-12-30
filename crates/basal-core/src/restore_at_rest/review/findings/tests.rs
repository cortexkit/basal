use super::*;
use crate::clock::Clock;
use crate::restore_at_rest::{
    Inputs,
    interrupted::tests::Fixture,
    prepare,
    review::{
        PageError,
        candidates::tests::{INPUTS, advance_cutoff, approve_own, read_snapshot, read_writer},
    },
    stopped::tests::{add_flow, one_shot, schedule},
};
use crate::{Store, ids};

fn prepared(this_computer: bool) -> Fixture {
    let fixture = Fixture::new("findings-join");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "eligible", "own", None, false);
            add_flow(tx, "ineligible", "own", None, false);
            approve_own(tx, "eligible")
        })
        .unwrap();
    prepare(
        store,
        Inputs {
            this_computer,
            ..INPUTS
        },
    )
    .unwrap();
    fixture
}

#[test]
fn fresh_home_is_required_even_on_the_original_computer() {
    use crate::restore_at_rest::review::{Checks, Recompute, read_store, recompute};
    use basal_host::transport::{Transport, WireError};
    use serde_json::{Value, json};
    use std::result::Result;
    use std::time::{Duration, Instant};

    struct Registry(u64, bool);
    impl Transport for Registry {
        fn catalog(&self) -> Result<Value, WireError> {
            panic!("catalog")
        }
        fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
            panic!("unbounded")
        }
        fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("tool")
        }
        fn management_with_timeout(
            &self,
            module: &str,
            op: &str,
            params: Value,
            _: Duration,
        ) -> Result<Value, WireError> {
            assert_eq!((module, op), ("entorhinal", "agent.where_many"));
            assert_eq!(params, json!({"agentIds":["agent-a"]}));
            Ok(
                json!({"agents":[{"agent_id":"agent-a","known":true,"stale":self.1,"status":"held_here","epoch":self.0}]}),
            )
        }
    }
    let fixture = prepared(true);
    let store = fixture.store();
    store.set_clock(Clock::manual(75_000));
    let snapshot = read_store(store).unwrap().unwrap();
    let gather = |epoch, stale| {
        snapshot.gather(
            &Registry(epoch, stale),
            Instant::now() + Duration::from_secs(30),
            |_| Checks {
                facts_digest: [1; 32],
                permission: Permission::Cleared,
                key_confirmed: false,
                replacement: Replacement::NotRequired,
            },
        )
    };
    let Join::Review(first) = snapshot.join(&gather(1, false)).unwrap() else {
        panic!("fresh")
    };
    assert_eq!(first.row("eligible").unwrap()["would_resume"], true);
    let Join::Review(stale) = snapshot.join(&gather(1, true)).unwrap() else {
        panic!("stale")
    };
    assert!(stale.would_resume().is_empty());
    for changed in [gather(1, true), gather(2, false)] {
        assert!(matches!(
            store
                .write(|tx| recompute(store, tx, first.review_id(), &changed))
                .unwrap(),
            Recompute::Stale
        ));
    }
}

fn candidates(store: &Store) -> Candidates {
    read_snapshot(store).unwrap().unwrap()
}

fn findings(candidates: &Candidates) -> Vec<Finding> {
    candidates
        .rows
        .iter()
        .map(|row| Finding {
            flow_id: row.flow_id.clone(),
            candidate_digest: row.digest,
            facts_digest: [1; 32],
            permission: Permission::Cleared,
            key_confirmed: false,
            replacement: Replacement::Cleared,
        })
        .collect()
}

fn review(candidates: &Candidates, findings: &[Finding]) -> Review {
    let joined = join(candidates, findings).unwrap();
    match joined {
        Join::Review(review) => review,
        Join::Rejected(reason) => panic!("expected review, got {reason:?}"),
    }
}

fn rejected(joined: Join, expected: Rejection) {
    match joined {
        Join::Rejected(reason) => assert_eq!(reason, expected),
        Join::Review(_) => panic!("expected rejection, got a review"),
    }
}

#[test]
fn rejects_omission_extra_duplicate_substitution_and_mismatched_digest() {
    let fixture = prepared(false);
    let store = fixture.store();
    store
        .write(|tx| {
            let candidates = read_writer(store, tx)?.unwrap();
            let exact = findings(&candidates);
            assert_eq!(exact[1].flow_id, "ineligible");
            rejected(join(&candidates, &exact[..1])?, Rejection::InvalidSet);

            let mut extra = exact.clone();
            extra.push(Finding {
                flow_id: "not-held".into(),
                ..exact[0].clone()
            });
            rejected(join(&candidates, &extra)?, Rejection::InvalidSet);
            rejected(
                join(&candidates, &[exact[0].clone(), exact[0].clone()])?,
                Rejection::InvalidSet,
            );
            rejected(join(&candidates, &extra[1..])?, Rejection::InvalidSet);

            let mut swapped = exact.clone();
            swapped[0].candidate_digest = exact[1].candidate_digest;
            swapped[1].candidate_digest = exact[0].candidate_digest;
            rejected(join(&candidates, &swapped)?, Rejection::DigestMismatch);
            Ok(())
        })
        .unwrap();
}

#[test]
fn findings_can_only_narrow_and_both_checks_must_clear_when_pending() {
    let fixture = prepared(false);
    let snapshot = candidates(fixture.store());
    assert!(snapshot.binding.summary.replacement_checks_pending);
    assert!(snapshot.rows[0].locally_eligible);
    assert!(!snapshot.rows[1].locally_eligible);
    let mut supplied = findings(&snapshot);
    let full = review(&snapshot, &supplied);
    assert_eq!(full.status()["restore"]["count"], 1);
    assert_eq!(full.row("eligible").unwrap()["would_resume"], true);
    assert_eq!(full.row("ineligible").unwrap()["would_resume"], false);
    assert!(full.row("not-held").is_none());

    for (permission, replacement) in [
        (Permission::Cleared, Replacement::Unavailable),
        (Permission::Cleared, Replacement::Refused),
        (Permission::Refused, Replacement::Cleared),
        (Permission::Unavailable, Replacement::Unavailable),
    ] {
        for finding in &mut supplied {
            finding.permission = permission;
            finding.replacement = replacement;
        }
        assert_eq!(review(&snapshot, &supplied).status()["restore"]["count"], 0);
    }

    supplied[1].replacement = Replacement::NotRequired;
    rejected(
        join(&snapshot, &supplied).unwrap(),
        Rejection::ReplacementRequired,
    );

    let same_computer = prepared(true);
    let snapshot = candidates(same_computer.store());
    assert!(!snapshot.binding.summary.replacement_checks_pending);
    let mut supplied = findings(&snapshot);
    for finding in &mut supplied {
        finding.replacement = Replacement::NotRequired;
    }
    assert_eq!(review(&snapshot, &supplied).status()["restore"]["count"], 1);
}

#[test]
fn independent_changes_invalidate_an_old_review_even_when_a_row_stays_ineligible() {
    let fixture = prepared(false);
    let store = fixture.store();
    let snapshot = candidates(store);
    let mut supplied = findings(&snapshot);
    let original = review(&snapshot, &supplied);
    let run = &snapshot.binding.summary.run_id;

    supplied.reverse();
    let fresh = candidates(store);
    let repeated = review(&fresh, &supplied);
    assert_eq!(repeated.status(), original.status());
    assert_eq!(
        repeated.page(run, original.review_id(), 0),
        original.page(run, original.review_id(), 0),
    );

    for (facts, permission, replacement) in [
        ([2; 32], Permission::Cleared, Replacement::Cleared),
        ([1; 32], Permission::Refused, Replacement::Cleared),
        ([1; 32], Permission::Cleared, Replacement::Refused),
    ] {
        assert_eq!(supplied[0].flow_id, "ineligible");
        supplied[0].facts_digest = facts;
        supplied[0].permission = permission;
        supplied[0].replacement = replacement;
        let updated = review(&fresh, &supplied);
        assert_eq!(updated.would_resume(), original.would_resume());
        assert_ne!(updated.review_id(), original.review_id());
        assert_eq!(
            updated.page(run, original.review_id(), 0),
            Err(PageError::Stale)
        );
    }
}

#[test]
fn joined_evidence_digest_keeps_existing_tags_and_appends_folder_needed() {
    let domain = b"basal-restore-joined-evidence-v1\0";
    for (permission, permission_tag) in [
        (Permission::Cleared, 1),
        (Permission::Refused, 2),
        (Permission::Unavailable, 3),
    ] {
        for (replacement, replacement_tag) in [
            (Replacement::Cleared, 1),
            (Replacement::Refused, 2),
            (Replacement::Unavailable, 3),
            (Replacement::NotRequired, 4),
            (Replacement::FolderNeeded, 5),
        ] {
            let finding = Finding {
                flow_id: "not part of the digest".into(),
                candidate_digest: [42; 32],
                facts_digest: [9; 32],
                permission,
                replacement,
                key_confirmed: false,
            };
            let mut input = (domain.len() as u64).to_le_bytes().to_vec();
            input.extend(domain);
            for bytes in [
                &[42; 32][..],
                &[9; 32],
                &[permission_tag],
                &[replacement_tag],
            ] {
                input.push(1);
                input.extend((bytes.len() as u64).to_le_bytes());
                input.extend(bytes);
            }
            assert_eq!(finding.identity_digest(), *blake3::hash(&input).as_bytes());
        }
    }
}

#[test]
fn findings_cannot_cross_restores_with_the_same_held_rows() {
    let fixture = prepared(false);
    let store = fixture.store();
    let first = candidates(store);
    let old = findings(&first);
    prepare(
        store,
        Inputs {
            run_id: "second-restore",
            ..INPUTS
        },
    )
    .unwrap();
    let second = candidates(store);
    assert_eq!(
        first.binding.summary.held_flow_ids,
        second.binding.summary.held_flow_ids
    );
    assert!(first.rows.iter().zip(&second.rows).all(|(a, b)| {
        a.locally_eligible == b.locally_eligible && a.approved_version == b.approved_version
    }));
    rejected(join(&second, &old).unwrap(), Rejection::DigestMismatch);
    assert_eq!(
        review(&second, &findings(&second)).status()["restore"]["count"],
        1
    );
}

#[test]
fn joined_page_uses_the_bound_cutoff_and_debug_redacts_private_text() {
    const NOTE: &str = "join-private-note";
    const SCRIPT: &str = "// join-private-script\nreturn 1;";
    const SETTINGS: &str = "join-private-settings";
    const FLOW: &str = "join-private-flow-id";
    let fixture = Fixture::new("findings-page");
    let store = fixture.store();
    store
        .write(|tx| {
            add_flow(tx, "reminder", "template", None, false);
            tx.execute("UPDATE flows SET package='remind-at' WHERE flow_id='reminder'", [])?;
            tx.execute(
                "UPDATE template_instances SET params=json_object('at','1970-01-01T00:00:25Z','note',?1)
                 WHERE flow_id='reminder'",
                [NOTE],
            )?;
            schedule(tx, "reminder", &one_shot(25_000), Some(25_000), false);
            add_flow(tx, FLOW, "own", None, false);
            approve_own(tx, FLOW)?;
            tx.execute(
                "UPDATE installs SET script=?1,code_hash=?2 WHERE flow_id=?3",
                rusqlite::params![SCRIPT, ids::code_hash(SCRIPT, "{}").as_slice(), FLOW],
            )?;
            tx.execute("UPDATE flows SET params=?1 WHERE flow_id=?2", [SETTINGS, FLOW])?;
            Ok(())
        })
        .unwrap();
    prepare(store, INPUTS).unwrap();
    let before = candidates(store);
    let before_review = review(&before, &findings(&before));
    assert_eq!(before_review.status()["restore"]["missed"], 0);

    let clock = Clock::manual(25_000);
    store.set_clock(clock.clone());
    assert_eq!(advance_cutoff(store, &clock, 25_000), (true, Some(75_000)));
    let after = candidates(store);
    let mut supplied = findings(&after);
    let joined = join(&after, &supplied).unwrap();
    let Join::Review(projected) = &joined else {
        panic!("expected review");
    };
    let run = &after.binding.summary.run_id;
    let page = projected.page(run, projected.review_id(), 0).unwrap();
    assert_eq!(page["restore"]["missed"], 1);
    assert_eq!(page["reminders"][0]["note"], NOTE);
    assert_eq!(page["reminders"][0]["outcome"], "not_started");

    let debug = format!("{supplied:?} {joined:?}");
    for secret in [NOTE, "join-private-script", SETTINGS, FLOW] {
        assert!(!debug.contains(secret));
        supplied[0].flow_id = format!("unlisted-{secret}");
        let refusal = join(&after, &supplied).unwrap();
        assert!(!format!("{refusal:?}").contains(secret));
        rejected(refusal, Rejection::InvalidSet);
    }
}
