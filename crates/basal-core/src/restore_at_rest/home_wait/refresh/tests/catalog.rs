use super::*;
use crate::{
    catalog_consumer::{Commit, RevokedPin, Root},
    ids, packages,
};

mod controls;

const PACKAGE: &str = "shared--updates";
const ITEM: &str = "@shared/updates";
const WAITING: &str = "a-waiting";
const INTENT: &str = "b-first-use";
const OTHER: &str = "z-other";
const ARCHIVE: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn root(version: u32) -> Root {
    Root {
        item_id: ITEM.into(),
        incarnation: "fixture".into(),
        catalog_semver: format!("{version}.0.0"),
        archive_sha256: ARCHIVE.into(),
        package: PACKAGE.into(),
        version,
        script: format!("return {version};"),
        manifest: json!({
            "id":PACKAGE,"version":version,"state_epoch":1,
            "purpose":"Test restored copies of a shared package.",
            "explanation":"A scheduled flow used by multiple agents.",
            "trigger":{"schedule":{"interval":"1h"}},"status":["$self"],
        })
        .to_string(),
    }
}

fn fixture(name: &str, installed: u32, pending: bool) -> (Fixture, Runtime) {
    let f = staged_with(name, &[WAITING], |tx| {
        tx.execute(
            "UPDATE catalog_generation SET committed=?1,acked=?1,committed_id='backup'",
            [installed],
        )?;
        for version in 1..=installed {
            let root = root(version);
            tx.execute(
                "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,
                    state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,1,'[]',?2,?8,?9,?10)",
                params![
                    root.package, version, root.item_id, root.incarnation,
                    ids::code_hash(&root.script, &root.manifest).as_slice(), root.script,
                    root.manifest, installed == version, root.catalog_semver, root.archive_sha256
                ],
            )?;
        }
        tx.execute(
            "UPDATE flows SET package=?2,approved_version=1,disabled_by='operator:restore' WHERE flow_id=?1",
            params![WAITING, PACKAGE],
        )?;
        add_copy(tx, WAITING)?;
        if pending {
            let flow = packages::instance_id(PACKAGE, INTENT);
            tx.execute(
                "INSERT INTO catalog_copies (flow_id,agent_id,package,intent,intent_seq,first_use_code)
                 VALUES (?1,?2,?3,'on',1,'connect_ref_required')",
                params![flow, INTENT, PACKAGE],
            )?;
            tx.execute(
                "INSERT INTO catalog_copy_cards(flow_id,version,attempt,card_id,origin,code_hash,
                   install_id,intent_seq,state,author,created_at,provider)
                 SELECT ?1,version,1,'copied-card','ensure',code_hash,'copied-key',1,'pending',?2,1,'cingulate'
                 FROM catalog_installs WHERE package=?3 AND installed=1",
                params![flow, INTENT, PACKAGE],
            )?;
        }
        Ok(())
    });
    commit_finish(&held_runtime(&f));
    let rt = open(&f, true);
    (f, rt)
}

fn add_copy(tx: &rusqlite::Transaction<'_>, owner: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO catalog_copies(flow_id,agent_id,package,intent,intent_seq,version,serving_install_id)
         VALUES (?1,?1,?2,'on',1,1,'original')",
        params![owner, PACKAGE],
    )?;
    Ok(())
}

fn replace(rt: &Runtime, version: u32, generation: &str) -> i64 {
    let entry = rt.prepare_catalog_root(root(version)).unwrap();
    let before = rt.catalog_progress().unwrap();
    assert!(matches!(
        rt.commit_catalog_generation(before.committed, generation, &[entry], &[])
            .unwrap(),
        Commit::Applied {
            reserved_cards: false,
            ..
        }
    ));
    before.committed + 1
}

// Package identity and the location of the owning agent are independent.
fn confirm_package(rt: &Runtime, version: u32) {
    use crate::catalog_consumer::{confirmation::ConfirmationWrite, held::GenerationEvidence};

    let position = rt.released_catalog_position().unwrap().unwrap();
    assert!(position.awaiting_local_check());
    let entry = root(version);
    let reply = json!({
        "generation":42,"ready":[],"locked":[{"name":ITEM,"incarnation":entry.incarnation}],
        "active":{"generation_id":position.progress().committed_id.as_deref().unwrap_or("backup"),
            "state":"active","consumers":["basal"],
            "closure":[{"name":ITEM,"version":entry.catalog_semver,"kind":"flow",
                "root":true,"incarnation":entry.incarnation,"archive_sha256":ARCHIVE,
                "manifest_sha256":"verified-by-transport"}]}
    });
    let read = GenerationEvidence::decode(&reply);
    assert!(
        rt.record_released_catalog_denials(&position, &read)
            .unwrap()
    );
    let [candidate] = rt
        .catalog_confirmation_candidates(&position, &read)
        .unwrap()
        .unwrap()
        .try_into()
        .ok()
        .unwrap();
    let prepared = rt.prepare_catalog_confirmation(candidate, entry).unwrap();
    assert_eq!(
        rt.commit_catalog_confirmation(prepared).unwrap(),
        ConfirmationWrite::Confirmed {
            reserved_cards: false
        }
    );
    assert_eq!(rt.catalog_progress().unwrap(), *position.progress());
}

fn serving(rt: &Runtime, owner: &str) -> (u32, u32, String, Option<String>) {
    rt.store()
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT c.version,f.approved_version,f.state,f.disabled_by
                 FROM catalog_copies c JOIN flows f USING(flow_id) WHERE c.agent_id=?1",
                [owner],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })
        .unwrap()
}

fn off(version: u32) -> (u32, u32, String, Option<String>) {
    (
        version,
        version,
        "disabled".into(),
        Some("operator:restore".into()),
    )
}

fn count(rt: &Runtime, sql: &str) -> i64 {
    rt.store()
        .read(|conn| Ok(conn.query_row(sql, [], |row| row.get(0))?))
        .unwrap()
}

#[test]
fn a_deferred_update_waits_for_both_checks_in_either_order() {
    for package_first in [true, false] {
        let (_f, rt) = fixture("both-catalog-and-home", 1, false);
        let here = || {
            run_page(
                &rt,
                &answering(&[WAITING], json!({"agents":[claim(WAITING, 1)]})),
                1,
                false,
            );
        };
        replace(&rt, 2, "replacement");
        let changes =
            "SELECT count(*) FROM outbox WHERE flow_id='a-waiting' AND kind='flow_copy_changed.v1'";
        assert_eq!(serving(&rt, WAITING), off(1));
        if package_first {
            confirm_package(&rt, 2);
        } else {
            here();
        }
        assert_eq!(serving(&rt, WAITING), off(1));
        assert_eq!(count(&rt, changes), 0);
        if package_first {
            here();
        } else {
            confirm_package(&rt, 2);
        }
        assert_eq!(serving(&rt, WAITING), off(2));
        // The Catalog installation covers this update without an approval card.
        assert_eq!(count(&rt, changes), 1);
        assert_eq!(count(&rt, "SELECT count(*) FROM catalog_copy_history"), 0);
        assert_eq!(count(&rt, "SELECT count(*) FROM catalog_copy_cards"), 0);
    }
}

#[test]
fn mixed_catalog_replacement_waits_for_home_but_commits_and_revokes() {
    let (f, rt) = fixture("refresh-mixed-catalog", 1, true);
    drop(rt);
    let rt = open_with_log(&f);
    confirm_package(&rt, 1);
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,approved_version,state,created_at)
                 VALUES (?1,?1,?2,1,'enabled',1)",
                params![OTHER, PACKAGE],
            )?;
            tx.execute(
                "INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,updated_at)
                 VALUES (?1,1,?2,'disabled',1,1)",
                params![WAITING, json!({"interval":"1h"}).to_string()],
            )?;
            add_copy(tx, OTHER)
        })
        .unwrap();
    assert_eq!(waits(&rt).len(), 2);

    let sequence = replace(&rt, 2, "replacement");
    let progress = rt.catalog_progress().unwrap();
    assert_eq!(progress.committed, sequence);
    assert_eq!(progress.acked, sequence - 1);
    rt.record_catalog_ack(sequence, "replacement").unwrap();
    assert_eq!(rt.catalog_progress().unwrap().acked, sequence);
    assert!(matches!(
        rt.commit_catalog_generation(sequence, "replacement", &[], &[])
            .unwrap(),
        Commit::Ignored
    ));
    assert_eq!(serving(&rt, WAITING), off(1));
    assert_eq!(serving(&rt, OTHER), (2, 2, "enabled".into(), None));
    controls::assert_deferred(&rt);
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE state='pending'"
        ),
        0
    );
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM catalog_copies WHERE first_use_code='connect_ref_required'"
        ),
        1
    );

    let mut away = claim(WAITING, 1);
    away["status"] = json!("held_elsewhere");
    let writes = rt.store().write_transactions_for_test();
    let wake_count = wakes(&rt);
    run_page(
        &rt,
        &answering(
            &[WAITING, INTENT],
            json!({"agents":[away, claim(INTENT, 1)]}),
        ),
        1,
        true,
    );
    // The later owner is not held up by the first owner, and asks about the
    // actual replacement rather than reviving the copied request.
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE state='pending' AND version=2 AND origin='replacement'"
        ),
        1
    );
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE card_id='copied-card' AND state='refused' AND provider IS NULL"
        ),
        1
    );
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wake_count.load(Ordering::SeqCst), 1);

    let old_schedule = "SELECT count(*) FROM schedules WHERE flow_id='a-waiting' AND version=1";
    assert_eq!(count(&rt, old_schedule), 1);
    assert!(
        rt.revoke_catalog_pins(
            sequence,
            "replacement",
            &[RevokedPin {
                item_id: ITEM,
                catalog_semver: "1.0.0",
                archive_sha256: ARCHIVE,
            }]
        )
        .unwrap()
    );
    let denied = "SELECT count(*) FROM catalog_installs WHERE version=1 AND revoked_at IS NOT NULL";
    assert_eq!(count(&rt, denied), 1);
    assert_eq!(count(&rt, old_schedule), 0);
    let writes = rt.store().write_transactions_for_test();
    let wakes = wake_count.load(Ordering::SeqCst);
    assert_eq!(serving(&rt, WAITING), off(1));
    run_page(
        &rt,
        &answering(&[WAITING], json!({"agents":[away]})),
        0,
        true,
    );
    assert_eq!(rt.store().write_transactions_for_test(), writes);
    assert_eq!(wake_count.load(Ordering::SeqCst), wakes);

    run_page(
        &rt,
        &answering(&[WAITING], json!({"agents":[claim(WAITING, 2)]})),
        1,
        false,
    );
    assert_eq!(serving(&rt, WAITING), off(2));
    controls::assert_still_off(&rt);
    assert_eq!(count(&rt, denied), 1);
    assert_eq!(count(&rt, old_schedule), 0);
    assert_eq!(rt.catalog_progress().unwrap().committed, sequence);
    assert_eq!(rt.catalog_progress().unwrap().acked, sequence);
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM outbox WHERE flow_id='a-waiting' AND kind='flow_copy_changed.v1'"
        ),
        1
    );
    run_page(&rt, &Script(no_reads), 0, false);
    assert_eq!(rt.store().write_transactions_for_test(), writes + 1);
    assert_eq!(wake_count.load(Ordering::SeqCst), wakes + 1);
}

#[test]
fn catalog_catch_up_does_not_reopen_copied_work_on_same_version_reissue() {
    let (_f, rt) = fixture("refresh-copied-catalog", 2, true);
    confirm_package(&rt, 2);
    let sequence = replace(&rt, 2, "same-version-reissue");
    rt.record_catalog_ack(sequence, "same-version-reissue")
        .unwrap();
    run_page(
        &rt,
        &answering(
            &[WAITING, INTENT],
            json!({"agents":[claim(WAITING, 1),claim(INTENT, 1)]}),
        ),
        2,
        false,
    );

    assert_eq!(serving(&rt, WAITING), off(1));
    assert_eq!(count(&rt, "SELECT count(*) FROM catalog_copy_history"), 0);
    assert_eq!(count(&rt, "SELECT count(*) FROM catalog_copy_cards"), 1);
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM catalog_copy_cards WHERE card_id='copied-card' AND state='refused'"
        ),
        1
    );
    assert_eq!(
        count(&rt, "SELECT count(*) FROM schedules WHERE state='active'"),
        0
    );
}

#[test]
fn retry_requires_a_local_reservation_even_without_a_saved_request() {
    use crate::{catalog_copy_cards, packages::catalog_copies};

    let (f, rt) = fixture("refresh-local-reservation", 1, true);
    confirm_package(&rt, 1);
    rt.store()
        .write(|tx| {
            // A missing disposition does not prove the request was made here.
            tx.execute(
                "UPDATE catalog_copy_cards SET state='withdrawn',disposition=NULL",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    run_page(
        &rt,
        &answering(
            &[WAITING, INTENT],
            json!({"agents":[claim(WAITING, 1),claim(INTENT, 1)]}),
        ),
        2,
        false,
    );
    let attempts = "SELECT count(*) FROM catalog_copy_cards";
    assert_eq!(count(&rt, attempts), 1);
    let entry = root(1);
    rt.store()
        .write(|tx| {
            let card = catalog_copy_cards::reserve(
                tx,
                catalog_copy_cards::Reservation {
                    flow_id: &packages::instance_id(PACKAGE, INTENT),
                    agent: INTENT,
                    version: 1,
                    hash: &ids::code_hash(&entry.script, &entry.manifest),
                    intent_seq: 1,
                    origin: "ensure",
                    ensure_generation: None,
                    now: INPUTS.read_at_ms,
                },
            )?;
            assert_eq!(
                tx.execute(
                    "UPDATE catalog_copy_cards SET state='withdrawn'
                     WHERE card_id=?1 AND request IS NULL AND binding IS NULL",
                    [card],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(count(&rt, attempts), 2);
    drop(rt);
    let rt = open(&f, true);
    for _ in 0..2 {
        rt.store()
            .write(|tx| catalog_copies::ask_again(tx, Some(INTENT), INPUTS.read_at_ms))
            .unwrap();
        assert_eq!(count(&rt, attempts), 3);
        assert_eq!(rt.catalog_cards_to_file().unwrap().len(), 1);
    }
}

#[test]
fn catalog_catch_up_requires_both_home_confirmation_and_thaw() {
    let (_f, rt) = fixture("refresh-thaw-catalog", 1, false);
    confirm_package(&rt, 1);
    let schedule = &rt.config().schedule;
    let now = rt.config().clock.now_ms();
    let freeze = |cut| {
        rt.store()
            .write(|tx| {
                agent_move::freeze(tx, WAITING, cut, now)?.unwrap();
                Ok(())
            })
            .unwrap()
    };
    let thaw = |cut| {
        rt.store()
            .write(|tx| agent_move::lift_with_schedule(tx, WAITING, cut, now, schedule))
            .unwrap()
    };

    freeze("before-confirmation");
    replace(&rt, 2, "replacement");
    thaw("before-confirmation");
    assert_eq!(serving(&rt, WAITING), off(1));
    assert_eq!(waits(&rt).len(), 1);

    freeze("during-confirmation");
    run_page(
        &rt,
        &answering(&[WAITING], json!({"agents":[claim(WAITING, 1)]})),
        1,
        false,
    );
    assert_eq!(serving(&rt, WAITING), off(1));
    thaw("during-confirmation");
    assert_eq!(serving(&rt, WAITING), off(2));
    assert_eq!(
        count(
            &rt,
            "SELECT count(*) FROM outbox WHERE flow_id='a-waiting' AND kind='flow_copy_changed.v1'"
        ),
        1
    );
}
