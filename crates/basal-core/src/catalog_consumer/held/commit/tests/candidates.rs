use super::*;
use crate::catalog_consumer::held::SELECTED_ROWS_PASSES;
use crate::catalog_consumer::held::release::set::CatalogEvidenceEpoch;
use crate::restore_at_rest::catalog::HELD_MARKER_LOADS;
use crate::restore_at_rest::review::candidates::{Candidate, Candidates, Kind, read};
use crate::{CoreError, ids};

fn template_root(version: u32) -> Root {
    let mut template = root("template", version);
    let mut manifest: Value = serde_json::from_str(&template.manifest).unwrap();
    manifest["params"] = json!({});
    manifest["template"] = json!({"max_per_agent":10,"max_lifetime":"1d"});
    template.manifest = manifest.to_string();
    template
}

fn mixed_fixture() -> TestRuntime {
    let f = catalog_runtime();
    let rt = &f.rt;
    let roots =
        [root("copy", 1), template_root(1)].map(|root| rt.prepare_catalog_root(root).unwrap());
    assert!(matches!(
        rt.commit_catalog_generation(0, "backup", &roots, &[])
            .unwrap(),
        Commit::Applied { .. }
    ));
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,state,approved_version,created_at)
                 VALUES ('copy',?1,'example--copy','enabled',1,1),
                        ('ordinary',?1,NULL,'enabled',1,1),
                        ('template',?1,'example--template','enabled',1,1)",
                [AGENT],
            )?;
            tx.execute(
                "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,
                                            event_seq,serving_install_id,approved_via)
                 VALUES ('copy','example--copy',?1,'on',1,1,1,'copy-pin','catalog_install')",
                [AGENT],
            )?;
            tx.execute_batch(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,
                                                incarnation,current_version,seq)
                 VALUES ('template','{}','[]',75000,3,1,1);
                 INSERT INTO instance_install_ids VALUES ('template',1,'template-pin');",
            )?;
            tx.execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,
                                       installed_at,approval_ref,install_id)
                 VALUES ('ordinary',1,?1,'{}','return 1;',?2,'approved',1,'approved','own-pin')",
                params![ids::code_hash("return 1;", "{}").as_slice(), AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    prepare(rt.store(), INPUTS).unwrap();
    f
}

fn read_snapshot(store: &Store, epoch: CatalogEvidenceEpoch) -> Candidates {
    store
        .read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let before = tx.total_changes();
            let result = read(store, &tx, epoch)?;
            assert_eq!(tx.total_changes(), before);
            tx.commit()?;
            Ok(result.unwrap())
        })
        .unwrap()
}

fn current(store: &Store) -> Candidates {
    read_snapshot(store, store.capture_held_catalog_epoch())
}

fn assert_mixed(snapshot: &Candidates, copy: bool, template: bool) -> (&Candidate, &Candidate) {
    let [copy_row, ordinary, template_row] = snapshot.rows.as_slice() else {
        panic!("expected all three held flows");
    };
    for (row, flow_id, kind, expected) in [
        (copy_row, "copy", Kind::CatalogCopy, copy),
        (ordinary, "ordinary", Kind::Ordinary, true),
        (template_row, "template", Kind::CatalogTemplate, template),
    ] {
        assert_eq!(row.flow_id, flow_id);
        assert_eq!(row.kind, kind);
        assert_eq!(row.locally_eligible, expected, "{flow_id}");
    }
    assert!(ordinary.catalog.is_none());
    (copy_row, template_row)
}

#[test]
fn one_set_read_qualifies_both_catalog_kinds_only_with_current_confirmation() {
    let f = mixed_fixture();
    let rt = &f.rt;
    let store = rt.store();
    let roots = [root("copy", 1), template_root(1)];

    let snapshot = current(store);
    let (copy, template) = assert_mixed(&snapshot, false, false);
    for row in [copy, template] {
        let facts = row.catalog.as_ref().unwrap();
        assert!(facts.baseline.is_some());
        assert_eq!(facts.baseline, facts.pinned);
        assert!(facts.selected.is_none());
    }

    let active = reply("G", true, &roots);
    let (position, _) = apply(rt, "G", false, Vec::from(roots), false);
    assert_mixed(&current(store), false, false);
    save(store, &position, &GenerationEvidence::decode(&active));
    let (loads, passes) = (HELD_MARKER_LOADS.get(), SELECTED_ROWS_PASSES.get());
    let snapshot = current(store);
    assert_eq!(HELD_MARKER_LOADS.get() - loads, 1);
    assert_eq!(SELECTED_ROWS_PASSES.get() - passes, 1);
    let (copy, template) = assert_mixed(&snapshot, true, true);
    for row in [copy, template] {
        let facts = row.catalog.as_ref().unwrap();
        assert!(facts.qualified);
        assert_eq!(facts.baseline, facts.selected);
    }

    let old_epoch = store.capture_held_catalog_epoch();
    let mut partial = active.clone();
    partial["active"]["pinned_status"] =
        json!([{"name":"@example/copy","version":"1.0.0","state":"unknown"}]);
    save(store, &position, &GenerationEvidence::decode(&partial));
    assert_mixed(&current(store), false, true);
    assert_mixed(&read_snapshot(store, old_epoch), false, false);

    save(store, &position, &GenerationEvidence::decode(&active));
    exec(
        store,
        "UPDATE catalog_installs SET archive_sha256='mismatch' WHERE package='example--copy'",
    );
    let snapshot = current(store);
    let (copy, template) = assert_mixed(&snapshot, false, false);
    for row in [copy, template] {
        let facts = row.catalog.as_ref().unwrap();
        assert!(facts.baseline.is_some() && facts.selected.is_some());
        assert!(!facts.qualified);
    }
}

#[test]
fn damaged_catalog_evidence_leaves_ordinary_candidate_eligible() {
    let f = mixed_fixture();
    let rt = &f.rt;
    let store = rt.store();
    apply(
        rt,
        "G",
        true,
        vec![root("copy", 1), template_root(1)],
        false,
    );
    assert_mixed(&current(store), true, true);

    store
        .write(|tx| {
            let epoch = store.capture_held_catalog_epoch();
            for sql in [
                "DELETE FROM meta WHERE key='restore.catalog'",
                "UPDATE meta SET value='not JSON' WHERE key='restore.catalog'",
                "UPDATE meta SET value=json_set(value,'$.run_id','wrong-run')
                 WHERE key='restore.catalog'",
                "UPDATE catalog_generation SET committed='unreadable-progress'",
                "UPDATE catalog_generation SET committed=committed+1",
            ] {
                tx.execute_batch("SAVEPOINT damage")?;
                tx.execute_batch(sql)?;
                let snapshot = read(store, tx, epoch)?.unwrap();
                let (copy, template) = assert_mixed(&snapshot, false, false);
                for row in [copy, template] {
                    let facts = row.catalog.as_ref().unwrap();
                    assert!(
                        facts.baseline.is_none() && facts.selected.is_none(),
                        "{sql}"
                    );
                    assert!(facts.pinned.is_some());
                    assert!(!facts.denied && !facts.withdrawn && !facts.qualified);
                }
                tx.execute_batch("ROLLBACK TO damage; RELEASE damage")?;
            }
            for key in ["restore.at_rest", "restore.review_watermark"] {
                tx.execute_batch("SAVEPOINT damage")?;
                tx.execute("UPDATE meta SET value='not JSON' WHERE key=?1", [key])?;
                let loads = HELD_MARKER_LOADS.get();
                assert!(
                    matches!(read(store, tx, epoch), Err(CoreError::Corrupt(_))),
                    "{key}"
                );
                assert_eq!(HELD_MARKER_LOADS.get(), loads);
                tx.execute_batch("ROLLBACK TO damage; RELEASE damage")?;
            }

            tx.execute_batch("SAVEPOINT damage; DROP TABLE catalog_generation")?;
            assert!(matches!(read(store, tx, epoch), Err(CoreError::Store(_))));
            tx.execute_batch("ROLLBACK TO damage; RELEASE damage")?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn catalog_upgrade_keeps_held_template_end_and_cannot_replace_the_original_pin() {
    let f = mixed_fixture();
    let rt = &f.rt;
    let store = rt.store();
    let read_end_rows = || {
        store
            .read(|conn| {
                Ok((
                    rows(conn, "SELECT * FROM template_instances")?,
                    rows(
                        conn,
                        "SELECT value FROM meta WHERE key='restore.review_watermark'",
                    )?,
                ))
            })
            .unwrap()
    };
    let pristine_ends = read_end_rows();
    apply(
        rt,
        "G",
        true,
        vec![root("copy", 1), template_root(2)],
        false,
    );
    assert_eq!(read_end_rows(), pristine_ends);
    let snapshot = current(store);
    let (_, template) = assert_mixed(&snapshot, true, false);
    assert_eq!(template.approved_version, Some(1));
    assert_eq!(template.standing.approval.as_ref().unwrap().version, 1);
    let facts = template.catalog.as_ref().unwrap();
    assert_eq!(facts.baseline.as_ref().unwrap().version, 1);
    assert_eq!(facts.pinned.as_ref().unwrap().version, 1);
    assert_eq!(facts.selected.as_ref().unwrap().version, 2);

    // Even consistently repinning the flow cannot redefine the Catalog baseline.
    exec(
        store,
        "UPDATE flows SET approved_version=2 WHERE flow_id='template';
         UPDATE template_instances SET current_version=2 WHERE flow_id='template';
         INSERT INTO instance_install_ids VALUES ('template',2,'new-template-pin');",
    );
    prepare(
        store,
        Inputs {
            run_id: "second",
            ..INPUTS
        },
    )
    .unwrap();
    apply(
        rt,
        "H",
        true,
        vec![root("copy", 1), template_root(2)],
        false,
    );
    let snapshot = current(store);
    let (_, template) = assert_mixed(&snapshot, true, false);
    let approval = template.standing.approval.as_ref().unwrap();
    let current = template.standing.current.as_ref().unwrap();
    assert_eq!(current.version, approval.version);
    assert_eq!(current.hash, approval.payload_hash);
    assert!(!current.held && !current.revoked && current.install.is_some());
    assert!(!template.time.expired);
    let facts = template.catalog.as_ref().unwrap();
    assert_eq!(facts.baseline.as_ref().unwrap().version, 1);
    assert_eq!(facts.pinned.as_ref().unwrap().version, 2);
    assert_eq!(facts.pinned, facts.selected);
    assert!(!facts.qualified);
}
