use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use super::super::{fixtures as installs, open};
use crate::codemode::store::{insert_run, running_runs};
use crate::restore_at_rest::retire_requests::{closed_runs_tests, decisions_tests};
use crate::restore_at_rest::{
    Inputs,
    binding::{Evidence, load_binding},
    catalog::{Confirmation, Marker, PackageIdentity, Selection},
    interrupted::tests::{Fixture, new_program},
    prepare,
    stopped::tests::add_flow,
};
use crate::{Result, Store, cards, packages};

pub(super) const RESTART_AGENT: &str = "restart-agent";
pub(super) const FIRST_USE_PACKAGE: &str = "catalog-prepared";
pub(super) const LOCAL_PROGRAM: &str = "local-post-restore-program";

pub(super) fn copied(this_computer: bool, with_review: bool) -> (Fixture, Store) {
    let mut f = Fixture::new("combined-request-retirement");
    f.store().write(|tx| {
        closed_runs_tests::seed(tx)?;
        decisions_tests::seed(tx)?;
        installs::seed(tx)?;
        seed_catalog_cases(tx)?;
        if with_review {
            add_flow(tx, "timed-review-flow", "template", None, false);
            tx.execute("UPDATE template_instances SET expires_at=500000 WHERE flow_id='timed-review-flow'", [])?;
        }
        assert!(insert_run(tx, &new_program("copied-program", 1), None)?);
        Ok(())
    }).unwrap();
    let summary = prepare(
        f.store(),
        Inputs {
            run_id: "combined-request-retirement",
            this_computer,
            restored_at_ms: 10_000,
            read_at_ms: 20_000,
        },
    )
    .unwrap();
    assert_eq!(summary.this_computer, this_computer);
    assert_eq!(summary.replacement_checks_pending, !this_computer);
    assert_eq!(summary.restored_programs_count, 1);
    if with_review {
        assert_eq!(summary.held_flow_ids, ["timed-review-flow"]);
    } else {
        assert!(summary.held_flow_ids.is_empty());
    }
    drop(f.take_reopened());
    let store = open(&f);
    store.write(|tx| {
        confirm_catalog(tx)?;
        assert!(insert_run(tx, &new_program(LOCAL_PROGRAM, 30_000), None)?);
        tx.execute("INSERT INTO outbox(at,kind,flow_id,body) VALUES (30000,'test.local_program_wake','', '{}')", [])?;
        Ok(())
    }).unwrap();
    assert_eq!(store.read(running_runs).unwrap(), [LOCAL_PROGRAM]);
    (f, store)
}

fn seed_catalog_cases(tx: &Transaction<'_>) -> Result<()> {
    // A status grant naming an agent explicitly needs approval for the copy.
    // A grant limited to the copy's owner would let Catalog install approval
    // serve the update directly.
    tx.execute_batch(
        "UPDATE catalog_copies SET serving_had_statements=1 WHERE flow_id='copy-keys';
         UPDATE catalog_copies SET declined_card_id=NULL,declined_generation=NULL WHERE flow_id='copy-declined';
         UPDATE catalog_installs SET manifest=json_object(
           'id',package,'version',version,'state_epoch',state_epoch,'purpose','Test restored copies.',
           'explanation','A synthetic Catalog flow for restore testing.',
           'status',json_array('synthetic-status-target'),
           'trigger',json_object('schedule',json_object('interval','1h')));",
    )?;

    // The saved statements make this expired card eligible for another request
    // at startup.
    let flow = packages::instance_id(FIRST_USE_PACKAGE, RESTART_AGENT);
    let card = format!(
        "{}:a{}",
        cards::card_id(&flow, installs::VERSION, &[0; 32]),
        installs::ATTEMPT
    );
    tx.execute(
        "UPDATE catalog_copies SET flow_id=?1,agent_id=?2 WHERE flow_id='copy-prepared'",
        params![flow, RESTART_AGENT],
    )?;
    tx.execute(
        "UPDATE catalog_copy_cards SET flow_id=?1,card_id=?2,author=?3,state='expired',had_statements=1,
                                       ensure_generation=1,decided_at=3 WHERE flow_id='copy-prepared'",
        params![flow, card, RESTART_AGENT],
    )?;
    tx.execute(
        "INSERT INTO catalog_ensure_generations VALUES (?1,?2,1,'ensure',?3)",
        params![
            FIRST_USE_PACKAGE,
            RESTART_AGENT,
            saved_first_use_reply(&flow, &card).to_string()
        ],
    )?;
    Ok(())
}

pub(super) fn saved_first_use_reply(flow: &str, card: &str) -> Value {
    json!({"flow_id":flow, "card_id":card, "generation":1, "seq":0, "state":"pending"})
}

fn confirm_catalog(tx: &Transaction<'_>) -> Result<()> {
    let Evidence::Held(binding) = load_binding(tx)? else {
        panic!("expected a held binding")
    };
    let mut marker = Marker::load_held(tx, &binding)?;
    let identity = PackageIdentity {
        package: "catalog-filed".into(),
        item_id: "catalog-filed".into(),
        version: 3,
        catalog_semver: Some("3.0.0".into()),
        incarnation: "incarnation".into(),
        code_hash: [0; 32],
        archive_sha256: Some("test-archive".into()),
    };
    let packages = BTreeMap::from([(identity.package.clone(), identity)]);
    tx.execute_batch(
        "UPDATE catalog_generation SET committed=2,committed_id='confirmed-generation';
         UPDATE catalog_installs SET installed=0 WHERE package IN ('catalog-filed','catalog-keys');
         INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,state_epoch,
                                      op_kinds,generation,installed,catalog_semver,archive_sha256)
         SELECT package,3,code_hash,json_set(manifest,'$.version',3),script,item_id,incarnation,state_epoch,
                op_kinds,2,1,'3.0.0','test-archive'
         FROM catalog_installs WHERE package IN ('catalog-filed','catalog-keys') AND version=2;",
    )?;
    marker.selection = Some(Selection {
        id: "confirmed-generation".into(),
        sequence: 2,
        packages: packages.clone(),
        pending_withdrawals: BTreeSet::new(),
    });
    marker.confirmation = Some(Confirmation {
        id: "confirmed-generation".into(),
        sequence: 2,
        packages,
    });
    marker.save(tx)?;
    assert_eq!(Marker::load_held(tx, &binding)?, marker);
    Ok(())
}
