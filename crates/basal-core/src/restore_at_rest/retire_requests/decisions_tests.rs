use std::sync::Arc;

use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
use basal_host::mock::MockHost;
use basal_host::{DecisionAnswer, DecisionContext, DecisionKind, DecisionPath, MockCatalog};
use rusqlite::{Transaction, params};
use serde_json::json;

use super::retire;
use crate::decisions::{self, Answered, CardState, DecisionRecord};
use crate::restore_at_rest::{
    Inputs,
    binding::{Evidence, load_binding},
    interrupted::tests::{Fixture, dump_entire_store},
    prepare,
    programs_tests::simulate_release,
    stopped::tests::run,
};
use crate::{Clock, Config, Durability, NoHooks, Runtime, Store, grant_loss, templates};

const NOW: i64 = 120_000;
const WATCH: &str = "watch-file";
const AGENT: &str = "agent-a";

fn watch_flow() -> String {
    templates::instance_id(WATCH, AGENT, &json!({"path":"/synthetic/watch"}))
}

fn lost_grant() -> FlowRefusal {
    let mut refusal = FlowRefusal::new(RefusalReason::ModuleGrantAbsent, "test-provider", "query");
    refusal.detail = Some(json!({"grant":"test-grant","grant_label":"Test grant"}));
    refusal
}

fn saturation() -> DecisionContext {
    DecisionContext::Reenable {
        disabled_at_ms: 5,
        disabled_reason: basal_host::DisabledReason::RunLimitSaturated,
        limit: 1,
        window_ms: 60_000,
        saturated_windows: 2,
    }
}

pub(super) fn seed(tx: &Transaction<'_>) -> crate::Result<()> {
    tx.execute_batch(
        "INSERT INTO flows(flow_id,owner,approved_version,created_at)
             VALUES ('lost','agent-a',1,1);
         INSERT INTO flows(flow_id,owner,approved_version,created_at,state,disabled_by,disabled_reason,disabled_at)
             VALUES ('limited','agent-a',1,1,'disabled','runtime','rate',5);
         INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,install_id)
             VALUES ('lost',1,zeroblob(32),'{}','return 1','agent-a','test-approval','approved',1,1,'grant-install');
         INSERT INTO rate_windows(flow_id,window_ms,window_start,runs,saturated)
             VALUES ('limited',60000,0,1,1);
         INSERT INTO revoked_install_ids(install_id) VALUES ('old-install');
         INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms)
             VALUES ('retired-agent','retired',3);
         INSERT INTO instance_generations VALUES ('watch-file','agent-a',2,'remove',NULL,'{}');
         INSERT INTO outbox(at,kind,flow_id,body) VALUES (6,'test.unrelated','lost','{}');",
    )?;
    run(tx, "lost", 2, "{}", "{}", false);
    assert!(grant_loss::record_staged(
        tx,
        "lost",
        "lost",
        &lost_grant(),
        4
    )?);
    decisions::record_auto_disable(tx, "limited", &saturation(), 5)?;

    let watch = watch_flow();
    tx.execute(
        "INSERT INTO flows(flow_id,owner,package,approved_version,created_at,state,disabled_by,disabled_reason,disabled_at)
         VALUES (?1,?2,?3,1,1,'disabled','operator:test',?4,5)",
        params![watch, AGENT, WATCH, templates::operator_stop::REASON],
    )?;
    tx.execute(
        "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,incarnation,current_version)
         VALUES (?1,'{\"path\":\"/synthetic/watch\"}','[]',4000000000000,2,1)",
        [&watch],
    )?;
    tx.execute_batch(
        "INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at)
             VALUES ('watch-file',1,'return 1','{}',zeroblob(32),1);
         INSERT INTO package_approvals(package,version,code_hash,state,install_id)
             VALUES ('watch-file',1,zeroblob(32),'approved','watch-package');",
    )?;
    tx.execute(
        "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES (?1,1,'watch-instance')",
        [&watch],
    )?;
    decisions::resume::request(tx, &watch, 5, true)?;
    assert!(decisions::resume::awaiting_resume(tx, &watch)?);

    tx.execute_batch(
        "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at)
             VALUES ('reconcile','reconcile','lost',1,'lost',1,'test-call',1,'{}','open',4);
         INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,choice,created_at,answered_at)
             VALUES ('prior','reenable','limited',1,0,'{}','declined','keep',1,3);
         UPDATE decision_cards SET consent_path='consent:approvals', elicitation_id='test-' || seq,
             revision=3, raised_revision=3;
         INSERT INTO decision_superseded_ids(card_seq,elicitation_id)
             SELECT seq,'older-grant-card' FROM decision_cards WHERE kind='grant_lost';
         INSERT INTO decision_withdrawals VALUES ('consent:approvals','old-withdrawal'),('consent:other','another-withdrawal');
         INSERT INTO decision_answer_cursors(consent_path,cursor,ack_pending) VALUES
             ('consent:approvals',42,1),('consent:other',6,0);
         INSERT INTO decision_cards(dedup_key,kind,flow_id,version,run_id,position,call_key,instance,card,state,created_at)
             VALUES ('unfiled','reconcile','lost',1,'lost',2,'another-call',1,'{}','open',4);",
    )?;
    Ok(())
}

fn copied_store(name: &str) -> (Fixture, Store) {
    let mut f = Fixture::new(name);
    f.store().write(seed).unwrap();
    let summary = prepare(
        f.store(),
        Inputs {
            run_id: "retire-decisions",
            this_computer: true,
            restored_at_ms: 10_000,
            read_at_ms: 20_000,
        },
    )
    .unwrap();
    assert!(summary.held_flow_ids.is_empty());
    drop(f.take_reopened());
    let store = Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap();
    store.set_clock(Clock::manual(NOW));
    (f, store)
}

fn retire_held(tx: &Transaction<'_>) -> crate::Result<()> {
    let Evidence::Held(binding) = load_binding(tx)? else {
        panic!("expected a held binding");
    };
    retire(tx, &binding)
}

pub(super) fn replay(card: &DecisionRecord, id: &str) -> DecisionAnswer {
    DecisionAnswer {
        grant_context: None,
        elicitation_id: id.into(),
        choice: Some(decisions::CHECK_NOW.into()),
        presence_verified: true,
        dedup_key: None,
        flow_id: card.flow_id.clone(),
        version: card.version,
        decision: card.kind,
        run_id: None,
        call_key: None,
    }
}

#[test]
fn restored_home_wait_rejects_an_inconsistent_resume_yes_before_settlement() {
    let f = Fixture::new("restored-home-resume-yes");
    f.store()
        .write(|tx| {
            seed(tx)?;
            let watch = watch_flow();
            let card = decisions::open_cards(tx)?
                .into_iter()
                .find(|c| c.flow_id == watch)
                .unwrap();
            let mut yes = replay(&card, card.elicitation_id.as_deref().unwrap());
            yes.choice = Some(decisions::REENABLE.into());
            yes.grant_context = Some(card.context()?);
            // Release normally retires the card and detaches its provider before the
            // wait can be seen. Pair them here to exercise the answer-side guard.
            tx.execute(
                "INSERT INTO meta(key,value) VALUES (?1,'fixture')",
                [format!("restore.home.wait:{AGENT}")],
            )?;
            let path = DecisionPath::Consent("approvals".into());
            assert_eq!(
                decisions::answer_on(tx, &path, &yes, NOW)?,
                (Answered::NoSuchCard, None)
            );
            assert!(crate::install::is_disabled(tx, &watch)?);
            assert_eq!(decisions::find(tx, &path, &yes)?, Some(card));
            Ok(())
        })
        .unwrap();
}

#[test]
fn retires_decision_transport_without_changing_history_or_applying_old_answers() {
    let (_f, store) = copied_store("retire-decision-transport");
    let before = dump_entire_store(&store);
    let mut expected = store.read(decisions::all).unwrap();
    assert_eq!(expected.len(), 6);
    let grant = expected
        .iter()
        .find(|c| c.kind == DecisionKind::GrantLost)
        .unwrap();
    let id = replay(grant, grant.elicitation_id.as_deref().unwrap());
    let mut superseded = replay(grant, "older-grant-card");
    superseded.grant_context = Some(grant.context().unwrap());
    let mut key = replay(grant, "lost-reply");
    key.dedup_key = Some(grant.dedup_key.clone());
    let denied = expected
        .iter()
        .find(|c| c.state == CardState::Declined)
        .unwrap();
    let prior = replay(denied, denied.elicitation_id.as_deref().unwrap());
    let path = DecisionPath::Consent("approvals".into());

    // Each replay can identify a card before the path is detached. For the
    // superseded id the provider's echoed grant subject finds the same card.
    store
        .read(|conn| {
            for (answer, seq) in [
                (&id, grant.seq),
                (&superseded, grant.seq),
                (&key, grant.seq),
                (&prior, denied.seq),
            ] {
                assert_eq!(decisions::find(conn, &path, answer)?.unwrap().seq, seq);
            }
            Ok(())
        })
        .unwrap();
    for card in &mut expected {
        card.consent_path = None;
        if card.state == CardState::Open {
            card.state = CardState::Stale;
            assert_eq!(card.choice, None);
        }
    }

    // The writer must be able to roll back the card updates and both queue deletions together.
    let failed = store.write(|tx| {
        retire_held(tx)?;
        assert_eq!(decisions::all(tx)?, expected);
        for table in ["decision_withdrawals", "decision_answer_cursors"] {
            let count: i64 =
                tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
            assert_eq!(count, 0, "{table}");
        }
        Err::<(), _>(crate::CoreError::Invalid("synthetic rollback".into()))
    });
    assert!(
        matches!(failed, Err(crate::CoreError::Invalid(message)) if message == "synthetic rollback")
    );
    assert_eq!(dump_entire_store(&store), before);

    store.write(retire_held).unwrap();
    let after = dump_entire_store(&store);
    for ((table, original), (after_table, current)) in before.iter().zip(&after) {
        assert_eq!(table, after_table);
        match table.as_str() {
            "decision_cards" => (),
            "decision_withdrawals" | "decision_answer_cursors" => {
                assert_eq!(original.len(), 2, "{table}");
                assert!(current.is_empty(), "{table}");
            }
            _ => assert_eq!(original, current, "{table}"),
        }
    }
    assert_eq!(store.read(decisions::all).unwrap(), expected);
    store
        .read(|conn| {
            for card in &expected {
                let at: i64 = conn.query_row(
                    "SELECT answered_at FROM decision_cards WHERE seq=?1",
                    [card.seq],
                    |r| r.get(0),
                )?;
                match card.state {
                    CardState::Declined => {
                        assert_eq!(card.choice.as_deref(), Some(decisions::KEEP));
                        assert_eq!(at, 3);
                    }
                    _ => assert_eq!(at, NOW),
                }
            }
            Ok(())
        })
        .unwrap();
    store
        .write(|tx| {
            for answer in [&id, &superseded, &key, &prior] {
                assert_eq!(
                    decisions::answer_on(tx, &path, answer, NOW)?,
                    (Answered::NoSuchCard, None)
                );
            }
            let changes = tx.total_changes();
            retire_held(tx)?;
            assert_eq!(tx.total_changes(), changes);
            Ok(())
        })
        .unwrap();
    assert_eq!(dump_entire_store(&store), after);
}

#[test]
fn polling_does_not_replace_a_pruned_card_but_new_requests_still_ask() {
    let (f, store) = copied_store("retire-decision-polling");
    store.write(retire_held).unwrap();
    let cards = store.read(decisions::all).unwrap();
    let old_grant = cards
        .iter()
        .find(|c| c.kind == DecisionKind::GrantLost)
        .unwrap();
    simulate_release(&store);
    drop(store);

    let rt = Runtime::new(
        Arc::new(Store::open_serving(f.root().join("core.db"), Durability::throwaway()).unwrap()),
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(NOW),
            ..Config::default()
        },
    )
    .unwrap();
    assert!(rt.decisions_due().unwrap().is_empty());

    // Retention can eventually remove the closed question without removing the loss.
    rt.store()
        .write(|tx| {
            assert_eq!(
                tx.execute(
                    "DELETE FROM decision_cards WHERE seq=?1 AND state='stale'",
                    [old_grant.seq]
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    let losses = rt.grant_losses().unwrap();
    assert_eq!(losses.len(), 1);
    assert_eq!(losses[0].state, "polling");
    assert_eq!(losses[0].failures, 0);
    assert_eq!(rt.poll_lost_grants().unwrap(), 1);
    let polled = rt.grant_losses().unwrap();
    assert_eq!(polled[0].failures, 1);
    assert_eq!(polled[0].state, "polling");
    assert_eq!(polled[0].revision, losses[0].revision);
    assert!(!rt.flow("lost").unwrap().unwrap().enabled);
    assert_eq!(
        rt.decision_cards().unwrap(),
        cards
            .iter()
            .filter(|c| c.seq != old_grant.seq)
            .cloned()
            .collect::<Vec<_>>()
    );

    let watch = watch_flow();
    rt.store()
        .write(|tx| {
            decisions::resume::request(tx, &watch, NOW, false)?;
            assert!(!decisions::resume::awaiting_resume(tx, &watch)?);
            assert!(grant_loss::record_staged(
                tx,
                "lost",
                "lost",
                &lost_grant(),
                NOW
            )?);
            decisions::record_auto_disable(tx, "limited", &saturation(), NOW)?;
            decisions::resume::request(tx, &watch, NOW, true)?;
            assert!(decisions::resume::awaiting_resume(tx, &watch)?);
            let open = decisions::open_cards(tx)?;
            assert_eq!(open.len(), 3);
            for card in &open {
                let old = cards
                    .iter()
                    .find(|c| {
                        c.kind == card.kind
                            && c.flow_id == card.flow_id
                            && c.state == CardState::Stale
                    })
                    .unwrap();
                assert_ne!(old.seq, card.seq);
                assert_eq!(card.instance, old.instance + 1);
                assert_eq!(card.consent_path, None);
                assert_eq!(card.elicitation_id, None);
                if card.kind == DecisionKind::GrantLost {
                    assert_eq!(old.dedup_key, card.dedup_key);
                } else {
                    assert_ne!(old.dedup_key, card.dedup_key);
                }
            }
            Ok(())
        })
        .unwrap();
}
