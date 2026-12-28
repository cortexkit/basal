use super::*;
use crate::decisions::{Answered, CardState, REENABLE};
use basal_host::{DecisionAnswer, DecisionContext, DecisionKind, DecisionPath, DisabledReason};
use serde_json::json;

fn raise(rt: &Runtime, flow: &str, path: &DecisionPath, id: &str) -> DecisionAnswer {
    let card = rt
        .decisions_due()
        .unwrap()
        .into_iter()
        .find(|card| card.flow_id == flow && card.kind == DecisionKind::Reenable)
        .expect("the question must stand and be ready to raise");
    let context = card.context().unwrap();
    rt.select_decision_path(card.seq, path, true).unwrap();
    rt.decision_raised(card.seq, card.revision, id).unwrap();
    DecisionAnswer {
        grant_context: Some(context),
        elicitation_id: id.into(),
        choice: Some(REENABLE.into()),
        presence_verified: true,
        dedup_key: Some(card.dedup_key),
        flow_id: flow.into(),
        version: card.version,
        decision: card.kind,
        run_id: None,
        call_key: None,
    }
}

fn renew_watch(rt: &Runtime) -> String {
    rt.instantiate("watch-file", 1, "BASAL", &json!({}), "1h")
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn replacement_withdraws_standing_questions_but_later_questions_can_still_be_answered() {
    let folder = Folder::new("withdraw-questions");
    let store = Arc::new(folder.serving());
    let rt = start(store.clone(), NOW - 1);
    let interval = json!({"interval":"1h"});
    for (id, template) in [("limit", false), ("watch-file", true)] {
        let mut manifest = json!({"id":id,"version":1,"purpose":"Test replacement questions",
            "explanation":"Checks what happens to questions about turning a flow back on.",
            "trigger":{"schedule":interval}});
        if template {
            manifest["trigger"]["on_create"] = json!(true);
            manifest["params"] = json!({});
            manifest["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
        }
        crate::test_support::seed_stored_version(
            &rt,
            "return true;",
            &manifest.to_string(),
            template,
        )
        .unwrap();
    }
    store
        .write(|tx| {
            assert!(
                crate::install::disable(tx, "limit", &Actor::Runtime, "rate limit", NOW - 1)
                    .unwrap()
            );
            crate::decisions::record_auto_disable(
                tx,
                "limit",
                &DecisionContext::Reenable {
                    disabled_at_ms: NOW - 1,
                    disabled_reason: DisabledReason::RunLimitSaturated,
                    limit: 1,
                    window_ms: 60_000,
                    saturated_windows: 1,
                },
                NOW - 1,
            )
        })
        .unwrap();
    let watch = renew_watch(&rt);
    assert!(rt.uninstall_flow(&watch).unwrap());
    assert_eq!(renew_watch(&rt), watch);
    let limit_path = DecisionPath::Consent("cingulate".into());
    let watch_path = DecisionPath::Consent("approvals".into());
    let limit_answer = raise(&rt, "limit", &limit_path, "older-limit");
    let watch_answer = raise(&rt, &watch, &watch_path, "older-watch");
    assert!(matches!(
        limit_answer.grant_context,
        Some(DecisionContext::Reenable { .. })
    ));
    assert!(matches!(
        watch_answer.grant_context,
        Some(DecisionContext::ResumeRemoved { .. })
    ));
    let (limit_stop, watch_stop) = (flow_stop(&store, "limit"), flow_stop(&store, &watch));

    store.write(|tx| {
        for flow in ["limit", &watch] {
            crate::decisions::close_stale_reenable(tx, flow, NOW)?;
        }
        // These questions have their own lifetime and are not about resuming a flow.
        tx.execute(
            "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,
                                        run_id,position,call_key)
             VALUES ('grant','grant_lost','limit',1,1,'{}','open',1,'grant-run',NULL,NULL),
                    ('reconcile','reconcile','limit',1,1,'{}','open',1,'reconcile-run',0,'call')", [],
        )?;
        Ok(())
    }).unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM decision_cards WHERE kind='reenable' AND state='open'"
        ),
        2
    );
    assert!(rt.decision_withdrawals_on().unwrap().is_empty());
    drop(rt);
    apply(&store, Some(&decision("A", 10)), NOW, 1).unwrap();
    assert_eq!(flow_stop(&store, "limit"), limit_stop);
    assert_eq!(flow_stop(&store, &watch), watch_stop);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM decision_cards WHERE kind<>'reenable' AND state='open'"
        ),
        2
    );
    exec(
        &store,
        "DELETE FROM decision_cards WHERE dedup_key IN ('grant','reconcile')",
    );
    drop(store);

    let store = Arc::new(folder.serving());
    let rt = start(store.clone(), NOW + 1);
    let withdrawn = rt.decision_withdrawals_on().unwrap();
    assert_eq!(
        withdrawn,
        [
            (watch_path.clone(), "older-watch".into()),
            (limit_path.clone(), "older-limit".into())
        ]
    );
    for (path, old) in [(&limit_path, &limit_answer), (&watch_path, &watch_answer)] {
        assert_eq!(
            rt.answer_decision_on(path, old).unwrap(),
            Answered::AlreadyAnswered(CardState::Stale)
        );
    }
    assert_eq!(flow_stop(&store, "limit"), limit_stop);
    assert_eq!(flow_stop(&store, &watch), watch_stop);
    let owed = || {
        store
            .read(|conn| crate::templates::creation_missing(conn, &watch))
            .unwrap()
    };
    assert!(owed());

    assert!(rt.uninstall_flow(&watch).unwrap());
    assert_eq!(renew_watch(&rt), watch);
    let later = raise(&rt, &watch, &watch_path, "later-watch");
    assert_ne!(later.dedup_key, watch_answer.dedup_key);
    assert_eq!(
        rt.answer_decision_on(&watch_path, &watch_answer).unwrap(),
        Answered::AlreadyAnswered(CardState::Stale)
    );
    assert_eq!(
        rt.answer_decision_on(&watch_path, &later).unwrap(),
        Answered::Now(CardState::Applied)
    );
    assert_eq!(flow_stop(&store, &watch).unwrap().0, "operator:replacement");
    assert!(key(&store, &watch).unwrap().replacement);
    assert!(owed());
}
