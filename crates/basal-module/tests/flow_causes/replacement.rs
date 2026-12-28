use super::*;
use basal_core::replacement_decision::ReplacementDecision;

const REPLACEMENT_REASON: &str = "This automation paused because this computer was replaced.";

fn replacement_disabled() -> Value {
    json!({
        "by": "operator",
        "reason": REPLACEMENT_REASON,
        "causes": [{"code": "computer_replaced", "group": "settings"}],
    })
}

fn flow_row<'a>(answer: &'a Value, flow: &str) -> &'a Value {
    answer["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == flow)
        .unwrap_or_else(|| panic!("missing flow {flow}"))
}

#[test]
fn flow_causes_phone_replacement_vectors() {
    let f = setup("phone-causes-replacement");
    let store = f.module.rt.store();
    seed(&f, "ownerless", None, "operator");
    for flow in ["normal", "person-paused", "pending-move"] {
        seed(&f, flow, None, OWNER);
    }
    store.write(|tx| {
        tx.execute("UPDATE flows SET owner=NULL WHERE flow_id='ownerless'", [])?;
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:local',disabled_reason='Leave paused for now',disabled_at=?1 WHERE flow_id='person-paused'", [T0])?;
        tx.execute("UPDATE flows SET state='disabled',disabled_by='move',disabled_reason='moved_pending_approval',disabled_at=?1 WHERE flow_id='pending-move'", [T0])?;
        tx.execute(r#"INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since,checked_at,retry_at,last_check)
            VALUES ('pending-move',?1,'synthetic-cut',1,zeroblob(32),'{"state":"enabled"}',?2,?2,?3,'{"code":"not_checked"}')"#,
            params![OWNER, T0, T0 + 60_000])?;
        Ok(())
    }).unwrap();

    let decision =
        ReplacementDecision::from_registration(Some("synthetic-computer"), Some(10)).unwrap();
    store.apply_replacement(decision.as_ref(), T0).unwrap();

    // Model an arriving copy that carries the same disable labels but has no
    // local stop record. Those labels alone are not evidence of replacement.
    seed(&f, "fresh-arrival", None, OWNER);
    store.write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:replacement',disabled_reason='computer_replaced',disabled_at=?1 WHERE flow_id='fresh-arrival'", [T0])?;
        Ok(())
    }).unwrap();

    let overview = op(&f, "flow.overview", json!({}));
    assert!(flow_row(&overview, "ownerless")["owner"].is_null());
    assert_eq!(flow_row(&overview, "normal")["owner"], OWNER);
    for flow in ["ownerless", "normal"] {
        assert_eq!(
            flow_row(&overview, flow)["disabled"],
            replacement_disabled()
        );
    }
    assert_eq!(
        flow_row(&overview, "person-paused")["disabled"],
        json!({"by": "operator", "reason": "Leave paused for now"}),
    );
    let pending = &flow_row(&overview, "pending-move")["disabled"];
    assert_eq!(pending["by"], "move");
    assert_eq!(pending["code"], "not_checked");
    assert_eq!(
        pending["causes"],
        json!([{"code":"move_not_checked","group":"wait"}])
    );
    assert_eq!(
        flow_row(&overview, "fresh-arrival")["disabled"],
        json!({"by": "operator", "reason": "paused"}),
    );

    let list = op(&f, "flow.list", json!({}));
    for flow in [
        "ownerless",
        "normal",
        "person-paused",
        "pending-move",
        "fresh-arrival",
    ] {
        let disabled = &flow_row(&overview, flow)["disabled"];
        let detail = op(&f, "flow.details", json!({"flow_id": flow}));
        assert_eq!(&detail["disabled"], disabled, "{flow}");
        let listed = &flow_row(&list, flow)["disabled"];
        assert_eq!(listed["by"], disabled["by"], "{flow}");
        if flow == "pending-move" {
            assert!(
                listed["reason"]
                    .as_str()
                    .unwrap()
                    .starts_with("It came along when its Fonso moved here")
            );
        } else {
            assert_eq!(listed["reason"], disabled["reason"], "{flow}");
        }
        assert!(listed.get("causes").is_none(), "{flow}");
    }

    cause_samples::legacy_overview(&mut overview.clone());
    cause_samples::pin("phone-replacement.json", &overview);
}

#[test]
fn flow_causes_phone_replacement_needs_both_labels_and_local_fact() {
    let f = setup("phone-causes-replacement-facts");
    let store = f.module.rt.store();
    let donor = r#"{"replacement":false,"donor_pause":true,"at_ms":1}"#;
    let both = r#"{"replacement":true,"donor_pause":true,"at_ms":1}"#;
    for (flow, actor, reason, stop, expected) in [
        (
            "donor-only",
            "operator:replacement",
            "computer_replaced",
            donor,
            json!({"by": "operator", "reason": "paused"}),
        ),
        (
            "wrong-actor",
            "operator:local",
            "computer_replaced",
            both,
            json!({"by": "operator", "reason": "computer_replaced"}),
        ),
        (
            "wrong-reason",
            "operator:replacement",
            "paused",
            both,
            json!({"by": "operator", "reason": "paused"}),
        ),
        (
            "both-facts",
            "operator:replacement",
            "computer_replaced",
            both,
            replacement_disabled(),
        ),
        (
            "unreadable-key",
            "operator:replacement",
            "computer_replaced",
            "not JSON",
            replacement_disabled(),
        ),
    ] {
        seed(&f, flow, None, OWNER);
        store.write(|tx| {
            tx.execute("UPDATE flows SET state='disabled',disabled_by=?2,disabled_reason=?3,disabled_at=?4 WHERE flow_id=?1", params![flow, actor, reason, T0])?;
            tx.execute("INSERT INTO meta(key,value) VALUES (?1,?2)", params![format!("replacement_stop:{flow}"), stop])?;
            Ok(())
        }).unwrap();
        let detail = op(&f, "flow.details", json!({"flow_id": flow}));
        assert_eq!(detail["disabled"], expected, "{flow}");
    }
}
