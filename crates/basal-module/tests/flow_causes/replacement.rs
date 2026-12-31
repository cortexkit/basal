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
fn flow_causes_backup_restore_and_person_stops_are_distinct() {
    let f = setup("phone-causes-restore");
    for flow in ["backup", "person"] {
        seed(&f, flow, None, OWNER);
    }
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:restore',disabled_reason='restored',disabled_at=?1 WHERE flow_id='backup'", [T0])?;
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:local',disabled_reason='Leave paused for now',disabled_at=?1 WHERE flow_id='person'", [T0])?;
        Ok(())
    }).unwrap();
    let reason = "This automation was brought back from a backup and stays off until it's resumed.";
    let overview = op(&f, "flow.overview", json!({}));
    for (flow, by, why, code) in [
        ("backup", "restore", reason, Some("restored")),
        ("person", "operator", "Leave paused for now", None),
    ] {
        let disabled = &flow_row(&overview, flow)["disabled"];
        assert_eq!(disabled["by"], by);
        assert_eq!(disabled["reason"], why);
        assert_eq!(disabled.get("code").and_then(Value::as_str), code);
        assert_eq!(
            op(&f, "flow.details", json!({"flow_id":flow}))["disabled"],
            *disabled
        );
        for method in ["flow.list", "flow.health"] {
            let reply = op(&f, method, json!({}));
            let listed = &flow_row(&reply, flow)["disabled"];
            assert_eq!(listed["by"], by);
            assert_eq!(listed["reason"], why);
            assert_eq!(listed.get("code").and_then(Value::as_str), code);
        }
    }
}

#[test]
fn flow_health_names_a_confirmed_computer_replacement_pause() {
    let f = setup("flow-health-replacement");
    seed(&f, "replacement", None, OWNER);
    let decision =
        ReplacementDecision::from_registration(Some("synthetic-computer"), Some(10)).unwrap();
    f.module
        .rt
        .store()
        .apply_replacement(decision.as_ref(), T0)
        .unwrap();

    for method in ["flow.health", "flow.list"] {
        let reply = op(&f, method, json!({"flow_ids":["replacement"]}));
        let disabled = &flow_row(&reply, "replacement")["disabled"];
        assert_eq!(disabled["by"], "operator");
        assert_eq!(disabled["reason"], REPLACEMENT_REASON);
    }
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

#[test]
fn flow_causes_residence_vectors() {
    use basal_core::agent_move::residence;
    use basal_host::residence::{Location, LocationFacts};

    let f = setup("phone-causes-residence");
    let rt = &f.module.rt;
    for (flow, owner) in [
        ("returned", OWNER),
        ("another-computer", TARGET),
        ("archived", OTHER),
        ("person-paused", TARGET),
    ] {
        seed(&f, flow, None, owner);
    }
    rt.store().write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:local',disabled_reason='Leave paused for now',disabled_at=?1 WHERE flow_id='person-paused'", [T0])?;
        Ok(())
    }).unwrap();
    let apply = |owner: &str, location, holder: Option<&str>| {
        let facts = LocationFacts {
            location,
            holder: holder.map(str::to_owned),
            cut_id: None,
            moving: false,
        };
        rt.store()
            .write(|tx| {
                residence::apply(
                    tx,
                    owner,
                    &residence::snapshot(tx, owner)?,
                    &facts,
                    false,
                    T0,
                    &rt.config().schedule,
                )
            })
            .unwrap();
    };
    apply(OWNER, Location::Elsewhere(2), Some("Pine"));
    apply(OWNER, Location::Here(3), None);
    apply(TARGET, Location::Elsewhere(2), None);
    apply(OTHER, Location::Archived("synthetic-archive".into()), None);

    let unknown = op(&f, "flow.overview", json!({}));
    assert_eq!(
        flow_row(&unknown, "another-computer")["disabled"]["reason"],
        "This Fonso is on another computer."
    );
    let unknown_refusal = f
        .module
        .handle(
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":"another-computer"}),
        )
        .unwrap_err();
    assert!(unknown_refusal.detail.unwrap().get("holder_box").is_none());
    let other_box = "synthetic-computer-box-id";
    apply(TARGET, Location::Elsewhere(2), Some(other_box));
    let refusal = f
        .module
        .handle(
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":"another-computer"}),
        )
        .unwrap_err();
    assert_eq!(refusal.code, "agent_moved");
    assert!(!refusal.message.contains(other_box));
    assert_eq!(refusal.detail.unwrap()["holder_box"], other_box);
    let overview = op(&f, "flow.overview", json!({}));
    let expected = json!({
        "by": "operator",
        "reason": "This Fonso was on another computer and came back without the newer data. This automation may already have run there. Resume it if it should run here.",
        "causes": [{"code": "returned_without_data", "group": "settings"}],
    });
    assert_eq!(flow_row(&overview, "returned")["disabled"], expected);
    for (flow, sentence, state) in [
        (
            "another-computer",
            "This Fonso is on another computer.",
            "enabled",
        ),
        (
            "person-paused",
            "This Fonso is on another computer.",
            "disabled",
        ),
        ("archived", "This Fonso is archived.", "enabled"),
    ] {
        let row = flow_row(&overview, flow);
        assert_eq!(row["disabled"]["reason"], sentence);
        assert_eq!(row["state"], state);
        assert_eq!(row["allowed_actions"], json!(["uninstall"]));
    }
    let details = op(&f, "flow.details", json!({"flow_id":"returned"}));
    assert_eq!(details["disabled"], expected);
    let held_details = op(&f, "flow.details", json!({"flow_id":"person-paused"}));
    assert_eq!(
        held_details["disabled"],
        flow_row(&overview, "person-paused")["disabled"]
    );
    let list = op(&f, "flow.list", json!({}));
    let stated = &flow_row(&list, "returned")["disabled"];
    for key in ["by", "reason", "causes"] {
        assert_eq!(stated[key], expected[key]);
    }
    for flow in ["another-computer", "person-paused", "archived"] {
        assert_eq!(
            flow_row(&list, flow)["disabled"]["reason"],
            flow_row(&overview, flow)["disabled"]["reason"]
        );
    }
    let owner = f
        .module
        .handle(&agent(OWNER), "flow.enable", json!({"flow_id":"returned"}))
        .unwrap_err();
    assert_eq!(owner.code, "not_permitted");
    assert!(owner.message.contains("operator:"));
    for page in [&overview, &details, &held_details, &list] {
        assert!(!page.to_string().contains(other_box));
    }
    cause_samples::legacy_overview(&mut overview.clone());
    cause_samples::legacy_overview(&mut unknown.clone());
    cause_samples::legacy_details(&mut details.clone());
    cause_samples::legacy_details(&mut held_details.clone());
    cause_samples::legacy_overview(&mut list.clone());
    cause_samples::pin(
        "phone-residence.json",
        &json!({
            "unknown_holder": flow_row(&unknown, "another-computer"),
            "overview": overview,
            "details": details,
            "held_details": held_details,
            "list": list,
        }),
    );
}
