use super::*;

fn audience_flow(id: &str, audience: Value) -> Flow {
    Flow {
        id: id.into(),
        version: 1,
        manifest: json!({"format":1,"id":id,"version":1,
            "purpose":"Exercise install policy without dispatching any host calls.",
            "explanation":"Watches the clock without reading or writing external data or waking anyone, to exercise the install policy.",
            "trigger":{"schedule":{"cron":"0 0 1 1 *"}},"audience":audience})
        .to_string(),
        script: "return 42;".into(),
    }
}

fn policy_approved(reply: &Value, persisted: &Value, agent: &str) -> bool {
    reply["state"] == "approved"
        && reply["approval"] == json!({"kind":"policy","rule":"self"})
        && reply["card_id"].is_null()
        && persisted["approval"] == reply["approval"]
        && persisted["owner"] == agent
        && reply["code_hash"]
            .as_str()
            .is_some_and(|hash| hash.len() == 64)
        && persisted["code_hash"] == reply["code_hash"]
        && persisted["cards"] == 0
}

fn pending_cards_empty(reply: &Value) -> bool {
    reply["records"].as_array().is_some_and(Vec::is_empty)
        && reply.get("continuation").is_none_or(Value::is_null)
}

pub(super) async fn run(rig: &Rig, agent: &Agent, tag: &str) -> Vec<Case> {
    let mut policy =
        Case::new("install ladder: agent self-install is approved by policy without a card");
    // The isolated daemon's default basal policy allows self-installs.
    let flow = audience_flow(
        &format!("rig-policy-self-{tag}"),
        json!({"kind":"agent","id":agent.id}),
    );
    let installed = rig.flow(agent, "install", install_params(&flow)).await;
    policy.record("install_request", install_params(&flow));
    policy.record("install_reply", evidence(&installed));
    let persisted = rig.basal.approved_install(&flow.id, flow.version);
    policy.check(
        "basal persists matching self-install provenance without filing a card",
        installed
            .as_ref()
            .ok()
            .zip(persisted.as_ref().ok().and_then(Option::as_ref))
            .is_some_and(|(r, p)| policy_approved(r, p, &agent.id)),
        json!({"reply":evidence(&installed),"basal":persisted}),
    );
    let pending = rig.client.operator("consent.list_pending", json!({})).await;
    policy.check(
        "cingulate successfully lists a complete empty pending-card page after the policy install",
        pending.as_ref().is_ok_and(pending_cards_empty),
        evidence(&pending),
    );
    let enabled = rig.wait_enabled(&flow).await;
    policy.check(
        "basal enables the self flow with recorded policy provenance",
        enabled
            .as_ref()
            .is_some_and(|v| v["approval"] == json!({"kind":"policy","rule":"self"})),
        json!(enabled),
    );
    let mut cases = vec![policy];
    for (kind, audience) in [
        ("workspace", json!({"kind":"workspace","id":"basal-rig"})),
        ("global", json!({"kind":"global"})),
    ] {
        let flow = audience_flow(&format!("rig-policy-{kind}-{tag}"), audience);
        let mut card = Case::new(&format!(
            "install ladder: {kind} install still raises a cingulate card"
        ));
        if install_with_route(
            rig,
            &mut card,
            &flow,
            InstallRoute::Operator,
            "approve",
            false,
        )
        .await
        .is_some()
        {
            let enabled = rig.wait_enabled(&flow).await;
            card.check(
                "basal enables the carded audience flow with card provenance",
                enabled
                    .as_ref()
                    .is_some_and(|v| v["approval"] == json!({"kind":"card"})),
                json!(enabled),
            );
        }
        cases.push(card);
    }
    cases
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_card_evidence_requires_a_complete_successful_list() {
        assert!(pending_cards_empty(&json!({"records":[]})));
        assert!(pending_cards_empty(
            &json!({"records":[],"continuation":null})
        ));
        for bad in [
            json!({}),
            json!({"records":null}),
            json!({"records":[],"continuation":"next"}),
            json!({"records":[{"elicitationId":"card"}]}),
        ] {
            assert!(!pending_cards_empty(&bad));
        }
    }

    #[test]
    fn policy_evidence_requires_matching_hash_provenance_and_no_card() {
        let hash = "a".repeat(64);
        let reply = json!({"state":"approved","code_hash":hash,"approval":{"kind":"policy","rule":"self"},"card_id":null});
        let basal = json!({"code_hash":hash,"approval":{"kind":"policy","rule":"self"},"owner":"agent","cards":0});
        assert!(policy_approved(&reply, &basal, "agent"));
        for (field, value) in [
            ("approval", json!({"kind":"card"})),
            ("owner", json!("other")),
            ("code_hash", json!("b".repeat(64))),
            ("cards", json!(1)),
        ] {
            let mut bad = basal.clone();
            bad[field] = value;
            assert!(!policy_approved(&reply, &bad, "agent"), "{field}");
        }
        for (field, value) in [
            ("state", json!("pending")),
            ("approval", json!({"kind":"card"})),
            ("card_id", json!("el_1")),
            ("code_hash", json!("")),
        ] {
            let mut bad = reply.clone();
            bad[field] = value;
            assert!(!policy_approved(&bad, &basal, "agent"), "{field}");
        }
    }
}
