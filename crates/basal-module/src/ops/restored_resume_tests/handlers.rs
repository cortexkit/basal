use basal_host::consent::{InstallAnswer, InstallChoice};

use super::*;

pub(super) fn enable(module: &Module, caller: &Caller) -> OpResult {
    module.handle(caller, "flow.enable", json!({"flow_id":FLOW}))
}

pub(super) fn overview(module: &Module, params: Value) -> Value {
    module
        .handle(&Caller::OperatorApp, "flow.overview", params)
        .unwrap()
}

pub(super) fn details(module: &Module) -> Value {
    module
        .handle(
            &Caller::OperatorApp,
            "flow.details",
            json!({"flow_id":FLOW}),
        )
        .unwrap()
}

fn saved_row(module: &Module, cause: Option<&str>, actions: &[&str]) {
    let rows = [
        overview(module, json!({}))["flows"][0].clone(),
        details(module),
    ];
    for row in rows {
        assert_saved_row(
            &row,
            cause,
            actions,
            &json!({"by":"owner","reason":"pause for the report"}),
        );
    }
}

pub(super) fn assert_saved_row(
    row: &Value,
    cause: Option<&str>,
    actions: &[&str],
    disabled: &Value,
) {
    assert_eq!(row["flow_id"], FLOW);
    assert_eq!(row["title"], "Saved report");
    assert_eq!(row["version"], 1);
    assert_eq!(row["state"], "disabled");
    assert_eq!(&row["disabled"], disabled);
    assert_eq!(row["allowed_actions"], json!(actions));
    assert_eq!(row["causes"][0]["code"].as_str(), cause);
    for absent in ["approval", "projected", "update_pending"] {
        assert!(row.get(absent).is_none(), "{row}");
    }
}

pub(super) fn answer(rt: &basal_core::Runtime, request: &Value, id: &str, choice: InstallChoice) {
    assert!(apply_answer(rt, request, id, choice));
}

pub(super) fn apply_answer(
    rt: &basal_core::Runtime,
    request: &Value,
    id: &str,
    choice: InstallChoice,
) -> bool {
    let binding = &request["binding"];
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: id.into(),
        dedup_key: Some(request["dedup_key"].as_str().unwrap().into()),
        subject: FLOW.into(),
        version: 1,
        code_hash: request["flow_install"]["code_hash"]
            .as_str()
            .unwrap()
            .into(),
        binding: binding.clone(),
        attempt: binding["attempt"].as_u64().unwrap().try_into().unwrap(),
        choice,
        presence_verified: true,
    };
    rt.answer_install_on(&DecisionPath::Consent(PROVIDER.into()), &answer)
        .unwrap()
}

#[test]
fn restored_resume_handler_distinguishes_uncertain_confirmed_and_terminal() {
    let (module, dir, _, _, provider) = restored_fixture("restored-handler-delivery", false, true);
    saved_row(&module, None, &["resume", "uninstall"]);
    *provider.replies.lock().unwrap() = [
        Err(WireError::Unknown("receipt lost".into())),
        Ok("provider-1".into()),
        Ok("provider-2".into()),
        Err(WireError::Refused {
            code: "invalid_request".into(),
            message: "refused".into(),
        }),
    ]
    .into();
    for caller in [Caller::Operator, Caller::OperatorApp] {
        let error = enable(&module, &caller).unwrap_err();
        assert_eq!(error.code, "approval_delivery_unknown");
        assert_eq!(
            error.message,
            "The automation is still paused. Check Approvals before trying again."
        );
        assert_eq!(
            error.detail.unwrap(),
            json!({"causes":[{"code":"waiting_for_card","group":"wait","started":"unknown"}]})
        );
    }
    assert_eq!(provider.sends.lock().unwrap().len(), 1);
    saved_row(&module, None, &["resume", "uninstall"]);
    provider.read.store(true, Ordering::SeqCst);
    for caller in [Caller::OperatorApp, Caller::Operator] {
        let error = enable(&module, &caller).unwrap_err();
        assert_eq!(error.code, "waiting_for_card");
        assert_eq!(
            error.message,
            "The automation is still paused. Open Approvals to review it."
        );
        assert_eq!(
            error.detail.unwrap(),
            json!({"causes":[{"code":"waiting_for_card","group":"wait"}],"card_filed":true,"elicitation_id":"provider-1"})
        );
    }
    saved_row(&module, Some("waiting_for_card"), &["uninstall"]);
    let sends = provider.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0], sends[1]);
    answer(&module.rt, &sends[1], "provider-1", InstallChoice::Declined);
    saved_row(&module, Some("approval_declined"), &["resume", "uninstall"]);
    assert_eq!(
        enable(&module, &Caller::Operator).unwrap_err().code,
        "waiting_for_card"
    );
    let next = provider.sends.lock().unwrap()[2].clone();
    assert_ne!(
        sends[1]["binding"]["install_id"],
        next["binding"]["install_id"]
    );
    answer(&module.rt, &next, "provider-2", InstallChoice::Expired);
    saved_row(&module, Some("approval_expired"), &["resume", "uninstall"]);
    let error = enable(&module, &Caller::Operator).unwrap_err();
    assert_eq!(error.code, "consent_refused");
    assert!(error.detail.is_none());
    saved_row(&module, None, &["resume", "uninstall"]);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_handler_reports_keys_without_an_approval_claim() {
    let (module, dir, _, _, provider) = restored_fixture("restored-handler-keys", true, true);
    provider.locked.store(true, Ordering::SeqCst);
    let error = enable(&module, &Caller::Operator).unwrap_err();
    assert_eq!(error.code, "consent_unavailable");
    assert_eq!(error.detail, Some(json!({"retryable":true})));
    assert!(provider.sends.lock().unwrap().is_empty());
    saved_row(&module, None, &["resume", "uninstall"]);
    provider.locked.store(false, Ordering::SeqCst);
    provider
        .replies
        .lock()
        .unwrap()
        .push_back(Ok("provider-keys".into()));
    assert_eq!(
        enable(&module, &Caller::Operator).unwrap_err().code,
        "waiting_for_card"
    );
    let prepared = provider.prepared.lock().unwrap();
    assert_ne!(prepared[0]["install_id"], prepared[1]["install_id"]);
    drop(prepared);
    let sent = provider.sends.lock().unwrap()[0].clone();
    answer(&module.rt, &sent, "provider-keys", InstallChoice::Approved);
    let error = enable(&module, &Caller::OperatorApp).unwrap_err();
    assert_eq!(error.code, "waiting_for_key");
    assert_eq!(
        error.message,
        "The automation is still paused. It needs a saved key."
    );
    assert_eq!(
        error.detail.unwrap(),
        json!({"causes":[{"code":"waiting_for_key","group":"wait"}]})
    );
    assert_eq!(provider.sends.lock().unwrap().len(), 1);
    saved_row(&module, Some("waiting_for_key"), &["uninstall"]);
    for row in [
        details(&module),
        overview(&module, json!({}))["flows"][0].clone(),
    ] {
        assert_eq!(row["waiting_on"], "keys");
        assert!(row.get("connect_needed").is_none());
    }
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_handler_reads_actual_state_when_answer_beats_the_receipt() {
    let (module, dir, saved, _, provider) = restored_fixture("restored-handler-race", false, true);
    let unauthorized = || {
        [
            Caller::Other("unknown route".into()),
            Caller::Local,
            Caller::Agent {
                agent_id: "elsewhere".into(),
                scope_ref: "scope-fixture".into(),
                scope_kind: subc_protocol::scope::ScopeKind::Head,
            },
        ]
        .map(|caller| {
            module
                .handle(
                    &caller,
                    "flow.install",
                    json!({"script":saved.script,"manifest":saved.manifest}),
                )
                .unwrap_err()
        })
    };
    let unauthorized_waiting = unauthorized();
    let codes = unauthorized_waiting
        .each_ref()
        .map(|error| error.code.as_str());
    assert_eq!(
        codes,
        [
            "not_permitted",
            "operator_attestation_required",
            "not_permitted"
        ]
    );
    for (provider_id, choice, state, changed) in [
        ("early-decline", InstallChoice::Declined, "disabled", false),
        ("early-approval", InstallChoice::Approved, "enabled", true),
    ] {
        let rt = module.rt.clone();
        *provider.during_send.lock().unwrap() = Some(Box::new(move |request| {
            answer(&rt, request, provider_id, choice);
        }));
        provider
            .replies
            .lock()
            .unwrap()
            .push_back(Err(WireError::Unknown("receipt lost".into())));
        assert_eq!(
            enable(&module, &Caller::Operator).unwrap(),
            json!({"flow_id":FLOW,"state":state,"changed":changed})
        );
    }
    assert_eq!(unauthorized(), unauthorized_waiting);
    module
        .handle(&Caller::Operator, "flow.disable", json!({"flow_id":FLOW}))
        .unwrap();
    assert_eq!(
        enable(&module, &Caller::Operator).unwrap(),
        json!({"flow_id":FLOW,"state":"enabled","changed":true})
    );
    assert_eq!(provider.sends.lock().unwrap().len(), 2);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_handler_pins_reads_and_refuses_non_operator_or_removed() {
    let (module, dir, saved, _, provider) = restored_fixture("restored-handler-reads", false, true);
    let agent = Caller::Agent {
        agent_id: "ALF".into(),
        scope_ref: "scope-fixture".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    };
    let op = |method, params| module.handle(&Caller::Operator, method, params);
    let id = || json!({"flow_id":FLOW});

    let mut later = saved.clone();
    let mut manifest: Value = serde_json::from_str(&later.manifest).unwrap();
    manifest["version"] = json!(2);
    manifest["title"] = json!("Later report");
    manifest["changes"] = json!("Change the report inputs.");
    later.manifest = manifest.to_string();
    module.rt.install(&later).unwrap();
    saved_row(&module, None, &["resume", "uninstall"]);
    let history = details(&module);
    assert_eq!(history["installs"][1]["state"], "approved");
    assert_eq!(history["installs"][1]["version"], 1);
    for method in ["flow.list", "flow.health"] {
        let reply = op(method, json!({})).unwrap();
        assert_eq!(reply["flows"][0]["state"], "unapproved");
        assert_eq!(reply["flows"][0]["approved_version"], Value::Null);
        assert_eq!(reply["flows"][0]["approval"], Value::Null);
    }
    assert_eq!(op("flow.display", id()).unwrap()["title"], "Saved report");
    assert_eq!(
        op("flow.display", json!({"flow_id":FLOW,"flow_version":2})).unwrap()["title"],
        "Later report"
    );
    assert_eq!(op("flow.dry_run", id()).unwrap()["version"], 1);
    assert_eq!(
        op(
            "flow.dry_run",
            json!({"flow_id":FLOW,"version":2,"mode":"live"})
        )
        .unwrap()["version"],
        2
    );
    for version in [Value::Null, json!(1)] {
        assert_eq!(
            op(
                "flow.dry_run",
                json!({"flow_id":FLOW,"version":version,"mode":"live"})
            )
            .unwrap_err()
            .code,
            "not_permitted"
        );
    }

    let install = |caller| {
        module.handle(
            caller,
            "flow.install",
            json!({"script":saved.script,"manifest":saved.manifest}),
        )
    };
    for error in [
        enable(&module, &agent).unwrap_err(),
        install(&agent).unwrap_err(),
        install(&Caller::Operator).unwrap_err(),
    ] {
        assert_eq!(error.code, "not_permitted");
        assert_eq!(
            error.message,
            "This automation was brought back from a backup made on another computer. Ask the person to press Resume under Automations."
        );
    }
    assert_eq!(
        enable(&module, &Caller::Local).unwrap_err().code,
        "operator_carrier_required"
    );
    assert_eq!(
        op("flow.enable", json!({"flow_id":FLOW,"version":2}))
            .unwrap_err()
            .code,
        "invalid_params"
    );
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta VALUES ('restore.home.wait:ALF','fixture')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let disabled = json!({
        "by":"owner",
        "reason":"Automations can't confirm that this Fonso lives on this computer, so this automation stays off.",
        "causes":[{"code":"restore_home_unconfirmed","group":"wait"}]
    });
    for row in [
        overview(&module, json!({}))["flows"][0].clone(),
        details(&module),
    ] {
        assert_saved_row(&row, None, &["uninstall"], &disabled);
    }
    let refusal = enable(&module, &Caller::OperatorApp).unwrap_err();
    assert_eq!(refusal.code, "restore_pending");
    assert_eq!(refusal.message, disabled["reason"].as_str().unwrap());
    assert_eq!(
        refusal.detail.unwrap()["causes"][0]["code"],
        "restore_home_unconfirmed"
    );
    op("flow.uninstall", id()).unwrap();
    assert_eq!(
        enable(&module, &Caller::Operator).unwrap_err().code,
        "flow_removed"
    );
    assert_eq!(
        install(&Caller::Operator).unwrap_err().message,
        STAYS_REMOVED_NOTE
    );
    assert!(
        overview(&module, json!({}))["flows"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let removed = overview(&module, json!({"only_removed":true}));
    assert_eq!(removed["removed_count"], 1);
    assert_eq!(removed["flows"][0]["state"], "removed");
    assert_eq!(removed["flows"][0]["allowed_actions"], json!([]));
    assert!(provider.sends.lock().unwrap().is_empty());
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_handler_names_a_wait_from_this_computer() {
    let (module, dir, saved, _, provider) =
        restored_fixture("restored-handler-own-origin", true, true);
    // Model a wait for a keyed automation from a backup of this computer.
    module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE restored_customs SET origin='own_computer' WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    let agent = Caller::Agent {
        agent_id: "ALF".into(),
        scope_ref: "scope-fixture".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    };
    let error = module
        .handle(
            &agent,
            "flow.install",
            json!({"script":saved.script,"manifest":saved.manifest}),
        )
        .unwrap_err();
    assert_eq!(error.code, "not_permitted");
    assert_eq!(
        error.message,
        "This automation was brought back from a backup. Ask the person to press Resume under Automations."
    );
    assert!(provider.sends.lock().unwrap().is_empty());

    *provider.replies.lock().unwrap() = [Ok("own-computer-card".into())].into();
    let error = enable(&module, &Caller::OperatorApp).unwrap_err();
    assert_eq!(error.code, "waiting_for_card");
    let sends = provider.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    let sent = &sends[0];
    assert_eq!(
        sent["warnings"][0],
        "Why you're asked: This automation was restored from a backup. It needs your approval again to use its saved key."
    );
    assert!(
        sent["capabilities"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| {
                row["label"] == "Uses secrets"
                    && row["value"] == "saved-key (credential key:report) for x.test"
            })
    );
    drop(sends);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_handler_agrees_with_both_views_while_the_owner_is_away() {
    let (module, dir, _, _, provider) = restored_fixture("restored-handler-owner", false, true);
    saved_row(&module, None, &["resume", "uninstall"]);
    for stop in [
        "INSERT INTO agent_move_holds VALUES ('ALF','frozen','moving',NULL,1)",
        "INSERT INTO agent_move_holds VALUES ('ALF','archived','saved','archive',1)",
        "INSERT INTO agent_move_holds VALUES ('ALF','moved','sent','other',1)",
        "INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms) VALUES('ALF','retired',1)",
    ] {
        let write = |sql: &str| {
            module
                .rt
                .store()
                .write(|tx| Ok(tx.execute_batch(sql)?))
                .unwrap()
        };
        write(stop);
        for row in [
            overview(&module, json!({}))["flows"][0].clone(),
            details(&module),
        ] {
            assert_eq!(row["flow_id"], FLOW);
            let actions = row["allowed_actions"].as_array().unwrap();
            assert!(!actions.contains(&json!("resume")), "{stop}: {row}");
        }
        assert!(enable(&module, &Caller::OperatorApp).is_err(), "{stop}");
        assert!(provider.sends.lock().unwrap().is_empty(), "{stop}");
        write("DELETE FROM agent_move_holds; DELETE FROM retired_agent_confirmations;");
        saved_row(&module, None, &["resume", "uninstall"]);
    }
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_resume_handler_retains_revocation_and_masks_older_copied_approval() {
    let (module, dir, saved, _, provider) =
        restored_fixture_with_pin("restored-handler-old-versions", false, true, 2);
    let op = |method, params| module.handle(&Caller::Operator, method, params);
    let status = |version| {
        op(
            "flow.install_status",
            json!({"flow_id":FLOW,"version":version}),
        )
        .unwrap()
    };
    let mut older: Value = serde_json::from_str(&saved.manifest).unwrap();
    older["version"] = json!(1);
    older.as_object_mut().unwrap().remove("changes");
    let old_text = serde_json::to_string_pretty(&older).unwrap();
    let install = |manifest| {
        op(
            "flow.install",
            json!({"script":saved.script,"manifest":manifest}),
        )
    };

    assert_eq!(status(None), status(Some(2)));
    assert_ne!(status(Some(1))["code_hash"], status(None)["code_hash"]);
    assert_eq!(status(Some(1))["state"], "pending");
    assert!(status(Some(1)).get("approval").is_none());
    assert_eq!(
        install(&old_text).unwrap_err().message,
        "This automation was brought back from a backup made on another computer. Ask the person to press Resume under Automations."
    );
    assert_eq!(
        op(
            "flow.dry_run",
            json!({"flow_id":FLOW,"version":1,"mode":"live"})
        )
        .unwrap_err()
        .code,
        "not_permitted"
    );
    assert_eq!(
        op("flow.dry_run", json!({"flow_id":FLOW,"version":1})).unwrap()["version"],
        1
    );

    module
        .rt
        .store()
        .write(|tx| basal_core::install::revoke(tx, FLOW, 2, "revoked in fixture", 1_000_001))
        .unwrap();
    assert_eq!(status(None)["state"], "revoked");
    assert!(status(None).get("approval").is_none());
    assert_eq!(
        enable(&module, &Caller::Operator).unwrap_err().code,
        "version_revoked"
    );
    assert_eq!(
        install(&saved.manifest).unwrap_err().code,
        "install_refused"
    );
    let row = &overview(&module, json!({}))["flows"][0];
    assert_eq!(row["state"], "pending_approval");
    assert_eq!(row["allowed_actions"], json!(["uninstall"]));
    assert!(row.get("causes").is_none());
    assert!(provider.sends.lock().unwrap().is_empty());
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
