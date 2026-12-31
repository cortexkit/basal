use super::*;
use basal_core::agent_move::waiting::{self, Due};

const PHONE_LEGACY: &str = "phone-extra-legacy.json";

#[test]
fn flow_causes_phone_sample_checksums() {
    let dir = cause_samples::dir();
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| !matches!(name.as_str(), "README.md" | "SHA256SUMS"))
        .collect();
    names.sort();
    let actual: String = names
        .iter()
        .map(|name| {
            format!(
                "{:x}  {name}\n",
                Sha256::digest(std::fs::read(dir.join(name)).unwrap())
            )
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        actual
    );
}

#[test]
fn flow_causes_phone_preflight_read_fails_before_a_change() {
    let f = setup("phone-causes-preflight");
    seed(&f, "flow-preflight", None, OWNER);
    f.module
        .rt
        .store()
        .write(|tx| Ok(tx.execute_batch("DROP VIEW agent_move_flow_agents")?))
        .unwrap();
    let params = json!({"flow_id":"flow-preflight"});
    let mut reply = refusal(&f, &Caller::OperatorApp, "flow.disable", params);
    assert_eq!(
        reply,
        json!({"error":{"code":"store_failure","message":"store: no such table: agent_move_flow_agents",
            "detail":{"causes":[{"code":"flow_read_failed","group":"other","started":"no"}]}}})
    );
    cause_samples::legacy_phone(&mut reply);
    assert_eq!(
        reply,
        json!({"error":{"code":"store_failure","message":"store: no such table: agent_move_flow_agents"}})
    );
    assert!(f.module.rt.flow("flow-preflight").unwrap().unwrap().enabled);
}

fn extra_vectors() -> BTreeMap<String, Value> {
    let mut replies = BTreeMap::new();
    let f = setup("phone-causes-states");
    for (id, actor, reason) in [
        ("rate", "runtime", "run_limit_saturated"),
        ("dispatch-rate", "runtime", "dispatch_limit_saturated"),
        ("grant", "basal", "grant_lost"),
        ("legacy-grant", "core", "grant_lost"),
        ("other-basal-stop", "basal", "other producer reason"),
        ("voluntary", "operator:operator", "grant_lost"),
        ("retired", "basal", "agent_retired"),
    ] {
        seed(&f, id, None, OWNER);
        f.module.rt.store().write(|tx| {
            tx.execute("UPDATE flows SET state='disabled',disabled_by=?2,disabled_reason=?3,disabled_at=?4 WHERE flow_id=?1",
                params![id,actor,reason,T0])?;
            Ok(())
        }).unwrap();
    }
    // Keep the stored reasons out of reach of the move worker, including while
    // the manual clock advances to finish the synthetic runs below.
    let retry_at = T0 + 60_000;
    // The old and new module rows share a legacy display label, but only the
    // new row has a valid module ID.
    for (id, reason, module_id) in [
        ("legacy-move", "not_ready", None),
        ("module-move", "not_ready", Some("synthetic-module")),
        ("invalid-module", "not_ready", Some("Unsafe\nlabel")),
        ("not-checked", "not_checked", None),
        ("install-failed", "cant_run_here", None),
        ("settings-invalid", "settings_dont_fit", None),
        ("version-mismatch", "other_code", None),
        ("package-missing", "package_missing", None),
        ("future-move", "future_reason", None),
        ("key-missing", "key_missing", None),
        ("card-ended", "card_ended", None),
    ] {
        seed(&f, id, None, OWNER);
        let mut last =
            json!({"code":reason,"module":"Synthetic module","detail":"synthetic private detail"});
        if let Some(module_id) = module_id {
            last["module_id"] = json!(module_id);
        }
        f.module.rt.store().write(|tx| {
            tx.execute("UPDATE flows SET state='disabled',disabled_by='move',disabled_reason='moved_pending_approval',disabled_at=?2 WHERE flow_id=?1", params![id,T0])?;
            tx.execute(r#"INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since,checked_at,retry_at,last_check)
                VALUES (?1,?2,'cut-synthetic',1,zeroblob(32),'{"state":"enabled"}',?3,?3,?4,?5)"#,
                params![id,OWNER,T0,retry_at,last.to_string()])?;
            let flow = json!([id]).to_string();
            let pending = waiting::list(tx, Some(&flow), T0)?;
            assert_eq!(pending.len(), 1, "{id} must be listed as waiting");
            assert_eq!(pending[0].due, Due::Never, "{id} must not be eligible for a new look");
            Ok(())
        }).unwrap();
    }
    for (id, state, ended) in [
        ("failed", "failed", Some(T0 + 1)),
        ("cancelled", "cancelled", Some(T0 + 2)),
        ("mismatch", "engine_mismatch", Some(T0 + 3)),
        ("success", "succeeded", Some(T0 + 4)),
        ("reconcile", "needs_reconcile", None),
    ] {
        seed(&f, id, None, OWNER);
        seed_run(
            &f,
            id,
            &format!("run-{id}"),
            1,
            state,
            ended,
            json!({"kind":"schedule"}),
            None,
        );
        replies.insert(
            format!("details-{id}"),
            op(&f, "flow.details", json!({"flow_id":id})),
        );
    }
    replies.insert("overview-states".into(), op(&f, "flow.overview", json!({})));
    let f = setup("phone-causes-refusals");
    seed(&f, "flow-held", None, OWNER);
    let app = &Caller::OperatorApp;
    for (name, method) in [
        ("moving", "flow.disable"),
        ("moved", "flow.enable"),
        ("archived", "flow.uninstall"),
    ] {
        let (kind, holder) = match name {
            "moving" => ("frozen", None),
            "moved" => ("moved", Some("synthetic-computer")),
            _ => ("archived", Some("synthetic-archive")),
        };
        f.module.rt.store().write(|tx| {
            tx.execute("INSERT OR REPLACE INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,?2,'synthetic-cut',?3,?4)",
                params![OWNER,kind,holder,T0])?;
            Ok(())
        }).unwrap();
        replies.insert(
            name.into(),
            refusal(&f, app, method, json!({"flow_id":"flow-held"})),
        );
    }
    let persona = |id: &str, on| json!({"package":"phone-persona","persona_id":id,"on":on});
    replies.insert(
        "unknown-persona".into(),
        refusal(&f, app, "flow.persona.switch", persona("unknown", false)),
    );
    // Without a copy, only the card sweep after the saved switch reads approvals.
    let _ = register_persona(&f, None);
    op(&f, "flow.persona.switch", persona("docs", false));
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("ALTER TABLE package_approvals RENAME TO synthetic_unreadable")?;
            Ok(())
        })
        .unwrap();
    replies.insert(
        "persona-after-change".into(),
        refusal(&f, app, "flow.persona.switch", persona("docs", true)),
    );
    assert!(
        f.module
            .rt
            .store()
            .read(|c| Ok(
                c.query_row("SELECT NOT EXISTS(SELECT 1 FROM persona_off)", [], |r| r
                    .get::<_, bool>(
                    0
                ))?
            ))
            .unwrap()
    );

    seed(&f, "flow-malformed-retirement", None, OTHER);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("ALTER TABLE synthetic_unreadable RENAME TO package_approvals")?;
            // The legacy refusal carries its retirement detail through verbatim.
            tx.execute(
                "UPDATE flows SET agent_retirement='42' WHERE flow_id='flow-malformed-retirement'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let params = json!({"flow_id":"flow-malformed-retirement"});
    assert_eq!(
        refusal(&f, app, "flow.enable", params.clone()),
        json!({"error":{"code":"agent_retired","message":"flow flow-malformed-retirement involves a retired agent","detail":42}})
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("ALTER TABLE installs RENAME TO synthetic_unreadable_installs")?;
            Ok(())
        })
        .unwrap();
    replies.insert(
        "non-object-detail".into(),
        refusal(&f, app, "flow.enable", params),
    );
    replies.insert(
        "read-failure".into(),
        refusal(&f, app, "flow.overview", json!({})),
    );
    replies
}

#[test]
fn flow_causes_phone_extra_vectors() {
    let mut answers = extra_vectors();
    let rows = answers["overview-states"]["flows"].as_array().unwrap();
    let row = |id| rows.iter().find(|row| row["flow_id"] == id).unwrap();
    for (id, code) in [
        ("rate", "rate_paused"),
        ("dispatch-rate", "rate_paused"),
        ("grant", "permission_lost"),
        ("legacy-grant", "permission_lost"),
        ("retired", "agent_retired"),
        ("legacy-move", "move_check_pending"),
        ("module-move", "module_not_running"),
        ("invalid-module", "move_check_pending"),
        ("not-checked", "move_not_checked"),
        ("install-failed", "move_install_failed"),
        ("settings-invalid", "move_settings_invalid"),
        ("version-mismatch", "move_version_mismatch"),
        ("package-missing", "move_package_missing"),
        ("future-move", "move_reason_unknown"),
        ("key-missing", "key_not_granted"),
        ("card-ended", "approval_expired"),
    ] {
        assert_eq!(row(id)["disabled"]["causes"][0]["code"], code, "{id}");
    }
    for id in ["voluntary", "other-basal-stop"] {
        assert!(row(id)["disabled"].get("causes").is_none());
    }
    assert_eq!(
        row("legacy-move")["disabled"]["reason"],
        row("module-move")["disabled"]["reason"]
    );
    assert_eq!(
        row("module-move")["disabled"]["causes"][0]["values"],
        json!({"module":{"id":"synthetic-module"}})
    );
    for (name, code, started) in [
        ("moving", "agent_moving", Some("no")),
        ("moved", "agent_moved", Some("no")),
        ("archived", "agent_archived", Some("no")),
        ("unknown-persona", "persona_unknown", Some("no")),
        (
            "persona-after-change",
            "flow_change_unknown",
            Some("unknown"),
        ),
        ("non-object-detail", "flow_change_unknown", Some("unknown")),
        ("read-failure", "flow_read_failed", None),
    ] {
        let cause = &answers[name]["error"]["detail"]["causes"][0];
        assert_eq!(cause["code"], code, "{name}");
        assert_eq!(
            cause.get("started").and_then(Value::as_str),
            started,
            "{name}"
        );
    }
    for (id, code) in [
        ("failed", "run_failed"),
        ("cancelled", "run_cancelled"),
        ("mismatch", "run_engine_mismatch"),
        ("reconcile", "flow_needs_reconcile"),
    ] {
        let detail = &answers[&format!("details-{id}")];
        let cause = &detail["runs"][0]["causes"][0];
        assert_eq!(cause["code"], code);
        assert!(cause.get("started").is_none(), "{id}: {cause}");
        if id != "reconcile" {
            assert_eq!(detail["last_run"]["causes"][0], *cause);
        } else {
            assert_eq!(detail["causes"][0]["code"], code);
        }
    }
    assert!(
        answers["details-success"]["runs"][0]
            .get("causes")
            .is_none()
    );
    cause_samples::pin_phone_changes("phone-extra.json", &mut answers);
    let legacy = serde_json::to_string_pretty(&answers).unwrap() + "\n";
    assert_eq!(
        std::fs::read_to_string(cause_samples::dir().join(PHONE_LEGACY)).unwrap(),
        legacy
    );
}
