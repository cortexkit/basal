use super::*;

pub(super) async fn ongoing(rig: &Rig, agent: &Agent, tag: &str) -> Case {
    ongoing_for(rig, Some(agent), &agent.id, tag).await
}

pub(super) async fn ongoing_for(rig: &Rig, agent: Option<&Agent>, owner: &str, tag: &str) -> Case {
    let mut case = Case::new("packages: Agent Coordination tracks an ongoing watch until it ends");
    let id = format!("rig-ongoing-{tag}");
    let package = Flow {
        manifest: json!({
            "id":id,"version":1,"purpose":"Test an ongoing watch.",
            "explanation":"Run once a minute until the Fonso ends this watch.",
            "trigger":{"schedule":{"cron":"* * * * *"}},
            "template":{"max_lifetime":"until_stopped","max_per_agent":1},
            "params":{"note":{"type":"string","max_bytes":100}}
        })
        .to_string(),
        id,
        version: 1,
        script: "return params.note;".into(),
    };
    let registered = rig
        .client
        .basal_as_operator("package.register", install_params(&package))
        .await;
    if !case.check(
        "register the ongoing template",
        registered.as_ref().is_ok_and(|v| v["state"] == "pending"),
        evidence(&registered),
    ) {
        return case;
    }
    settle_card(rig, &mut case, &package, &registered.unwrap(), "allow").await;
    if !case.passed() {
        return case;
    }
    let mut params = json!({"template":package.id,"params":{"note":"ongoing"}});
    let created = if let Some(agent) = agent {
        rig.flow(agent, "instantiate", params).await
    } else {
        params["agent_id"] = json!(owner);
        rig.client
            .basal_as_operator("flow.instantiate", params)
            .await
    };
    if !case.check(
        "omitting the duration gives a new copy with a null end",
        created.as_ref().is_ok_and(|v| {
            v["new"] == true
                && v["agent_id"] == owner
                && v.get("expires_at") == Some(&Value::Null)
                && v["flow_id"].is_string()
        }),
        evidence(&created),
    ) {
        return case;
    }
    let row = created.unwrap();
    let id = row["flow_id"].as_str().unwrap();
    let live = poll(Duration::from_secs(125), || async {
        let (seq, ran) = rig.basal.ongoing_copy(id).ok()?;
        let (state, ongoing, observed) = rig.core.template_copy(id).ok()??;
        (ran && ongoing && state == "live" && seq == observed).then_some(seq)
    })
    .await;
    case.check(
        "the watch ran and both stores show the same ongoing copy",
        live.is_some(),
        json!({"basal":rig.basal.ongoing_copy(id),"reader":rig.core.template_copy(id)}),
    );
    let params = json!({"flow_id":id});
    let end = if let Some(agent) = agent {
        rig.flow(agent, "end", params).await
    } else {
        rig.client
            .basal_as_operator("flow.instance.end", params)
            .await
    };
    case.check(
        "the caller ends the watch",
        end.as_ref()
            .is_ok_and(|v| v["flow_id"] == id && v["ended"] == true),
        evidence(&end),
    );
    if let Some(previous) = live {
        let ended = poll(Duration::from_secs(90), || async {
            let (seq, _) = rig.basal.ongoing_copy(id).ok()?;
            let (state, _, observed) = rig.core.template_copy(id).ok()??;
            (state == "ended" && seq > previous && observed == seq).then_some(seq)
        })
        .await;
        case.check(
            "Agent Coordination observes the end at the new sequence",
            ended.is_some(),
            json!({"basal":rig.basal.ongoing_copy(id),"reader":rig.core.template_copy(id)}),
        );
    }
    case
}

pub(super) async fn registration(rig: &Rig, tag: &str) -> Case {
    let mut case = Case::new("packages: registration is immutable and accepts only $self grants");
    let package = flows::package(&format!("rig-register-{tag}"));
    let registered = rig
        .client
        .basal_as_operator("package.register", install_params(&package))
        .await;
    case.check(
        "the operator registers a new unapproved package version and files its card",
        registered.as_ref().is_ok_and(|r| {
            r["package"] == package.id
                && r["version"] == 1
                && r["new"] == true
                && r["state"] == "pending"
                && r["card_id"].is_string()
        }),
        evidence(&registered),
    );
    let again = rig
        .client
        .basal_as_operator("package.register", install_params(&package))
        .await;
    case.check(
        "registering the same exact bytes is idempotent",
        again.as_ref().is_ok_and(|r| {
            r["new"] == false
                && registered.as_ref().is_ok_and(|first| {
                    r["code_hash"] == first["code_hash"] && r["card_id"] == first["card_id"]
                })
        }),
        evidence(&again),
    );
    let mut conflict = package.clone();
    conflict.script.push_str("\n// different immutable bytes\n");
    let refused = rig
        .client
        .basal_as_operator("package.register", install_params(&conflict))
        .await;
    case.check(
        "different bytes cannot replace the registered version",
        code(&refused) == Some("package_version_conflict"),
        evidence(&refused),
    );
    let mut manifest = package.manifest_value();
    manifest["id"] = json!(format!("rig-foreign-package-{tag}"));
    manifest["sinks"][0]["agent"] = json!("NoSuchAgent");
    let refused = rig
        .client
        .basal_as_operator(
            "package.register",
            json!({"script":package.script,"manifest":manifest.to_string()}),
        )
        .await;
    case.check(
        "package registration refuses a literal foreign agent before approval",
        code(&refused) == Some("package_names_agent"),
        evidence(&refused),
    );
    if let Ok(registered) = registered {
        settle_card(rig, &mut case, &package, &registered, "deny").await;
    }
    case
}

fn package_card_matches(card: &Value, id: &str, package: &Flow, hash: &str) -> bool {
    card["elicitationId"] == id
        && card["requesterLabel"] == "reserved:basal"
        && card["kind"] == "package"
        && card["package"]["package"] == package.id
        && card["package"]["version"] == package.version
        && card["package"]["code_hash"] == hash
}

fn package_decision_matches(row: &Value, id: &str, choice: &str) -> bool {
    row["provider"] == "cingulate"
        && row["elicitation_id"] == id
        && row["decided_at_ms"].as_i64().is_some_and(|at| at > 0)
        && if choice == "allow" {
            row["card_state"] == "approved"
                && row["package_state"] == "approved"
                && row["approval_kind"] == "card"
                && row["approval_ref"] == id
        } else {
            choice == "deny"
                && row["card_state"] == "declined"
                && row["package_state"] == "pending"
                && row["approval_kind"].is_null()
                && row["approval_ref"].is_null()
        }
}

async fn settle_card(rig: &Rig, case: &mut Case, package: &Flow, registered: &Value, choice: &str) {
    let local_id = registered["card_id"].as_str().unwrap_or_default();
    let hash = basal_core::ids::hex(&basal_core::ids::code_hash(
        &package.script,
        &package.manifest,
    ));
    let read = || {
        rig.basal
            .package_card(&package.id, package.version, local_id, &hash)
    };
    let pending = read();
    case.record("package_card_before_answer", json!(&pending));
    let id = pending
        .as_ref()
        .ok()
        .and_then(Option::as_ref)
        .filter(|row| {
            row["provider"] == "cingulate"
                && row["card_state"] == "pending"
                && row["package_state"] == "pending"
        })
        .and_then(|row| row["elicitation_id"].as_str())
        .filter(|id| !id.is_empty() && *id != local_id);
    if !case.check(
        "Basal maps its local package card ID to Cingulate's filed card ID for these exact bytes",
        id.is_some() && registered["code_hash"] == hash,
        json!({"register":registered,"store":pending,"hash":hash}),
    ) {
        return;
    }
    let id = id.expect("filed card id checked above");
    let projected = poll(Duration::from_secs(30), || {
        consent_card(rig, |c| package_card_matches(c, id, package, &hash))
    })
    .await;
    let Some((summary, card, pages)) = projected else {
        case.check(
            "Cingulate lists and serves Basal's exact filed package card",
            false,
            json!(id),
        );
        return;
    };
    case.record("package_card_pages", json!(pages));
    if !case.check(
        "the pending package list omits raw payloads and get serves the exact registered bytes",
        summary["package"].get("script").is_none()
            && summary["package"].get("manifest_json").is_none()
            && card["package"]["script"] == package.script
            && card["package"]["manifest_json"] == package.manifest,
        json!({"summary":summary,"full_card":card}),
    ) {
        return;
    }
    let answer = rig.answer(case, &card, choice).await;
    if !case.check(
        &format!("Cingulate records '{choice}' for Basal's exact package card"),
        answer
            .as_ref()
            .is_ok_and(|r| card_answered(r, &card, choice)),
        evidence(&answer),
    ) {
        return;
    }
    let settled = poll(Duration::from_secs(30), || async {
        read()
            .ok()
            .flatten()
            .filter(|row| package_decision_matches(row, id, choice))
    })
    .await;
    case.check(
        "Basal commits the matching package-card decision and approval state",
        settled.is_some(),
        json!({"settled":settled,"current":read()}),
    );
}

fn persona_file(root: &std::path::Path, package: &str, pinned: bool) -> Result<(), String> {
    let rig_home = std::env::var_os("HOME").ok_or("HOME is absent")?;
    let projects = PathBuf::from(rig_home)
        .join("projects")
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let root = root.canonicalize().map_err(|e| e.to_string())?;
    if !root.starts_with(&projects) || root == projects {
        return Err("persona fixture is outside the isolated rig projects".into());
    }
    let bundle = root.join(".cortexkit/personas/swe-head");
    std::fs::create_dir_all(&bundle).map_err(|e| e.to_string())?;
    let refs = if pinned {
        format!("{{package: {package}, version: 1}}")
    } else {
        String::new()
    };
    std::fs::write(
        bundle.join("PERSONA.md"),
        format!("---\nname: swe-head\nflows: [{refs}]\n---\n## Isolated flow package\n"),
    )
    .map_err(|e| e.to_string())
}

pub(super) async fn view(rig: &Rig, agent: &Agent) -> Reply {
    rig.client
        .head_management(
            &agent.id,
            CORE,
            "persona.check",
            json!({"selector":format!("agent:{}",agent.id)}),
        )
        .await
}

pub(super) async fn flush(rig: &Rig, agent: &Agent) -> Reply {
    rig.client.head_management(&agent.id, CORE, "persona.flush", json!({"selector":format!("agent:{}",agent.id),"reason":"isolated flow package contract"})).await
}

pub(super) async fn lifecycle(rig: &Rig, agent: &Agent, args: &Args, tag: &str) -> Vec<Case> {
    let package = flows::package(&format!("rig-package-{tag}"));
    let id = basal_rig::packages::instance_id(&package.id, &agent.id);
    let mut card_case = Case::new("packages: register and approve Basal's full consent card");
    let registered = rig
        .client
        .basal_as_operator("package.register", install_params(&package))
        .await;
    if !card_case.check(
        "register the exact unapproved package version in basal",
        registered.as_ref().is_ok_and(|r| {
            r["package"] == package.id
                && r["version"] == package.version
                && r["new"] == true
                && r["state"] == "pending"
                && r["code_hash"].is_string()
        }),
        evidence(&registered),
    ) {
        return vec![card_case];
    }
    card_case.check(
        "basal has no instance before package approval",
        rig.basal.instance(&id) == Ok(None),
        json!(rig.basal.instance(&id)),
    );
    settle_card(rig, &mut card_case, &package, &registered.unwrap(), "allow").await;
    let approved = card_case.passed();
    let mut cases = vec![card_case];
    if !approved {
        return cases;
    }

    let primary = rig
        .client
        .head_management(&agent.id, CORE, "board.register_primary", json!({}))
        .await;
    if code(&primary) == Some("carrier_op_not_permitted") {
        cases.extend(persona_not_run("board.register_primary", &primary));
        return cases;
    }
    let mut setup = Case::new(PIN);
    if !setup.check(
        "bind the registered head's persona source to its rig project",
        primary.as_ref().is_ok_and(|r| r["applied"] == true),
        evidence(&primary),
    ) {
        cases.push(setup);
        return cases;
    }
    let source = args
        .project_root
        .join(format!(".cortexkit/flows/{}/1", package.id));
    let written = persona_file(&args.project_root, &package.id, true).and_then(|()| {
        std::fs::create_dir_all(&source).map_err(|e| e.to_string())?;
        std::fs::write(source.join("script.js"), &package.script).map_err(|e| e.to_string())?;
        std::fs::write(source.join("manifest.json"), &package.manifest).map_err(|e| e.to_string())
    });
    if !setup.check(
        "write exact package bytes and a persona version reference",
        written.is_ok(),
        json!(written),
    ) {
        cases.push(setup);
        return cases;
    }
    let flushed = flush(rig, agent).await;
    if code(&flushed) == Some("carrier_op_not_permitted") {
        cases.extend(persona_not_run("persona.flush", &flushed));
        return cases;
    }
    if !setup.check(
        "flush the approved rig persona reference",
        flushed.is_ok(),
        evidence(&flushed),
    ) {
        cases.push(setup);
        return cases;
    }
    // Basal commits the approval first; wait for its reflection in core's view.
    let approved = poll(Duration::from_secs(30), || async {
        let checked = view(rig, agent).await.ok()?;
        let ready = checked["roles"].as_array()?.iter().any(|role| {
            role["flows"].as_array().is_some_and(|flows| {
                flows.iter().any(|f| {
                    f["package"] == package.id
                        && f["version"] == 1
                        && f["approval_state"] == "approved"
                })
            })
        });
        ready.then_some(checked)
    })
    .await;
    if !setup.check(
        "persona.check observes core's committed package approval before pinning",
        approved.is_some(),
        json!(approved),
    ) {
        cases.push(setup);
        return cases;
    }
    let pinned = rig
        .client
        .head_management(
            &agent.id,
            CORE,
            "persona.flows.override",
            json!({"agent":agent.id,"package":package.id,"pin_version":1}),
        )
        .await;
    setup.check(
        "pin the approved exact version for the rig persona's agent",
        pinned.is_ok(),
        evidence(&pinned),
    );
    let flushed = flush(rig, agent).await;
    setup.check(
        "flush the approved rig persona",
        flushed.as_ref().is_ok_and(|r| r.get("error").is_none()),
        evidence(&flushed),
    );
    let checked = wait_instance(rig, agent, &package.id, false).await;
    let core = checked
        .as_ref()
        .and_then(|v| instance_view(v, &package.id))
        .unwrap_or(Value::Null);
    let basal = rig.basal.instance(&id);
    setup.record("persona_check", json!(&checked));
    setup.check(
        "core confirmed flow.instance.ensure; basal holds the independently derived ID and owner",
        core["flow_id"] == id
            && core["agent_id"] == agent.id
            && core["confirmed_version"] == 1
            && core["generation"].as_i64().is_some_and(|g| g > 0)
            && basal.as_ref().is_ok_and(|b| {
                b.as_ref().is_some_and(|b| {
                    b["flow_id"] == id
                        && b["agent_id"] == agent.id
                        && b["package"] == package.id
                        && b["version"] == 1
                        && b["generation"] == core["generation"]
                        && b["operation"] == "ensure"
                        && b["removed"] == false
                        && b["state"] == "enabled"
                })
            }),
        json!({"core":core,"basal":basal,"expected_id":id}),
    );
    let ready = setup.passed();
    cases.push(setup);
    if !ready {
        return cases;
    }
    let mut activation = Case::new(ACTIVATION);
    let flow = Flow {
        id: id.clone(),
        ..package.clone()
    };
    let run = rig.first_run(&flow).await;
    let result = run
        .as_ref()
        .and_then(|r| r.result.clone())
        .unwrap_or(Value::Null);
    activation.check(
        "the package runs successfully with the stable activation identity",
        run.as_ref().is_some_and(|r| r.state == "succeeded")
            && result["identity"] == json!({"agent_id":agent.id}),
        result.clone(),
    );
    let calls = rows(
        &mut activation,
        "read package sink journal",
        rig.basal.calls(&id),
    );
    activation.check(
        "$self and self.agent_id sink calls both carry the stable owner ID",
        [KIND_SINK_DIGEST, KIND_SINK_STATUS].iter().all(|kind| {
            calls.iter().any(|c| {
                c.kind_code == *kind
                    && c.request
                        .as_ref()
                        .is_some_and(|r| r["agent"] == agent.id && r["flow_id"] == id)
                    && c.dispatch == "sent"
            })
        }),
        json!(calls.iter().map(|c| &c.request).collect::<Vec<_>>()),
    );
    let receipts = rows(
        &mut activation,
        "read package receipts",
        rig.core.receipts(&id),
    );
    check_receipts(&mut activation, &flow, &agent.id, &calls, &receipts);
    activation.check(
        "the package digest landed in its own agent's core store",
        rig.core
            .digest_rows(&agent.id, &id)
            .as_ref()
            .is_ok_and(|v| {
                v.as_array().is_some_and(|r| {
                    r.iter()
                        .any(|r| r["fire_id"] == result["digest"]["fire_id"])
                })
            }),
        json!(rig.core.digest_rows(&agent.id, &id)),
    );
    cases.push(activation);
    finish_lifecycle(rig, agent, args, &package, &id, &mut cases).await;
    cases
}

pub(super) fn instance_view(view: &Value, package: &str) -> Option<Value> {
    view["roles"]
        .as_array()?
        .iter()
        .flat_map(|role| role["flow_instances"].as_array().into_iter().flatten())
        .find(|i| i["package"] == package)
        .cloned()
}

async fn wait_instance(rig: &Rig, agent: &Agent, package: &str, removed: bool) -> Option<Value> {
    poll(Duration::from_secs(30), || async {
        let view = view(rig, agent).await.ok()?;
        let row = instance_view(&view, package)?;
        (row["removed"] == removed
            && row["marker"].is_null()
            && (removed || row["confirmed_version"] == 1))
            .then_some(view)
    })
    .await
}

const PIN: &str = "packages: pin and flush the approved package for the rig persona";
const ACTIVATION: &str = "packages: scheduled activation resolves $self to the owning agent";
const UNPIN: &str = "packages: unpin removes the instance and preserves the enable switch";
const REVOKE: &str =
    "packages: version revocation halts scheduled runs without changing enablement";

fn persona_not_run(prerequisite: &str, refusal: &Reply) -> [Case; 4] {
    let why = format!(
        "Prefrontal refused {prerequisite} with carrier_op_not_permitted on the Broca-carried head route; the rig has no primary board scope."
    );
    [PIN, ACTIVATION, UNPIN, REVOKE].map(|name| {
        let mut case = Case::skipped(name, &why);
        case.record("persona_prerequisite_refusal", evidence(refusal));
        case
    })
}

async fn finish_lifecycle(
    rig: &Rig,
    agent: &Agent,
    args: &Args,
    package: &Flow,
    id: &str,
    cases: &mut Vec<Case>,
) {
    use basal_rig::packages::same_enable_state;
    let mut remove = Case::new(UNPIN);
    let before = rig.basal.instance(id).ok().flatten().unwrap_or(Value::Null);
    let unpinned = persona_file(&args.project_root, &package.id, false);
    remove.check(
        "remove the exact-version reference from the rig persona",
        unpinned.is_ok(),
        json!(unpinned),
    );
    let flushed = flush(rig, agent).await;
    remove.check(
        "flush the unpinned persona",
        flushed.as_ref().is_ok_and(|r| r.get("error").is_none()),
        evidence(&flushed),
    );
    let checked = wait_instance(rig, agent, &package.id, true).await;
    let after = rig.basal.instance(id).ok().flatten().unwrap_or(Value::Null);
    remove.check(
        "persona.check and basal agree the instance is removed, not disabled",
        checked
            .as_ref()
            .and_then(|v| instance_view(v, &package.id))
            .is_some_and(|i| i["removed"] == true)
            && after["removed"] == true
            && same_enable_state(&before, &after),
        json!({"persona_check":checked,"before":before,"after":after}),
    );
    let removed = remove.passed();
    cases.push(remove);
    if !removed {
        return;
    }
    cases.push(
        super::seeded::stale(rig, agent, &package.id, id, || {
            persona_file(&args.project_root, &package.id, true)
        })
        .await,
    );

    cases.push(Case::skipped(
        "packages: further recovery passes make no more ensure calls",
        "The live rig infers the learned floor from exact confirmed recovery, but has no completed-pass observable or basal received-ensure counter to prove two further passes are call-free. Core tests bounded stale-generation behavior in flow_reconcile::tests::stale_generation_above_marker_drops_it_without_immediate_corrective_call; no timing sleep or generation-as-count proxy is used.",
    ));

    let mut revoke = Case::new(REVOKE);
    let before_runs = rows(
        &mut revoke,
        "read runs before restoring the instance",
        rig.basal.runs(id),
    );
    let corrected = rig
        .client
        .head_management(
            &agent.id,
            CORE,
            "persona.flows.override",
            json!({"agent":agent.id,"package":package.id,"clear":true}),
        )
        .await;
    revoke.check(
        "request a corrective ensure after core learned the generation floor",
        corrected.as_ref().is_ok_and(|r| r.get("error").is_none()),
        evidence(&corrected),
    );
    let checked = wait_instance(rig, agent, &package.id, false).await;
    revoke.check(
        "core confirms the same instance is present and approved again",
        checked.is_some(),
        json!(&checked),
    );
    let run = poll(RUN_WAIT, || async {
        rig.basal
            .runs(id)
            .ok()?
            .into_iter()
            .find(|r| r.ended() && !before_runs.iter().any(|old| old.run_id == r.run_id))
    })
    .await;
    revoke.check(
        "the restored instance actually runs before revocation",
        run.as_ref().is_some_and(|r| r.state == "succeeded"),
        json!(
            run.as_ref().map(
                |r| json!({"run_id":r.run_id,"state":r.state,"result":r.result,"error":r.error})
            )
        ),
    );
    let before = rig.basal.instance(id).ok().flatten().unwrap_or(Value::Null);
    // Core's package-administration API grants operator authority to the session
    // registered as the primary board. Callosum's reserved module identity can
    // answer consent cards, but does not satisfy this separate authorization rule.
    let revoked = rig
        .client
        .head_management(
            &agent.id,
            CORE,
            "persona.flows.revoke_version",
            json!({"package":package.id,"version":1}),
        )
        .await;
    revoke.check(
        "the primary board session revokes the approved package version",
        revoked.as_ref().is_ok_and(|r| r.get("error").is_none()),
        evidence(&revoked),
    );
    let checked = wait_instance(rig, agent, &package.id, true).await;
    let after = rig.basal.instance(id).ok().flatten().unwrap_or(Value::Null);
    revoke.check(
        "revocation withdraws authority while preserving the enabled switch",
        checked.is_some()
            && before["state"] == "enabled"
            && after["removed"] == true
            && same_enable_state(&before, &after),
        json!({"persona_check":checked,"before":before,"after":after}),
    );
    let prior = rows(
        &mut revoke,
        "read the settled run set after revocation",
        rig.basal.runs(id),
    );
    tokio::time::sleep(Duration::from_secs(65)).await;
    let later = rig.basal.runs(id);
    revoke.check(
        "no new package run is admitted across the next schedule boundary",
        later.as_ref().is_ok_and(|r| r.len() == prior.len()),
        json!(later.map(|r| {
            r.iter()
                .map(|r| json!({"run_id":r.run_id,"state":r.state}))
                .collect::<Vec<_>>()
        })),
    );
    cases.push(revoke);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_card_and_committed_decision_require_basal_and_provider_identity() {
        let package = flows::package("rig-package-test");
        let card = json!({"elicitationId":"el_11","requesterLabel":"reserved:basal","kind":"package",
            "package":{"package":package.id,"version":1,"code_hash":"hash"}});
        assert!(package_card_matches(&card, "el_11", &package, "hash"));
        assert!(!package_card_matches(&card, "card:local", &package, "hash"));
        assert!(!package_card_matches(&card, "el_11", &package, "wrong"));
        let mut wrong = card;
        wrong["requesterLabel"] = json!("reserved:prefrontal");
        assert!(!package_card_matches(&wrong, "el_11", &package, "hash"));

        let approved = json!({"provider":"cingulate","elicitation_id":"el_11","decided_at_ms":12,
            "card_state":"approved","package_state":"approved","approval_kind":"card","approval_ref":"el_11"});
        assert!(package_decision_matches(&approved, "el_11", "allow"));
        assert!(!package_decision_matches(&approved, "el_10", "allow"));
        let mut declined = approved;
        declined["card_state"] = json!("declined");
        assert!(!package_decision_matches(&declined, "el_11", "deny"));
        declined["package_state"] = json!("pending");
        declined["approval_kind"] = Value::Null;
        declined["approval_ref"] = Value::Null;
        assert!(package_decision_matches(&declined, "el_11", "deny"));
    }
}
