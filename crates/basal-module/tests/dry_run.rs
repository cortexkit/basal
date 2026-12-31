//! Dry runs: nothing executes in capture mode; a captured call the script
//! uses makes the rest of the trace partial; live mode runs only `query`
//! ops and only for the operator; each dry run has its own scratch store
//! and leaves the flow's real `kv` and runs untouched.

mod common;
#[path = "dry_run/restored_customs.rs"]
mod restored_customs;
mod wire;

use basal_core::RunState;
use basal_module::caller::Caller;
use common::{
    Fixture, Options, admit, agent, events_manifest, fixture, install, install_approved,
    schedule_manifest,
};
use serde_json::{Value, json};

fn dry_run(f: &Fixture, caller: &Caller, params: Value) -> Result<Value, String> {
    f.module
        .handle(caller, "flow.dry_run", params)
        .map(|v| v["summary"].clone())
        .map_err(|e| format!("{}: {}", e.code, e.message))
}

#[test]
fn own_flow_self_wakes_only_its_owner_in_preview_and_on_schedule() {
    let f = fixture("own-flow-self", Options::with_worker());
    let script = r#"
        const digest = {title: 'Check in', body: 'Time to check in.'};
        try { await sink.digest(self.agent_id, digest, 'wake'); } catch (_) {}
        try { await sink.digest('ALF', digest, 'wake'); } catch (_) {}
        return self.agent_id;
    "#;
    for (id, written) in [("own-placeholder", "$self"), ("own-explicit", "SYNAPSE")] {
        let mut manifest = schedule_manifest(id, json!({"interval":"1h"}));
        manifest["sinks"] = json!([{"agent":written,"digest_max":"wake"}]);
        let installed = install(&f, &agent("SYNAPSE"), script, &manifest);
        let summary = dry_run(
            &f,
            &agent("SYNAPSE"),
            json!({"flow_id":id,"version":1,"trigger":{"kind":"synthetic"}}),
        )
        .unwrap();
        let preview = &summary["runs"][0];
        assert_eq!(preview["result"], "SYNAPSE", "{preview}");
        assert_eq!(preview["calls"][0]["action"], "captured", "{preview}");
        assert_eq!(preview["calls"][1]["action"], "refused", "{preview}");
        assert!(f.consent.decide(
            installed["card_id"].as_str().unwrap(),
            basal_host::CardDecision::Approve,
            "operator"
        ));
        f.module
            .rt
            .store()
            .read(|c| {
                let approved = basal_core::install::approved(c, id)?.unwrap();
                assert_eq!(approved.manifest, manifest.to_string());
                assert_eq!(
                    approved.code_hash,
                    basal_core::ids::code_hash(script, &manifest.to_string())
                );
                Ok(())
            })
            .unwrap();
    }
    assert!(f.mock.effects().is_empty(), "preview never delivers");
    f.clock.advance(3_600_000);
    assert_eq!(
        f.module
            .rt
            .scheduler()
            .unwrap()
            .tick()
            .unwrap()
            .planned
            .len(),
        2
    );
    f.module.engine.run_until_idle(50).unwrap();
    let effects = f.mock.effects();
    assert_eq!(effects.len(), 2, "{effects:?}");
    for effect in effects {
        let args: Value = serde_json::from_str(&effect.args).unwrap();
        assert_eq!(args["agent"], "SYNAPSE", "{args}");
        assert_eq!(args["action"], "wake", "{args}");
    }
}

#[test]
fn own_flow_self_refuses_no_owner_foreign_grants_and_named_audience_sinks() {
    let f = fixture("own-flow-refused", Options::default());
    let mut manifest = events_manifest("own-refused");
    manifest["sinks"] = json!([{"agent":"$self","digest_max":"wake"}]);
    let refuse = |caller: &Caller, manifest: &Value| {
        f.module
            .handle(
                caller,
                "flow.install",
                json!({"script":"return 1;","manifest":manifest.to_string()}),
            )
            .unwrap_err()
    };
    for caller in [Caller::Operator, Caller::Local] {
        let error = refuse(&caller, &manifest);
        assert_eq!(error.code, "self_requires_package");
        assert!(error.message.contains("needs an owning Fonso"));
    }
    manifest["claims"] = json!([{"agent":"ALF","source_kind":"mail"}]);
    assert_eq!(
        refuse(&agent("SYNAPSE"), &manifest).code,
        "foreign_agent_target"
    );
    manifest.as_object_mut().unwrap().remove("claims");
    manifest["audience"] = json!({"kind":"agent","id":"$self"});
    let error = refuse(&agent("SYNAPSE"), &manifest);
    assert_eq!(error.code, "audience_sink_named");
    assert!(
        error.message.contains(r#"write "agent": "$audience""#),
        "{error:?}"
    );
}

/// A flow that only events start has no fires to replay. Its preview makes the
/// same checks and gives the same reply as ever, but no scratch store.
#[test]
fn an_events_only_flow_is_previewed_without_a_scratch_store() {
    use basal_module::dryrun::{DryRunRequest, DryTrigger, Mode};
    let f = fixture("dry-events-only", Options::default());
    // A file in its place keeps every scratch store from being made.
    let scratch = f.dir.join("dry-run");
    std::fs::remove_dir_all(&scratch).unwrap();
    std::fs::write(&scratch, "not a directory").unwrap();
    let preview = |manifest: &Value, window| {
        f.module
            .dry
            .run(&DryRunRequest {
                script: "return 1;".into(),
                manifest: manifest.to_string(),
                author: "SYNAPSE".into(),
                loop_override: false,
                mode: Mode::Capture,
                trigger: DryTrigger::Schedule { window },
                now_ms: common::T0,
            })
            .map_err(|error| error.to_string())
    };
    let hourly = |id: &str| schedule_manifest(id, json!({"interval":"1h"}));

    let summary = preview(&events_manifest("flow-events"), None).expect("preview");
    assert_eq!(summary["mode"], "capture");
    assert_eq!(summary["window"]["kind"], "events");
    assert_eq!(summary["partial"], false);
    assert_eq!(summary["runs"], json!([]));
    // An install files its card with the same preview.
    let installed = install(
        &f,
        &agent("SYNAPSE"),
        "return 1;",
        &events_manifest("flow-events"),
    );
    assert_eq!(summary["warnings"], installed["warnings"]);
    // A scheduled flow still needs scratch approval even when the window
    // ends before its first due time.
    let blocked = preview(
        &hourly("flow-hourly"),
        Some(std::time::Duration::from_secs(1)),
    )
    .unwrap_err();
    assert!(blocked.contains("dry run failed"), "{blocked}");

    let unknown_op = |mut manifest: Value| {
        manifest["ops"] = json!([{"module":"mock","op":"no_such_op"}]);
        preview(&manifest, None).unwrap_err()
    };
    let refused = unknown_op(events_manifest("flow-unknown"));
    assert!(refused.contains("no_such_op"), "{refused}");
    assert_eq!(refused, unknown_op(hourly("flow-unknown")));
}

fn audience_op_manifest(id: &str, audience: Value, op: &str, delegated: bool) -> Value {
    let mut manifest = events_manifest(id);
    manifest["audience"] = audience;
    manifest["sinks"][0]["agent"] = json!("$audience");
    manifest["status"] = json!(["$audience"]);
    manifest["ops"] = if delegated {
        json!([{ "module": "mock", "op": op, "for_target": "delegate" }])
    } else {
        json!([{ "module": "mock", "op": op }])
    };
    manifest
}

#[test]
fn agentless_audience_non_query_ops_warn_in_install_and_dry_run() {
    let f = fixture("agentless-audience-warning", Options::default());
    f.catalog.add_workspace("workspace-1");
    // Mark board.read as a mutation so the test proves it is skipped because
    // core dispatches it through basal's management route, not because it is a query.
    f.catalog.set_op(
        "prefrontal",
        "board.read",
        basal_host::OpDecl {
            kind: Some(basal_host::OpKind::Mutate),
            cause_echo: false,
            shell_capable: false,
        },
    );

    let mut global =
        audience_op_manifest("flow-global-write", json!({"kind":"global"}), "send", false);
    global["board_read"] = json!(["$audience"]);
    global["ops"] = json!([
        {"module":"mock", "op":"send"},
        {"module":"prefrontal", "op":"board.read"}
    ]);
    let installed = install(&f, &Caller::Operator, "return 1;", &global);
    assert_eq!(
        installed["state"], "pending",
        "the warning is not a refusal"
    );
    assert_eq!(installed["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(installed["warnings"][0]["kind"], "agentless_audience_op");
    assert_eq!(installed["warnings"][0]["module"], "mock");
    assert_eq!(installed["warnings"][0]["op"], "send");
    assert_eq!(installed["warnings"][0]["audience"], "global");
    assert!(
        installed["warnings"][0]["text"]
            .as_str()
            .unwrap()
            .contains("agent's bot account will be refused")
    );

    let dry_run = f
        .module
        .handle(
            &Caller::Operator,
            "flow.dry_run",
            json!({"flow_id":"flow-global-write"}),
        )
        .expect("dry run succeeds");
    assert_eq!(dry_run["warnings"], installed["warnings"]);
    assert_eq!(dry_run["summary"]["warnings"], installed["warnings"]);

    let workspace = audience_op_manifest(
        "flow-workspace-write",
        json!({"kind":"workspace", "id":"workspace-1"}),
        "send",
        false,
    );
    let installed = install(&f, &Caller::Operator, "return 1;", &workspace);
    assert_eq!(installed["state"], "pending");
    assert_eq!(installed["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(installed["warnings"][0]["audience"], "workspace");

    let mut agent_owned = events_manifest("flow-agent-owned-write");
    agent_owned["ops"] = json!([{ "module": "mock", "op": "send" }]);
    assert!(
        install(&f, &agent("SYNAPSE"), "return 1;", &agent_owned)["warnings"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let global_query =
        audience_op_manifest("flow-global-query", json!({"kind":"global"}), "echo", false);
    assert!(
        install(&f, &Caller::Operator, "return 1;", &global_query)["warnings"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let global_delegated = audience_op_manifest(
        "flow-global-delegated",
        json!({"kind":"global"}),
        "send",
        true,
    );
    assert!(
        install(&f, &Caller::Operator, "return 1;", &global_delegated)["warnings"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[cfg(target_os = "linux")]
struct ProtectedRootDirectory {
    root: std::path::PathBuf,
    desktop: std::path::PathBuf,
    remove_desktop: bool,
}

#[cfg(target_os = "linux")]
impl Drop for ProtectedRootDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        if self.remove_desktop {
            let _ = std::fs::remove_dir(&self.desktop);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn protected_root_warning_is_returned_for_install_and_dry_run() {
    let name = format!(
        "basal-warning-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock is after Unix epoch")
            .as_nanos()
    );
    let manifest_root = format!("~/Desktop/{name}");
    let root = basal_host::builtins::expand_home(&manifest_root).expect("home root expands");
    let desktop = root.parent().expect("Desktop parent").to_path_buf();
    let remove_desktop = !desktop.exists();
    std::fs::create_dir_all(&desktop).expect("create temporary Desktop parent");
    std::fs::create_dir(&root).expect("create unique protected root");
    let _root_cleanup = ProtectedRootDirectory {
        root,
        desktop,
        remove_desktop,
    };

    let f = fixture("protected-root-warning", Options::default());
    let mut manifest = events_manifest("flow-protected-root-warning");
    manifest["fs"] = json!({"read": [manifest_root]});
    let installed = install(&f, &Caller::Operator, "return 1;", &manifest);
    assert_eq!(
        installed["state"], "pending",
        "the warning is not a refusal"
    );
    assert_eq!(installed["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(installed["warnings"][0]["kind"], "protected_root");
    assert_eq!(installed["warnings"][0]["field"], "fs.read");
    assert_eq!(installed["warnings"][0]["path"], manifest_root);
    // Desktop is protected on macOS only; Windows Controlled Folder Access
    // does not cover it by default.
    assert_eq!(
        installed["warnings"][0]["protections"],
        json!([{
            "os": "macos",
            "folder": "~/Desktop",
            "effect": "the first access asks the operator for permission",
        }])
    );

    let dry_run = f
        .module
        .handle(
            &Caller::Operator,
            "flow.dry_run",
            json!({"flow_id": installed["flow_id"]}),
        )
        .expect("dry run succeeds");
    assert_eq!(dry_run["warnings"], installed["warnings"]);
    assert_eq!(dry_run["summary"]["warnings"], installed["warnings"]);
}

fn calls(run: &Value) -> Vec<Value> {
    run["calls"].as_array().cloned().unwrap_or_default()
}

#[test]
fn status_group_is_validated_at_install_and_dry_run() {
    use basal_module::dryrun::{DryRunRequest, DryTrigger, Mode};
    let f = fixture("status-group-validation", Options::default());
    for group in ["", "ABCDE", "gh", "G1", "É"] {
        let mut manifest = schedule_manifest("flow-group", json!({"interval":"1h"}));
        manifest["sinks"][0]["status_group"] = json!(group);
        let manifest = manifest.to_string();
        let error = f
            .module
            .handle(
                &Caller::Operator,
                "flow.install",
                json!({"script":"return 1;","manifest":manifest}),
            )
            .unwrap_err();
        assert!(error.message.contains("sinks.status_group"), "{error:?}");
        let error = f
            .module
            .dry
            .run(&DryRunRequest {
                script: "return 1;".into(),
                manifest,
                author: "operator".into(),
                loop_override: false,
                mode: Mode::Capture,
                trigger: DryTrigger::Synthetic(json!({})),
                now_ms: common::T0,
            })
            .unwrap_err();
        assert!(error.to_string().contains("sinks.status_group"), "{error}");
    }
    assert_eq!(f.mock.total_sends(), 0);
}

#[test]
fn capture_mode_refuses_a_placeholder_recipient_before_sending() {
    use basal_module::dryrun::{DryRunRequest, DryTrigger, Mode};
    let f = fixture("dry-placeholder-target", Options::default());
    f.catalog.add_agent("agent_cloud");
    let mut manifest = audience_op_manifest(
        "flow-placeholder-target",
        json!({"kind":"agent","id":"agent_cloud"}),
        "echo",
        false,
    );
    manifest["board"] = json!([{"agent":"$audience","title":"Work"}]);
    // Each call's rejection code and message, or "sent" if nothing refused it.
    let script = "const seen = [];\n\
                  const attempt = async (call) => { try { await call(); seen.push('sent'); }\n\
                    catch (e) { seen.push(e.data.code + ': ' + e.data.message); } };\n\
                  await attempt(() => sink.digest.withdraw('$audience', { replace_key: 'runner-alert' }));\n\
                  await attempt(() => sink.digest('$audience', { title: 'alert' }));\n\
                  await attempt(() => sink.status('$audience', 'ok'));\n\
                  await attempt(() => sink.board.append('$audience', 'alert'));\n\
                  await attempt(() => sink.digest('$self', { title: 'alert' }));\n\
                  await attempt(() => sink.digest('agent_cloud', { title: 'alert' }));\n\
                  return seen;";
    let summary = f
        .module
        .dry
        .run(&DryRunRequest {
            script: script.into(),
            manifest: manifest.to_string(),
            author: "operator".into(),
            loop_override: false,
            mode: Mode::Capture,
            trigger: DryTrigger::Synthetic(json!({})),
            now_ms: common::T0,
        })
        .expect("dry run");
    let run = &summary["runs"][0];
    assert_eq!(run["state"], "succeeded", "{run:#}");
    let refused = |name: &str| {
        format!(
            "sink_target_placeholder: \"{name}\" is a manifest placeholder; pass the recipient's agent id (agent_cloud is this flow's approved audience)"
        )
    };
    let result = run["result"].as_array().expect("result list");
    for (index, name) in ["$audience", "$audience", "$audience", "$audience", "$self"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(result[index], refused(name), "call {index}: {run:#}");
        assert_eq!(calls(run)[index]["action"], "refused", "{run:#}");
    }
    // A concrete recipient still reaches the capture host.
    assert!(
        result[5].as_str().unwrap().starts_with("captured:"),
        "{run:#}"
    );
    assert_eq!(f.mock.total_sends(), 0);
}

#[test]
fn capture_mode_executes_no_host_call_and_replays_the_schedule_window() {
    use std::sync::Arc;

    let fake = wire::Fake::new();
    fake.catalog.lock().unwrap()["modules"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "module_id":"prefrontal",
            "capabilities":{"provides":[basal_host::core_host::FLOW_DIGEST_WITHDRAW_V1]}
        }));
    let mock = Arc::new(basal_host::mock::MockHost::new());
    let f = fixture(
        "dry-capture",
        Options {
            hosts: Some(basal_module::module::Hosts {
                host: Arc::new(basal_host::routing::RoutingHost::new(
                    mock.clone(),
                    Arc::new(basal_host::core_host::CoreHost::new(fake.clone())),
                )),
                catalog: Arc::new(basal_host::MockCatalog::standard()),
                transport: fake.clone(),
                consent: Arc::new(basal_host::MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            ..Options::default()
        },
    );
    let script = "const r = await ops.call('mock', 'echo', { due: trigger.due }).catch((e) => e.data.code);\n\
                  await sink.digest('SYNAPSE', { title: 'fire' }).catch(() => null);\n\
                  await sink.digest('SYNAPSE', { title: 'loud' }, 'wake').catch(() => null);\n\
                  await sink.digest.withdraw('SYNAPSE', { replace_key: 'daily-report' }).catch(() => null);\n\
                  return r;";
    // Hourly, so a 24-hour window holds 24 due times; ten are replayed.
    let reply = install(
        &f,
        &agent("SYNAPSE"),
        script,
        &schedule_manifest("flow-hourly", json!({ "interval": "1h" })),
    );
    let summary = &reply["dry_run"];
    assert_eq!(summary["mode"], "capture");
    assert_eq!(summary["window"]["kind"], "schedule");
    assert_eq!(summary["window"]["due_times_in_window"], 24);
    assert_eq!(summary["window"]["replayed"], 10);
    assert_eq!(summary["window"]["capped"], true);
    assert_eq!(summary["window"]["requested"]["to"], "2026-05-01T00:00:00Z");
    assert_eq!(summary["window"]["covered"]["from"], "2026-04-30T15:00:00Z");
    let runs = summary["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 10);
    for run in runs {
        assert_eq!(run["state"], "succeeded", "{run:#}");
        assert_eq!(
            run["result"], "captured",
            "the script saw a rejection, not a result"
        );
        let c = calls(run);
        assert_eq!(c[0]["op"], "echo");
        assert_eq!(c[0]["action"], "captured");
        assert_eq!(c[0]["outcome"]["rejected"], "captured");
        assert_eq!(c[1]["kind"], "sink.digest");
        assert_eq!(c[1]["action"], "captured");
        // An omitted action uses the approved cap for the recipient.
        assert_eq!(c[1]["sink"]["requested"], "piggyback");
        assert_eq!(c[1]["sink"]["effective"], "piggyback");
        // Asking for more than the cap is refused before anything else.
        assert_eq!(c[2]["action"], "refused");
        assert_eq!(c[2]["outcome"]["rejected"], "denied");
        assert_eq!(c[3]["kind"], "sink.digest");
        assert_eq!(c[3]["action"], "captured");
        assert_eq!(c[3]["args"]["withdraw"], true);
        assert!(c[3]["args"].get("item").is_none());
    }
    assert_eq!(runs[0]["trigger"]["due"], "2026-04-30T15:00:00Z");
    assert_eq!(mock.total_sends(), 0, "nothing reached the ops host");
    assert!(fake.calls("sink.digest").is_empty());

    // Asked for explicitly, by the owner, still nothing executes.
    let summary = dry_run(
        &f,
        &agent("SYNAPSE"),
        json!({ "flow_id": "flow-hourly", "window": "3h" }),
    )
    .expect("dry run");
    assert_eq!(summary["window"]["replayed"], 3);
    assert_eq!(mock.total_sends(), 0, "nothing reached the ops host");
    assert!(fake.calls("sink.digest").is_empty());
}

#[test]
fn a_captured_call_the_script_uses_marks_the_trace_partial() {
    let f = fixture("dry-partial", Options::default());
    let synthetic = json!({ "trigger": { "kind": "synthetic" } });
    let run_of = |script: &str, id: &str| -> Value {
        install(&f, &agent("SYNAPSE"), script, &events_manifest(id));
        let mut params = synthetic.clone();
        params["flow_id"] = json!(id);
        dry_run(&f, &agent("SYNAPSE"), params).expect("dry run")
    };

    // The script reads the captured call's answer and acts on it.
    let used = run_of(
        "let n = 0;\n\
         try { n = (await ops.call('mock', 'echo', { n: 1 })).n; } catch (e) { n = -1; }\n\
         await sink.digest('SYNAPSE', { title: String(n) }, 'piggyback').catch(() => null);\n\
         return n;",
        "flow-uses",
    );
    assert_eq!(used["partial"], true, "{used:#}");
    let run = &used["runs"][0];
    assert_eq!(run["partial"], true);
    let c = calls(run);
    assert_eq!(
        c[0]["partial"], false,
        "the captured call itself is listed whole"
    );
    assert_eq!(
        c[1]["partial"], true,
        "the write after it was decided on a fiction"
    );

    // A script that stops on the captured rejection is partial too: the real
    // run would have gone on.
    let stopped = run_of(
        "const r = await ops.call('mock', 'echo', { n: 1 }); return r.n;",
        "flow-stops",
    );
    assert_eq!(stopped["partial"], true);
    assert_eq!(stopped["runs"][0]["state"], "failed");

    // A script that never waits for the call ignores it: the rest of its
    // trace is whole.
    let ignored = run_of(
        "ops.call('mock', 'echo', { n: 1 }).catch(() => null);\n\
         await sink.digest('SYNAPSE', { title: 'x' }, 'piggyback').catch(() => null);\n\
         return 1;",
        "flow-ignores",
    );
    assert_eq!(ignored["partial"], false, "{ignored:#}");
    assert!(
        calls(&ignored["runs"][0])
            .iter()
            .all(|c| c["partial"] == false)
    );
    assert_eq!(f.mock.total_sends(), 0);
}

#[test]
fn live_mode_runs_only_query_ops_and_only_for_the_operator() {
    let f = fixture("dry-live", Options::default());
    let script = "const a = await ops.call('mock', 'echo', { n: 1 });\n\
                  const b = await ops.call('mock', 'send', { n: 2 }).catch((e) => e.data.code);\n\
                  const s = await sink.digest('SYNAPSE', { title: 't' }, 'piggyback').catch((e) => e.data.code);\n\
                  return { a: a.n, b, s };";
    install(&f, &agent("SYNAPSE"), script, &events_manifest("flow-live"));
    let params =
        json!({ "flow_id": "flow-live", "mode": "live", "trigger": { "kind": "synthetic" } });

    for caller in [agent("SYNAPSE"), agent("ALF"), Caller::Core] {
        let refused = dry_run(&f, &caller, params.clone());
        assert!(
            matches!(&refused, Err(e) if e.starts_with("not_permitted")),
            "{}: {refused:?}",
            caller.label()
        );
    }
    assert_eq!(f.mock.total_sends(), 0);

    let summary = dry_run(&f, &Caller::Operator, params).expect("live dry run");
    let run = &summary["runs"][0];
    assert_eq!(
        run["result"],
        json!({ "a": 1, "b": "captured", "s": "captured" }),
        "{run:#}"
    );
    let c = calls(run);
    assert_eq!(c[0]["action"], "live");
    assert_eq!(c[0]["outcome"]["fulfilled"], true);
    assert_eq!(c[1]["action"], "captured", "a mutate op is never run live");
    assert_eq!(c[2]["action"], "captured", "a sink write is never run live");
    assert_eq!(
        f.mock.total_sends(),
        1,
        "exactly the query reached the host"
    );
    assert!(f.mock.effects().is_empty());
}

fn kinds_and_actions(run: &Value) -> Vec<(String, String)> {
    calls(run)
        .iter()
        .map(|c| {
            (
                c["kind"].as_str().unwrap_or("").to_owned(),
                c["action"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

/// On Windows, the directory canonicalized to its long name, with the
/// `\\?\` prefix removed: the `fs` built-in refuses that prefix, and the
/// temp directory is often spelt with 8.3 short names (`RUNNER~1`), which
/// the built-in's alias checks are not meant to be exercised by here. On
/// other systems, unchanged.
fn spelled(dir: &std::path::Path) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        let canonical = std::fs::canonicalize(dir).expect("canonical scratch directory");
        let text = canonical.display().to_string();
        std::path::PathBuf::from(text.strip_prefix(r"\\?\").unwrap_or(&text))
    }
    #[cfg(not(windows))]
    {
        dir.to_path_buf()
    }
}

/// Capture mode captures every built-in, reads included. Live mode runs
/// only the built-ins that read (here `fs.read`), and only inside the
/// manifest's scope: a read outside it is refused in the parent, and a
/// write or a `POST` is captured.
#[test]
fn dry_runs_capture_every_built_in_and_live_runs_only_reads_in_scope() {
    let f = fixture("dry-builtins", Options::default());
    let base = spelled(&f.dir);
    let root = base.join("files");
    let outside = base.join("outside");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::create_dir_all(&outside).expect("outside");
    std::fs::write(root.join("notes.txt"), "notes").expect("notes");
    std::fs::write(outside.join("secret.txt"), "secret").expect("secret");
    let mut manifest = events_manifest("flow-builtins");
    manifest["fs"] = json!({
        "read": [root.display().to_string()],
        "write": [root.display().to_string()],
    });
    manifest["net"] = json!({ "fetch": [{ "host": "hooks.invalid", "methods": ["POST"] }] });
    let out = root.join("out.txt");
    let script = format!(
        "const code = (p) => p.then(() => 'ok', (e) => e.data.code);\n\
         const read = await fs.read({read:?}).then((r) => r.text, (e) => e.data.code);\n\
         const outside = await code(fs.read({outside:?}));\n\
         const write = await code(fs.write({out:?}, 'digest'));\n\
         const post = await code(net.fetch('https://hooks.invalid/x', {{ method: 'POST', body: 'b' }}));\n\
         return {{ read, outside, write, post }};",
        read = root.join("notes.txt").display().to_string(),
        outside = outside.join("secret.txt").display().to_string(),
        out = out.display().to_string(),
    );
    install(&f, &agent("SYNAPSE"), &script, &manifest);
    let synthetic = |mode: &str| json!({ "flow_id": "flow-builtins", "mode": mode, "trigger": { "kind": "synthetic" } });
    let expected = |read: &str| {
        [
            ("fs.read", read),
            ("fs.read", "refused"),
            ("fs.write", "captured"),
            ("net.fetch", "captured"),
        ]
        .map(|(k, a)| (k.to_owned(), a.to_owned()))
        .to_vec()
    };

    let summary = dry_run(&f, &agent("SYNAPSE"), synthetic("capture")).expect("capture");
    let run = &summary["runs"][0];
    assert_eq!(
        run["result"],
        json!({ "read": "captured", "outside": "denied", "write": "captured", "post": "captured" }),
        "{run:#}"
    );
    assert_eq!(kinds_and_actions(run), expected("captured"), "{run:#}");
    assert!(
        f.mock.builtin_sends().is_empty(),
        "capture mode ran a built-in"
    );

    let summary = dry_run(&f, &Caller::Operator, synthetic("live")).expect("live");
    let run = &summary["runs"][0];
    assert_eq!(
        run["result"],
        json!({ "read": "notes", "outside": "denied", "write": "captured", "post": "captured" }),
        "{run:#}"
    );
    assert_eq!(kinds_and_actions(run), expected("live"), "{run:#}");
    assert_eq!(f.mock.builtin_sends(), ["fs.read"]);
    assert!(!out.exists(), "a dry run wrote a file");
}

fn real_kv(f: &Fixture, flow: &str) -> Vec<(String, String, i64)> {
    f.module
        .rt
        .store()
        .read(|c| {
            let mut stmt =
                c.prepare("SELECT key, value, revision FROM kv WHERE flow_id = ?1 ORDER BY key")?;
            let rows = stmt
                .query_map([flow], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .expect("kv")
}

fn real_runs(f: &Fixture) -> i64 {
    f.module
        .rt
        .store()
        .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM run_identities", [], |r| r.get(0))?))
        .expect("runs")
}

#[test]
fn each_dry_run_has_its_own_scratch_store_and_the_real_kv_and_runs_are_untouched() {
    let f = fixture("dry-scratch", Options::with_worker());
    let flow = install_approved(
        &f,
        &agent("SYNAPSE"),
        "const n = ((await kv.get('count')) ?? 0) + 1;\n\
         await kv.set('count', n);\n\
         return n;",
        &events_manifest("flow-count"),
    );
    let run = admit(&f, &flow, "real-1");
    f.module.engine.run_until_idle(50).expect("idle");
    assert_eq!(
        f.module.rt.run(&run).expect("run").state,
        RunState::Succeeded
    );
    let kv_before = real_kv(&f, &flow);
    assert_eq!(kv_before.len(), 1);
    assert_eq!(kv_before[0].1, "1");
    let runs_before = real_runs(&f);

    for _ in 0..2 {
        let summary = dry_run(
            &f,
            &Caller::Operator,
            json!({ "flow_id": flow, "trigger": { "kind": "synthetic" } }),
        )
        .expect("dry run");
        // Each dry run starts from an empty kv of its own.
        assert_eq!(summary["runs"][0]["result"], 1, "{summary:#}");
        assert_eq!(calls(&summary["runs"][0])[1]["action"], "local");
    }
    assert_eq!(real_kv(&f, &flow), kv_before, "the flow's kv is untouched");
    assert_eq!(
        real_runs(&f),
        runs_before,
        "no run was added to the real store"
    );
    let leftovers: Vec<_> = std::fs::read_dir(f.dir.join("dry-run"))
        .map(|d| d.flatten().map(|e| e.path()).collect())
        .unwrap_or_default();
    assert!(
        leftovers.is_empty(),
        "scratch stores are removed: {leftovers:?}"
    );
}

#[test]
fn dry_run_scheduled_and_synthetic_fires_see_local_approval_without_approval_work() {
    use std::{path::PathBuf, sync::Arc, time::Duration};

    use basal_host::{
        CallClass, CallRequest, CompletionSink, Dispatched, Host, HostOutcome, TransportError,
    };
    use basal_module::dryrun::{DryRunConfig, DryRunRequest, DryRunner, DryTrigger, Mode};
    use basal_proto::{CallKind, JsonText};

    struct InspectScratch(PathBuf);
    impl Host for InspectScratch {
        fn classify(&self, _: &CallKind) -> CallClass {
            CallClass::Query
        }
        fn attach(&self, _: Arc<dyn CompletionSink>) {}
        fn now_ms(&self) -> f64 {
            common::T0 as f64
        }
        fn random(&self) -> f64 {
            0.0
        }
        fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
            if !matches!(&request.kind, CallKind::Op { module, op } if module == "mock" && op == "echo")
            {
                return Err(TransportError::unsent("unexpected live call"));
            }
            let parent = std::fs::read_dir(&self.0)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let scratch = std::fs::read_dir(parent)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let conn = rusqlite::Connection::open_with_flags(
                scratch.join("scratch.db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let observed = conn.query_row(
                "SELECT state, approval_ref, (SELECT count(*) FROM schedules),
                 (SELECT count(*) FROM install_cards), (SELECT count(*) FROM outbox) FROM installs",
                [], |r| Ok(json!({"state":r.get::<_, String>(0)?, "ref":r.get::<_, String>(1)?,
                                  "schedules":r.get::<_, u32>(2)?, "cards":r.get::<_, u32>(3)?, "outbox":r.get::<_, u32>(4)?})),
            ).unwrap();
            Ok(Dispatched::Completed(HostOutcome::fulfilled(
                JsonText::new(observed.to_string()).unwrap(),
            )))
        }
    }

    let f = fixture("dry-live-scratch", Options::with_worker());
    let root = f.dir.join("observe-scratch");
    let runner = DryRunner::new(
        f.module.rt.clone(),
        Arc::new(f.catalog.clone()),
        Arc::new(InspectScratch(root.clone())),
        f.module.pool.clone(),
        DryRunConfig::new(root.clone()),
        f.module.rt.config().clone(),
        Arc::default(),
    );
    let mut request = DryRunRequest {
        script: "const n = ((await kv.get('count')) ?? 0) + 1; await kv.set('count', n);
                 const approval = await ops.call('mock', 'echo', {});
                 const mutation = await ops.call('mock', 'send', {}).catch(e => e.data.code);
                 return {n, approval, mutation};"
            .into(),
        manifest: schedule_manifest("flow-preview-effects", json!({"interval":"1h"})).to_string(),
        author: "SYNAPSE".into(),
        loop_override: false,
        mode: Mode::Live,
        trigger: DryTrigger::Schedule {
            window: Some(Duration::from_secs(2 * 3600)),
        },
        now_ms: common::T0,
    };
    let expected = |n| json!({"n":n,"approval":{"state":"approved","ref":"dry-run","schedules":0,"cards":0,"outbox":0},"mutation":"captured"});
    let before = real_runs(&f);
    let summary = runner.run(&request).unwrap();
    let runs = summary["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["result"], expected(1), "{summary:#}");
    assert_eq!(runs[1]["result"], expected(2), "{summary:#}");

    request.trigger = DryTrigger::Synthetic(json!({"kind":"synthetic"}));
    let summary = runner.run(&request).unwrap();
    assert_eq!(summary["runs"][0]["result"], expected(1), "{summary:#}");

    request.trigger = DryTrigger::Schedule {
        window: Some(Duration::from_secs(1)),
    };
    assert_eq!(runner.run(&request).unwrap()["runs"], json!([]));
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    assert_eq!(real_runs(&f), before);
}

#[test]
fn dry_run_cleans_up_scratch_after_worker_acquisition_fails() {
    use basal_module::dryrun::{DryRunError, DryRunRequest, DryTrigger, Mode};

    let f = fixture("dry-worker-error", Options::default());
    f.module.pool.stop();
    let error = f
        .module
        .dry
        .run(&DryRunRequest {
            script: "return 1;".into(),
            manifest: schedule_manifest("flow-preview", json!({"interval":"1h"})).to_string(),
            author: "SYNAPSE".into(),
            loop_override: false,
            mode: Mode::Capture,
            trigger: DryTrigger::Synthetic(json!({})),
            now_ms: common::T0,
        })
        .unwrap_err();
    assert!(
        matches!(error, DryRunError::Failed(ref detail) if detail == "the pool is stopped"),
        "{error}"
    );
    assert_eq!(std::fs::read_dir(f.dir.join("dry-run")).unwrap().count(), 0);
}

#[test]
fn omitted_digest_action_in_dry_runs_is_the_recipient_digest_max() {
    for cap in ["silent", "piggyback", "wake"] {
        let f = fixture("dry-digest-default", Options::default());
        let mut m = schedule_manifest("flow-default", json!({"interval":"1h"}));
        m["sinks"][0]["digest_max"] = json!(cap);
        let reply = install(
            &f,
            &agent("SYNAPSE"),
            "await sink.digest('SYNAPSE',{title:'x'}).catch(()=>null); return 1;",
            &m,
        );
        let run = &reply["dry_run"]["runs"][0];
        assert_eq!(run["calls"][0]["sink"]["requested"], cap);
        assert_eq!(run["calls"][0]["sink"]["effective"], cap);
        assert_eq!(f.mock.total_sends(), 0);
    }
}

#[test]
fn combined_trigger_dry_run_accepts_either_synthetic_kind_and_replays_schedule() {
    let f = fixture("dry-combined", Options::with_worker());
    let mut manifest = events_manifest("combined");
    manifest["trigger"]["schedule"] = json!({"interval":"6h"});
    let reply = install(&f, &agent("SYNAPSE"), "return trigger.kind;", &manifest);
    assert_eq!(reply["dry_run"]["window"]["kind"], "schedule");
    assert_eq!(reply["dry_run"]["runs"].as_array().unwrap().len(), 4);
    for run in reply["dry_run"]["runs"].as_array().unwrap() {
        assert_eq!(run["result"], "schedule");
    }
    for (payload, expected) in [
        (
            json!({"kind":"schedule","due":"2026-05-01T00:00:00Z"}),
            "schedule",
        ),
        (
            json!({"event":{"module":"plexus","name":"pull_request_review","version":1,
            "event_key":"0".repeat(64),"headers":{},"body":{"verified":true}}}),
            "event",
        ),
    ] {
        let summary = dry_run(
            &f,
            &agent("SYNAPSE"),
            json!({"flow_id":"combined","trigger":payload}),
        )
        .unwrap();
        assert_eq!(summary["runs"][0]["state"], "succeeded", "{summary}");
        assert_eq!(summary["runs"][0]["result"], expected, "{summary}");
    }
}
