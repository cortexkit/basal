//! `basal-rig-contract`: basal's live contract suite against the real
//! prefrontal on the ckdev-flows rig (`script/flows-rig.sh` builds and
//! describes the rig).
//!
//! `script/flows-rig.sh test` runs it, in the rig's environment, against a
//! started rig:
//!
//! ```text
//! basal-rig-contract --core-store <file> --basal-store <file>
//!     --machine-id <file> --kill-file <file> --results <file>
//!     --project-id <pj-…> [--no-kill-hook] [--packages | --ongoing-agent <id>]
//!     --project-root <rig project directory>
//! ```
//!
//! `--no-kill-hook` is for a rig running a staged production ck-basal
//! (`flows-rig.sh place --from-stage`). It lacks both the kill switch and the
//! journal projection; crash and board.read evidence cases are not run.
//! `--packages` runs only setup, packages and cleanup, with the other groups
//! reported as not run. Its results never claim a complete suite pass.
//!
//! `--ongoing-agent <id>` tests only a watch without an end date. The scripted
//! operator starts and ends it for an existing test assistant in the rig,
//! identified by agent ID. This checks both stores without a hire or a chat.
//!
//! In the other modes, Agent Coordination hires a head for the project that
//! `flows-rig.sh` registered with the rig's own Entorhinal. The supervised
//! runner stand-in carries the agent's calls on the hired head's scope.
//!
//! The connection file comes from `SUBC_CONNECTION_FILE`, which the rig sets.
//! Every check is printed as it runs and written, with the replies core and
//! basal gave, to the results file. The exit status is 0 only when every
//! check passed.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use basal_rig::carrier::MODULE as RUNNER;
use basal_rig::client::{AGENT_HIRE, Client, Refusal, Reply, evidence, suite_identity};
use basal_rig::flows::{self, Flow};
use basal_rig::stores::{
    BasalStore, Call, CoreStore, KIND_SINK_DIGEST, KIND_SINK_STATUS, Receipt, Run,
};
use serde_json::{Map, Value, json};
use subc_protocol::BindIdentity;

#[path = "basal-rig-contract/board_cases.rs"]
mod board_cases;
#[path = "basal-rig-contract/codemode_cases.rs"]
mod codemode_cases;
#[path = "basal-rig-contract/ownership.rs"]
mod ownership;
#[path = "basal-rig-contract/package_cases.rs"]
mod package_cases;
#[path = "basal-rig-contract/policy_cases.rs"]
mod policy_cases;
#[path = "basal-rig-contract/seeded.rs"]
mod seeded;
#[cfg(windows)]
#[path = "basal-rig-contract/windows.rs"]
mod windows;

const CORE: &str = "prefrontal";
const BASAL: &str = "basal";
const SETUP_WAIT: Duration = Duration::from_secs(30);
/// How long a flow approved now may take to finish its first run: up to a
/// minute to its cron boundary, plus the run itself.
const RUN_WAIT: Duration = Duration::from_secs(150);
/// The crash case's name, shared by the case and its not-run record.
const CRASH_CASE: &str = "exactly once across a kill -9 of ck-basal";
const NO_KILL_HOOK_REASON: &str =
    "the staged ck-basal is a production build without the rig-only hooks";
struct Args {
    connection_file: PathBuf,
    core_store: PathBuf,
    basal_store: PathBuf,
    machine_id: PathBuf,
    kill_file: PathBuf,
    results: PathBuf,
    project_id: String,
    project_root: PathBuf,
    /// Staged ck-basal has neither the kill switch nor journal evidence.
    no_kill_hook: bool,
    packages: bool,
    ongoing_agent: Option<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut values = std::collections::HashMap::new();
    let mut no_kill_hook = false;
    let mut packages = false;
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        if flag == "--no-kill-hook" {
            no_kill_hook = true;
            continue;
        }
        if flag == "--packages" {
            packages = true;
            continue;
        }
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        values.insert(flag, PathBuf::from(value));
    }
    let ongoing_agent = values
        .remove("--ongoing-agent")
        .map(|id| {
            id.into_os_string()
                .into_string()
                .map_err(|_| "invalid agent")
        })
        .transpose()?;
    if ongoing_agent.is_some() && (packages || ongoing_agent.as_deref() == Some("")) {
        return Err("--ongoing-agent requires an agent and runs alone".into());
    }
    let mut take = |flag: &str| {
        values
            .remove(flag)
            .ok_or_else(|| format!("{flag} is required"))
    };
    let rig_root = take("--rig-root")?;
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or("missing isolated HOME")?;
    validate_rig_root(&rig_root, &home)?;
    let args = Args {
        connection_file: std::env::var_os("SUBC_CONNECTION_FILE")
            .map(PathBuf::from)
            .ok_or("SUBC_CONNECTION_FILE is not set; run this through flows-rig.sh test")?,
        core_store: take("--core-store")?,
        basal_store: take("--basal-store")?,
        machine_id: take("--machine-id")?,
        kill_file: take("--kill-file")?,
        results: take("--results")?,
        project_id: take("--project-id")?.to_string_lossy().into_owned(),
        project_root: take("--project-root")?,
        no_kill_hook,
        packages,
        ongoing_agent,
    };
    match values.keys().next() {
        Some(unknown) => Err(format!("unknown argument {unknown}")),
        None => Ok(args),
    }
}

fn validate_rig_root(root: &std::path::Path, home: &std::path::Path) -> Result<(), String> {
    if !root.is_absolute() || home != root.join("home") {
        return Err("--rig-root must be absolute and contain the isolated HOME".into());
    }
    Ok(())
}

fn now_ms() -> i64 {
    i64::try_from(basal_proto::util::unix_millis()).unwrap_or(i64::MAX)
}

// ------------------------------------------------------------------ report

/// One case: its checks, in order, and the replies it saw.
struct Case {
    name: String,
    checks: Vec<Value>,
    evidence: Map<String, Value>,
    /// Why the case was not run, for a case the rig cannot exercise.
    not_run: Option<String>,
    /// Why an operation cannot complete, such as a provider rejecting the package card schema.
    blocked: Option<String>,
}

impl Case {
    fn new(name: &str) -> Self {
        println!("== {name}");
        Self {
            name: name.into(),
            checks: Vec::new(),
            evidence: Map::new(),
            not_run: None,
            blocked: None,
        }
    }

    fn skipped(name: &str, reason: &str) -> Self {
        println!("== {name}\n  NOT RUN: {reason}");
        Self {
            name: name.into(),
            checks: Vec::new(),
            evidence: Map::new(),
            not_run: Some(reason.into()),
            blocked: None,
        }
    }

    fn check(&mut self, what: &str, ok: bool, detail: Value) -> bool {
        println!("  {} {what}", if ok { "PASS" } else { "FAIL" });
        if !ok {
            println!("       {detail}");
        }
        self.checks
            .push(json!({ "check": what, "passed": ok, "detail": detail }));
        ok
    }

    fn record(&mut self, key: &str, value: Value) {
        self.evidence.insert(key.into(), value);
    }

    fn finish(&mut self) {
        if self.checks.is_empty() && self.not_run.is_none() {
            self.check(
                "case ran checks or explicitly records NOT RUN",
                false,
                json!(self.name),
            );
        }
    }

    fn passed(&self) -> bool {
        !self.checks.is_empty() && self.checks.iter().all(|c| c["passed"] == true)
    }

    fn to_json(&self) -> Value {
        if let Some(reason) = &self.blocked {
            return json!({"case":self.name,"passed":Value::Null,"blocked":reason,"checks":self.checks,"evidence":self.evidence});
        }
        match &self.not_run {
            // `passed` is null, not false and not true: nothing was checked.
            Some(reason) => json!({
                "case": self.name,
                "passed": Value::Null,
                "not_run": reason,
                "checks": self.checks,
                "evidence": self.evidence,
            }),
            None => json!({
                "case": self.name,
                "passed": self.passed(),
                "checks": self.checks,
                "evidence": self.evidence,
            }),
        }
    }
}

// ------------------------------------------------------------------ waiting

async fn poll<T, F, Fut>(timeout: Duration, mut attempt: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = attempt().await {
            return Some(value);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// Core can refuse a bind during startup, or reject an approved start folder
// until its local placement snapshot catches up. Neither refusal writes a hire.
async fn retry_hire<T>(
    wait: Duration,
    mut attempt: impl AsyncFnMut() -> Result<T, Refusal>,
) -> Result<T, Refusal> {
    let deadline = tokio::time::Instant::now() + wait;
    let mut last_refusal = None;
    loop {
        match tokio::time::timeout_at(deadline, attempt()).await {
            Ok(Err(refusal))
                if matches!(refusal.code.as_str(), "bind_busy" | "invalid_start_folder") =>
            {
                let retry_at = tokio::time::Instant::now() + Duration::from_millis(500);
                if retry_at >= deadline {
                    return Err(refusal);
                }
                tokio::time::sleep_until(retry_at).await;
                if tokio::time::Instant::now() >= deadline {
                    return Err(refusal);
                }
                let waiting_for = if refusal.code == "bind_busy" {
                    "Prefrontal bind readiness"
                } else {
                    "Prefrontal's project placement refresh"
                };
                println!("  RETRY {AGENT_HIRE}: waiting for {waiting_for} ({refusal})");
                last_refusal = Some(refusal);
            }
            Ok(result) => return result,
            Err(_) => {
                return Err(last_refusal.unwrap_or_else(|| Refusal {
                    code: "transport".into(),
                    message: format!("{AGENT_HIRE} timed out before Prefrontal replied"),
                }));
            }
        }
    }
}

// ------------------------------------------------------------------ the rig

struct Rig {
    client: Client,
    core: CoreStore,
    basal: BasalStore,
    kill_file: PathBuf,
}

/// The hired head's registry identity and the runner's bound native session.
struct Agent {
    name: String,
    id: String,
    session: String,
}

/// The first string at `key` anywhere in `value`.
fn find_str(value: &Value, key: &str) -> Option<String> {
    match value {
        Value::Object(map) => map
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| map.values().find_map(|v| find_str(v, key))),
        Value::Array(items) => items.iter().find_map(|v| find_str(v, key)),
        _ => None,
    }
}

fn code(reply: &Reply) -> Option<&str> {
    reply.as_ref().err().map(|r| r.code.as_str())
}

fn install_params(flow: &Flow) -> Value {
    json!({ "script": flow.script, "manifest": flow.manifest })
}

fn card_decision_settled(
    choice: &str,
    hash: &str,
    version: i64,
    paused: bool,
    basal: &Value,
) -> bool {
    basal["code_hash"] == hash
        && basal["decided_at_ms"].as_i64().is_some()
        && if choice == "approve" {
            basal["approved_at_ms"].as_i64().is_some()
                && basal["state"] == "approved"
                && basal["approved_version"] == version
                && basal["flow_state"] == if paused { "disabled" } else { "enabled" }
        } else {
            basal["approved_at_ms"].is_null()
                && basal["state"] == "declined"
                && basal["approved_version"].is_null()
        }
}

async fn await_card_decision(
    rig: &Rig,
    case: &mut Case,
    flow: &Flow,
    intent: (i64, &str),
    choice: &str,
    paused: bool,
    answered_at_ms: i64,
) -> bool {
    let (attempt, hash) = intent;
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let basal = rig.basal.install_decision(&flow.id, flow.version, attempt);
        let decision = basal.as_ref().ok().and_then(Option::as_ref);
        let settled =
            decision.is_some_and(|b| card_decision_settled(choice, hash, flow.version, paused, b));
        if settled || Instant::now() >= deadline {
            case.record("card_latency", json!({"answer_at_ms":answered_at_ms,"observed_at_ms":now_ms(),
                "basal_decided_after_ms":decision.and_then(|v| v["decided_at_ms"].as_i64()).map(|t|t-answered_at_ms),
                "basal_approved_after_ms":decision.and_then(|v| v["approved_at_ms"].as_i64()).map(|t|t-answered_at_ms)}));
            return case.check(
                "basal settled the exact card decision before dependent operations",
                settled,
                json!(basal),
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

impl Rig {
    async fn flow(&self, agent: &Agent, action: &str, arguments: Value) -> Reply {
        self.client.flow(&agent.id, action, arguments).await
    }

    /// The agent's `flow.list` entry, if basal lists the flow.
    async fn listed(&self, agent: &Agent, flow_id: &str) -> (Reply, Option<Value>) {
        let listed = self
            .flow(agent, "list", json!({ "flow_ids": [flow_id] }))
            .await;
        let entry = listed.as_ref().ok().and_then(|r| {
            r["flows"]
                .as_array()?
                .iter()
                .find(|f| f["flow_id"] == flow_id)
                .cloned()
        });
        (listed, entry)
    }

    async fn answer(&self, case: &mut Case, card: &Value, choice: &str) -> Reply {
        let id = card_id(card);
        let params = json!({ "elicitationId": id, "choiceId": choice });
        if needs_presence(card, choice) {
            // The test daemon attests this local route as the desktop. Cingulate
            // asks it for confirmation; the driver never reports userPresence.
            let reply = self
                .client
                .call(
                    "cingulate",
                    &BindIdentity::new("ckdev-flows-card-answer", "basal-rig:card-answer"),
                    "consent.answer",
                    params.clone(),
                )
                .await;
            case.record(
                "presence_answer",
                json!({"request":params,"reply":evidence(&reply)}),
            );
            reply
        } else {
            self.client.operator("consent.answer", params).await
        }
    }

    /// basal's health entry for one flow, read as the operator.
    async fn health(&self, flow_id: &str) -> Option<Value> {
        let health = self
            .client
            .basal_as_operator("flow.health", json!({ "flow_ids": [flow_id] }))
            .await
            .ok()?;
        health["flows"]
            .as_array()?
            .iter()
            .find(|f| f["flow_id"] == flow_id)
            .cloned()
    }

    async fn wait_card_state(&self, flow: &Flow, want: &str) -> Option<String> {
        poll(Duration::from_secs(20), || async {
            let state = self.basal.card_state(&flow.id, flow.version).ok()??;
            (state == want).then_some(state)
        })
        .await
    }

    async fn wait_enabled(&self, flow: &Flow) -> Option<Value> {
        poll(Duration::from_secs(20), || async {
            let entry = self.health(&flow.id).await?;
            (entry["state"] == "enabled" && entry["approved_version"] == flow.version)
                .then_some(entry)
        })
        .await
    }

    /// The first run of `flow` once it has ended.
    async fn first_run(&self, flow: &Flow) -> Option<Run> {
        poll(RUN_WAIT, || async {
            let runs = self.basal.runs(&flow.id).ok()?;
            runs.into_iter().next().filter(Run::ended)
        })
        .await
    }

    async fn disable(&self, flow_id: &str) -> Reply {
        self.client
            .basal_as_operator(
                "flow.disable",
                json!({ "flow_id": flow_id, "reason": "basal rig contract suite" }),
            )
            .await
    }
}

fn card_id(card: &Value) -> String {
    find_str(card, "elicitationId")
        .or_else(|| find_str(card, "elicitation_id"))
        .unwrap_or_default()
}

fn needs_presence(card: &Value, choice: &str) -> bool {
    card["requirePresence"] == true && !matches!(choice, "decline" | "deny")
}

fn card_answered(reply: &Value, card: &Value, choice: &str) -> bool {
    let answered = &reply["elicitation"];
    reply["ok"] == true
        && answered["state"] == "answered"
        && answered["elicitationId"] == card["elicitationId"]
        && answered["answeredChoiceId"] == choice
        && if needs_presence(card, choice) {
            answered["presence"] == "verified"
        } else {
            answered.get("presence").is_none()
        }
}

/// Operator cards omit the install attempt number. Basal stores a consent-card
/// ID for each flow/version/attempt/code-hash intent, so compare that ID as well
/// as the card's visible flow/version/hash to avoid answering another attempt.
fn install_card_matches(card: &Value, intent: &Value) -> bool {
    let id = intent["elicitation_id"]
        .as_str()
        .filter(|id| !id.is_empty());
    id.is_some_and(|id| card_id(card) == id)
        && intent["attempt"]
            .as_i64()
            .is_some_and(|attempt| attempt > 0)
        && intent["flow_id"].as_str().is_some_and(|id| !id.is_empty())
        && intent["version"]
            .as_i64()
            .is_some_and(|version| version > 0)
        && intent["code_hash"]
            .as_str()
            .is_some_and(|hash| !hash.is_empty())
        && card["kind"] == "flow_install"
        && card["flowInstall"]["flow_id"] == intent["flow_id"]
        && card["flowInstall"]["version"] == intent["version"]
        && card["flowInstall"]["code_hash"] == intent["code_hash"]
}

/// A successful absence requires reading through the last page. A failed list
/// or malformed continuation is not evidence that a card was never filed.
async fn find_pending_card(
    rig: &Rig,
    matches: impl Fn(&Value) -> bool,
) -> Result<Option<(Value, usize)>, String> {
    let mut params = json!({});
    let mut seen = std::collections::HashSet::new();
    for page in 1..=100 {
        let listed = rig
            .client
            .operator("consent.list_pending", params)
            .await
            .map_err(|error| error.to_string())?;
        if serde_json::to_vec(&listed)
            .map_err(|error| error.to_string())?
            .len()
            > 3 * 1024 * 1024
        {
            return Err("Cingulate pending-card page exceeded 3 MiB".into());
        }
        let records = listed["records"]
            .as_array()
            .ok_or("Cingulate pending-card page lacks records")?;
        if let Some(summary) = records.iter().find(|c| matches(c)) {
            return Ok(Some((summary.clone(), page)));
        }
        let Some(next) = listed.get("continuation").filter(|next| !next.is_null()) else {
            return Ok(None);
        };
        if !next.is_object() || !seen.insert(next.to_string()) {
            return Err(
                "Cingulate returned a malformed or repeated pending-card continuation".into(),
            );
        }
        params = json!({"continuation":next});
    }
    Err("Cingulate pending-card list exceeded 100 pages".into())
}

/// The pending list omits the raw package and flow payloads; get supplies them.
async fn consent_card(
    rig: &Rig,
    matches: impl Fn(&Value) -> bool,
) -> Option<(Value, Value, usize)> {
    let (summary, page) = find_pending_card(rig, &matches).await.ok()??;
    let full = rig
        .client
        .operator("consent.get", json!({"elicitationId":card_id(&summary)}))
        .await
        .ok()?;
    (card_id(&full) == card_id(&summary) && matches(&full)).then_some((summary, full, page))
}

/// The value of the card fact labelled `label`.
fn fact<'a>(card: &'a Value, label: &str) -> Option<&'a str> {
    card["facts"]
        .as_array()?
        .iter()
        .find(|f| f["label"] == label)
        .and_then(|f| f["value"].as_str())
}

fn capability_row<'a>(card: &'a Value, label: &str) -> Option<&'a Value> {
    card["capabilities"]["rows"]
        .as_array()?
        .iter()
        .find(|row| row["label"] == label)
}

/// Render the manifest-dependent presentation independently of the filed card.
/// The live catalog and dry-run details can affect other rows, which are
/// compared separately against Basal's recorded request.
fn render_manifest_card(flow: &Flow) -> Result<Value, String> {
    use basal_core::card_render::{
        self, AgentNames, Author, CardInput, FlowDetails, History, Version,
    };
    let catalog = [
        json!({"module_id":"cingulate", "capabilities":{"provides":[card_render::CARD_EXPLANATIONS]}}),
    ];
    card_render::flow(
        &CardInput {
            version: Version {
                manifest_json: &flow.manifest,
                script: &flow.script,
            },
            history: History::default(),
            attempt: 1,
            install_id: "rig-render",
            provider: "cingulate",
            catalog: &catalog,
        },
        &FlowDetails {
            author: Author::Local,
            removed_before: false,
            came_along: false,
            session_ref: None,
            agent_names: &AgentNames::default(),
            audience_name: None,
            workspace_name_error: None,
            room_titles: &[],
            deferred_digest_agents: &[],
            warnings: &Value::Null,
            dry_run_summary: &Value::Null,
            dry_run_text: None,
            secrets: &[],
        },
    )
    .map_err(|error| error.message)
}

/// Checks the renderer's presentation, its phone projection and exact payload bytes.
fn check_rendered(case: &mut Case, card: &Value, flow: &Flow, sent_request: &Value) {
    let manifest = flow.manifest_value();
    let expected_version = manifest["version"]
        .as_i64()
        .map(|version| version.to_string());
    case.check(
        "card fact 'Automation' matches the manifest as plain text",
        fact(card, "Automation") == manifest["id"].as_str(),
        json!({ "rendered": fact(card, "Automation"), "expected": manifest["id"] }),
    );
    case.check(
        "card fact 'Version' matches the manifest as plain text",
        fact(card, "Version") == expected_version.as_deref(),
        json!({ "rendered": fact(card, "Version"), "expected": expected_version }),
    );
    let rendered = render_manifest_card(flow);
    case.check(
        "the explanation matches Basal's rendered manifest text",
        rendered.as_ref().is_ok_and(|expected| {
            expected["explanation"].is_object() && card["explanation"] == expected["explanation"]
        }),
        json!({"card":card["explanation"],"renderer":rendered.as_ref().map(|r| &r["explanation"])}),
    );

    let calculated_hash =
        basal_core::ids::hex(&basal_core::ids::code_hash(&flow.script, &flow.manifest));
    case.check(
        "card fact 'Code hash' matches basal's computed code hash",
        fact(card, "Code hash") == Some(calculated_hash.as_str()),
        json!({ "rendered": fact(card, "Code hash"), "expected": &calculated_hash }),
    );

    let facts_have_values = card["facts"].as_array().is_some_and(|facts| {
        !facts.is_empty()
            && facts.iter().all(|fact| {
                fact["value"].as_str().is_some_and(|value| {
                    !value.trim().is_empty() && !value.trim().eq_ignore_ascii_case("not stated")
                })
            })
    });
    case.check(
        "facts without a value are omitted instead of shown as a placeholder",
        facts_have_values,
        card["facts"].clone(),
    );

    if manifest["trigger"]["schedule"].is_object() {
        let expected = rendered
            .as_ref()
            .ok()
            .and_then(|r| capability_row(r, "Runs"));
        let runs = capability_row(card, "Runs");
        case.check(
            "the structured Runs row matches Basal's rendered schedule",
            expected.is_some() && runs == expected,
            json!({"card":runs,"renderer":expected}),
        );
    }
    case.check(
        "Cingulate preserves Basal's complete facts and structured capability rows",
        sent_request["capabilities"]["rows"].is_array()
            && card["capabilities"] == sent_request["capabilities"]
            && card["facts"] == sent_request["facts"],
        json!({"card_facts":card["facts"],"sent_facts":sent_request["facts"],
            "card_capabilities":card["capabilities"],"sent_capabilities":sent_request["capabilities"]}),
    );

    let sent_install = &sent_request["flow_install"];
    let computed_hash_matches_request = sent_install["code_hash"] == calculated_hash;
    case.check(
        "the card is a flow_install card for this flow version",
        card["kind"] == "flow_install"
            && card["flowInstall"]["flow_id"] == flow.id.as_str()
            && card["flowInstall"]["version"] == flow.version,
        json!({ "kind": card["kind"], "flowInstall.flow_id": card["flowInstall"]["flow_id"] }),
    );
    case.check(
        "flow_install.script is byte-equal to what basal sent",
        card["flowInstall"]["script"].as_str() == sent_install["script"].as_str()
            && sent_install["script"].as_str() == Some(flow.script.as_str()),
        json!({ "card": card["flowInstall"]["script"], "sent": sent_install["script"] }),
    );
    case.check(
        "source.text is byte-equal to the script basal sent",
        card["source"]["text"].as_str() == Some(flow.script.as_str())
            && sent_install["script"].as_str() == Some(flow.script.as_str()),
        json!({ "source": card["source"]["text"], "sent": sent_install["script"] }),
    );
    case.check(
        "flow_install.manifest_json is byte-equal to what basal sent",
        card["flowInstall"]["manifest_json"].as_str() == sent_install["manifest_json"].as_str()
            && sent_install["manifest_json"].as_str() == Some(flow.manifest.as_str()),
        json!({ "card": card["flowInstall"]["manifest_json"], "sent": sent_install["manifest_json"] }),
    );
    case.check(
        "flow_install.code_hash is byte-equal to the computed hash basal sent",
        computed_hash_matches_request
            && card["flowInstall"]["code_hash"].as_str() == sent_install["code_hash"].as_str(),
        json!({ "card": card["flowInstall"]["code_hash"], "sent": sent_install["code_hash"], "computed": &calculated_hash }),
    );
    case.check(
        "Cingulate's dryRunText preserves Basal's top-level dry_run_text",
        card.get("dryRunText") == sent_request.get("dry_run_text"),
        json!({"card":card.get("dryRunText"),"sent":sent_request.get("dry_run_text")}),
    );
}

/// The choice id of the card option with `id`, if the card offers it.
fn option(card: &Value, id: &str) -> Option<String> {
    card["options"]
        .as_array()?
        .iter()
        .find(|o| o["id"] == id)
        .map(|_| id.to_owned())
}

// ------------------------------------------------------------------ the contract cases

async fn reset(rig: &Rig, case: &mut Case) {
    // Flows a previous run of the suite left enabled would keep running on
    // their schedules; disable them so this run's counts and its kill switch
    // see only this run's flows.
    let health = rig
        .client
        .basal_as_operator("flow.health", Value::Null)
        .await;
    case.check(
        "the callosum stub reaches basal's operator-only flow.health",
        health.is_ok(),
        evidence(&health),
    );
    let mut disabled = Vec::new();
    if let Ok(health) = &health {
        for flow in health["flows"].as_array().into_iter().flatten() {
            let id = flow["flow_id"].as_str().unwrap_or("");
            if id.starts_with("rig-") && flow["state"] == "enabled" {
                disabled.push(json!({ "flow_id": id, "reply": evidence(&rig.disable(id).await) }));
            }
        }
    }
    case.record("disabled_leftover_flows", Value::Array(disabled));
    let _ = std::fs::remove_file(&rig.kill_file);
}

async fn hire_agent(rig: &Rig, case: &mut Case, tag: &str, args: &Args) -> Result<Agent, String> {
    let name = format!("RigAgent{tag}");

    // Keep the spelling that the launcher verified against Entorhinal.
    let start_folder = args
        .project_root
        .to_str()
        .ok_or("project root is not UTF-8")?;
    let request_key = format!("rig-head-{tag}");
    let hired = retry_hire(SETUP_WAIT, async || {
        rig.client
            .hire_project_head(&request_key, &name, &args.project_id, start_folder)
            .await
    })
    .await;
    if !case.check(
        "the operator hires and starts the project's head in the approved folder",
        hired.is_ok(),
        match &hired {
            Ok(id) => json!({"agent_id":id,"start_folder":start_folder}),
            Err(error) => json!({"code":error.code,"message":error.message}),
        },
    ) {
        return Err("no hired test head".into());
    }
    let id = hired.map_err(|error| error.to_string())?;
    let received = rig.client.observe_head(&id).await;
    if !case.check(
        "the runner accepted exactly one first note on the hired head's scope for the exact folder",
        received.as_ref().is_ok_and(|value| {
            value["session"]
                .as_str()
                .is_some_and(|session| !session.is_empty())
                && value["start_folder"] == start_folder
                && value["first_note"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
                && value["accepted_notes"] == 1
        }),
        evidence(&received),
    ) {
        return Err("the hired head has no verified first runner note".into());
    }
    let received = received.map_err(|error| error.to_string())?;
    let session = received["session"]
        .as_str()
        .expect("validated session")
        .to_owned();

    let second = rig
        .client
        .hire_project_head(
            &format!("rig-second-{tag}"),
            &format!("RigSecondHead{tag}"),
            &args.project_id,
            start_folder,
        )
        .await;
    case.check(
        "agent.hire refuses a second head for the project with placement_taken",
        second
            .as_ref()
            .is_err_and(|error| error.code == "placement_taken"),
        match &second {
            Ok(id) => json!({"agent_id":id}),
            Err(error) => json!({"code":error.code,"message":error.message}),
        },
    );

    // Head registration and scope publication are asynchronous. Retry until
    // the daemon admits the head's first list and record distinct refusals.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut refusals: Vec<Value> = Vec::new();
    let listed = loop {
        let listed = rig.client.flow(&id, "list", json!({})).await;
        if listed.is_ok() || Instant::now() >= deadline {
            break listed;
        }
        if refusals.last() != Some(&evidence(&listed)) {
            refusals.push(evidence(&listed));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    case.record("scope_refusals_before_admission", Value::Array(refusals));
    case.record("first_list", evidence(&listed));
    let copies = listed.as_ref().ok().and_then(|r| {
        let flows = r["flows"].as_array()?;
        Some(
            flows
                .iter()
                .map(|flow| {
                    let flow_id = flow["flow_id"]
                        .as_str()
                        .ok_or_else(|| "missing flow_id".to_owned())?;
                    rig.basal.persona_copy(flow_id, &id)
                })
                .collect::<Result<Vec<_>, _>>(),
        )
    });
    case.check(
        "basal lists only automatic swe-head persona copies, including board-tidy",
        listed.as_ref().is_ok_and(|r| r["as_of"].is_i64())
            && copies
                .as_ref()
                .and_then(|c| c.as_ref().ok())
                .is_some_and(|copies| {
                    copies
                        .iter()
                        .any(|c| c.as_ref().is_some_and(|c| c["package"] == "board-tidy"))
                        && copies
                            .iter()
                            .all(|c| c.as_ref().is_some_and(|c| c["persona"] == "swe-head"))
                }),
        json!({"list":evidence(&listed),"copies":copies}),
    );
    // A plain route to basal bound with the head's harness and session is
    // not stamped with the head's scope, so basal sees a local caller there,
    // whom flow.health tells it needs the attested operator.
    let plain = rig
        .client
        .call(
            BASAL,
            &BindIdentity::new(RUNNER, &session),
            "flow.health",
            Value::Null,
        )
        .await;
    case.check(
        "basal sees a plain route bound with the head's identity as a local caller, not as the agent",
        code(&plain) == Some("operator_attestation_required"),
        evidence(&plain),
    );
    // basal checks a manifest's agent names against core's `agent.list` at
    // install. The agent's entry is recorded so its shape can be compared
    // with the entry basal's fake core (`tests/wire/mod.rs`) answers.
    let listed = rig
        .client
        .call(CORE, &suite_identity(), "agent.list", json!({}))
        .await;
    case.record(
        "agent_list_entry",
        match &listed {
            Ok(list) => list["agents"]
                .as_array()
                .and_then(|agents| agents.iter().find(|a| a["agent_id"] == id.as_str()))
                .cloned()
                .unwrap_or(Value::Null),
            Err(_) => evidence(&listed),
        },
    );
    Ok(Agent { name, id, session })
}

/// Installs `flow`, as a local caller or on the agent's scoped route,
/// reads its card, checks the rendered rows, answers it and returns the card.
async fn install_and_answer(
    rig: &Rig,
    case: &mut Case,
    flow: &Flow,
    agent: Option<&Agent>,
    choice: &str,
) -> Option<Value> {
    install_with_pause(rig, case, flow, agent, choice, false).await
}

async fn install_with_pause(
    rig: &Rig,
    case: &mut Case,
    flow: &Flow,
    agent: Option<&Agent>,
    choice: &str,
    pause_before_approval: bool,
) -> Option<Value> {
    let route = agent
        .map(InstallRoute::Agent)
        .unwrap_or(InstallRoute::Local);
    install_with_route(rig, case, flow, route, choice, pause_before_approval).await
}

enum InstallRoute<'a> {
    Local,
    Operator,
    Agent(&'a Agent),
}

async fn install_with_route(
    rig: &Rig,
    case: &mut Case,
    flow: &Flow,
    route: InstallRoute<'_>,
    choice: &str,
    pause_before_approval: bool,
) -> Option<Value> {
    let installed = match route {
        InstallRoute::Agent(agent) => rig.flow(agent, "install", install_params(flow)).await,
        InstallRoute::Operator => {
            rig.client
                .basal_as_operator("flow.install", install_params(flow))
                .await
        }
        InstallRoute::Local => {
            rig.client
                .call(
                    BASAL,
                    &suite_identity(),
                    "flow.install",
                    install_params(flow),
                )
                .await
        }
    };
    case.record("install_reply", evidence(&installed));
    if !case.check(
        "basal accepts the install and holds it pending consent",
        installed.as_ref().is_ok_and(|r| r["state"] == "pending"),
        evidence(&installed),
    ) {
        return None;
    }
    let reply = installed.as_ref().ok()?;
    if !case.check(
        "basal's pending reply identifies this flow version, attempt and code hash",
        reply["flow_id"] == flow.id
            && reply["version"] == flow.version
            && reply["attempt"].as_i64().is_some_and(|a| a > 0)
            && reply["code_hash"].as_str().is_some_and(|h| !h.is_empty()),
        reply.clone(),
    ) {
        return None;
    }
    let attempt = reply["attempt"].as_i64()?;
    let hash = reply["code_hash"].as_str()?;
    let intent = rig
        .basal
        .install_card(&flow.id, flow.version, attempt, hash);
    case.record("install_intent", json!(&intent));
    if !case.check(
        "basal persisted this exact flow, version, attempt and code hash for cingulate",
        intent.as_ref().is_ok_and(|i| {
            i.as_ref().is_some_and(|i| {
                i["provider"] == "cingulate"
                    && i["request"]["flow_install"]["script"] == flow.script
                    && i["request"]["flow_install"]["manifest_json"] == flow.manifest
            })
        }),
        json!(&intent),
    ) {
        return None;
    }
    let intent = intent.ok().flatten()?;
    let card = poll(Duration::from_secs(20), || {
        consent_card(rig, |c| install_card_matches(c, &intent))
    })
    .await;
    let Some(card) = card else {
        case.check(
            "cingulate lists and serves the exact install intent's flow_install card",
            false,
            json!(intent),
        );
        return None;
    };
    let (summary, card, pages) = card;
    case.check(
        "cingulate lists and serves the exact install intent's flow_install card",
        true,
        json!({"summary":summary,"pages":pages}),
    );
    case.record("card", card.clone());
    check_rendered(case, &card, flow, &intent["request"]);
    let pending = rig.health(&flow.id).await;
    case.check(
        "while its card is open, flow.health lists the flow as unapproved",
        pending
            .as_ref()
            .is_some_and(|e| e["state"] == "unapproved" && e["approved_version"].is_null()),
        pending.unwrap_or(Value::Null),
    );
    let Some(choice_id) = option(&card, choice) else {
        case.check(
            &format!("the card offers '{choice}'"),
            false,
            card["options"].clone(),
        );
        return None;
    };
    // A global flow can normally write to its foreign recipient immediately after
    // approval. Pause it first so it cannot write before core's authorship row is
    // seeded. Approval changes version/owner but does not lift flow.disable.
    if pause_before_approval {
        let paused = rig.disable(&flow.id).await;
        if !case.check(
            "pause the pending flow before approval and its first schedule boundary",
            paused.is_ok(),
            evidence(&paused),
        ) {
            return None;
        }
    }
    let answer_started_ms = now_ms();
    let answered = rig.answer(case, &card, &choice_id).await;
    case.record("answer_reply", evidence(&answered));
    if !case.check(
        &format!("the operator's '{choice}' is accepted by cingulate's consent API"),
        answered
            .as_ref()
            .is_ok_and(|r| card_answered(r, &card, &choice_id)),
        evidence(&answered),
    ) {
        return None;
    }
    let answered_at_ms = answered
        .as_ref()
        .ok()
        .and_then(|v| v["elicitation"]["answeredAtMs"].as_i64())
        .unwrap_or(answer_started_ms);
    if !await_card_decision(
        rig,
        case,
        flow,
        (attempt, hash),
        choice,
        pause_before_approval,
        answered_at_ms,
    )
    .await
    {
        return None;
    }
    Some(card)
}

async fn local_install(rig: &Rig, flow: &Flow) -> Case {
    let mut case = Case::new("install through the card: local caller");
    if let Some(card) = install_and_answer(rig, &mut case, flow, None, "approve").await {
        case.check(
            "the card's author is {local: true}",
            card["flowInstall"]["author"] == json!({ "local": true }),
            card["flowInstall"]["author"].clone(),
        );
        case.check(
            "basal renders the Author row as 'unverified local caller', never 'operator'",
            fact(&card, "Author") == Some("unverified local caller"),
            json!(fact(&card, "Author")),
        );
        let enabled = rig.wait_enabled(flow).await;
        case.check(
            "basal enables the flow at the approved version",
            enabled.is_some(),
            enabled.clone().unwrap_or(Value::Null),
        );
        case.record("health_after_approval", enabled.unwrap_or(Value::Null));
    }
    case
}

/// Basal names an agent author by the scope and agent id the daemon stamped on
/// its route.
async fn check_agent_author(rig: &Rig, case: &mut Case, card: &Value, agent: &Agent) {
    let author = &card["flowInstall"]["author"];
    let expected = rig
        .client
        .check_head_author(&agent.id, author.clone())
        .await;
    case.check(
        "the card's author contains only the head route's scope reference and agent id",
        expected.as_ref() == Ok(&Value::Bool(true)),
        json!({"author":author,"matches_runner_scope":evidence(&expected)}),
    );
    let verified = format!("{} (verified)", agent.name);
    case.check(
        "basal renders the Author row as '<agent name> (verified)'",
        fact(card, "Author") == Some(verified.as_str()),
        json!(fact(card, "Author")),
    );
}

async fn scope_install(rig: &Rig, flow: &Flow, agent: &Agent) -> Case {
    let mut case = Case::new("install through the card: agent on a scoped route");
    if let Some(card) = install_and_answer(rig, &mut case, flow, Some(agent), "approve").await {
        check_agent_author(rig, &mut case, &card, agent).await;
        let enabled = rig.wait_enabled(flow).await;
        case.check(
            "basal enables the flow at the approved version",
            enabled.is_some(),
            enabled.clone().unwrap_or(Value::Null),
        );
        case.record("health_after_approval", enabled.unwrap_or(Value::Null));
    }
    case
}

async fn declined_install(rig: &Rig, flow: &Flow) -> Case {
    let mut case = Case::new("install through the card: declined");
    if install_and_answer(rig, &mut case, flow, None, "decline")
        .await
        .is_some()
    {
        let state = rig.wait_card_state(flow, "declined").await;
        case.check(
            "basal records the card as declined",
            state.is_some(),
            json!(rig.basal.card_state(&flow.id, flow.version).ok()),
        );
        let entry = rig.health(&flow.id).await;
        case.check(
            "flow.health lists the declined flow as unapproved, with no approved version",
            entry
                .as_ref()
                .is_some_and(|e| e["state"] == "unapproved" && e["approved_version"].is_null()),
            entry.clone().unwrap_or(Value::Null),
        );
        case.record("health_after_decline", entry.unwrap_or(Value::Null));
        let install = rig.basal.approved_install(&flow.id, flow.version);
        case.check(
            "basal holds no approved install for the declined flow",
            install.as_ref().is_ok_and(Option::is_none),
            json!(install),
        );
    }
    case
}

/// Every fact envelope in `value`: an object carrying `status`.
fn envelopes<'a>(value: &'a Value, path: String, out: &mut Vec<(String, &'a Value)>) {
    if let Value::Object(map) = value {
        if map.contains_key("status") {
            out.push((path, value));
            return;
        }
        for (key, child) in map {
            envelopes(child, format!("{path}.{key}"), out);
        }
    }
}

fn rows<T>(case: &mut Case, what: &str, result: Result<Vec<T>, String>) -> Vec<T> {
    match result {
        Ok(rows) => rows,
        Err(error) => {
            case.check(what, false, json!({"error": error}));
            Vec::new()
        }
    }
}

/// Checks that each fulfilled sink write in basal's journal has exactly one
/// receipt in core, and that core holds no receipt basal did not journal.
fn check_receipts(
    case: &mut Case,
    flow: &Flow,
    agent_id: &str,
    calls: &[Call],
    receipts: &[Receipt],
) {
    let writes: Vec<&Call> = calls
        .iter()
        .filter(|c| {
            matches!(c.kind_code, KIND_SINK_DIGEST | KIND_SINK_STATUS)
                && c.settlement.as_deref() == Some("fulfilled")
        })
        .collect();
    for call in &writes {
        let matching: Vec<&Receipt> = receipts
            .iter()
            .filter(|r| {
                if call.kind_code == KIND_SINK_DIGEST {
                    r.key == json!(["sink.digest", flow.id, call.run_id, call.position])
                } else {
                    call.request.as_ref().is_some_and(|request| {
                        request["agent"].is_string()
                            && request["revision"].is_i64()
                            && r.key
                                == json!(["sink.status", flow.id, agent_id, request["revision"]])
                            && call.value.as_ref().is_some_and(|v| {
                                r.reply["accepted_revision"] == v["accepted_revision"]
                            })
                    })
                }
            })
            .collect();
        case.check(
            &format!(
                "exactly one core receipt for the {} write at {}#{}",
                if call.kind_code == KIND_SINK_DIGEST {
                    "digest"
                } else {
                    "status"
                },
                call.run_id,
                call.position
            ),
            matching.len() == 1,
            json!(
                matching
                    .iter()
                    .map(|r| json!({"key": r.key, "reply": r.reply}))
                    .collect::<Vec<_>>()
            ),
        );
    }
    case.check(
        "core holds no receipt for this flow beyond basal's journaled writes",
        receipts.len() == writes.len(),
        json!({ "receipts": receipts.len(), "journaled_writes": writes.len() }),
    );
}

fn published_status_receipt_matches(
    receipt: &Receipt,
    request: &Value,
    status: &Value,
    agent_id: &str,
) -> bool {
    if request["text"] != "basal rig contract: sinks case"
        || !request["revision"].is_u64()
        || status["disposition"] != "published"
        || status["accepted_revision"] != request["revision"]
        || ["disposition", "accepted_revision", "segment", "scope"]
            .iter()
            .any(|&field| receipt.reply[field] != status[field])
        || receipt.key
            != json!([
                "sink.status",
                request["flow_id"],
                agent_id,
                request["revision"]
            ])
    {
        return false;
    }
    // Core hashes its six-field StatusRequest after resolving the target to its
    // stable ID. Basal's journal also records code_hash and flow_install_id as
    // provenance; those journal-only fields are not sent in Core's request.
    let resolved = json!({
        "agent": agent_id,
        "flow_id": request["flow_id"],
        "flow_version": request["flow_version"],
        "revision": request["revision"],
        "text": request["text"],
        "ttl_ms": request["ttl_ms"],
    });
    let canonical = basal_core::codemode::canonical::to_canonical_json(&resolved);
    blake3::hash(canonical.as_bytes()).to_hex().as_str() == receipt.payload_digest
}

async fn sinks_and_facts(rig: &Rig, flow: &Flow, agent: &Agent) -> Vec<Case> {
    let mut sinks = Case::new("sinks: digest and status through core");
    let mut facts = Case::new("facts: agent.facts through core");
    let Some(run) = rig.first_run(flow).await else {
        sinks.check(
            "the flow ran",
            false,
            json!(rig.basal.runs(&flow.id).ok().map(|r| r.len())),
        );
        return vec![
            sinks,
            Case::skipped(
                "facts: agent.facts through core",
                "The prerequisite sinks flow did not run; no agent.facts result exists to check.",
            ),
        ];
    };
    // Stop further runs so the counts below are of a settled set.
    sinks.record("disable", evidence(&rig.disable(&flow.id).await));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let result = run.result.clone().unwrap_or(Value::Null);
    sinks.record(
        "run",
        json!({ "run_id": run.run_id, "state": run.state, "error": run.error }),
    );
    sinks.record("run_result", result.clone());
    sinks.check(
        "the run succeeded",
        run.state == "succeeded",
        json!({ "state": run.state, "error": run.error }),
    );

    // The digest write is stored with its inbox item id and one core receipt.
    // At the pinned core revision, flow digests do not create wake fires.
    let digest = &result["digest"];
    sinks.check(
        "sink.digest is stored, with a fire id, not replayed",
        digest["disposition"] == "stored"
            && digest["fire_id"].is_string()
            && digest["replayed"] == false,
        digest.clone(),
    );
    let calls = rows(&mut sinks, "read basal journal", rig.basal.calls(&flow.id));

    let receipts = rows(
        &mut sinks,
        "read core receipts",
        rig.core.receipts(&flow.id),
    );
    // The receipt proves Core accepted the exact write, not that a reader can
    // see the segment.
    let status = &result["status"];
    match status["disposition"].as_str() {
        Some("published") => {
            sinks.check(
                "sink.status is published to the agent's session scope",
                status["scope"] == format!("session:{}", agent.session),
                status.clone(),
            );
            sinks.check(
                "Core accepted this run's exact text and revision for the flow's segment",
                status["segment"] == format!("flow:{}", flow.id)
                    && calls.iter().any(|call| {
                        call.run_id == run.run_id
                            && call.kind_code == KIND_SINK_STATUS
                            && call.settlement.as_deref() == Some("fulfilled")
                            && call.value.as_ref() == Some(status)
                            && call.request.as_ref().is_some_and(|request| {
                                receipts.iter().any(|receipt| {
                                    published_status_receipt_matches(
                                        receipt, request, status, &agent.id,
                                    )
                                })
                            })
                    }),
                status.clone(),
            );
        }
        Some("no_live_session") => {
            sinks.check(
                "sink.status answers no_live_session with null revision, segment and scope",
                status["accepted_revision"].is_null()
                    && status["segment"].is_null()
                    && status["scope"].is_null(),
                status.clone(),
            );
        }
        _ => {
            sinks.check(
                "sink.status answered a known disposition",
                false,
                status.clone(),
            );
        }
    }
    sinks.record(
        "receipts",
        json!(
            receipts
                .iter()
                .map(
                    |r| json!({"key": r.key, "payload_digest": r.payload_digest, "reply": r.reply})
                )
                .collect::<Vec<_>>()
        ),
    );
    check_receipts(&mut sinks, flow, &agent.id, &calls, &receipts);

    // The facts read: identity and clock, every field's envelope, and the
    // refusals for what the manifest does not grant.
    let granted = &result["facts"];
    facts.record("granted_reply", granted.clone());
    facts.check(
        "the reply names the agent and carries core's clock",
        granted["agent_id"] == agent.id.as_str()
            && granted["as_of"].is_i64()
            && granted["core_boot_at"].is_i64()
            && granted["home"].is_string(),
        json!({ "agent_id": granted["agent_id"], "as_of": granted["as_of"], "home": granted["home"] }),
    );
    let mut found = Vec::new();
    for group in ["identity", "residence", "activity"] {
        envelopes(&granted[group], group.to_owned(), &mut found);
    }
    let malformed: Vec<Value> = found
        .iter()
        .filter(|(_, f)| {
            !(f["status"].is_string()
                && f.get("observed_at").is_some()
                && f["as_of"].is_i64()
                && f["privacy"].is_string()
                && f["source"]["kind"].is_string()
                && f["source"]["ref"].is_string()
                && f["source"]["survives_restart"].is_boolean())
        })
        .map(|(path, f)| json!({ "field": path, "fact": f }))
        .collect();
    facts.check(
        "every granted field carries its status, observed time, source and privacy class",
        !found.is_empty() && malformed.is_empty(),
        json!({ "fields": found.len(), "malformed": malformed }),
    );
    let statuses: std::collections::BTreeSet<String> = found
        .iter()
        .filter_map(|(_, f)| f["status"].as_str().map(str::to_owned))
        .collect();
    facts.record("statuses_seen", json!(statuses));
    let other = &result["other"];
    facts.record("ungranted_target_reply", other.clone());
    facts.check(
        "a target the manifest does not grant is refused",
        other.get("refused").is_some(),
        other.clone(),
    );
    let text = &result["text"];
    facts.record("ungranted_text_reply", text.clone());
    let mut text_found = Vec::new();
    envelopes(&text["activity"], "activity".into(), &mut text_found);
    let leaked: Vec<Value> = text_found
        .iter()
        .filter(|(_, f)| {
            f["privacy"] == "private-text" && (f["status"] != "denied" || !f["value"].is_null())
        })
        .map(|(path, f)| json!({ "field": path, "fact": f }))
        .collect();
    facts.check(
        "private text the manifest does not grant is refused or denied, never returned",
        text.get("refused").is_some()
            || (leaked.is_empty()
                && text_found
                    .iter()
                    .any(|(_, f)| f["privacy"] == "private-text")),
        json!({ "reply": text, "leaked": leaked }),
    );
    vec![sinks, facts]
}

/// The agent manages its own flow over its scoped route: reinstall, dry run,
/// disable, enable and list, each checked for what shows basal took the
/// caller for the agent. `owned` is every flow the agent installed this run,
/// `flow` included; `others` are flows installed by other callers, which the
/// agent's list must leave out.
async fn scoped_flow_actions(
    rig: &Rig,
    flow: &Flow,
    agent: &Agent,
    owned: &[&str],
    others: &[&str],
) -> Case {
    let mut case = Case::new("the agent's scoped flow actions");
    let Some(card) = install_and_answer(rig, &mut case, flow, Some(agent), "approve").await else {
        return case;
    };
    check_agent_author(rig, &mut case, &card, agent).await;
    let enabled = rig.wait_enabled(flow).await;
    if !case.check(
        "basal enables the flow at the approved version",
        enabled.is_some(),
        enabled.unwrap_or(Value::Null),
    ) {
        return case;
    }

    // Installing the same script and manifest again finds the version basal
    // already holds.
    let first_hash = case.evidence["install_reply"]["ok"]["code_hash"].clone();
    let again = rig.flow(agent, "install", install_params(flow)).await;
    case.record("reinstall", evidence(&again));
    case.check(
        "a reinstall returns the approved version with new: false",
        again.as_ref().ok().is_some_and(|r| {
            r["flow_id"] == flow.id.as_str()
                && r["version"] == flow.version
                && r["new"] == false
                && r["state"] == "approved"
                && r["code_hash"] == first_hash
                && first_hash.is_string()
        }),
        json!({ "reinstall": evidence(&again), "first_code_hash": first_hash }),
    );

    // A capture dry run is for the operator and the owning agent; basal
    // refuses a local caller the same request.
    let trigger = json!({ "rig": "synthetic trigger", "flow": flow.id });
    let request = json!({ "flow_id": flow.id, "trigger": trigger });
    let dry = rig.flow(agent, "dry_run", request.clone()).await;
    case.record("dry_run", evidence(&dry));
    case.check(
        "the agent's capture dry run with a synthetic trigger runs once, on that trigger, with its writes captured",
        dry.as_ref().ok().is_some_and(|r| {
            let runs = r["summary"]["runs"].as_array();
            r["flow_id"] == flow.id.as_str()
                && r["version"] == flow.version
                && r["summary"]["mode"] == "capture"
                && r["summary"]["window"] == json!({ "kind": "synthetic" })
                && runs.is_some_and(|runs| {
                    runs.len() == 1
                        && runs[0]["trigger_id"] == "dry-run:synthetic"
                        && runs[0]["trigger"] == trigger
                        && runs[0]["calls"].as_array().is_some_and(|calls| {
                            calls.iter().any(|c| c["action"] == "captured")
                        })
                })
        }),
        evidence(&dry),
    );
    let local = rig
        .client
        .call(BASAL, &suite_identity(), "flow.dry_run", request)
        .await;
    case.check(
        "basal refuses the same dry run to a local caller",
        code(&local) == Some("operator_attestation_required"),
        evidence(&local),
    );

    // The owner disables its flow and undoes its own disable.
    let disabled = rig
        .flow(
            agent,
            "disable",
            json!({ "flow_id": flow.id, "reason": "basal rig contract: the owner disables" }),
        )
        .await;
    case.check(
        "the agent disables its flow",
        disabled
            .as_ref()
            .ok()
            .is_some_and(|r| r["state"] == "disabled" && r["changed"] == true),
        evidence(&disabled),
    );
    let (listed, entry) = rig.listed(agent, &flow.id).await;
    case.check(
        "the agent's flow.list shows the disable as the owner's",
        entry
            .as_ref()
            .is_some_and(|e| e["state"] == "disabled" && e["disabled"]["by"] == "owner"),
        evidence(&listed),
    );
    let enabled = rig
        .flow(agent, "enable", json!({ "flow_id": flow.id }))
        .await;
    case.check(
        "the agent undoes its own disable",
        enabled
            .as_ref()
            .ok()
            .is_some_and(|r| r["state"] == "enabled" && r["changed"] == true),
        evidence(&enabled),
    );
    let (listed, entry) = rig.listed(agent, &flow.id).await;
    case.check(
        "the agent's flow.list shows the flow enabled, with no disable",
        entry
            .as_ref()
            .is_some_and(|e| e["state"] == "enabled" && e["disabled"].is_null()),
        evidence(&listed),
    );

    // An owner may not undo the operator's disable.
    let operator = rig.disable(&flow.id).await;
    case.check(
        "the operator disables the agent's flow",
        operator.as_ref().is_ok_and(|r| r["changed"] == true),
        evidence(&operator),
    );
    let refused = rig
        .flow(agent, "enable", json!({ "flow_id": flow.id }))
        .await;
    case.check(
        "basal refuses the owner's enable with code not_permitted",
        code(&refused) == Some("not_permitted"),
        evidence(&refused),
    );
    let (listed, entry) = rig.listed(agent, &flow.id).await;
    case.check(
        "the flow stays disabled by the operator",
        entry
            .as_ref()
            .is_some_and(|e| e["state"] == "disabled" && e["disabled"]["by"] == "operator"),
        evidence(&listed),
    );

    // The agent's list holds exactly its own flows, while the operator's
    // shows the other callers' flows are there to be left out.
    let all = rig.flow(agent, "list", json!({})).await;
    case.record("agent_list", evidence(&all));
    let ids = |reply: &Value| -> Vec<String> {
        reply["flows"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| f["flow_id"].as_str().map(str::to_owned))
            .collect()
    };
    let direct = all
        .as_ref()
        .map_err(ToString::to_string)
        .and_then(|reply| direct_flow_ids(reply, |id| rig.basal.persona_copy(id, &agent.id)));
    let mut expected: Vec<String> = owned.iter().map(|id| (*id).to_owned()).collect();
    expected.sort();
    case.check(
        "besides its managed persona copies, the agent's list returns exactly the flows it installed",
        direct.as_ref().is_ok_and(|listed| listed == &expected),
        json!({ "unmanaged": direct, "expected": expected }),
    );
    let everything = rig.client.basal_as_operator("flow.list", json!({})).await;
    let everything = everything.as_ref().map(ids).unwrap_or_default();
    case.check(
        "the operator's flow.list holds the other callers' flows the agent's leaves out",
        others.iter().all(|id| everything.iter().any(|f| f == id)),
        json!({ "operator_listed": everything, "others": others }),
    );
    let receipts = rig.core.receipts(&flow.id);
    case.check(
        "core holds no receipt for the flow: the dry run captured its writes and the flow never ran",
        receipts.as_ref().is_ok_and(Vec::is_empty) && rig.basal.runs(&flow.id).is_ok_and(|r| r.is_empty()),
        json!({
            "receipts": receipts.map(|r| r.len()),
            "runs": rig.basal.runs(&flow.id).ok().map(|r| r.len()),
        }),
    );
    case
}

fn direct_flow_ids(
    reply: &Value,
    mut persona_copy: impl FnMut(&str) -> Result<Option<Value>, String>,
) -> Result<Vec<String>, String> {
    let mut ids = Vec::new();
    for flow in reply["flows"].as_array().ok_or("flow.list lacks flows")? {
        let id = flow["flow_id"]
            .as_str()
            .ok_or("flow.list entry lacks flow_id")?;
        if persona_copy(id)?.is_none() {
            ids.push(id.to_owned());
        }
    }
    Ok(ids)
}

#[cfg(unix)]
fn basal_pid() -> Option<String> {
    let out = std::process::Command::new("ps")
        .args(["-axo", "pid=,command="])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            let pid = parts.next()?;
            let program = parts.next()?;
            program
                .ends_with("/bin/ckdev-basal")
                .then(|| pid.to_owned())
        })
}

#[cfg(windows)]
fn basal_pid() -> Option<String> {
    windows::basal_pid()
}

async fn crash(rig: &Rig, flow: &Flow) -> Case {
    let mut case = Case::new(CRASH_CASE);
    // Arm the kill switch before approving, so the flow's first run cannot
    // start unarmed. The switch names this flow, so no other flow's run can
    // trip it; its only remote call is the digest, at position 0 (the journal
    // counts from 0).
    let point = "DriverDispatched { position: 0 }";
    let armed = json!({ "flow_id": flow.id, "boundary": point });
    if let Err(e) = std::fs::write(&rig.kill_file, armed.to_string()) {
        case.check("the kill switch is armed", false, json!(e.to_string()));
        return case;
    }
    let before = basal_pid();
    case.record("basal_pid_before", json!(before));
    if install_and_answer(rig, &mut case, flow, None, "approve")
        .await
        .is_none()
    {
        let _ = std::fs::remove_file(&rig.kill_file);
        return case;
    }
    let enabled = rig.wait_enabled(flow).await;
    case.check(
        "basal enables the crash flow",
        enabled.is_some(),
        enabled.unwrap_or(Value::Null),
    );
    let fired = poll(RUN_WAIT, || async {
        (!rig.kill_file.exists()).then_some(())
    })
    .await;
    if !case.check(
        &format!("ck-basal killed itself at {point} of the crash flow's run"),
        fired.is_some(),
        json!({ "kill_file": rig.kill_file }),
    ) {
        let _ = std::fs::remove_file(&rig.kill_file);
        return case;
    }
    let after = poll(Duration::from_secs(60), || async {
        basal_pid().filter(|pid| Some(pid) != before.as_ref())
    })
    .await;
    case.record("basal_pid_after", json!(after));
    case.check(
        "the daemon restarted ck-basal as a new process",
        after.is_some(),
        json!({ "before": before, "after": after }),
    );
    let run = rig.first_run(flow).await;
    case.record("disable", evidence(&rig.disable(&flow.id).await));
    let Some(run) = run else {
        case.check(
            "the crash flow's run ended after the restart",
            false,
            Value::Null,
        );
        return case;
    };
    case.check(
        "the crash flow's run succeeded after the restart",
        run.state == "succeeded",
        json!({ "state": run.state, "error": run.error, "result": run.result }),
    );
    let calls = rig.basal.calls(&flow.id).unwrap_or_default();
    let digest = calls
        .iter()
        .find(|c| c.run_id == run.run_id && c.kind_code == KIND_SINK_DIGEST);
    case.record(
        "journal",
        json!(calls.iter().map(|c| json!({"run_id": c.run_id, "position": c.position, "kind": c.kind_code, "dispatch": c.dispatch, "attempts": c.attempts, "settlement": c.settlement, "value": c.value})).collect::<Vec<_>>()),
    );
    let value = digest.and_then(|c| c.value.clone()).unwrap_or(Value::Null);
    case.check(
        "the digest is the run's call at position 0 and its journaled reply is the re-issue's, replayed: true",
        digest.is_some_and(|c| c.position == 0)
            && value["replayed"] == true
            && value["disposition"] == "stored",
        value.clone(),
    );
    let receipts = rig.core.receipts(&flow.id).unwrap_or_default();
    case.record(
        "receipts",
        json!(
            receipts
                .iter()
                .map(|r| json!({"key": r.key, "reply": r.reply}))
                .collect::<Vec<_>>()
        ),
    );
    case.check(
        "core holds exactly one receipt for the write, naming the journaled fire",
        receipts.len() == 1
            && receipts[0].key == json!(["sink.digest", flow.id, run.run_id, 0])
            && receipts[0].reply["fire_id"] == value["fire_id"],
        json!(
            receipts
                .iter()
                .map(|r| json!({"key": r.key, "reply": r.reply}))
                .collect::<Vec<_>>()
        ),
    );
    case
}

// ------------------------------------------------------------------ running the suite

async fn suite(
    args: &Args,
    cases: &mut Vec<Case>,
    summary: &mut Map<String, Value>,
) -> Result<(), String> {
    let started = now_ms();
    let tag = format!("{:08x}", started & 0xffff_ffff);
    summary.insert("tag".into(), json!(tag));
    summary.insert("project_id".into(), json!(args.project_id));
    let machine_id = std::fs::read_to_string(&args.machine_id)
        .map_err(|e| format!("read {}: {e}", args.machine_id.display()))?
        .trim()
        .to_owned();
    let rig = Rig {
        client: Client::connect(&args.connection_file, Duration::from_secs(30)).await?,
        core: CoreStore {
            path: args.core_store.clone(),
        },
        basal: BasalStore {
            path: args.basal_store.clone(),
        },
        kill_file: args.kill_file.clone(),
    };

    if let Some(id) = &args.ongoing_agent {
        summary.insert("selection".into(), json!("ongoing-agent"));
        cases.push(Case::skipped(
            "head hire, Fonso-scoped tools and all other groups",
            "The operator creates and ends one watch for an existing test Fonso.",
        ));
        cases.push(package_cases::ongoing_for(&rig, None, id, &tag).await);
        rig.client.close().await;
        return Ok(());
    }
    let mut setup = Case::new("setup: reset and hire the test head");
    reset(&rig, &mut setup).await;
    let agent = hire_agent(&rig, &mut setup, &tag, args).await;
    cases.push(setup);
    let agent = match agent {
        Ok(agent) => agent,
        Err(error) => {
            rig.client.close().await;
            return Err(error);
        }
    };
    summary.insert(
        "agent".into(),
        json!({ "name": agent.name, "agent_id": agent.id, "session": agent.session }),
    );
    summary.insert(
        "selection".into(),
        json!(if args.packages { "packages" } else { "all" }),
    );
    if args.packages {
        cases.push(Case::skipped(
            "non-package groups: codemode, installs, sinks, flow actions, crash and ownership",
            "--packages selects only setup, the package group and its cleanup; this is not a full-suite run.",
        ));
        cases.push(package_cases::registration(&rig, &tag).await);
        cases.push(package_cases::ongoing(&rig, &agent, &tag).await);
        cases.extend(package_cases::lifecycle(&rig, &agent, args, &tag).await);
        cases.push(
            cleanup_flows(
                &rig,
                &[basal_rig::packages::instance_id(
                    &format!("rig-package-{tag}"),
                    &agent.id,
                )],
            )
            .await,
        );
        rig.client.close().await;
        return Ok(());
    }
    cases.extend(codemode_cases::run(&rig, &agent, &tag).await);
    cases.extend(policy_cases::run(&rig, &agent, &tag).await);
    let board_flow = flows::board_read(&format!("rig-board-read-{tag}"));
    if args.no_kill_hook {
        cases.extend(board_cases::skipped());
    } else {
        cases.extend(board_cases::run(&rig, &board_flow, &agent).await);
    }

    let sinks_flow = flows::sinks(&format!("rig-sinks-{tag}"), &agent.name, "NoSuchAgent");
    let scope_flow = flows::quiet(
        &format!("rig-scope-{tag}"),
        &agent.name,
        "Basal rig contract: installed on the agent's scoped management route.",
    );
    let relayed_flow = flows::quiet(
        &format!("rig-relayed-{tag}"),
        &agent.name,
        "Basal rig contract: managed by its agent through the flow tool; never runs.",
    );
    let declined_flow = flows::writer(
        &format!("rig-declined-{tag}"),
        &agent.name,
        "Basal rig contract: a card the operator declines.",
    );
    let crash_flow = flows::crash(&format!("rig-crash-{tag}"), &agent.name);

    cases.push(local_install(&rig, &sinks_flow).await);
    cases.push(scope_install(&rig, &scope_flow, &agent).await);
    cases.push(declined_install(&rig, &declined_flow).await);

    cases.extend(sinks_and_facts(&rig, &sinks_flow, &agent).await);

    let mut never = Case::new("declined: the flow never runs");
    never.check(
        "basal never ran the declined flow",
        rig.basal
            .runs(&declined_flow.id)
            .is_ok_and(|r| r.is_empty()),
        json!(rig.basal.runs(&declined_flow.id).ok().map(|r| r.len())),
    );
    never.check(
        "core holds no receipt for the declined flow",
        rig.core
            .receipts(&declined_flow.id)
            .is_ok_and(|r| r.is_empty()),
        Value::Null,
    );
    cases.push(never);

    // Without the kill switch the crash flow is never installed, so it is
    // not among the other callers' flows the operator's list must show.
    let mut others = vec![sinks_flow.id.as_str(), declined_flow.id.as_str()];
    if !args.no_kill_hook {
        others.push(board_flow.id.as_str());
    }
    let policy_self_id = format!("rig-policy-self-{tag}");
    let policy_workspace_id = format!("rig-policy-workspace-{tag}");
    let policy_global_id = format!("rig-policy-global-{tag}");
    others.extend([policy_workspace_id.as_str(), policy_global_id.as_str()]);
    if args.no_kill_hook {
        cases.push(Case::skipped(CRASH_CASE, NO_KILL_HOOK_REASON));
    } else {
        cases.push(crash(&rig, &crash_flow).await);
        others.push(crash_flow.id.as_str());
    }

    cases.push(
        scoped_flow_actions(
            &rig,
            &relayed_flow,
            &agent,
            &[
                scope_flow.id.as_str(),
                relayed_flow.id.as_str(),
                policy_self_id.as_str(),
            ],
            &others,
        )
        .await,
    );
    cases.push(ownership::cross_agent(&rig, &agent, &tag, &machine_id).await);
    cases.push(package_cases::registration(&rig, &tag).await);
    cases.push(package_cases::ongoing(&rig, &agent, &tag).await);
    cases.extend(package_cases::lifecycle(&rig, &agent, args, &tag).await);

    let cleanup_ids = vec![
        board_flow.id.clone(),
        format!("rig-policy-self-{tag}"),
        format!("rig-policy-workspace-{tag}"),
        format!("rig-policy-global-{tag}"),
        sinks_flow.id.clone(),
        scope_flow.id.clone(),
        crash_flow.id.clone(),
        relayed_flow.id.clone(),
        declined_flow.id.clone(),
        format!("rig-owner-{tag}"),
        basal_rig::packages::instance_id(&format!("rig-package-{tag}"), &agent.id),
    ];
    cases.push(cleanup_flows(&rig, &cleanup_ids).await);
    rig.client.close().await;
    Ok(())
}

async fn cleanup_flows(rig: &Rig, flow_ids: &[String]) -> Case {
    let mut cleanup = Case::new("cleanup");
    for flow_id in flow_ids {
        let instance = rig.basal.instance(flow_id);
        cleanup.check(
            &format!("read {flow_id} removal state"),
            instance.is_ok(),
            json!(&instance),
        );
        let removed = instance
            .ok()
            .flatten()
            .is_some_and(|i| i["removed"] == true);
        if rig.basal.flow_enabled(flow_id) == Ok(Some(true)) && !removed {
            let disabled = rig.disable(flow_id).await;
            cleanup.check(
                &format!("disable {flow_id}"),
                disabled.is_ok(),
                evidence(&disabled),
            );
        }
        let enabled = rig.basal.flow_enabled(flow_id);
        cleanup.check(
            &format!("{flow_id} is left disabled, removed or was never installed"),
            enabled
                .as_ref()
                .is_ok_and(|enabled| *enabled != Some(true) || removed),
            json!(enabled),
        );
    }
    cleanup
}

fn main() -> std::process::ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let args = match parse_args() {
        Ok(args) => args,
        Err(e) => {
            eprintln!("basal-rig-contract: {e}");
            return std::process::ExitCode::from(64);
        }
    };
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("basal-rig-contract: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    let started = now_ms();
    let mut cases = Vec::new();
    let mut summary = Map::new();
    let outcome = runtime.block_on(suite(&args, &mut cases, &mut summary));
    for case in &mut cases {
        case.finish();
    }
    if let Err(e) = &outcome {
        println!("ABORTED: {e}");
    }
    let not_run: Vec<&Case> = cases.iter().filter(|c| c.not_run.is_some()).collect();
    let blocked: Vec<&Case> = cases.iter().filter(|c| c.blocked.is_some()).collect();
    let passed = outcome.is_ok()
        && cases
            .iter()
            .filter(|c| c.not_run.is_none() && c.blocked.is_none())
            .all(Case::passed);
    let checks: usize = cases.iter().map(|c| c.checks.len()).sum();
    let failed: usize = cases
        .iter()
        .flat_map(|c| &c.checks)
        .filter(|c| c["passed"] != true)
        .count();
    let report = json!({
        "suite": "basal live contract",
        "started_at_ms": started,
        "finished_at_ms": now_ms(),
        "passed": passed,
        "complete": blocked.is_empty() && not_run.is_empty(),
        "blocked": blocked.iter().map(|c| json!({"case":c.name,"reason":c.blocked})).collect::<Vec<_>>(),
        "aborted": outcome.err(),
        "checks": checks,
        "failed_checks": failed,
        "not_run": not_run
            .iter()
            .map(|c| json!({ "case": c.name, "reason": c.not_run }))
            .collect::<Vec<_>>(),
        "summary": summary,
        "cases": cases.iter().map(Case::to_json).collect::<Vec<_>>(),
    });
    let text = serde_json::to_string_pretty(&report).expect("a JSON value always serialises");
    if let Err(e) = std::fs::write(&args.results, text + "\n") {
        eprintln!(
            "basal-rig-contract: cannot write {}: {e}",
            args.results.display()
        );
        return std::process::ExitCode::FAILURE;
    }
    let skipped = match not_run.as_slice() {
        [] => String::new(),
        cases => format!(
            ", {} case{} not run: {}",
            cases.len(),
            if cases.len() == 1 { "" } else { "s" },
            cases
                .iter()
                .map(|c| format!(
                    "\"{}\" ({})",
                    c.name,
                    c.not_run.as_deref().unwrap_or_default()
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    println!(
        "{} checks, {failed} failed{skipped}, {} BLOCKED item(s); results in {}",
        checks,
        blocked.len(),
        args.results.display()
    );
    if passed {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}

#[cfg(test)]
#[path = "basal-rig-contract/tests.rs"]
mod tests;
