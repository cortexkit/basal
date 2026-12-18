#![allow(dead_code)]
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::transport::{Transport, WireError, management_body, tool_body};
use cortexkit_role_tool_provider::catalog::{CatalogAnswer, CatalogTool, schema_digest};
use cortexkit_role_tool_provider::describe::{Major, RoleDescribe};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub struct Fake {
    pub records: Mutex<Vec<(String, Value)>>,
    pub replies: Mutex<BTreeMap<String, VecDeque<Result<Value, WireError>>>>,
    pub catalog: Mutex<Value>,
    pub cached_catalog: Mutex<Option<Arc<CatalogSnapshot>>>,
    /// The `flow_decision` cards the fake consent/v1 provider holds.
    pub decisions: Mutex<DecisionCards>,
    /// The principal the daemon attests for the caller. The real transport
    /// carries it on the route; here a test sets it.
    pub requester: Mutex<String>,
    pub post_barrier: Mutex<Option<Arc<std::sync::Barrier>>>,
}

/// The `flow_decision` cards the fake consent/v1 provider ([`CONSENT`])
/// holds, and the answers it keeps until basal acknowledges them.
#[derive(Default)]
pub struct DecisionCards {
    /// Every card the provider ever created: (elicitation id, dedup key, the
    /// requests that created or updated it, newest last).
    pub cards: Vec<(String, String, Vec<Value>)>,
    /// Open cards by dedup key, as an index into `cards`.
    pub open: BTreeMap<String, usize>,
    install_cards: BTreeMap<String, Value>,
    next_install: usize,
    pub lose_install_replies: u32,
    /// Answers not yet acknowledged, with their cursor.
    pub answers: Vec<(i64, Value)>,
    pub cursor: i64,
    /// Requests to accept and then lose the reply of, as if the reply was
    /// cut after the provider committed the card.
    pub lose_replies: u32,
}
/// The module id of the fake's consent/v1 provider.
pub const CONSENT: &str = "cingulate";

impl Fake {
    /// Lists [`CONSENT`] in the catalog as a `consent/v1` provider, so new
    /// decision cards are raised on it.
    pub fn with_consent_provider(self: Arc<Self>) -> Arc<Self> {
        self.list_consent_provider();
        self
    }
    pub fn list_consent_provider(&self) {
        let mut catalog = self.catalog.lock().unwrap();
        let modules = catalog["modules"].as_array_mut().unwrap();
        if !modules.iter().any(|module| module["module_id"] == CONSENT) {
            modules.push(
                json!({"module_id":CONSENT,"capabilities":{"provides":["consent/v1"]},"roles":[]}),
            );
        }
    }
    pub fn new() -> Arc<Self> {
        let f = Arc::new(Self::default());
        *f.requester.lock().unwrap() = BASAL.into();
        *f.catalog.lock().unwrap() = json!({"generation":1,"subc_ops":["catalog.list"],"modules":[{"module_id":"mock","display_name":"Mock Service","roles":[
            {"role":"management_surface","operations":[{"name":"echo","kind":"query"},{"name":"post","kind":"mutate"}],"config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"},
            {"role":"tool_provider","tools":[{"name":"send","execution_mode":"mutating","schema":{}},{"name":"read","execution_mode":"pure","schema":{}},{"name":"shell","execution_mode":"unfenceable","schema":{}}],"identity_scope":[],"concurrency":"serial","emits_push":false,"sub_supervises":false}
        ],"capabilities":{"provides":["call-modes/v1"]},"control_ops":[]}]});
        f
    }
    pub fn enqueue(&self, op: &str, replies: Vec<Result<Value, WireError>>) {
        self.replies
            .lock()
            .unwrap()
            .insert(op.into(), replies.into());
    }
    fn reply(&self, module: &str, op: &str, params: &Value) -> Result<Value, WireError> {
        if op == "post" {
            let barrier = self.post_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait();
            }
        }
        if let Some(r) = self
            .replies
            .lock()
            .unwrap()
            .get_mut(op)
            .and_then(VecDeque::pop_front)
        {
            return r;
        }
        match op {
            "role.describe" => Ok(serde_json::to_value(RoleDescribe::new(
                vec![Major {
                    version: cortexkit_role_tool_provider::PROVIDES.into(),
                    ops: cortexkit_role_tool_provider::REQUIRED_OPS
                        .iter()
                        .map(|op| (*op).into())
                        .collect(),
                    stability: "stable".into(),
                }],
                "fixture",
            ))
            .unwrap()),
            "tool.catalog" => {
                // Install-time contract reads must see the same tools and schemas
                // that the daemon catalog declares for dispatch.
                let catalog = self.catalog.lock().unwrap();
                let tools = catalog["modules"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|entry| entry["module_id"] == module)
                    .flat_map(|entry| entry["roles"].as_array().into_iter().flatten())
                    .flat_map(|role| role["tools"].as_array().into_iter().flatten())
                    .map(|tool| {
                        let schema = tool["schema"].clone();
                        CatalogTool::new(
                            tool["name"].as_str().unwrap(),
                            schema_digest(&schema).unwrap(),
                            1,
                            schema,
                        )
                        .with_modes(vec![
                            cortexkit_role_tool_provider::CallMode::Classic,
                            cortexkit_role_tool_provider::CallMode::Flow,
                        ])
                    })
                    .collect();
                Ok(
                    serde_json::to_value(
                        CatalogAnswer::new("fixture", "fixture").with_tools(tools),
                    )
                    .unwrap(),
                )
            }
            // A head's entry as core lists it: its project and workspace, and a
            // residence whose address is an object and whose state is `live`.
            "agent.list" => Ok(
                json!({"agents":[{"agent_id":"ag_synapse","name":"SYNAPSE","name_version":1,"tag":"synapse","labels":[],"role":"head","project_id":"pj-synapse","workspace_id":"synapse","sleep":false,"wake_policy_version":1,"reachability":{"state":"unknown"},"created_at":0,"residence":{"machine_id":"local","harness":"opencode","address_json":{"version":1,"server":"local","session":"ses-author"},"residence_epoch":1,"residence_state":"live"}}]}),
            ),
            "consent.request"
                if matches!(params["kind"].as_str(), Some("flow_install" | "package")) =>
            {
                self.install_card_request(params)
            }
            "consent.request" => self.flow_decision_request(params),
            "flow.install_request" | "flow.install_status" => {
                panic!("unexpected obsolete Prefrontal approval call: {op}")
            }
            "consent.report_execution" => self.report_execution(params),
            "consent.withdraw" => {
                let mut decisions = self.decisions.lock().unwrap();
                let index = decisions
                    .cards
                    .iter()
                    .position(|(id, _, _)| params["elicitation_id"] == *id);
                if let Some(index) = index {
                    decisions.open.retain(|_, open| *open != index);
                }
                decisions
                    .install_cards
                    .retain(|_, card| card["elicitation_id"] != params["elicitation_id"]);
                Ok(json!({"state":"withdrawn","elicitation_id":params["elicitation_id"]}))
            }
            // Every unacknowledged answer after `since`, in one page.
            "consent.answers" => {
                let since = params["since"].as_i64().unwrap_or(0);
                let decisions = self.decisions.lock().unwrap();
                let records: Vec<Value> = decisions
                    .answers
                    .iter()
                    .filter(|(c, _)| *c > since)
                    .map(|(_, r)| r.clone())
                    .collect();
                Ok(json!({"records":records,"cursor":decisions.cursor.max(since)}))
            }
            "consent.ack" => {
                let cursor = params["cursor"].as_i64().unwrap_or(0);
                self.decisions
                    .lock()
                    .unwrap()
                    .answers
                    .retain(|(c, _)| *c > cursor);
                Ok(json!({"ok":true}))
            }
            "sink.digest" => Ok(json!({"disposition":"stored","fire_id":"wf_1","replayed":false})),
            "sink.board" => Ok(match params["operation"]["op"].as_str() {
                Some("append") => json!({"lane_id":"virtual:flow:host-flow","item_id":"item_1"}),
                _ => json!({"ok":true}),
            }),
            "sink.room.post" => Ok(json!({
                "room_id": params["room_id"],
                "seq": 3,
                "replayed": false,
            })),
            "sink.status" => Ok(
                json!({"disposition":"published","accepted_revision":params["revision"],"segment":"flow:host-flow","scope":"session:ses-author","replayed":false}),
            ),
            // Core stamps every fact with its own `as_of` as well as the reply's.
            "agent.facts" => Ok(
                json!({"agent_id":"ag_synapse","as_of":1,"home":"local","core_boot_at":0,"activity":{"state":{"value":null,"status":"unknown","as_of":1,"observed_at":null,"privacy":"public","source":{"kind":"memory","ref":"session_activity_states","survives_restart":false}}}}),
            ),
            _ => Ok(params.clone()),
        }
    }
}

/// Synthetic head scope refs used to build caller stamps.
pub const LIVE_SYNAPSE_SCOPES: &[&str] = &[
    "scope-of-SYNAPSE",
    "5e1f0c3a9b7d4e2f8a6c1b3d5f7e9a0c",
    "scope-live",
];
/// The only requester the provider lets raise `flow_decision` cards.
pub const BASAL: &str = "reserved:basal";

/// The keys of the `flow_decision` request contract, as prefrontal's
/// `ConsentRequest` decoded them (prefrontal-store `elicitation.rs` at
/// tag `flow-decision-card-v2`); the fake provider refuses any other.
const REQUEST_KEYS: &[&str] = &[
    "flow_install",
    "flow_decision",
    "kind",
    "title",
    "prompt",
    "options",
    "default",
    "no_answer",
    "urgency",
    "dedup_key",
    "on_expiry",
    "material_damage",
    "scope",
    "duration",
    "args_digest",
    "late_execution",
    "session_ref",
    "parent_session_ref",
    "target",
    "facts",
    "preview",
    "require_presence",
    "expires_in_ms",
    "requestedSchema",
];

/// The keys of core's `flow_decision` body, tagged by `decision`
/// (prefrontal-store `FlowDecisionCard` at tag `flow-decision-card-v2`):
/// every key but `step` is required, and any other key is refused, so a v1
/// body, which lacks the typed context, is refused too.
const RECONCILE_KEYS: &[&str] = &[
    "decision",
    "flow_id",
    "version",
    "run_id",
    "run_admitted_at_ms",
    "step",
    "call_key",
    "op",
    "attempts",
    "unknown_reason",
];
const REENABLE_KEYS: &[&str] = &[
    "decision",
    "flow_id",
    "version",
    "disabled_at_ms",
    "disabled_reason",
    "limit",
    "window_ms",
    "saturated_windows",
];
const UNKNOWN_REASONS: &[&str] = &[
    "basal_restarted",
    "connection_lost",
    "reply_timeout",
    "reply_unreadable",
    "retries_exhausted",
    "provider_lost_run",
];
const DISABLED_REASONS: &[&str] = &["run_limit_saturated", "dispatch_limit_saturated"];

/// Checks a `flow_decision` body's keys, required fields and value limits
/// as core's decoder and `FlowDecisionCard::valid` do.
fn check_body(body: &Value) -> Result<(), String> {
    let id_ok = |name: &str| {
        body[name]
            .as_str()
            .is_some_and(|v| !v.trim().is_empty() && v.len() <= 256)
    };
    let positive = |name: &str| body[name].as_u64().is_some_and(|n| n > 0);
    let required = |keys: &[&str]| {
        keys.iter()
            .filter(|k| **k != "step")
            .all(|k| body.get(*k).is_some_and(|v| !v.is_null()))
    };
    let (keys, valid) = match body["decision"].as_str() {
        Some("grant_lost") => (
            &[
                "decision",
                "flow_id",
                "provider",
                "grant",
                "grant_label",
                "refused_at_ms",
            ][..],
            id_ok("provider")
                && body["grant"]
                    .as_str()
                    .is_some_and(|g| !g.is_empty() && g.len() <= 4096)
                && body["grant_label"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty())
                && body["refused_at_ms"].is_i64(),
        ),
        Some("reconcile") => {
            let op = body["op"].as_str().unwrap_or("");
            let segments: Vec<&str> = op.split('.').collect();
            let op_ok = op.len() <= 128
                && segments.len() >= 2
                && segments.iter().all(|s| {
                    !s.is_empty()
                        && s.bytes().all(|b| {
                            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-'
                        })
                });
            (
                RECONCILE_KEYS,
                id_ok("run_id")
                    && id_ok("call_key")
                    && op_ok
                    && positive("attempts")
                    && body["run_admitted_at_ms"].is_i64()
                    && body.get("step").is_none_or(Value::is_string)
                    && body["unknown_reason"]
                        .as_str()
                        .is_some_and(|r| UNKNOWN_REASONS.contains(&r)),
            )
        }
        Some("reenable") => (
            REENABLE_KEYS,
            positive("limit")
                && positive("window_ms")
                && positive("saturated_windows")
                && body["disabled_at_ms"].is_i64()
                && body["disabled_reason"]
                    .as_str()
                    .is_some_and(|r| DISABLED_REASONS.contains(&r)),
        ),
        _ => return Err("unknown flow_decision.decision".into()),
    };
    keys_within(body, keys, "flow_decision")?;
    if !required(keys) {
        return Err("flow_decision: a required field is missing".into());
    }
    if !(valid
        && id_ok("flow_id")
        && (body["decision"] == "grant_lost" || body["version"].as_i64().is_some_and(|v| v > 0)))
    {
        return Err("invalid flow_decision body".into());
    }
    Ok(())
}

fn keys_within(value: &Value, allowed: &[&str], what: &str) -> Result<(), String> {
    let object = value
        .as_object()
        .ok_or_else(|| format!("{what} is not an object"))?;
    match object.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => Err(format!("{what}: unknown field {k}")),
        None => Ok(()),
    }
}

fn text<'a>(value: &'a Value, name: &str) -> Result<&'a str, String> {
    value[name]
        .as_str()
        .ok_or_else(|| format!("{name}: expected a string"))
}

/// The checks of a `flow_decision` request, written from the contract's rules
/// (prefrontal's `ConsentRequest::decode` and `validate`) rather than
/// from basal's encoder. A refusal is `(code, message)`.
fn check_flow_decision(params: &Value) -> Result<(), (&'static str, String)> {
    let invalid = |m: String| ("elicitation_invalid_request", m);
    if params["kind"] != "flow_decision" {
        return Err(invalid(
            "the consent provider takes flow_decision cards only".into(),
        ));
    }
    // Refused even as null: the card is the operator's alone.
    for key in ["session_ref", "parent_session_ref"] {
        if params.get(key).is_some() {
            return Err(invalid(format!("flow_decision cannot carry {key}")));
        }
    }
    keys_within(params, REQUEST_KEYS, "request").map_err(invalid)?;
    if params
        .get("require_presence")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err(invalid("require_presence must be boolean".into()));
    }
    if params.get("flow_install").is_some() {
        return Err(invalid("flow_decision cannot carry flow_install".into()));
    }
    for name in [
        "title",
        "prompt",
        "default",
        "urgency",
        "on_expiry",
        "late_execution",
    ] {
        text(params, name).map_err(invalid)?;
    }
    if !params["material_damage"].is_boolean() || !params["expires_in_ms"].is_i64() {
        return Err(invalid(
            "material_damage and expires_in_ms are required".into(),
        ));
    }
    let options = params["options"]
        .as_array()
        .ok_or_else(|| invalid("options is not a list".into()))?;
    let mut ids = std::collections::BTreeSet::new();
    let mut declines = 0;
    for option in options {
        keys_within(option, &["id", "label", "effect", "detail"], "option").map_err(invalid)?;
        let (id, label, effect) = (
            text(option, "id").map_err(invalid)?,
            text(option, "label").map_err(invalid)?,
            text(option, "effect").map_err(invalid)?,
        );
        if id.trim().is_empty() || label.trim().is_empty() || !ids.insert(id) {
            return Err(invalid(
                "option ids must be unique and nonempty; labels must be nonempty".into(),
            ));
        }
        match effect {
            "decline" => declines += 1,
            "choose" => {}
            _ => {
                return Err(invalid(
                    "flow_decision needs 2 to 4 options: exactly one decline and otherwise choose"
                        .into(),
                ));
            }
        }
    }
    if !(2..=4).contains(&options.len()) || declines != 1 {
        return Err(invalid(
            "flow_decision needs 2 to 4 options: exactly one decline and otherwise choose".into(),
        ));
    }
    let body = &params["flow_decision"];
    if body.is_null() {
        return Err(invalid("flow_decision body is required".into()));
    }
    check_body(body).map_err(invalid)?;
    if body["decision"] == "grant_lost"
        && (options.len() != 2
            || !options
                .iter()
                .any(|o| o["id"] == "check_now" && o["effect"] == "choose")
            || !options
                .iter()
                .any(|o| o["id"] == "keep_disabled" && o["effect"] == "decline"))
    {
        return Err(invalid(
            "grant_lost requires check_now and keep_disabled".into(),
        ));
    }
    if params["title"].as_str().unwrap_or("").trim().is_empty()
        || params["prompt"].as_str().unwrap_or("").trim().is_empty()
    {
        return Err(invalid(
            "title, prompt and nonempty options are required".into(),
        ));
    }
    let default = options
        .iter()
        .find(|o| o["id"] == params["default"])
        .ok_or_else(|| invalid("default must name an option".into()))?;
    if default["effect"] != "decline" || params["on_expiry"] != "deny" {
        return Err((
            "elicitation_fail_closed_required",
            "consent requires a decline default and on_expiry deny".into(),
        ));
    }
    if !matches!(params["urgency"].as_str(), Some("low" | "normal" | "high"))
        || !matches!(
            params["late_execution"].as_str(),
            Some("execute" | "notify_only")
        )
    {
        return Err(invalid("invalid urgency or late_execution".into()));
    }
    let expires = params["expires_in_ms"].as_i64().unwrap_or(0);
    if expires <= 0 || expires > 86_400_000 {
        return Err(invalid(
            "expires_in_ms must be positive and at most 24 hours".into(),
        ));
    }
    if params["args_digest"]
        .as_str()
        .is_none_or(|d| d.trim().is_empty())
        && params.get("scope").is_none()
    {
        return Err(invalid("provide args_digest or scope".into()));
    }
    keys_within(&params["target"], &["kind", "label"], "target").map_err(invalid)?;
    if text(&params["target"], "kind")
        .map_err(invalid)?
        .trim()
        .is_empty()
        || text(&params["target"], "label")
            .map_err(invalid)?
            .trim()
            .is_empty()
    {
        return Err(invalid("target kind and label must be nonempty".into()));
    }
    if let Some(facts) = params.get("facts") {
        for fact in facts
            .as_array()
            .ok_or_else(|| invalid("facts is not a list".into()))?
        {
            keys_within(fact, &["label", "value"], "fact").map_err(invalid)?;
            text(fact, "label").map_err(invalid)?;
            text(fact, "value").map_err(invalid)?;
        }
    }
    Ok(())
}

impl Fake {
    fn install_card_request(&self, params: &Value) -> Result<Value, WireError> {
        if *self.requester.lock().unwrap() != BASAL {
            return Err(WireError::Refused {
                code: "elicitation_requester_refused".into(),
                message: "only reserved:basal may raise install cards".into(),
            });
        }
        let key = params["dedup_key"]
            .as_str()
            .filter(|_| params["binding"].is_object() && params.get("flow_decision").is_none());
        let Some(key) = key else {
            return Err(WireError::Refused {
                code: "elicitation_invalid_request".into(),
                message: "install cards require a binding and dedup key".into(),
            });
        };
        let mut cards = self.decisions.lock().unwrap();
        if let Some(existing) = cards.install_cards.get(key) {
            return Ok(json!({"elicitation_id": existing["elicitation_id"]}));
        }
        cards.next_install += 1;
        let id = format!("el_install_{}", cards.next_install);
        let mut card = params.clone();
        card["elicitation_id"] = json!(id);
        cards.install_cards.insert(key.into(), card);
        if cards.lose_install_replies > 0 {
            cards.lose_install_replies -= 1;
            return Err(WireError::Unknown("install card filed; reply lost".into()));
        }
        Ok(json!({"elicitation_id": id}))
    }

    pub fn settle_install(&self, flow: &str, version: u32, choice: Option<&str>) -> Value {
        self.settle_install_with(flow, version, choice, |_| {})
    }

    pub fn settle_install_with(
        &self,
        flow: &str,
        version: u32,
        choice: Option<&str>,
        alter: impl FnOnce(&mut Value),
    ) -> Value {
        let mut cards = self.decisions.lock().unwrap();
        let key = cards
            .install_cards
            .iter()
            .find(|(_, card)| {
                let body = &card[card["kind"].as_str().unwrap()];
                (body["flow_id"] == flow || body["package"] == flow) && body["version"] == version
            })
            .map(|(key, _)| key.clone())
            .expect("open install card");
        let mut answer = cards.install_cards.remove(&key).unwrap();
        if let Some(choice) = choice {
            answer["state"] = json!("answered");
            answer["answered_choice_id"] = json!(choice);
        } else {
            answer["state"] = json!("expired");
        }
        drop(cards);
        alter(&mut answer);
        self.deliver(answer.clone());
        answer
    }

    /// The provider taking a `flow_decision` request: refused unless the
    /// requester is basal and the request passes the contract's checks; under the key of a
    /// card still open, that card is updated and keeps its id; otherwise a
    /// new card is created.
    fn flow_decision_request(&self, params: &Value) -> Result<Value, WireError> {
        if *self.requester.lock().unwrap() != BASAL {
            return Err(WireError::Refused {
                code: "elicitation_requester_refused".into(),
                message: "only reserved:basal may raise flow_decision".into(),
            });
        }
        if let Err((code, message)) = check_flow_decision(params) {
            return Err(WireError::Refused {
                code: code.into(),
                message,
            });
        }
        let key = params["dedup_key"].as_str().map(str::to_owned);
        let mut d = self.decisions.lock().unwrap();
        let open = key.as_ref().and_then(|k| d.open.get(k).copied());
        let index = match open {
            Some(i) => {
                d.cards[i].2.push(params.clone());
                i
            }
            None => {
                let id = format!("el_decision_{}", d.cards.len() + 1);
                d.cards
                    .push((id, key.clone().unwrap_or_default(), vec![params.clone()]));
                let i = d.cards.len() - 1;
                if let Some(key) = key {
                    d.open.insert(key, i);
                }
                i
            }
        };
        if d.lose_replies > 0 {
            d.lose_replies -= 1;
            return Err(WireError::Unknown("the reply was cut".into()));
        }
        Ok(json!({"elicitation_id": d.cards[index].0}))
    }

    /// The provider refuses an execution report for a `flow_decision` card:
    /// nothing is executed for these cards, so there is nothing to report.
    fn report_execution(&self, params: &Value) -> Result<Value, WireError> {
        let id = params["elicitation_id"].as_str().unwrap_or_default();
        let decision = self
            .decisions
            .lock()
            .unwrap()
            .cards
            .iter()
            .any(|(card, _, _)| card == id);
        if decision {
            return Err(WireError::Refused {
                code: "elicitation_invalid_execution".into(),
                message: "flow_decision cards take no execution report".into(),
            });
        }
        Ok(json!({"elicitation_id": id}))
    }

    /// Every flow_decision card the provider created under `key`.
    pub fn decision_cards(&self, key: &str) -> Vec<(String, Vec<Value>)> {
        self.decisions
            .lock()
            .unwrap()
            .cards
            .iter()
            .filter(|(_, k, _)| k == key)
            .map(|(id, _, requests)| (id.clone(), requests.clone()))
            .collect()
    }

    /// Every flow_decision card the provider created.
    pub fn all_decision_cards(&self) -> Vec<(String, String, Vec<Value>)> {
        self.decisions.lock().unwrap().cards.clone()
    }

    /// The operator answers the open card under `key` with `choice`, or the
    /// card expires (`None`), and the card closes. An expiry
    /// is written into the answer log with state `expired` and the card's
    /// default (decline) option as its choice. The answer waits for basal;
    /// it is returned.
    pub fn answer_decision(&self, key: &str, choice: Option<&str>) -> Value {
        let mut d = self.decisions.lock().unwrap();
        let i = d.open.remove(key).expect("an open card under the key");
        let (id, _, requests) = d.cards[i].clone();
        let last = requests.last().cloned().unwrap_or_default();
        let (state, choice) = match choice {
            Some(choice) => ("answered", json!(choice)),
            None => ("expired", last["default"].clone()),
        };
        let record = json!({"elicitation_id":id,"state":state,"answered_choice_id":choice,
            "dedup_key":key,"flow_decision":last["flow_decision"]});
        drop(d);
        self.deliver(record.clone());
        record
    }

    /// Puts an answer record on the provider's answer page (again).
    pub fn deliver(&self, record: Value) {
        let mut d = self.decisions.lock().unwrap();
        d.cursor += 1;
        let cursor = d.cursor;
        d.answers.push((cursor, record));
    }

    pub fn calls(&self, op: &str) -> Vec<Value> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, v)| v["method"] == op || v["name"] == op)
            .map(|(_, v)| v.clone())
            .collect()
    }

    pub fn calls_to(&self, module: &str, op: &str) -> Vec<Value> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|(destination, v)| destination == module && v["method"] == op)
            .map(|(_, v)| v.clone())
            .collect()
    }

    pub fn install_requests(&self) -> Vec<Value> {
        self.calls_to(CONSENT, "consent.request")
            .into_iter()
            .map(|mut call| call["params"].take())
            .filter(|params| matches!(params["kind"].as_str(), Some("flow_install" | "package")))
            .collect()
    }
}
impl Transport for Fake {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(self.catalog.lock().unwrap().clone())
    }
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.cached_catalog.lock().unwrap().clone()
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        if let Some(reply) = basal_module::unconfigured::no_waiting_reply(module, op, &params) {
            return Ok(reply);
        }
        if op.starts_with("consent.") {
            assert_eq!(module, CONSENT, "{op} goes to the consent provider");
        }
        self.records
            .lock()
            .unwrap()
            .push((module.into(), management_body(op, params.clone())));
        self.reply(module, op, &params)
    }
    fn tool(
        &self,
        module: &str,
        name: &str,
        arguments: Value,
        key: &str,
    ) -> Result<Value, WireError> {
        self.records
            .lock()
            .unwrap()
            .push((module.into(), tool_body(name, arguments.clone(), key)?));
        self.reply(module, name, &arguments)
    }
}
