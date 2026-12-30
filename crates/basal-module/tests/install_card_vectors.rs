//! Capture install cards at the transport boundary, after basal has filed them.
mod common;

use std::fmt::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use basal_core::Store;
use basal_core::card_render::{CARD_EXPLANATIONS, CARD_TEXT};
use basal_core::manifest::MAX_EXPLANATION_CHARS;
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::mock::MockHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::{CORE, SubcCatalog};
use basal_host::transport::{Transport, WireError};
use basal_host::{Catalog, MockCatalog};
use basal_module::{caller::Caller, module::Hosts};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const AGENT_ID: &str = "ag_vector_sample";
const AGENT_NAME: &str = "Sample Agent";
const SCRIPT: &str = "return 1;";
const INVENTORY_REQUEST: &str = "01HF7YAT000000000000000001";
const STATUS_REQUEST: &str = "01HF7YAT000000000000000002";

#[derive(Default)]
struct Wire {
    requests: Mutex<Vec<Value>>,
    snapshot: Option<Arc<CatalogSnapshot>>,
    /// Core's answers to `agent.list`, one per page, or no answer at all.
    agent_pages: Vec<Value>,
    agent_reads: AtomicUsize,
}

impl Wire {
    fn take_request(&self) -> Value {
        let requests = std::mem::take(&mut *self.requests.lock().unwrap());
        let [request] = requests.try_into().expect("exactly one filed request");
        request
    }
}

impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[{"module_id":"cingulate","capabilities":{
            "provides":["consent/v1",CARD_EXPLANATIONS,CARD_TEXT,"consent-no-expiry/v1"]
        }}]}))
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.snapshot.clone()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("install card capture does not execute tools")
    }

    fn management(&self, provider: &str, method: &str, params: Value) -> Result<Value, WireError> {
        basal_core::run_store::lock_order::assert_lock_free();
        match (provider, method) {
            ("cingulate", "consent.request") => {
                let id = params["dedup_key"].as_str().unwrap().to_owned();
                self.requests.lock().unwrap().push(json!({
                    "provider": provider, "method": method, "params": params,
                }));
                Ok(json!({"elicitation_id":id}))
            }
            (CORE, "agent.list") => {
                self.agent_reads.fetch_add(1, Ordering::SeqCst);
                let page = params["cursor"]
                    .as_str()
                    .map_or(0, |cursor| cursor.parse().unwrap());
                self.agent_pages
                    .get(page)
                    .cloned()
                    .ok_or_else(|| WireError::Unreadable("no agent.list answer".into()))
            }
            ("claustrum", "secret.request_flow_approval") => Ok(vault_reply(&params)),
            _ => panic!("unexpected management call {provider}:{method}"),
        }
    }
}

fn vault_reply(params: &Value) -> Value {
    let (request_id, incarnation) = match params["name"].as_str().unwrap() {
        "inventory-token" => (INVENTORY_REQUEST, "00000000000000000000000000000101"),
        "status-token" => (STATUS_REQUEST, "00000000000000000000000000000102"),
        name => panic!("unexpected secret {name}"),
    };
    let expires = common::T0 + 60_000;
    let mut methods: Vec<String> = serde_json::from_value(params["methods"].clone()).unwrap();
    methods.sort();
    // Each secret here is scoped to one literal host, which the vault writes
    // with a flat `use`; v3 rules exist only for two or more hosts or a
    // wildcard. Both secrets are held on the computer the flow runs on, so
    // both are v1; a forwarded secret would be v2 with `asking_member_id`,
    // and one card never mixes the two, because one flow runs on one computer.
    let statement = json!({
        "v":"ck-secret-flow-statement/v1","request_id":request_id,"flow":params["flow"],
        "member_id":"fed-computer:22222222222222222222222222222222",
        "request_expires_at_ms":expires,"durations":["version"],
        "secret":{"incarnation":incarnation,"kind":"agent_api_key","name":params["name"]},
        "use":{"host":params["target"]["host"],"location":"header:X-Api-Key",
            "methods":methods,"path_prefix":params["target"]["path"]}
    });
    json!({"status":"approval_required","request_id":request_id,
        "statement_b64url":URL_SAFE_NO_PAD.encode(statement.to_string()),"expires_at_ms":expires})
}

fn fixture(wire: &Arc<Wire>, agent_name: Option<&str>) -> common::Fixture {
    let catalog = MockCatalog::new();
    if let Some(name) = agent_name {
        catalog.add_named_agent(AGENT_ID, name);
    } else {
        catalog.add_agent(AGENT_ID);
    }
    fixture_with_catalog(wire, Arc::new(catalog))
}

fn fixture_with_catalog(wire: &Arc<Wire>, catalog: Arc<dyn Catalog>) -> common::Fixture {
    common::fixture_with_store(
        "install-card-vectors",
        common::Options {
            hosts: Some(Hosts {
                transport: wire.clone(),
                host: Arc::new(RoutingHost::new(
                    Arc::new(ModuleOpsHost::new(
                        wire.clone(),
                        Arc::new(SubcCatalog::new(wire.clone())),
                    )),
                    Arc::new(MockHost::new()),
                )),
                catalog,
                consent: Arc::new(CingulateConsent::new(wire.clone())),
                hooks: Arc::new(basal_core::NoHooks),
            }),
            dry_run_max_fires: Some(0),
            ..Default::default()
        },
        |store| pin_flow_install_ids(&store).map_err(|e| e.to_string()),
    )
}

fn pin_flow_install_ids(store: &Store) -> basal_core::Result<()> {
    // Replace only the minted IDs, in the fixture database before the filer
    // reads them. The second trigger pins the ID the switch import rotates.
    store.write(|tx| {
        tx.execute_batch(
            "CREATE TRIGGER vector_install_id AFTER INSERT ON installs BEGIN
                UPDATE installs SET install_id=printf('%032x', NEW.rowid) WHERE rowid=NEW.rowid;
             END;
             CREATE TRIGGER vector_rotated_id AFTER UPDATE OF install_id ON installs
             WHEN OLD.install_id=printf('%032x', OLD.rowid) AND NEW.install_id<>OLD.install_id BEGIN
                UPDATE installs SET install_id=printf('1%031x', NEW.rowid) WHERE rowid=NEW.rowid;
              END;
              CREATE TRIGGER vector_template_install_id AFTER INSERT ON package_approvals
              WHEN NEW.package='sample-template' BEGIN
                  UPDATE package_approvals SET install_id='00000000000000000000000000000200'
                  WHERE package=NEW.package AND version=NEW.version;
              END;",
        )?;
        Ok(())
    })
}

fn manifest(id: &str, purpose: &str, explanation: &str) -> Value {
    json!({"id":id,"version":1,"purpose":purpose,"explanation":explanation,
        "trigger":{"schedule":{"interval":"1h"}}})
}

fn install(f: &common::Fixture, caller: &Caller, manifest: &Value, script: &str) -> Value {
    let reply = common::call(
        f,
        caller,
        "flow.install",
        json!({
            "script":script,"manifest":manifest.to_string(),
        }),
    )
    .unwrap();
    assert_eq!(reply["outcome"], "card_raised");
    assert_eq!(reply["new"], true);
    reply
}

fn author_fact(request: &Value) -> &str {
    request["params"]["facts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|fact| fact["label"] == "Author")
        .expect("card has an Author fact")["value"]
        .as_str()
        .unwrap()
}

#[test]
fn live_install_author_falls_back_to_id_when_registry_has_no_name() {
    let wire = Arc::new(Wire::default());
    let f = fixture(&wire, None);
    let agent = common::agent(AGENT_ID);
    let flow = manifest("sample-queue", "Review the queue", "Checks the queue.");

    install(&f, &agent, &flow, SCRIPT);

    assert_eq!(
        author_fact(&wire.take_request()),
        format!("{AGENT_ID} (verified)")
    );
}

#[test]
fn first_template_registration_at_v3_does_not_show_changes() {
    let wire = Arc::new(Wire::default());
    let f = fixture(&wire, None);
    let mut template = manifest("queue-watcher", "Watch the queue", "Checks the queue.");
    template["version"] = json!(3);
    template["params"] = json!({});
    template["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    template["changes"] = json!("Polls twice as often as version 2.");
    let manifest_json = template.to_string();
    let registered = common::call(
        &f,
        &Caller::Operator,
        "package.register",
        json!({"script":SCRIPT,"manifest":manifest_json}),
    )
    .unwrap();
    assert_eq!(registered["version"], 3);
    assert_eq!(registered["new"], true);
    assert_eq!(registered["outcome"], "card_raised");

    let request = wire.take_request();
    let card = &request["params"];
    assert_eq!(card["title"], "New template");
    assert_eq!(card["explanation"]["text"], template["explanation"]);
    assert_eq!(card["package"]["manifest_json"], manifest_json);
    assert!(card.get("changes").is_none());
    assert!(card.get("comparison").is_none());
}

#[test]
fn filed_install_requests_match_tagged_vectors() {
    let package = check_install_vectors(Wire::default(), "basal-flow-install-cards-v1", false);
    check_template_vector("package-register.json", package);
}

#[test]
fn filed_install_requests_ask_for_presence_except_with_vault_statements() {
    let package =
        check_install_vectors(wire_with_presence(), "basal-flow-install-cards-v1.1", true);
    check_template_vector("package-register-with-presence.json", package);
}

fn wire_with_presence() -> Wire {
    Wire {
        snapshot: Some(
            CatalogSnapshot::from_value(
                json!({"modules":[{"module_id":"cingulate", "capabilities":{
                    "provides":["consent/v1","card-presence/v1"]
                }}]}),
            )
            .unwrap(),
        ),
        ..Wire::default()
    }
}

#[test]
fn filed_install_requests_show_declared_model_spend() {
    let vectors = [
        ("model-spend.json", Wire::default(), false),
        ("model-spend-with-presence.json", wire_with_presence(), true),
    ]
    .map(|(name, wire, presence)| {
        let wire = Arc::new(wire);
        let f = fixture(&wire, None);
        let mut capped = manifest("sample-spend", "Summarize the queue", "Reviews the queue.");
        capped["model_cost_usd"] = json!({"per_run":0.05,"usd":1.0,"window":"1d"});
        install(&f, &Caller::Operator, &capped, SCRIPT);

        let request = wire.take_request();
        let params = &request["params"];
        assert_eq!(params["kind"], "flow_install");
        assert_eq!(
            params["facts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["label"] == "Model spend"),
            Some(&json!({"label":"Model spend","value":"up to $0.05 per run"}))
        );
        assert_eq!(
            params.get("require_presence"),
            presence.then_some(Value::Bool(true)).as_ref()
        );
        (name, request)
    });
    compare_vectors("basal-flow-install-cards-v1.7", vectors);
}

fn secrets_manifest() -> Value {
    let mut secrets = manifest(
        "sample-vault",
        "Review service status",
        "Reads inventory and service status using scoped API keys.",
    );
    secrets["net"] = json!({"fetch":[{"host":"service.test","methods":["GET"]}]});
    secrets["secrets"] = json!([
        {"name":"inventory-token","target":{"scheme":"https","host":"service.test","path":"/inventory"},"methods":["GET"]},
        {"name":"status-token","target":{"scheme":"https","host":"service.test","path":"/status"},"methods":["GET"]},
    ]);
    secrets
}

#[test]
fn filed_install_requests_name_a_verified_agent_by_id() {
    let wire = Arc::new(Wire::default());
    let f = fixture(&wire, Some(AGENT_NAME));
    let agent = common::agent(AGENT_ID);
    // Only a local caller's flow must name where its digests go; the other two
    // cards carry the same sink so that they differ in the author alone.
    let vectors = [
        (
            "agent.json",
            &agent,
            json!({"scope":"scope-of-ag_vector_sample","agent_id":AGENT_ID}),
            "Sample Agent (verified)",
        ),
        (
            "operator.json",
            &Caller::Operator,
            json!({"operator":true}),
            "You",
        ),
        (
            "local.json",
            &Caller::Local,
            json!({"local":true}),
            "unverified local caller",
        ),
    ]
    .map(|(name, caller, author, shown)| {
        let id = name.replace(".json", "-queue");
        let mut flow = manifest(&id, "Review the queue", "Checks the queue once an hour.");
        flow["sinks"] = json!([{"agent":AGENT_ID,"digest_max":"piggyback"}]);
        install(&f, caller, &flow, SCRIPT);
        let request = wire.take_request();
        assert_eq!(request["params"]["flow_install"]["author"], author);
        assert_eq!(author_fact(&request), shown);
        (name, before_agent_names(request))
    });
    compare_vectors("basal-flow-install-cards-v1.10", vectors);
}

/// The cards in v1.10 and v1.13 were captured when a card showed the recipient of
/// a digest by its id. This puts the id back in the two values that show it.
fn before_agent_names(mut request: Value) -> Value {
    for (rows, label, shown, captured) in [
        (
            "/params/facts",
            "Sends digests to",
            format!("{AGENT_NAME}, delivered with its next turn"),
            format!("{AGENT_ID}, delivered with its next turn"),
        ),
        (
            "/params/capabilities/rows",
            "Notifies",
            AGENT_NAME.to_owned(),
            AGENT_ID.to_owned(),
        ),
    ] {
        let rows = request.pointer_mut(rows).unwrap().as_array_mut().unwrap();
        let row = rows.iter_mut().find(|row| row["label"] == label).unwrap();
        assert_eq!(row["value"], shown);
        row["value"] = json!(captured);
    }
    request
}

const OTHER_ID: &str = "ag_other_sample";

fn named_catalog() -> MockCatalog {
    let catalog = MockCatalog::new();
    catalog.add_named_agent(AGENT_ID, AGENT_NAME);
    catalog.add_named_agent(OTHER_ID, "Other Agent");
    catalog.name_workspace("ws_sample", "Home");
    catalog.place_agent(AGENT_ID, "ws_sample");
    catalog
}

fn fact<'a>(request: &'a Value, label: &str) -> Option<&'a str> {
    let facts = request["params"]["facts"].as_array().unwrap();
    let fact = facts.iter().find(|fact| fact["label"] == label)?;
    fact["value"].as_str()
}

fn notifies(request: &Value) -> Vec<&str> {
    let rows = request["params"]["capabilities"]["rows"]
        .as_array()
        .unwrap();
    let row = rows.iter().find(|row| row["label"] == "Notifies").unwrap();
    row["value"].as_str().unwrap().lines().collect()
}

/// A flow of the sample agent that may mention `mentions` in one room.
fn room_flow(id: &str, mentions: &[&str]) -> Value {
    let mut flow = manifest(id, "Review the queue", "Checks the queue once an hour.");
    flow["audience"] = json!({"kind":"agent","id":AGENT_ID});
    flow["sinks"] = json!([
        {"agent":"$audience","digest_max":"piggyback"},
        {"kind":"room","room_id":"rm_sample","mentions":mentions}
    ]);
    flow
}

#[test]
fn filed_install_requests_say_for_whom_a_flow_works_and_name_its_recipients() {
    const OTHER_MENTION: &str = "Other Agent, by a mention in the room rm_sample";
    let wire = Arc::new(Wire::default());
    let f = fixture_with_catalog(&wire, Arc::new(named_catalog()));
    let agent = common::agent(AGENT_ID);
    let shared = |id: &str, audience: Value| {
        let mut flow = manifest(id, "Review the queue", "Checks the queue once an hour.");
        flow["audience"] = audience;
        flow["sinks"] = json!([{"agent":"$audience","digest_max":"piggyback"}]);
        flow
    };
    let mut operator = manifest(
        "operator-queue",
        "Review the queue",
        "Checks the queue once an hour.",
    );
    operator["sinks"] = json!([{"agent":OTHER_ID,"digest_max":"wake"}]);
    let mut vectors = [
        (
            "works-for-agent.json",
            &agent,
            room_flow("agent-queue", &[OTHER_ID]),
            Some(AGENT_NAME),
            OTHER_MENTION,
        ),
        (
            "works-for-workspace.json",
            &agent,
            shared(
                "workspace-queue",
                json!({"kind":"workspace","id":"ws_sample"}),
            ),
            Some("Every Fonso in the workspace Home"),
            "A Fonso in its audience",
        ),
        (
            "works-for-everyone.json",
            &agent,
            shared("everyone-queue", json!({"kind":"global"})),
            Some("Every Fonso in every workspace"),
            "A Fonso in its audience",
        ),
        (
            "operator-recipient.json",
            &Caller::Operator,
            operator,
            None,
            "Other Agent, waking it",
        ),
    ]
    .map(|(name, caller, flow, works_for, recipient)| {
        install(&f, caller, &flow, SCRIPT);
        let request = wire.take_request();
        assert_eq!(fact(&request, "Works for"), works_for, "{name}");
        if let Some(target) = works_for {
            let who = if target == AGENT_NAME {
                AGENT_NAME
            } else {
                "One of these Fonsos, chosen each time"
            };
            assert_eq!(
                fact(&request, "Sends digests to").unwrap(),
                format!("{who}, delivered with its next turn")
            );
        }
        let notified = notifies(&request);
        if works_for == Some(AGENT_NAME) {
            assert!(notified.contains(&AGENT_NAME), "{name}: {notified:?}");
        }
        assert!(notified.contains(&recipient), "{name}: {notified:?}");
        assert_eq!(
            request["params"]["flow_install"]["manifest_json"],
            flow.to_string()
        );
        (name, request)
    })
    .to_vec();

    let moved = moved_card(&room_flow("moved-room-queue", &[OTHER_ID]));
    assert_eq!(author_fact(&moved), AGENT_NAME);
    assert_eq!(fact(&moved, "Works for"), Some(AGENT_NAME));
    assert!(notifies(&moved).contains(&AGENT_NAME));
    assert!(notifies(&moved).contains(&OTHER_MENTION));
    vectors.push(("moved.json", moved));
    for (name, request) in &vectors {
        assert_matches_superseded("basal-flow-install-cards-v1.15", name, request);
    }
    vectors.push(("removed.json", removed_card()));

    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/basal-flow-install-cards-v1.17");
    let write = std::env::var("BASAL_WRITE_VECTORS").as_deref() == Ok("1");
    if write {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, request) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&request).unwrap());
        write_or_check(&dir.join(name), bytes.as_bytes(), write);
        writeln!(&mut sums, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
    }
    write_or_check(&dir.join("SHA256SUMS"), sums.as_bytes(), write);
}

/// The registry answers in pages. One read of it names every recipient, and a card
/// that shows nobody besides its author doesn't read it.
#[test]
fn an_install_card_reads_the_agent_registry_once_for_all_recipients() {
    let first = json!({"agents":[
        {"agent_id":AGENT_ID,"name":AGENT_NAME},
        {"agent_id":"ag_b","name":"Basil"},
        {"agent_id":"ag_c","name":"Twin"}
    ],"next_cursor":"1"});
    let second = json!({"agents":[
        {"agent_id":"ag_d","name":"Twin"},
        {"agent_id":"ag_e"}
    ]});
    let wire = Arc::new(Wire {
        agent_pages: vec![first, second],
        ..Wire::default()
    });
    let f = fixture_with_catalog(&wire, Arc::new(SubcCatalog::new(wire.clone())));
    let agent = common::agent(AGENT_ID);
    let file = |id: &str, mentions: &[&str]| {
        wire.agent_reads.store(0, Ordering::SeqCst);
        install(&f, &agent, &room_flow(id, mentions), SCRIPT);
        let reads = wire.agent_reads.load(Ordering::SeqCst);
        let request = wire.take_request();
        assert_eq!(fact(&request, "Works for"), Some(AGENT_NAME));
        let mentioned: Vec<_> = notifies(&request)
            .into_iter()
            .filter_map(|line| line.strip_suffix(", by a mention in the room rm_sample"))
            .map(str::to_owned)
            .collect();
        (mentioned, reads)
    };
    let (own, own_reads) = file("own-queue", &[AGENT_ID]);
    assert_eq!(own, [AGENT_NAME]);
    let (one, one_reads) = file("one-queue", &["ag_b"]);
    assert_eq!(one, ["Basil"]);
    let (many, many_reads) = file("many-queue", &["ag_b", "ag_c", "ag_d", "ag_e", "ag_gone"]);
    assert_eq!(
        many,
        ["Basil", "Twin (ag_c)", "Twin (ag_d)", "ag_e", "ag_gone"]
    );
    // The scan has two pages.
    assert_eq!(one_reads, own_reads + 2);
    assert_eq!(many_reads, one_reads);
}

/// The first page has both agents, but the second can't be read, so nobody knows
/// whether another agent shares a name with one of them.
#[test]
fn an_install_card_shows_ids_when_the_agent_registry_is_not_fully_read() {
    let wire = Arc::new(Wire {
        agent_pages: vec![json!({"agents":[
            {"agent_id":AGENT_ID,"name":AGENT_NAME},
            {"agent_id":"ag_b","name":"Basil"}
        ],"next_cursor":"1"})],
        ..Wire::default()
    });
    let f = fixture_with_catalog(&wire, Arc::new(SubcCatalog::new(wire.clone())));
    install(
        &f,
        &common::agent(AGENT_ID),
        &room_flow("unread-queue", &["ag_b"]),
        SCRIPT,
    );
    let request = wire.take_request();
    assert_eq!(fact(&request, "Works for"), Some(AGENT_NAME));
    assert!(notifies(&request).contains(&"ag_b, by a mention in the room rm_sample"));
}

/// The card for version 2 of a flow that the operator removed after approving
/// version 1.
fn removed_card() -> Value {
    let wire = Arc::new(Wire::default());
    let f = fixture(&wire, Some(AGENT_NAME));
    let agent = common::agent(AGENT_ID);
    let mut flow = manifest(
        "removed-queue",
        "Review the queue",
        "Checks the queue once an hour.",
    );
    let v1 = install(&f, &agent, &flow, SCRIPT);
    wire.take_request();
    let hash = basal_core::ids::code_hash(SCRIPT, &flow.to_string());
    f.module
        .rt
        .approve("removed-queue", 1, &hash, v1["card_id"].as_str().unwrap())
        .unwrap();
    common::call(
        &f,
        &Caller::Operator,
        "flow.uninstall",
        json!({"flow_id":"removed-queue"}),
    )
    .unwrap();

    flow["version"] = json!(2);
    flow["explanation"] = json!("Checks the queue every half hour.");
    flow["changes"] = json!("Checks twice as often so the queue stays short.");
    flow["trigger"]["schedule"]["interval"] = json!("30m");
    install(&f, &agent, &flow, SCRIPT);
    wire.take_request()
}

#[test]
fn filed_install_request_of_a_removed_flow_says_so() {
    let request = removed_card();
    let facts = request["params"]["facts"].as_array().unwrap();
    let labels: Vec<_> = facts
        .iter()
        .map(|fact| fact["label"].as_str().unwrap())
        .collect();
    assert_eq!(labels, ["Code hash", "Automation", "Version", "Author"]);
    assert_eq!(request["params"]["warnings"], json!([REMOVED]));
    assert_matches_superseded("basal-flow-install-cards-v1.11", "removed.json", &request);
}

/// Basal files this card by itself, so nobody's route gives it a scope.
#[test]
fn filed_install_request_of_a_moved_flow_names_its_agent_without_a_scope() {
    let mut flow = manifest(
        "moved-queue",
        "Review the queue",
        "Checks the queue once an hour.",
    );
    flow["sinks"] = json!([{"agent":AGENT_ID,"digest_max":"piggyback"}]);
    let request = moved_card(&flow);
    assert_eq!(
        request["params"]["flow_install"]["author"],
        json!({"agent_id":AGENT_ID})
    );
    let facts = request["params"]["facts"].as_array().unwrap();
    let labels: Vec<_> = facts
        .iter()
        .map(|fact| fact["label"].as_str().unwrap())
        .collect();
    assert_eq!(
        labels,
        [
            "Code hash",
            "Automation",
            "Version",
            "Sends digests to",
            "Author"
        ]
    );
    assert_eq!(request["params"]["warnings"], json!([MOVED]));
    assert_eq!(author_fact(&request), AGENT_NAME);
    assert_matches_superseded(
        "basal-flow-install-cards-v1.13",
        "moved.json",
        &before_agent_names(request),
    );
}

const REMOVED: &str = "You removed this automation. Approving it lets it run again.";
const MOVED: &str = "This automation ran on another computer. Approving it lets it run here too.";

/// Earlier cards had these reasons among the facts, which an app may fold.
fn open_reasons(params: &mut Value) {
    let mut warnings = Vec::new();
    params["facts"].as_array_mut().unwrap().retain(|fact| {
        let value = fact["value"].as_str().unwrap();
        match fact["label"].as_str().unwrap() {
            "Removed before" | "Came with a move" => warnings.push(value.to_owned()),
            "Why you're asked" => warnings.push(format!("Why you're asked: {value}")),
            _ => return true,
        }
        false
    });
    assert!(
        warnings.len() <= 1,
        "no sample has two reasons: {warnings:?}"
    );
    if !warnings.is_empty() {
        params["warnings"] = json!(warnings);
    }
}

/// Compares a request with a sample from before cards said "automation". The file
/// must still have the bytes that its `SHA256SUMS` names.
fn assert_matches_superseded(directory: &str, name: &str, request: &Value) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(directory);
    let pinned = std::fs::read(dir.join(name)).unwrap();
    let checksum = format!("{:x}  {name}", Sha256::digest(&pinned));
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert!(
        sums.lines().any(|line| line == checksum),
        "{directory}/{name}"
    );
    let mut pinned: Value = serde_json::from_slice(&pinned).unwrap();
    common::automation_words::say_automation(&mut pinned["params"]);
    open_reasons(&mut pinned["params"]);
    assert_eq!(&pinned, request, "{directory}/{name}");
}

#[test]
fn superseded_samples_differ_from_todays_cards_only_in_the_changed_words() {
    let read = |directory: &str, name: &str| -> Value {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(directory)
            .join(name);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    };
    let reworded = |mut card: Value| {
        common::automation_words::say_automation(&mut card["params"]);
        card
    };
    let old = read("basal-flow-install-cards-v1.15", "works-for-agent.json");
    let today = read("basal-flow-install-cards-v1.16", "works-for-agent.json");
    assert_ne!(old, today);
    assert_eq!(reworded(old.clone()), today);
    let label = "/params/facts/2/label";
    assert_eq!(old.pointer(label).unwrap(), "Flow");
    for (member, other) in [
        (label, "Flows"),
        (label, "Flow id"),
        (label, "Package"),
        ("/params/facts/2/value", "Flow"),
        ("/params/facts/3/label", "Flow"),
        ("/params/title", "New flow today"),
        ("/params/title", "Flow update"),
        ("/params/prompt", "New flow"),
        ("/params/target/label", "Flow"),
        ("/params/flow_install/script", "New flow"),
    ] {
        let mut changed = old.clone();
        *changed.pointer_mut(member).unwrap() = json!(other);
        assert_ne!(reworded(changed), today, "{member}: {other}");
    }

    let mut decision = read("flow-decision-phone-v1.5", "decision-reenable-request.json");
    let today = read(
        "flow-decision-phone-v1.7-pretag",
        "decision-reenable-request.json",
    );
    let mut extra = decision.clone();
    common::automation_words::say_automation(&mut decision);
    assert_eq!(decision, today);
    extra["options"][0]["label"] = json!("Re-enable the flow now");
    common::automation_words::say_automation(&mut extra);
    assert_ne!(extra, today);
}

/// The card that Basal files here for `flow`, which the sample agent wrote on
/// another computer before it moved.
fn moved_card(flow: &Value) -> Value {
    use basal_core::agent_move;

    const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    // The other computer, where the agent wrote the flow and it was approved.
    let bytes = {
        let source = fixture_with_catalog(&Arc::new(Wire::default()), Arc::new(named_catalog()));
        let rt = &source.module.rt;
        let installed = rt
            .install_for_owner(&basal_core::InstallRequest {
                script: SCRIPT.into(),
                manifest: flow.to_string(),
                author: AGENT_ID.into(),
                loop_override: false,
            })
            .unwrap();
        rt.approve(&installed.flow_id, 1, &installed.code_hash, "source-card")
            .unwrap();
        rt.store()
            .write(|tx| {
                agent_move::freeze(tx, AGENT_ID, CUT, common::T0)?.unwrap();
                Ok(agent_move::encode(tx, AGENT_ID, CUT)?.unwrap())
            })
            .unwrap()
    };
    let staged = agent_move::stream::decode(&bytes).unwrap();

    let wire = Arc::new(Wire::default());
    let f = fixture_with_catalog(&wire, Arc::new(named_catalog()));
    f.module
        .install_settings_for_test()
        .apply(basal_host::install_settings::InstallSettings::default());
    f.module
        .rt
        .store()
        .write(|tx| {
            agent_move::activate(tx, AGENT_ID, CUT, &staged, common::T0)?.unwrap();
            Ok(())
        })
        .unwrap();
    f.module.engine.pass().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while wire.requests.lock().unwrap().is_empty() {
        assert!(std::time::Instant::now() < deadline, "no card was filed");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    wire.take_request()
}

#[test]
fn filed_install_requests_show_built_in_grants() {
    let wire = Arc::new(Wire::default());
    let f = fixture(&wire, Some(AGENT_NAME));
    let agent = common::agent(AGENT_ID);

    let mut net = manifest(
        "sample-net",
        "Review releases",
        "Fetches release notes from GitHub.",
    );
    net["net"] = json!({"fetch":[{"host":"github.com"}]});
    let reply = install(&f, &agent, &net, SCRIPT);
    let net_new = wire.take_request();
    let hash = basal_core::ids::code_hash(SCRIPT, &net.to_string());
    f.module
        .rt
        .approve("sample-net", 1, &hash, reply["card_id"].as_str().unwrap())
        .unwrap();
    net["version"] = json!(2);
    net["changes"] = json!("Uses the API host for release notes.");
    net["net"] = json!({"fetch":[{"host":"api.github.com","methods":["GET"]}]});
    install(&f, &agent, &net, SCRIPT);
    let net_update = wire.take_request();

    let mut files = manifest(
        "sample-files",
        "Maintain notes",
        "Reads and writes notes under the selected home directory.",
    );
    files["fs"] = json!({"read":["~"],"write":["~"]});
    install(&f, &agent, &files, SCRIPT);
    let files = wire.take_request();

    let mut git = manifest(
        "sample-git",
        "Review a repository",
        "Reads repository history under the selected home directory.",
    );
    git["git"] = json!({"read":["~"]});
    install(&f, &agent, &git, SCRIPT);
    let git = wire.take_request();

    let secrets = secrets_manifest();
    install(&f, &agent, &secrets, SCRIPT);
    let secrets = wire.take_request();

    compare_vectors_with_additional(
        "basal-flow-install-cards-v1.8",
        [
            ("net.json", before_agent_ids(net_new)),
            ("net-update-v2.json", before_agent_ids(net_update)),
            ("fs-read-write.json", before_agent_ids(files)),
            ("git-read.json", before_agent_ids(git)),
            ("secret.json", before_agent_ids(secrets)),
        ],
        &[
            "catalog-preview-provider-secret.json",
            "catalog-preview-provider-batch.json",
        ],
    );
}

/// Peers pin the sample files under a Git tag, so files captured before cards
/// named the agent by id never change. Agent cards are compared with them
/// without that one member, which also shows that nothing else changed.
fn before_agent_ids(request: Value) -> Value {
    common::without_author_agent_id(request, "/params/flow_install/author", AGENT_ID)
}

fn check_install_vectors(wire: Wire, directory: &str, presence: bool) -> Value {
    let wire = Arc::new(wire);
    let f = fixture(&wire, Some(AGENT_NAME));
    let agent = common::agent(AGENT_ID);
    let mut manifest_v1 = manifest(
        "sample-queue",
        "Review the queue",
        "Checks how many jobs are queued once an hour.",
    );
    let v1 = install(&f, &agent, &manifest_v1, SCRIPT);
    let new_flow = wire.take_request();
    assert_eq!(author_fact(&new_flow), "Sample Agent (verified)");
    assert_eq!(
        new_flow["params"]["explanation"]["text"],
        manifest_v1["explanation"]
    );
    assert!(new_flow["params"].get("changes").is_none());

    let hash = basal_core::ids::code_hash(SCRIPT, &manifest_v1.to_string());
    f.module
        .rt
        .approve("sample-queue", 1, &hash, v1["card_id"].as_str().unwrap())
        .unwrap();
    manifest_v1["version"] = json!(2);
    manifest_v1["trigger"]["schedule"]["interval"] = json!("30m");
    manifest_v1["explanation"] = json!("Checks how many jobs are queued every half hour.");
    manifest_v1["changes"] = json!("Checks twice as often so the queue count stays current.");
    install(&f, &agent, &manifest_v1, "return 2;");
    let update = wire.take_request();
    assert_eq!(update["params"]["binding"]["version"], 2);
    assert_eq!(update["params"]["changes"]["text"], manifest_v1["changes"]);

    let secrets = secrets_manifest();
    let reply = install(&f, &agent, &secrets, SCRIPT);
    let secret_flow = wire.take_request();
    let payload = &secret_flow["params"]["flow_install"];
    assert_eq!(payload["flow_identity"]["install_id"], reply["install_id"]);
    let ids: Vec<_> = payload["secrets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["request_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [INVENTORY_REQUEST, STATUS_REQUEST]);

    let mut template = manifest(
        "sample-template",
        "Queue watcher",
        "Registers a reusable queue watcher.",
    );
    template["params"] = json!({"interval":{"type":"duration","min":"30m","max":"1d"}});
    template["template"] = json!({"max_per_agent":5,"max_lifetime":"30d"});
    template["trigger"]["schedule"]["interval"] = json!("$params.interval");
    let registered = common::call(
        &f,
        &Caller::Core,
        "package.register",
        json!({
            "script":SCRIPT,"manifest":template.to_string(),
        }),
    )
    .unwrap();
    assert_eq!(registered["outcome"], "card_raised");
    let package = wire.take_request();
    assert_eq!(package["params"]["kind"], "package");

    let operator = manifest(
        "sample-operator",
        "Review the daily summary",
        "Checks the hourly summary for the operator.",
    );
    install(&f, &Caller::Operator, &operator, SCRIPT);
    let operator = wire.take_request();
    assert_eq!(
        operator["params"]["flow_install"]["author"],
        json!({"operator":true})
    );

    let explanation = "🧪".repeat(MAX_EXPLANATION_CHARS - 1) + "🔚";
    assert_eq!(explanation.len(), 6_000);
    let longest = manifest("sample-long", "Review a long explanation", &explanation);
    install(&f, &agent, &longest, SCRIPT);
    let longest = wire.take_request();
    assert_eq!(longest["params"]["explanation"]["text"], explanation);

    let vectors = [
        ("agent-new.json", before_agent_ids(new_flow)),
        ("agent-update-v2.json", before_agent_ids(update)),
        ("flow-secrets.json", secret_flow),
        ("max-explanation.json", before_agent_ids(longest)),
        ("operator-install.json", operator),
        ("package-register.json", package.clone()),
    ];
    for (name, request) in &vectors {
        let expected = (presence && *name != "flow-secrets.json").then_some(Value::Bool(true));
        assert_eq!(
            request["params"].get("require_presence"),
            expected.as_ref(),
            "{name}"
        );
    }
    // Superseded captures still contribute their original bytes to the checksums.
    compare_vectors_inner(
        directory,
        vectors,
        &["flow-secrets.json", "package-register.json"],
        &[],
    );
    package
}

fn compare_vectors<const N: usize>(directory: &str, vectors: [(&str, Value); N]) {
    compare_vectors_with_additional(directory, vectors, &[]);
}

fn check_template_vector(name: &str, request: Value) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/basal-flow-install-cards-v1.12");
    let write = std::env::var("BASAL_WRITE_VECTORS").as_deref() == Ok("1");
    let bytes = format!("{}\n", serde_json::to_string_pretty(&request).unwrap());
    write_or_check(&dir.join(name), bytes.as_bytes(), write);
    if !write {
        let checksum = format!("{:x}  {name}", Sha256::digest(bytes.as_bytes()));
        let entries = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
        assert!(entries.lines().any(|entry| entry == checksum), "{name}");
    }
}

fn compare_vectors_with_additional<const N: usize>(
    directory: &str,
    vectors: [(&str, Value); N],
    additional: &[&str],
) {
    compare_vectors_inner(directory, vectors, &[], additional);
}

/// Compares with samples pinned under their Git tags, which are never
/// rewritten. Before comparing, the pinned sample gets the words that cards show
/// now and loses `token_usage` (`without_token_usage` also checks today's request
/// omits it), and `SHA256SUMS` is checked against the pinned files' unchanged
/// bytes.
fn compare_vectors_inner<const N: usize>(
    directory: &str,
    vectors: [(&str, Value); N],
    historical: &[&str],
    additional: &[&str],
) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(directory);
    let mut checksums = String::new();
    for (name, request) in vectors {
        let path = dir.join(name);
        let pinned = std::fs::read(&path)
            .unwrap_or_else(|error| panic!("read pinned {}: {error}", path.display()));
        writeln!(&mut checksums, "{:x}  {name}", Sha256::digest(&pinned)).unwrap();
        if !historical.contains(&name) {
            let mut pinned_json: Value = serde_json::from_slice(&pinned).unwrap();
            common::automation_words::say_automation(&mut pinned_json["params"]);
            let (pinned_json, current) = common::pinned_cards::without_token_usage(
                pinned_json,
                request,
                "/params/flow_install",
            );
            assert_eq!(pinned_json, current, "{directory}/{name}");
        }
    }
    for &name in additional {
        let path = dir.join(name);
        let bytes = std::fs::read(&path)
            .unwrap_or_else(|error| panic!("read additional {}: {error}", path.display()));
        writeln!(&mut checksums, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    let pinned_sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(pinned_sums, checksums, "{directory}/SHA256SUMS");
}

fn write_or_check(path: &Path, bytes: &[u8], write: bool) {
    if write {
        std::fs::write(path, bytes)
            .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
    } else {
        let pinned =
            std::fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        assert!(
            pinned == bytes,
            "{} differs from the generated vector",
            path.display()
        );
    }
}
