mod common;
#[path = "support/entry_statement_filing.rs"]
mod entry_statement_filing;
mod wire;

use basal_core::NoHooks;
use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::core_consent::{
    CoreConsent, ENTRY_STATEMENT_CARDS, FLEET_STATEMENT_CARDS, request,
};
use basal_host::core_host::CoreHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_host::test_support::logs::CapturedLogs;
use basal_host::transport::{Transport, WireError};
use basal_module::caller::Caller;
use basal_module::module::Hosts;
use basal_module::tool::Context;
use basal_module::unconfigured::NoWaitingTransport;
use base64::Engine;
use entry_statement_filing::FilingSample;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeSelector, ScopeStamp};
use subc_protocol::{BindIdentity, Principal};
use wire::Fake;

const FLOW: &str = "secret-sample";
const SCRIPT: &str = "return 1;\n";
const DIRECTORY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/flow-install-secrets-v1"
);

fn manifest(version: u32) -> Value {
    let mut value = json!({"id":FLOW,"version":version,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Read an authenticated API without exposing its key",
        "trigger":{"schedule":{"interval":"1h"}},"net":{"fetch":[{"host":"x.test","methods":["GET"]}]},
        "secrets":[{"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]}]});
    if version > 1 {
        value["changes"] = json!("Updates the authenticated flow for the version transition.");
    }
    value
}

fn capability(fake: &Fake) {
    fake.list_consent_provider();
}

struct SecretFixture {
    common: common::Fixture,
    reader: Arc<CoreConsent>,
    /// When the statements end that the vault prepares from now on.
    statements_end: Arc<AtomicI64>,
}

impl std::ops::Deref for SecretFixture {
    type Target = common::Fixture;
    fn deref(&self) -> &Self::Target {
        &self.common
    }
}

struct BoundVault<T>(Arc<T>, Option<FilingSample>, Arc<AtomicI64>);

fn statements_end() -> Arc<AtomicI64> {
    Arc::new(AtomicI64::new(2_000_000_000_000))
}

impl<T: Transport> Transport for BoundVault<T> {
    fn flow_read_exact(
        &self,
        _: &ScopeSelector,
        _: &BindIdentity,
        path: &str,
    ) -> Result<Value, WireError> {
        let text = match path {
            "flow.js" => SCRIPT.to_owned(),
            "flow.json" => manifest(1).to_string(),
            _ => panic!("unexpected file read: {path}"),
        };
        Ok(json!({
            "bytes_base64":base64::engine::general_purpose::STANDARD.encode(&text),
            "size":text.len(),
            "sha256":format!("{:x}", Sha256::digest(&text)),
        }))
    }

    fn catalog(&self) -> Result<Value, WireError> {
        self.0.catalog()
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        self.0.cached_catalog_snapshot()
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        let reply = self.0.management(module, op, params.clone())?;
        if op != "secret.request_flow_approval" || reply != params {
            return Ok(reply);
        }
        assert_eq!(module, "claustrum");
        if let Some(sample) = &self.1 {
            return Ok(sample.vault_reply(&params["flow"]));
        }
        let key = ["name", "provider", "credential"]
            .into_iter()
            .find_map(|field| params[field].as_str())
            .expect("vault selector");
        let request_id = format!("request-{key}");
        let mut statement = if matches!(
            params["credential"].as_str(),
            Some(
                "apikey:openai:work"
                    | "apikey:openai:missing"
                    | "apikey:openai:fleet-work"
                    | "apikey:openai:fleet-second"
            )
        ) {
            json!({"v":"ck-secret-flow-credential-statement/v1",
                "credential":{"id":params["credential"],"name":params["name"],"incarnation":"fixture"},
                "use":{"host":params["target"]["host"],"path_prefix":params["target"]["path"],
                    "location":"authorization_bearer","methods":params["methods"]},
                "flow":params["flow"],"request_id":request_id,"member_id":"vault-b"})
        } else {
            json!({"v":"ck-secret-flow-statement/v3","flow":params["flow"],"request_id":request_id})
        };
        if matches!(key, "vault-a" | "vault-b" | "vault-b2") {
            statement["member_id"] = json!(if key == "vault-a" {
                "vault-a"
            } else {
                "vault-b"
            });
        }
        if params["credential"] == "apikey:openai:missing" {
            statement.as_object_mut().unwrap().remove("member_id");
        }
        if matches!(
            params["credential"].as_str(),
            Some("apikey:openai:fleet-work" | "apikey:openai:fleet-second")
        ) {
            statement["v"] = json!("ck-secret-flow-credential-statement/v2");
            statement["mode"] = json!("fleet");
        }
        let encoded =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(statement.to_string());
        Ok(
            json!({"status":"approval_required","request_id":request_id,"statement_b64url":encoded,"expires_at_ms":self.2.load(Ordering::SeqCst)}),
        )
    }

    fn tool(&self, module: &str, op: &str, params: Value, key: &str) -> Result<Value, WireError> {
        self.0.tool(module, op, params, key)
    }
}

fn fixture<T: Transport + 'static>(fake: Arc<T>) -> SecretFixture {
    fixture_with_files(fake, false)
}

fn fixture_with_files<T: Transport + 'static>(fake: Arc<T>, read_files: bool) -> SecretFixture {
    fixture_with_vault(BoundVault(fake, None, statements_end()), read_files)
}

fn fixture_with_vault<T: Transport + 'static>(
    vault: BoundVault<T>,
    read_files: bool,
) -> SecretFixture {
    let statements_end = vault.2.clone();
    let fake = Arc::new(vault);
    let catalog = Arc::new(SubcCatalog::new(fake.clone()));
    let reader = Arc::new(CoreConsent::new(fake.clone()));
    let hosts = Hosts {
        transport: if read_files {
            fake.clone()
        } else {
            Arc::new(NoWaitingTransport)
        },
        host: Arc::new(RoutingHost::new(
            Arc::new(ModuleOpsHost::new(fake.clone(), catalog.clone())),
            Arc::new(CoreHost::new(fake.clone())),
        )),
        catalog,
        consent: reader.clone(),
        hooks: Arc::new(NoHooks),
    };
    let common = common::fixture(
        "flow-secrets",
        common::Options {
            hosts: Some(hosts),
            worker_binary: Some("unused-worker".into()),
            dry_run_max_fires: Some(0),
            ..common::Options::default()
        },
    );
    SecretFixture {
        common,
        reader,
        statements_end,
    }
}

fn install(f: &common::Fixture, version: u32) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        &Caller::Operator,
        "flow.install",
        json!({"script":SCRIPT,"manifest":manifest(version).to_string()}),
    )
}

fn install_two_keys(f: &SecretFixture, second: &str) -> Result<Value, basal_module::ops::OpError> {
    let mut m = manifest(1);
    m["secrets"][0]["name"] = json!("vault-b");
    let mut secret = m["secrets"][0].clone();
    secret["name"] = json!(second);
    m["secrets"].as_array_mut().unwrap().push(secret);
    f.module.handle(
        &Caller::Operator,
        "flow.install",
        json!({"script":SCRIPT,"manifest":m.to_string()}),
    )
}

#[test]
fn flow_secrets_spanning_vaults_refused_and_revoked() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    let error = install_two_keys(&f, "vault-a").unwrap_err();
    assert_eq!(error.code, "secret_card_spans_vaults");
    assert_eq!(
        error.message,
        "this flow's keys live in two vaults (vault-a, vault-b); keep its keys on one computer's vault, or split it into two flows"
    );
    assert_eq!(error.detail, Some(json!({"retryable":false})));
    let calls = fake.calls_to("claustrum", "secret.request_flow_approval");
    assert_eq!(calls.len(), 2);
    assert!(fake.install_requests().is_empty());
    let revokes = fake.calls("secret.revoke_flow_grants");
    assert_eq!(revokes.len(), 1);
    assert_eq!(
        revokes[0]["params"]["flow_install_id"],
        calls[0]["params"]["flow"]["install_id"]
    );
}

#[test]
fn flow_secrets_same_vault_files() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    assert_eq!(
        install_two_keys(&f, "vault-b2").unwrap()["state"],
        "pending"
    );
    assert_eq!(
        fake.calls_to("claustrum", "secret.request_flow_approval")
            .len(),
        2
    );
    assert_eq!(
        fake.install_requests()[0]["flow_install"]["secrets"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn flow_secrets_entry_missing_member_is_unreadable_and_revoked() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    let (_, result) = install_with_reference(&f, "credential", "apikey:openai:missing");
    let error = result.unwrap_err();
    assert_eq!(error.code, "consent_unavailable");
    assert_eq!(error.detail, Some(json!({"retryable":true})));
    assert!(fake.install_requests().is_empty());
    assert_eq!(fake.calls("secret.revoke_flow_grants").len(), 1);
}

#[test]
fn flow_secrets_legacy_without_member_files() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    assert_eq!(install(&f, 1).unwrap()["state"], "pending");
    let cards = fake.install_requests();
    let encoded = cards[0]["flow_install"]["secrets"][0]["statement_b64url"]
        .as_str()
        .unwrap();
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .unwrap();
    let statement: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(statement["v"], "ck-secret-flow-statement/v3");
    assert!(statement.get("member_id").is_none());
}

#[test]
fn flow_secrets_legacy_with_and_without_member_files() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    assert_eq!(install_two_keys(&f, "unknown").unwrap()["state"], "pending");
    assert_eq!(
        fake.install_requests()[0]["flow_install"]["secrets"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn flow_secrets_home_elsewhere_uses_vault_code_and_message() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/vault-secret-home-v1/secret-home-v1.json"
    ))
    .unwrap();
    let body = vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["case"] == "list.refused.remote")
        .unwrap()["reply"]["result"]["error"]
        .clone();
    assert_eq!(body["code"], "secret_home_elsewhere");
    let fake = Fake::new().with_consent_provider();
    fake.enqueue(
        "secret.request_flow_approval",
        vec![Err(WireError::RefusedDetails {
            code: "secret_home_elsewhere".into(),
            message: "vault message".into(),
            detail: body.clone(),
        })],
    );
    let f = fixture(fake.clone());
    let (_, result) = install_with_reference(&f, "credential", "openai");
    let error = result.unwrap_err();
    assert_eq!(error.code, "secret_home_elsewhere");
    assert_eq!(
        error.message,
        "the vault refused this flow's key approval: vault message"
    );
    assert_eq!(error.detail, Some(json!({"retryable":true,"vault":body})));
    assert!(fake.install_requests().is_empty());
}

fn approve(f: &SecretFixture, fake: &Fake, version: u32) {
    fake.settle_install(FLOW, version, Some("approve"));
    f.reader.poll_once().unwrap();
}

fn install_with_reference(
    f: &SecretFixture,
    field: &str,
    key: &str,
) -> (String, Result<Value, basal_module::ops::OpError>) {
    let mut m = manifest(1);
    let declaration = m["secrets"][0].as_object_mut().unwrap();
    if field == "provider" {
        declaration.remove("name");
    }
    declaration.insert(field.into(), json!(key));
    let text = m.to_string();
    let result = f.module.handle(
        &common::agent("ag_synapse"),
        "flow.install",
        json!({"script":SCRIPT,"manifest":text}),
    );
    (text, result)
}

#[test]
fn flow_secrets_own_provider_and_credential_file_the_standard_card() {
    for (field, key) in [("provider", "github"), ("credential", "Key:GH.entry_1-v2")] {
        let fake = Fake::new().with_consent_provider();
        let f = fixture(fake.clone());
        let (manifest, result) = install_with_reference(&f, field, key);
        let installed = result.unwrap();
        assert_eq!(installed["state"], "pending");
        let flow = json!({"flow_id":FLOW,"version":1,"install_id":installed["install_id"],
            "code_hash":basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest))});

        let vault_calls = fake.calls_to("claustrum", "secret.request_flow_approval");
        assert_eq!(vault_calls.len(), 1);
        let target = r#"{"host":"x.test","path":"/repos/a","scheme":"https"}"#;
        let expected = if field == "provider" {
            format!(
                r#"{{"flow":{flow},"methods":["GET"],"name":"github","provider":"github","target":{target}}}"#
            )
        } else {
            format!(
                r#"{{"credential":"Key:GH.entry_1-v2","flow":{flow},"methods":["GET"],"name":"key","target":{target}}}"#
            )
        };
        assert_eq!(vault_calls[0]["params"].to_string(), expected);

        let cards = fake.install_requests();
        assert_eq!(cards.len(), 1);
        let card = &cards[0]["flow_install"];
        let name = if field == "provider" { key } else { "key" };
        let request_id = format!("request-{name}");
        let statement =
            json!({"v":"ck-secret-flow-statement/v3","flow":flow,"request_id":request_id});
        let encoded =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(statement.to_string());
        assert_eq!(card["flow_identity"], flow);
        assert_eq!(
            card["secrets"],
            json!([{"request_id":request_id,"statement_b64url":encoded}])
        );
    }
}

#[test]
fn flow_secrets_saved_key_filing_matches_cingulate_sample() {
    let sample = FilingSample::new(include_str!(
        "../../../test-vectors/cingulate-flow-install-entry-statements-v1/credential-phone.json"
    ));
    let fake = Fake::new().with_consent_provider();
    let mut catalog = fake.catalog().unwrap();
    let cingulate = catalog["modules"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|module| module["module_id"] == "cingulate")
        .unwrap();
    cingulate["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!("flow-install-entry-statements/v1"));
    *fake.cached_catalog.lock().unwrap() = Some(CatalogSnapshot::from_value(catalog).unwrap());

    let f = fixture_with_vault(
        BoundVault(fake.clone(), Some(sample.clone()), statements_end()),
        false,
    );
    let target = json!({"scheme":"https","host":"api.appstoreconnect.apple.com","path":"/v1/apps"});
    let methods = json!(["GET", "POST"]);
    let mut manifest = manifest(1);
    manifest["net"]["fetch"] = json!([{"host":target["host"],"methods":methods}]);
    manifest["secrets"] = json!([{"credential":"tokenkey:appstoreconnect:release",
        "name":"crash-key","target":target,"methods":methods}]);
    let manifest = manifest.to_string();
    let installed = f
        .module
        .handle(
            &common::agent("ag_synapse"),
            "flow.install",
            json!({"script":SCRIPT,"manifest":manifest}),
        )
        .unwrap();
    assert_eq!(installed["state"], "pending");
    let flow = json!({"flow_id":FLOW,"version":1,"install_id":installed["install_id"],
        "code_hash":basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, &manifest))});
    let vault = fake.calls_to("claustrum", "secret.request_flow_approval");
    assert_eq!(vault.len(), 1);
    assert_eq!(
        vault[0]["params"],
        json!({"credential":"tokenkey:appstoreconnect:release",
        "name":"crash-key","target":target,"methods":methods,"flow":flow})
    );
    let requests = fake.install_requests();
    assert_eq!(requests.len(), 1);
    sample.assert_filed(&requests[0], &flow);
}

#[test]
fn flow_secrets_ordinary_credential_card_requires_approvals_capability() {
    for (provider, supported) in [("prefrontal", false), ("cingulate", true)] {
        let fake = Fake::new().with_consent_provider();
        let mut catalog = fake.catalog().unwrap();
        let capability = json!("flow-install-entry-statements/v1");
        let modules = catalog["modules"].as_array_mut().unwrap();
        if supported {
            let cingulate = modules
                .iter_mut()
                .find(|module| module["module_id"] == provider)
                .unwrap();
            cingulate["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(capability);
        } else {
            modules.push(json!({"module_id":provider,"capabilities":{"provides":[capability]}}));
        }
        *fake.cached_catalog.lock().unwrap() = Some(CatalogSnapshot::from_value(catalog).unwrap());
        let f = fixture(fake.clone());
        let (_, result) = install_with_reference(&f, "credential", "apikey:openai:work");
        assert_eq!(
            fake.calls_to("claustrum", "secret.request_flow_approval")
                .len(),
            1
        );
        if supported {
            assert_eq!(result.unwrap()["state"], "pending");
            assert_eq!(fake.install_requests().len(), 1);
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, "secret_card_unsupported");
            assert_eq!(
                error.message,
                "Approvals can't show this kind of key approval yet"
            );
            assert_eq!(error.detail, Some(json!({"retryable":false})));
            assert!(fake.install_requests().is_empty());
        }
    }
}

#[test]
fn flow_secrets_fleet_credential_card_requires_approvals_capability() {
    for supported in [false, true] {
        let fake = Fake::new().with_consent_provider();
        let mut catalog = fake.catalog().unwrap();
        let cingulate = catalog["modules"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|module| module["module_id"] == "cingulate")
            .unwrap();
        let provides = cingulate["capabilities"]["provides"]
            .as_array_mut()
            .unwrap();
        provides.push(json!(ENTRY_STATEMENT_CARDS));
        if supported {
            provides.push(json!(FLEET_STATEMENT_CARDS));
        }
        *fake.cached_catalog.lock().unwrap() = Some(CatalogSnapshot::from_value(catalog).unwrap());

        let f = fixture(fake.clone());
        let (_, result) = install_with_reference(&f, "credential", "apikey:openai:fleet-work");
        if supported {
            assert_eq!(result.unwrap()["state"], "pending");
            assert_eq!(fake.install_requests().len(), 1);
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, "secret_card_unsupported");
            assert_eq!(
                error.message,
                "Approvals can't show fleet statements on install cards yet"
            );
            assert_eq!(error.detail, Some(json!({"retryable":false})));
            assert!(fake.install_requests().is_empty());
            assert_eq!(fake.calls("secret.revoke_flow_grants").len(), 1);
        }
    }
}

#[path = "support/flow_install_key_wait.rs"]
mod key_wait;

#[test]
fn flow_secrets_install_forwards_vault_refusal_diagnostics() {
    let fake = Fake::new().with_consent_provider();
    let message = "the target path is not a valid repository path";
    let vault_detail = json!({"field":"target.path","retryable":true});
    fake.enqueue(
        "secret.request_flow_approval",
        vec![Err(WireError::RefusedDetails {
            code: "invalid_params".into(),
            message: message.into(),
            detail: vault_detail.clone(),
        })],
    );
    let f = fixture(fake.clone());
    let logs = CapturedLogs::new();
    let error = install(&f, 1).unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.message,
        format!("the vault refused this flow's key approval: {message}")
    );
    assert_eq!(
        error.detail,
        Some(json!({"retryable":false,"vault":vault_detail}))
    );
    assert!(logs.0.lock().unwrap().iter().any(|(level, fields)| {
        *level == tracing::Level::INFO
            && fields.contains("invalid_params")
            && fields.contains(message)
    }));
    assert!(fake.install_requests().is_empty());
}

#[test]
fn flow_secrets_install_keeps_default_message_for_empty_vault_refusal() {
    let fake = Fake::new().with_consent_provider();
    fake.enqueue(
        "secret.request_flow_approval",
        vec![Err(WireError::Refused {
            code: "pending_limit".into(),
            message: String::new(),
        })],
    );
    let f = fixture(fake);
    let error = install(&f, 1).unwrap_err();
    assert_eq!(error.code, "pending_limit");
    assert_eq!(
        error.message,
        "vault approval is required before installation"
    );
    assert_eq!(error.detail, Some(json!({"retryable":true})));
}

#[test]
fn flow_secrets_install_agent_tool_shows_vault_refusal_message() {
    let fake = Fake::new().with_consent_provider();
    fake.enqueue(
        "secret.request_flow_approval",
        vec![Err(WireError::Refused {
            code: "invalid_params".into(),
            message: "select a configured credential".into(),
        })],
    );
    let f = fixture_with_files(fake, true);
    let context = Context {
        principal: Principal::Direct,
        scope: Some(
            ScopeStamp::new(
                Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                "scope-of-ag_synapse",
                1,
                ScopeKind::Head,
            )
            .with_attributes(ScopeAttributes::new().with_agent_id(Some("ag_synapse".into())))
            .with_owner_authorized(true),
        ),
        bind_identity: BindIdentity::new("test", "session"),
        call_mode: cortexkit_role_tool_provider::CallMode::Classic,
        consumer_capabilities: Some(vec!["tool-result/v1".into()]),
    };
    let request = serde_json::from_value(json!({"name":"flow","arguments":{
        "action":"install","script_path":"flow.js","manifest_path":"flow.json"
    }}))
    .unwrap();
    let error = f
        .module
        .handle_tool(&context, request, Duration::ZERO)
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.message,
        "the vault refused this flow's key approval: select a configured credential"
    );
}

#[test]
fn flow_secrets_install_rejects_unnamed_credential_at_intake() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    let mut m = manifest(1);
    m["secrets"][0].as_object_mut().unwrap().remove("name");
    m["secrets"][0]["credential"] = json!("Key:GH.entry_1-v2");
    let error = f
        .module
        .handle(
            &common::agent("ag_synapse"),
            "flow.install",
            json!({"script":SCRIPT,"manifest":m.to_string()}),
        )
        .unwrap_err();
    assert_eq!(error.code, "secret_credential_name_required");
    assert_eq!(
        error.message,
        "a credential entry needs a `name`: the name your script passes as `secret`"
    );
    assert!(fake.calls("secret.request_flow_approval").is_empty());
}

#[test]
fn flow_secrets_own_provider_needs_connect_or_choice_refuses_unsent() {
    for (reply, code) in [
        (
            json!({"status":"needs_connect","code":"needs_connect"}),
            "needs_connect",
        ),
        (
            json!({"status":"pick_entry","entries":[{"id":"Key:GH.entry_1-v2"}]}),
            "secret_vault_choice_required",
        ),
        (
            json!({"status":"approval_required"}),
            "secret_vault_choice_required",
        ),
    ] {
        let fake = Fake::new().with_consent_provider();
        fake.enqueue("secret.request_flow_approval", vec![Ok(reply)]);
        let f = fixture(fake.clone());
        let (_, result) = install_with_reference(&f, "provider", "github");
        assert_eq!(result.unwrap_err().code, code);
        assert_eq!(fake.calls("secret.request_flow_approval").len(), 1);
        assert!(fake.calls("consent.request").is_empty());
        assert_eq!(
            f.module.rt.cards(FLOW).unwrap()[0].state,
            basal_core::cards::CardState::Withdrawn
        );
    }
}

#[test]
fn flow_secrets_real_install_preserves_the_pinned_phone_statement() {
    let fake = Fake::new();
    let f = fixture(fake.clone());
    assert_eq!(install(&f, 1).unwrap_err().code, "consent_unavailable");
    assert!(fake.install_requests().is_empty());
    assert!(fake.calls("secret.request_flow_approval").is_empty());
    f.module.rt.store().write(|tx| {
        assert_eq!(tx.execute("UPDATE installs SET install_id='secret_sample_v1' WHERE flow_id=?1 AND version=1", [FLOW])?, 1);
        Ok(())
    }).unwrap();
    capability(&fake);
    let code_hash = basal_core::ids::hex(&basal_core::ids::code_hash(
        SCRIPT,
        &manifest(1).to_string(),
    ));
    let statement = json!({"durations":["version"],"flow":{"flow_id":FLOW,"version":1,"code_hash":code_hash,"install_id":"secret_sample_v1"},
        "member_id":"fed-computer:illustrative","request_expires_at_ms":2000000000000_i64,"request_id":"01JBZ7X3QK5N8R2T4V6W9Y0M1A",
        "secret":{"incarnation":"illustrative-incarnation-1","kind":"agent_api_key","name":"key"},
        "use":{"host":"x.test","location":"header:X-Api-Key","methods":["GET"],"path_prefix":"/repos/a"},"v":"ck-secret-flow-statement/v1"});
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(statement.to_string());
    fake.enqueue("secret.request_flow_approval", vec![Ok(json!({"status":"approval_required",
        "request_id":"01JBZ7X3QK5N8R2T4V6W9Y0M1A","statement_b64url":encoded,"expires_at_ms":2000000000000_i64}))]);
    assert_eq!(install(&f, 1).unwrap()["state"], "pending");
    let calls = fake.install_requests();
    assert_eq!(calls.len(), 1);
    let sent = &calls[0]["flow_install"];
    assert_eq!(
        sent["secrets"],
        json!([{"request_id":"01JBZ7X3QK5N8R2T4V6W9Y0M1A","statement_b64url":encoded}])
    );
    assert_eq!(sent["flow_identity"], statement["flow"]);
    assert_eq!(
        fake.calls_to("claustrum", "secret.request_flow_approval")[0]["params"]["flow"],
        statement["flow"]
    );
    assert!(fake.calls("flow.install_request").is_empty());

    assert!(
        sent.get("token_usage").is_none(),
        "install card still sends token_usage"
    );
    // The pinned install-request.json sample uses the former Prefrontal
    // request shape. Rebuild it from the local card and unchanged vault bytes.
    let card = f.module.rt.cards(FLOW).unwrap().remove(0);
    let mut old = request(&basal_host::InstallCard {
        card_id: card.card_id,
        flow_id: card.flow_id,
        version: card.version,
        fields: serde_json::from_str(&card.card).unwrap(),
    })
    .unwrap();
    old["flow_install"]["install_id"] = sent["flow_identity"]["install_id"].clone();
    old["flow_install"]["secrets"] = sent["secrets"].clone();
    let bytes = (serde_json::to_string_pretty(&old).unwrap() + "\n").into_bytes();
    let readme = std::fs::read(format!("{DIRECTORY}/README.md")).unwrap();
    let sums = format!(
        "{}  README.md\n{}  install-request.json\n",
        basal_proto::util::hex(&Sha256::digest(readme)),
        basal_proto::util::hex(&Sha256::digest(&bytes))
    );
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::write(format!("{DIRECTORY}/install-request.json"), &bytes).unwrap();
        std::fs::write(format!("{DIRECTORY}/SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read(format!("{DIRECTORY}/install-request.json")).unwrap(),
        bytes
    );
    assert_eq!(
        std::fs::read_to_string(format!("{DIRECTORY}/SHA256SUMS")).unwrap(),
        sums
    );
}

#[test]
fn flow_secrets_require_card_proof_for_policy_and_legacy_approvals() {
    use basal_core::install::{ApprovalProof, ApprovalProvenance, approve};
    for provenance in [
        ApprovalProvenance::Unknown,
        ApprovalProvenance::Policy("self"),
        ApprovalProvenance::Import,
    ] {
        let fake = Fake::new().with_consent_provider();
        let f = fixture(fake.clone());
        install(&f, 1).unwrap();
        let hash = f.module.rt.cards(FLOW).unwrap()[0].code_hash;
        let refused = f
            .module
            .rt
            .store()
            .write(|tx| {
                Ok(approve(
                    tx,
                    FLOW,
                    1,
                    &hash,
                    ("no-proof", provenance),
                    ApprovalProof::Other,
                    common::T0,
                    &f.module.rt.config().schedule,
                ))
            })
            .unwrap()
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("explicit card approval provenance")
        );
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        assert_eq!(
            f.module.rt.cards(FLOW).unwrap()[0].state,
            basal_core::cards::CardState::Pending
        );
        self::approve(&f, &fake, 1);
        assert_eq!(
            f.module.rt.cards(FLOW).unwrap()[0].state,
            basal_core::cards::CardState::Approved
        );
    }
}

#[test]
fn flow_secrets_declined_expired_and_refused_cards_revoke_their_version() {
    use basal_core::cards::CardState;
    // The version whose card expired is asked for again, under another install id.
    for (state, attempt, choice) in [
        (CardState::Declined, 1, Some("decline")),
        (CardState::Pending, 2, None),
        (CardState::Refused, 1, Some("approve")),
    ] {
        let fake = Fake::new().with_consent_provider();
        let f = fixture(fake.clone());
        let installed = install(&f, 1).unwrap();
        fake.settle_install_with(FLOW, 1, choice, |answer| {
            if state == CardState::Refused {
                answer["binding"]["code_hash"] = json!("00".repeat(32));
            }
        });
        f.reader.poll_once().unwrap();
        let card = f.module.rt.cards(FLOW).unwrap().remove(0);
        assert_eq!((card.state, card.attempt), (state, Some(attempt)));
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        fake.enqueue(
            "secret.revoke_flow_grants",
            vec![Ok(json!({"status":"revoked","grants":0}))],
        );
        f.module.rt.drain_secret_revocations().unwrap();
        let calls = fake.calls("secret.revoke_flow_grants");
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0]["params"],
            json!({"flow_install_id":installed["install_id"],"flow_version":1})
        );
    }
}

#[test]
fn flow_secrets_uninstall_revoke_is_durable_and_retried_without_version() {
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    install(&f, 1).unwrap();
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Err(WireError::NeverSent("vault restarting".into()))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    let pending: i64 = f.module.rt.store().read(|c| Ok(c.query_row("SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants' AND delivered_at IS NULL AND attempts=1", [], |r| r.get(0))?)).unwrap();
    assert_eq!(pending, 1);
    f.clock.advance(1000);
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":0}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    let calls = fake.calls("secret.revoke_flow_grants");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["params"], calls[1]["params"]);
    assert!(calls[1]["params"].get("flow_version").is_none());
    let pending: i64 = f.module.rt.store().read(|c| Ok(c.query_row("SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants' AND delivered_at IS NULL", [], |r| r.get(0))?)).unwrap();
    assert_eq!(pending, 0);
}

#[test]
fn flow_secrets_replacement_waits_for_the_old_versions_last_run() {
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    install(&f, 1).unwrap();
    approve(&f, &fake, 1);
    let old_id = f.module.rt.cards(FLOW).unwrap()[0]
        .install_id
        .clone()
        .unwrap();
    let run = common::admit(&f, FLOW, "old-run");
    install(&f, 2).unwrap();
    approve(&f, &fake, 2);
    f.module.rt.drain_secret_revocations().unwrap();
    assert!(fake.calls("secret.revoke_flow_grants").is_empty());
    f.module.rt.cancel(&run, "test").unwrap();
    f.clock.advance(1000);
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":1}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    let calls = fake.calls("secret.revoke_flow_grants");
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0]["params"],
        json!({"flow_install_id":old_id,"flow_version":1})
    );
}

#[test]
fn flow_secrets_reapproval_after_pending_uninstall_requires_another_revoke() {
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    install(&f, 1).unwrap();
    for approved in [false, true] {
        if approved {
            approve(&f, &fake, 1);
        }
        f.module
            .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
            .unwrap();
        fake.enqueue(
            "secret.revoke_flow_grants",
            vec![Ok(json!({"status":"revoked","grants":0}))],
        );
        f.module.rt.drain_secret_revocations().unwrap();
    }
    let calls = fake.calls("secret.revoke_flow_grants");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["params"], calls[1]["params"]);
}

#[test]
fn flow_secrets_packages_and_templates_refuse_registration_and_instance_creation() {
    for template in [false, true] {
        let fake = Fake::new();
        let f = fixture(fake);
        let mut manifest = manifest(1);
        let id = if template {
            "secret-template"
        } else {
            "secret-package"
        };
        manifest["id"] = json!(id);
        if template {
            manifest["params"] = json!({"note":{"type":"string","max_bytes":32}});
            manifest["template"] = json!({"max_per_agent":1,"max_live":2,"max_lifetime":"1d"});
        }
        let text = manifest.to_string();
        let error = f
            .module
            .handle(
                &Caller::Operator,
                "package.register",
                json!({"script":SCRIPT,"manifest":text}),
            )
            .unwrap_err();
        assert_eq!(error.code, "secrets_require_flow_install");
        assert!(error.message.contains("ordinary flow installs"));
        let count: i64 = f
            .module
            .rt
            .store()
            .read(|c| Ok(c.query_row("SELECT count(*) FROM package_versions", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(count, 0);
        // Instance creation must refuse secrets independently of registration
        // checks, so seed an otherwise readable row directly.
        basal_core::test_support::seed_stored_version(&f.module.rt, SCRIPT, &text, true).unwrap();
        let error = if template {
            f.module.handle(&Caller::Operator, "flow.instantiate", json!({"template":id,"version":1,"agent_id":"ag_synapse","params":{"note":"test"},"expires_in":"1h"})).unwrap_err()
        } else {
            f.module
                .handle(
                    &Caller::Core,
                    "flow.instance.ensure",
                    json!({"package":id,"version":1,"agent_id":"ag_synapse","generation":1}),
                )
                .unwrap_err()
        };
        assert_eq!(error.code, "secrets_require_flow_install");
        assert!(error.message.contains("ordinary flow installs"));
        let count: i64 = f
            .module
            .rt
            .store()
            .read(|c| Ok(c.query_row("SELECT count(*) FROM flows", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(count, 0);
    }
}

#[test]
fn review_superseded_pending_secret_cards_queue_version_cleanup() {
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    install(&f, 1).unwrap();
    let old_id = f.module.rt.cards(FLOW).unwrap()[0]
        .install_id
        .clone()
        .unwrap();
    install(&f, 2).unwrap();
    // Approving the newest card makes the older one stale without a status read.
    approve(&f, &fake, 2);
    assert!(fake.calls("flow.install_status").is_empty());
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Stale
    );
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":0}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        fake.calls("secret.revoke_flow_grants")[0]["params"],
        json!({"flow_install_id":old_id,"flow_version":1})
    );
}

#[test]
fn review_core_refusal_after_secret_preparation_cleans_up_durably() {
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    fake.enqueue(
        "consent.request",
        vec![Err(WireError::Refused {
            code: "secret_statement_mismatch".into(),
            message: "refused".into(),
        })],
    );
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Err(WireError::Refused {
            code: "store_error".into(),
            message: "vault restarting".into(),
        })],
    );
    let error = install(&f, 1).unwrap_err();
    assert_eq!(error.code, "consent_refused");
    assert!(error.message.contains("secret_statement_mismatch"));
    assert_eq!(fake.calls("secret.request_flow_approval").len(), 1);
    let request = fake.calls("secret.revoke_flow_grants")[0]["params"].clone();
    assert_eq!(request["flow_version"], 1);
    assert_eq!(
        request["flow_install_id"],
        fake.calls("secret.request_flow_approval")[0]["params"]["flow"]["install_id"]
    );
    let next_id: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT install_id FROM installs WHERE flow_id=?1 AND version=1",
                [FLOW],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_ne!(request["flow_install_id"], next_id);
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Refused
    );
    let pending: i64 = f.module.rt.store().read(|c| Ok(c.query_row("SELECT count(*) FROM outbox WHERE kind='secret.revoke_flow_grants' AND delivered_at IS NULL AND failed_at IS NULL", [], |r| r.get(0))?)).unwrap();
    assert_eq!(pending, 1);
    f.clock.advance(1000);
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":0}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        fake.calls("secret.revoke_flow_grants")[1]["params"],
        request
    );
}

fn captured_warnings(logs: &CapturedLogs) -> Vec<String> {
    logs.0
        .lock()
        .unwrap()
        .iter()
        .filter(|(level, _)| *level == tracing::Level::WARN)
        .map(|(_, fields)| fields.clone())
        .collect()
}

#[test]
fn review_permanent_revoke_refusals_are_recorded_once_and_never_retried() {
    for code in ["invalid_params", "future_refusal", "store_error"] {
        let fake = Fake::new();
        capability(&fake);
        let f = fixture(fake.clone());
        install(&f, 1).unwrap();
        f.module
            .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
            .unwrap();
        fake.enqueue(
            "secret.revoke_flow_grants",
            vec![Err(WireError::RefusedDetails {
                code: code.into(),
                message: "must-not-log".into(),
                detail: json!({"unsafe":"must-not-log"}),
            })],
        );
        let warnings = {
            let logs = CapturedLogs::new();
            f.module.rt.drain_secret_revocations().unwrap();
            f.clock.advance(10000);
            if code == "store_error" {
                fake.enqueue(
                    "secret.revoke_flow_grants",
                    vec![Ok(json!({"status":"revoked","grants":0}))],
                );
            }
            f.module.rt.drain_secret_revocations().unwrap();
            captured_warnings(&logs)
        };
        let (failed, failure, delivered): (Option<i64>,Option<String>,Option<i64>) = f.module.rt.store().read(|c| Ok(c.query_row("SELECT failed_at,failure_code,delivered_at FROM outbox WHERE kind='secret.revoke_flow_grants'", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?)).unwrap();
        if code == "store_error" {
            assert!(failed.is_none() && failure.is_none() && delivered.is_some());
            assert_eq!(fake.calls("secret.revoke_flow_grants").len(), 2);
            assert!(warnings.is_empty());
        } else {
            assert!(failed.is_some() && delivered.is_none());
            assert_eq!(failure.as_deref(), Some(code));
            assert_eq!(fake.calls("secret.revoke_flow_grants").len(), 1);
            assert_eq!(warnings.len(), 1);
            assert!(!warnings[0].contains("must-not-log"));
        }
    }
}

#[test]
fn review_unreadable_historical_manifests_do_not_block_cleanup_or_card_settlement() {
    for decline in [false, true] {
        let fake = Fake::new();
        capability(&fake);
        let f = fixture(fake.clone());
        install(&f, 1).unwrap();
        let broken = format!("{{\"secrets\":[],\"old_schema\":\"review-{decline}\"}}");
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "UPDATE installs SET manifest=?1 WHERE flow_id=?2",
                    rusqlite::params![broken, FLOW],
                )?;
                Ok(())
            })
            .unwrap();
        let warnings = {
            let logs = CapturedLogs::new();
            if decline {
                fake.settle_install(FLOW, 1, Some("decline"));
                f.reader.poll_once().unwrap();
                assert_eq!(
                    f.module.rt.cards(FLOW).unwrap()[0].state,
                    basal_core::cards::CardState::Declined
                );
            } else {
                f.module
                    .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
                    .unwrap();
            }
            f.module.rt.enqueue_secret_install_cleanup(FLOW, 1).unwrap();
            captured_warnings(&logs)
        };
        assert_eq!(warnings.len(), 1);
    }
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    install(&f, 1).unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET manifest='{\"old_schema\":true}' WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    install(&f, 2).unwrap();
    let id = f
        .module
        .rt
        .cards(FLOW)
        .unwrap()
        .into_iter()
        .find(|c| c.version == 2)
        .unwrap()
        .install_id
        .unwrap();
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":0}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        fake.calls("secret.revoke_flow_grants")[0]["params"],
        json!({"flow_install_id":id})
    );
}

#[test]
fn review_nonsecret_legacy_approval_keeps_stored_manifest_compatibility() {
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    let mut legacy = manifest(1);
    legacy.as_object_mut().unwrap().remove("secrets");
    f.module
        .handle(
            &Caller::Operator,
            "flow.install",
            json!({"script":SCRIPT,"manifest":legacy.to_string()}),
        )
        .unwrap();
    legacy["ops"] = json!([{"module":"prefrontal-core","op":"board.read"}]);
    let text = legacy.to_string();
    assert!(basal_core::Manifest::parse(&text).is_err());
    assert!(basal_core::Manifest::parse_stored(&text).is_ok());
    let code_hash = basal_core::ids::code_hash(SCRIPT, &text);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET manifest=?1,code_hash=?2 WHERE flow_id=?3",
                rusqlite::params![text, code_hash.as_slice(), FLOW],
            )?;
            tx.execute(
                "UPDATE install_cards SET code_hash=?1 WHERE flow_id=?2",
                rusqlite::params![code_hash.as_slice(), FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    use basal_core::install::{ApprovalProof, ApprovalProvenance};
    f.module
        .rt
        .store()
        .write(|tx| {
            Ok(basal_core::install::approve(
                tx,
                FLOW,
                1,
                &code_hash,
                ("legacy", ApprovalProvenance::Unknown),
                ApprovalProof::Other,
                common::T0,
                &f.module.rt.config().schedule,
            ))
        })
        .unwrap()
        .unwrap();
    assert!(fake.calls("flow.install_status").is_empty());
    let approval: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT approval_kind FROM installs WHERE flow_id=?1 AND state='approved'",
                [FLOW],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(approval, "unknown");
}

struct GrantVault {
    inner: Arc<Fake>,
    pending: std::sync::Mutex<std::collections::HashSet<String>>,
    grants: std::sync::Mutex<std::collections::HashSet<String>>,
    revokes: std::sync::Mutex<Vec<String>>,
    attempts: std::sync::atomic::AtomicUsize,
}
impl Transport for GrantVault {
    fn catalog(&self) -> Result<Value, WireError> {
        self.inner.catalog()
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        if op == "secret.revoke_flow_grants" {
            let id = params["flow_install_id"].as_str().unwrap().to_owned();
            self.revokes.lock().unwrap().push(id.clone());
            if self
                .attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                return Err(WireError::Refused {
                    code: "store_error".into(),
                    message: "retry later".into(),
                });
            }
            self.pending.lock().unwrap().remove(&id);
            let removed = self.grants.lock().unwrap().remove(&id);
            return Ok(json!({"status":"revoked","grants":u32::from(removed)}));
        }
        let prepared_id = (op == "secret.request_flow_approval")
            .then(|| params["flow"]["install_id"].as_str().unwrap().to_owned());
        let result = self.inner.management(module, op, params);
        if result.is_ok()
            && let Some(id) = prepared_id
        {
            self.pending.lock().unwrap().insert(id);
        }
        result
    }
    fn tool(&self, module: &str, op: &str, params: Value, key: &str) -> Result<Value, WireError> {
        self.inner.tool(module, op, params, key)
    }
}

#[test]
fn review_delayed_refusal_cleanup_cannot_revoke_a_fresh_retry_install() {
    let fake = Fake::new();
    capability(&fake);
    let vault = Arc::new(GrantVault {
        inner: fake.clone(),
        pending: Default::default(),
        grants: Default::default(),
        revokes: Default::default(),
        attempts: Default::default(),
    });
    let f = fixture(vault.clone());
    fake.enqueue(
        "consent.request",
        vec![Err(WireError::Refused {
            code: "secret_statement_mismatch".into(),
            message: "refused".into(),
        })],
    );
    install(&f, 1).unwrap_err();
    let old = fake.calls("secret.request_flow_approval")[0]["params"]["flow"]["install_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(vault.pending.lock().unwrap().contains(&old));
    install(&f, 1).unwrap();
    let new = fake.calls("secret.request_flow_approval")[1]["params"]["flow"]["install_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(old, new);
    vault.pending.lock().unwrap().remove(&new);
    vault.grants.lock().unwrap().insert(new.clone());
    approve(&f, &fake, 1);
    f.clock.advance(1000);
    f.module.rt.drain_secret_revocations().unwrap();
    assert!(!vault.pending.lock().unwrap().contains(&old));
    assert!(vault.grants.lock().unwrap().contains(&new));
    assert_eq!(*vault.revokes.lock().unwrap(), vec![old.clone(), old]);
}

fn second_review_agent_install(
    f: &common::Fixture,
    caller: &Caller,
) -> Result<Value, basal_module::ops::OpError> {
    f.module.handle(
        caller,
        "flow.install",
        json!({"script":SCRIPT,"manifest":manifest(1).to_string()}),
    )
}

fn second_review_agent() -> Caller {
    Caller::Agent {
        agent_id: "ag_synapse".into(),
        scope_ref: "secret-installer-head".into(),
        scope_kind: subc_protocol::scope::ScopeKind::Head,
    }
}

#[test]
fn confirmed_card_retry_does_not_refile_or_revoke_grants() {
    for error in [
        WireError::NeverSent("offline".into()),
        WireError::Refused {
            code: "elicitation_invalid_request".into(),
            message: "refused".into(),
        },
    ] {
        let fake = Fake::new().with_consent_provider();
        let caller = second_review_agent();
        let vault = Arc::new(GrantVault {
            inner: fake.clone(),
            pending: Default::default(),
            grants: Default::default(),
            revokes: Default::default(),
            attempts: Default::default(),
        });
        let f = fixture(vault.clone());
        let first = second_review_agent_install(&f, &caller).unwrap();
        let id = first["install_id"].as_str().unwrap().to_owned();
        assert_eq!(first["attempt"], 1);
        vault.grants.lock().unwrap().insert(id.clone());
        fake.enqueue("consent.request", vec![Err(error)]);
        let again = second_review_agent_install(&f, &caller).unwrap();
        assert_eq!(again["outcome"], "card_raised");
        assert_eq!(again["install_id"], id);
        assert_eq!(again["attempt"], 1);
        assert_eq!(again["card_id"], first["card_id"]);
        assert!(vault.revokes.lock().unwrap().is_empty());
        assert!(vault.grants.lock().unwrap().contains(&id));
        assert_eq!(fake.calls("secret.request_flow_approval").len(), 1);
        assert_eq!(fake.install_requests().len(), 1);
        assert!(fake.calls("flow.install_status").is_empty());
    }
}

#[test]
fn uncertain_reply_then_failed_resend_preserves_the_cingulate_card() {
    for error in [
        WireError::NeverSent("not written".into()),
        WireError::TimedOut("timed out".into()),
        WireError::Unreadable("unreadable reply".into()),
        WireError::Refused {
            code: "elicitation_invalid_request".into(),
            message: "refused".into(),
        },
    ] {
        let fake = Fake::new().with_consent_provider();
        let caller = second_review_agent();
        let vault = Arc::new(GrantVault {
            inner: fake.clone(),
            pending: Default::default(),
            grants: Default::default(),
            revokes: Default::default(),
            attempts: Default::default(),
        });
        let f = fixture(vault.clone());
        fake.decisions.lock().unwrap().lose_install_replies = 1;
        assert_eq!(
            second_review_agent_install(&f, &caller).unwrap_err().code,
            "consent_unavailable"
        );
        let card = f.module.rt.cards(FLOW).unwrap().remove(0);
        let id = card.install_id.unwrap();
        assert_eq!(card.attempt, Some(1));
        f.reader.poll_once().unwrap();
        fake.enqueue("consent.request", vec![Err(error)]);
        assert_eq!(
            second_review_agent_install(&f, &caller).unwrap_err().code,
            "consent_unavailable"
        );
        let current = &f.module.rt.cards(FLOW).unwrap()[0];
        assert_eq!(current.install_id.as_deref(), Some(id.as_str()));
        assert_eq!(current.attempt, Some(1));
        assert!(vault.revokes.lock().unwrap().is_empty());
        assert!(vault.pending.lock().unwrap().contains(&id));
        assert!(fake.calls("flow.install_status").is_empty());
        assert_eq!(fake.calls("secret.request_flow_approval").len(), 1);
        let calls = fake.install_requests();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
        approve(&f, &fake, 1);
        assert_eq!(
            f.module.rt.cards(FLOW).unwrap()[0].state,
            basal_core::cards::CardState::Approved
        );
    }
}

#[test]
fn a_card_that_got_lost_until_its_statements_ended_is_filed_anew() {
    const STATEMENTS_END: i64 = 2_000_000_000_000;
    let fake = Fake::new().with_consent_provider();
    let f = fixture(fake.clone());
    f.clock.set(STATEMENTS_END - 1);
    fake.enqueue(
        "consent.request",
        vec![Err(WireError::TimedOut("timed out".into()))],
    );
    assert_eq!(install(&f, 1).unwrap_err().code, "consent_unavailable");
    let lost = f.module.rt.cards(FLOW).unwrap().remove(0);
    assert_eq!(lost.attempt, Some(1));

    f.clock.set(STATEMENTS_END);
    f.statements_end
        .store(STATEMENTS_END + 86_400_000, Ordering::SeqCst);
    // The card may have been answered in time, so its answers come first.
    assert_eq!(install(&f, 1).unwrap_err().code, "consent_unavailable");
    assert_eq!(f.module.rt.cards(FLOW).unwrap()[0].attempt, Some(1));
    f.reader.poll_once().unwrap();
    // The filing worker now asks again too. Whoever comes first, there is one
    // new attempt.
    let again = install(&f, 1).unwrap();
    assert_eq!(again["outcome"], "card_raised");
    assert_eq!(again["attempt"], 2);
    let old = lost.install_id.unwrap();
    assert_ne!(again["install_id"], old);
    let asked = fake.calls("secret.request_flow_approval");
    assert_eq!(asked.len(), 2);
    assert_eq!(
        asked[1]["params"]["flow"]["install_id"],
        again["install_id"]
    );

    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":0}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    let revokes = fake.calls("secret.revoke_flow_grants");
    assert_eq!(revokes.len(), 1);
    assert_eq!(revokes[0]["params"]["flow_install_id"], old);
}

fn wait_for(what: &str, done: impl Fn() -> bool) {
    let began = std::time::Instant::now();
    while !done() {
        assert!(began.elapsed() < Duration::from_secs(30), "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The card of an agent's automation, which expires before anybody answers.
fn card_that_expired(fake: &Arc<Fake>) -> (SecretFixture, Value) {
    let f = fixture(fake.clone());
    let (_, first) = install_with_reference(&f, "name", "key");
    let first = first.unwrap();
    fake.settle_install(FLOW, 1, None);
    (f, first)
}

#[test]
fn a_card_with_a_key_that_expired_is_filed_again_without_an_install() {
    let fake = Fake::new().with_consent_provider();
    let (f, first) = card_that_expired(&fake);
    f.reader.poll_once().unwrap();
    wait_for("no new card", || fake.install_requests().len() == 2);

    let requests = fake.install_requests();
    let [old, new] = [0, 1].map(|n| &requests[n]["flow_install"]);
    for text in [
        "author",
        "warnings",
        "dry_run_summary",
        "script",
        "manifest_json",
    ] {
        assert_eq!(new[text], old[text], "{text}");
    }
    assert_eq!(new["author"]["agent_id"], "ag_synapse");
    assert_ne!(new["secrets"], old["secrets"], "the statements are new");
    assert_ne!(requests[1]["dedup_key"], requests[0]["dedup_key"]);
    let asked = fake.calls_to("claustrum", "secret.request_flow_approval");
    assert_eq!(asked.len(), 2);
    assert_ne!(
        asked[1]["params"]["flow"]["install_id"],
        first["install_id"]
    );

    wait_for("not confirmed", || {
        install_with_reference(&f, "name", "key").1.unwrap()["outcome"] == "card_raised"
    });
    assert_eq!(fake.install_requests().len(), 2);
    let status =
        |f: &SecretFixture| f.module.rt.install_status(FLOW, None).unwrap()["state"].clone();
    assert_eq!(status(&f), "pending");
    approve(&f, &fake, 1);
    assert_eq!(status(&f), "active");
}

/// Basal files the first card of a flow that came with a move by itself, so that
/// card names the agent without a scope, and so does the next one.
#[test]
fn a_renewed_card_of_a_moved_flow_still_names_its_agent_without_a_scope() {
    let fake = Fake::new().with_consent_provider();
    let (f, _) = card_that_expired(&fake);
    let author = json!({"agent_id":"ag_synapse"});
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET card=json_set(card,'$.wire_author',json(?1))",
                [author.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    f.reader.poll_once().unwrap();
    wait_for("no new card", || fake.install_requests().len() == 2);
    assert_eq!(fake.install_requests()[1]["flow_install"]["author"], author);
}

#[test]
fn a_renewed_card_waits_for_the_vault_and_for_approvals() {
    let fake = Fake::new().with_consent_provider();
    let (f, _) = card_that_expired(&fake);
    fake.enqueue(
        "secret.request_flow_approval",
        vec![Err(WireError::NeverSent("vault restarting".into()))],
    );
    fake.enqueue(
        "consent.request",
        vec![Err(WireError::NeverSent("not up yet".into()))],
    );
    f.reader.poll_once().unwrap();
    wait_for("no new card", || fake.install_requests().len() == 3);
    let requests = fake.install_requests();
    assert_eq!(
        requests[1], requests[2],
        "the stored request goes out again"
    );
    let asked = fake.calls_to("claustrum", "secret.request_flow_approval");
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[1]["params"], asked[2]["params"]);
    assert_eq!(f.module.rt.cards(FLOW).unwrap()[0].attempt, Some(2));
}

#[test]
fn a_renewed_card_ends_with_the_reason_when_the_key_is_gone() {
    use basal_core::cards::CardState;
    let fake = Fake::new().with_consent_provider();
    let (f, _) = card_that_expired(&fake);
    fake.enqueue(
        "secret.request_flow_approval",
        vec![Err(WireError::Refused {
            code: "not_found".into(),
            message: "secret is absent".into(),
        })],
    );
    f.reader.poll_once().unwrap();
    wait_for("not ended", || {
        f.module.rt.cards(FLOW).unwrap()[0].state == CardState::Refused
    });
    f.module.rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        CardState::Refused
    );
    assert_eq!(fake.install_requests().len(), 1);
    let findings = f
        .module
        .handle(&Caller::Operator, "diagnostics.findings", json!({}))
        .unwrap();
    assert!(findings.to_string().contains("not_found"));
}

#[test]
fn second_review_typed_revoke_readiness_and_scope_failures_retry() {
    use basal_host::flow_refusal::{FlowRefusal, RefusalReason as R};
    for reason in [
        R::NoFlowScope,
        R::TargetFlowUnsupported,
        R::ResourceBusy,
        R::ScopeChanged,
        R::ScopeNotSynced,
        R::ScopeExpiryTooFar,
        R::SecretVaultUnavailable,
        R::FlowNotApproved,
    ] {
        let fake = Fake::new();
        capability(&fake);
        let f = fixture(fake.clone());
        install(&f, 1).unwrap();
        f.module
            .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
            .unwrap();
        fake.enqueue(
            "secret.revoke_flow_grants",
            vec![Err(WireError::Typed(FlowRefusal::new(
                reason,
                "claustrum",
                "secret.revoke_flow_grants",
            )))],
        );
        f.module.rt.drain_secret_revocations().unwrap();
        let failed: Option<i64> = f
            .module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT failed_at FROM outbox WHERE kind='secret.revoke_flow_grants'",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        let permanent = reason == R::FlowNotApproved;
        assert_eq!(failed.is_some(), permanent, "{}", reason.as_str());
        f.clock.advance(1000);
        fake.enqueue(
            "secret.revoke_flow_grants",
            vec![Ok(json!({"status":"revoked","grants":0}))],
        );
        f.module.rt.drain_secret_revocations().unwrap();
        assert_eq!(
            fake.calls("secret.revoke_flow_grants").len(),
            if permanent { 1 } else { 2 }
        );
    }
}

#[test]
fn second_review_unreadable_secret_manifest_requires_card_and_still_cleans_up() {
    let fake = Fake::new();
    capability(&fake);
    let f = fixture(fake.clone());
    install(&f, 1).unwrap();
    let id = f.module.rt.cards(FLOW).unwrap()[0]
        .install_id
        .clone()
        .unwrap();
    f.module.rt.store().write(|tx| { tx.execute("UPDATE installs SET manifest='{\"secrets\":[],\"old_schema\":true}' WHERE flow_id=?1", [FLOW])?; Ok(()) }).unwrap();
    use basal_core::install::{ApprovalProof, ApprovalProvenance, InstallError};
    let hash = f.module.rt.cards(FLOW).unwrap()[0].code_hash;
    let outcome = f
        .module
        .rt
        .store()
        .write(|tx| {
            Ok(basal_core::install::approve(
                tx,
                FLOW,
                1,
                &hash,
                ("policy", ApprovalProvenance::Policy("self")),
                ApprovalProof::Other,
                common::T0,
                &f.module.rt.config().schedule,
            ))
        })
        .unwrap();
    assert!(matches!(outcome, Err(InstallError::Manifest(_))));
    let state: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state FROM installs WHERE flow_id=?1",
                [FLOW],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(state, "validated");
    assert_eq!(
        f.module.rt.cards(FLOW).unwrap()[0].state,
        basal_core::cards::CardState::Pending
    );
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
        .unwrap();
    fake.enqueue(
        "secret.revoke_flow_grants",
        vec![Ok(json!({"status":"revoked","grants":0}))],
    );
    f.module.rt.drain_secret_revocations().unwrap();
    assert_eq!(
        fake.calls("secret.revoke_flow_grants")[0]["params"],
        json!({"flow_install_id":id})
    );
}
