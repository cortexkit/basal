use super::*;
use crate::builtins::{BuiltinHost, Grant};
use crate::test_support::logs::CapturedLogs;
use crate::transport::{Transport, WireError};
use crate::{CallClass, CallRequest, Dispatched, Host, TransportError};
use basal_proto::{CallKind, JsonText, Primitive};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const KEY: &str = "opaque-api-key+/with%bytes";
const APPROVAL_DIAGNOSTIC: &str = "the target path is invalid";

#[derive(Default)]
struct Vault(Mutex<Vec<Value>>);
impl Transport for Vault {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({}))
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!((module, op), ("claustrum", "secret.use"));
        self.0.lock().unwrap().push(params);
        Ok(
            json!({"status":"released","kind":"agent_api_key","key_b64url":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(KEY),"location":"header:X-Api-Key"}),
        )
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no tool route")
    }
}

fn request(args: Value) -> CallRequest {
    CallRequest {
        flow_id: "test-flow".into(),
        flow_version: Some(2),
        run_id: "run".into(),
        position: 0,
        kind: CallKind::Primitive(Primitive::NetFetch),
        args: JsonText::new(args.to_string()).unwrap(),
        idempotency_key: "key".into(),
        attempt: 1,
    }
}

fn description() -> crate::ScopeDescription {
    serde_json::from_value(json!({"status":"live","scope_epoch":7,"daemon_incarnation":"d",
        "owner_synced":true,"owner_configured":true,"scope":{
            "owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"flow:scope",
            "scope_epoch":7,"kind":"head","owner_authorized":true,
            "attributes":{"flow_id":"test-flow","flow_version":2,"flow_code_hash":HASH,"flow_install_id":"install-1"}}})).unwrap()
}

#[test]
fn flow_secrets_scope_missing_or_mismatched_identity_never_calls_vault() {
    let good = description();
    let scope = crate::flow_scope::FlowScope {
        owner: good.scope.as_ref().unwrap().owner.clone(),
        scope_ref: "flow:scope".into(),
        epoch: 7,
    };
    let host = crate::mock::MockHost::new();
    let vault = Vault::default();
    let mut variants = Vec::new();
    for field in [
        "flow_id",
        "flow_version",
        "flow_code_hash",
        "flow_install_id",
    ] {
        let mut value = serde_json::to_value(&good).unwrap();
        value["scope"]["attributes"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        variants.push((
            serde_json::from_value(value).unwrap(),
            "secret_scope_missing",
        ));
    }
    for (field, value) in [
        ("flow_version", json!(3)),
        ("flow_code_hash", json!("b".repeat(64))),
        ("flow_id", json!("another-flow")),
    ] {
        let mut description = serde_json::to_value(&good).unwrap();
        description["scope"]["attributes"][field] = value;
        variants.push((
            serde_json::from_value(description).unwrap(),
            "secret_scope_mismatch",
        ));
    }
    for (description, expected) in variants {
        host.set_scope_description(scope.owner.clone(), &scope.scope_ref, Ok(description));
        let error = use_attested(
            &host,
            &vault,
            &scope,
            &request(json!({})),
            HASH,
            json!({"name":"key"}),
        )
        .unwrap_err();
        assert!(matches!(error, WireError::Refused { code, .. } if code == expected));
    }
    assert!(vault.0.lock().unwrap().is_empty());
    host.set_scope_description(scope.owner.clone(), &scope.scope_ref, Ok(good.clone()));
    use_attested(
        &host,
        &vault,
        &scope,
        &request(json!({})),
        HASH,
        json!({"name":"key"}),
    )
    .unwrap();
    assert_eq!(
        vault.0.lock().unwrap()[0]["stamp"],
        serde_json::to_value(good.scope.unwrap()).unwrap()
    );
}

#[derive(Default)]
struct RecordingHost(Mutex<Vec<Value>>);
impl Host for RecordingHost {
    fn secret_use(&self, _: &CallRequest, _: &str, params: Value) -> Result<Value, WireError> {
        self.0.lock().unwrap().push(params);
        Err(WireError::RefusedDetails {
            code: "not_found".into(),
            message: KEY.into(),
            detail: json!({"unsafe":KEY}),
        })
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("no forwarding")
    }
    crate::live_host_services!();
}

struct SampleVault {
    calls: Mutex<Vec<Value>>,
    reply: Value,
}

impl Transport for SampleVault {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({}))
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!((module, op), ("claustrum", "secret.use"));
        self.calls.lock().unwrap().push(params);
        if let Some(error) = self.reply.get("error") {
            Err(WireError::Refused {
                code: error["code"].as_str().unwrap().into(),
                message: String::new(),
            })
        } else {
            Ok(self.reply.clone())
        }
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no tool route")
    }
}

struct AttestedSampleHost {
    vault: Arc<SampleVault>,
    host: crate::mock::MockHost,
    scope: crate::flow_scope::FlowScope,
}

impl Host for AttestedSampleHost {
    fn secret_use(
        &self,
        request: &CallRequest,
        hash: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        use_attested(
            &self.host,
            self.vault.as_ref(),
            &self.scope,
            request,
            hash,
            params,
        )
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("no forwarding")
    }
    crate::live_host_services!();
}

#[test]
fn flow_secrets_use_credential_vault_samples_match_provider_outcomes() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/vault-secret-use-credential-v1/api-key.json"
    ))
    .unwrap();
    for case in ["released", "not_found", "credential_replaced"] {
        let sample = &vectors["cases"][case];
        let expected = sample["params"].clone();
        let hash = expected["stamp"]["attributes"]["flow_code_hash"]
            .as_str()
            .unwrap();
        let description: crate::ScopeDescription = serde_json::from_value(json!({"status":"live","scope_epoch":7,"daemon_incarnation":"d","owner_synced":true,"owner_configured":true,"scope":expected["stamp"]})).unwrap();
        let scope = crate::flow_scope::FlowScope {
            owner: description.scope.as_ref().unwrap().owner.clone(),
            scope_ref: "H".into(),
            epoch: 7,
        };
        let mock = crate::mock::MockHost::new();
        mock.set_scope_description(scope.owner.clone(), "H", Ok(description));
        let vault = Arc::new(SampleVault {
            calls: Mutex::new(Vec::new()),
            reply: sample["body"]["result"].clone(),
        });
        let carrier = Arc::new(AttestedSampleHost {
            vault: vault.clone(),
            host: mock,
            scope,
        });
        let builtin = BuiltinHost::default()
            .with_secret_host(carrier)
            .with_vault_capabilities(|cap| {
                matches!(cap, "secret-use-query/v1" | "secret-use-credential/v1")
            });
        let mut outcomes = Vec::new();
        for field in ["credential", "provider"] {
            let selector = if field == "credential" {
                expected["credential"].as_str().unwrap()
            } else {
                "openai"
            };
            let mut secret = json!({"target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]});
            secret[field] = json!(selector);
            let grant = Grant {
                hosts: vec![crate::builtins::net::HostRule {
                    host: "api.openai.com".into(),
                    methods: vec!["GET".into()],
                }],
                secrets: vec![serde_json::from_value(secret).unwrap()],
                ..Grant::default()
            };
            let query = expected["target"]["query"]
                .as_str()
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let args = json!({"url":format!("https://api.openai.com/apps{query}"),"options":{"secret":selector}});
            let mut envelope = crate::builtins::envelope(&args, &grant);
            envelope["flow_code_hash"] = json!(hash);
            let mut call = request(envelope);
            call.flow_id = "daily-fetch".into();
            call.flow_version = Some(7);
            let Dispatched::Completed(outcome) = builtin.dispatch(&call).unwrap() else {
                panic!("expected a definite outcome")
            };
            outcomes.push((outcome.settlement, outcome.value.as_str().to_owned()));
        }
        let calls = vault.calls.lock().unwrap();
        let mut recorded = expected.clone();
        // The vault accepts an explicit default HTTPS port as well as an omitted port.
        recorded["target"]["port"] = json!(443);
        assert_eq!(calls[0], recorded);
        assert!(calls[0].get("name").is_none() && calls[0].get("provider").is_none());
        assert_eq!(outcomes[0], outcomes[1]);
        let result: Value = serde_json::from_str(&outcomes[0].1).unwrap();
        // The recorded release replaces the key with a non-base64 placeholder.
        assert_eq!(
            result["code"],
            if case == "released" {
                "secret_key_invalid"
            } else {
                case
            }
        );
    }
}

fn grant() -> Grant {
    Grant { hosts: vec![crate::builtins::net::HostRule { host: "x.test".into(), methods: vec!["GET".into(), "POST".into()] }],
        secrets: vec![serde_json::from_value(json!({"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]})).unwrap()],
        ..Grant::default() }
}

fn recorded_secret_fetch_target(host: BuiltinHost, suffix: &str) -> Value {
    let carrier = Arc::new(RecordingHost::default());
    let host = host.with_secret_host(carrier.clone());
    let grant = Grant {
        hosts: vec![crate::builtins::net::HostRule {
            host: "h.example".into(),
            methods: vec!["GET".into()],
        }],
        secrets: vec![
            serde_json::from_value(json!({
                "name":"key",
                "target":{"scheme":"https","host":"h.example","path":"/p"},
                "methods":["GET"]
            }))
            .unwrap(),
        ],
        ..Grant::default()
    };
    let args = json!({"url":format!("https://h.example/p{suffix}"),"options":{"secret":"key"}});
    host.dispatch(&request(crate::builtins::envelope(&args, &grant)))
        .unwrap();
    let actual = carrier.0.lock().unwrap().pop().expect("vault request");
    actual["target"].clone()
}

#[test]
fn flow_secrets_use_omits_target_query_for_legacy_vault() {
    let host = BuiltinHost::default().with_vault_capabilities(|_| false);
    assert_eq!(
        recorded_secret_fetch_target(host, "?day=1"),
        json!({"scheme":"https","host":"h.example","port":443,"path":"/p"})
    );
}

fn vault_provides_query(capability: &str) -> bool {
    capability == "secret-use-query/v1"
}

#[test]
fn flow_secrets_use_sends_target_query_for_capable_vault() {
    let host = BuiltinHost::default().with_vault_capabilities(vault_provides_query);
    assert_eq!(
        recorded_secret_fetch_target(host, "?day=1"),
        json!({"scheme":"https","host":"h.example","port":443,"path":"/p","query":"day=1"})
    );
}

#[test]
fn flow_secrets_use_preserves_raw_target_query_and_no_query_bytes() {
    let carrier = Arc::new(RecordingHost::default());
    let host = BuiltinHost::default()
        .with_secret_host(carrier.clone())
        .with_vault_capabilities(vault_provides_query);
    let unchanged = r#"{"method":"GET","name":"key","target":{"host":"x.test","path":"/repos/a","port":443,"scheme":"https"}}"#;
    let with_query = r#"{"method":"GET","name":"key","target":{"host":"x.test","path":"/repos/a","port":443,"query":"a=%2f+a&a=Z?two&b=","scheme":"https"}}"#;
    for (suffix, expected) in [
        ("", unchanged),
        ("?", unchanged),
        ("?a=%2f+a&a=Z?two&b=#ignored", with_query),
    ] {
        let args =
            json!({"url":format!("https://x.test/repos/a{suffix}"),"options":{"secret":"key"}});
        let envelope = crate::builtins::envelope(&args, &grant());
        host.dispatch(&request(envelope)).unwrap();
        let actual = carrier.0.lock().unwrap().pop().expect("vault request");
        assert_eq!(actual.to_string(), expected, "URL suffix {suffix:?}");
    }
}

#[test]
fn flow_secrets_use_sends_credential_instead_of_name() {
    assert_credential_use(None, "Key:GH.entry_1-v2", true);
}

#[test]
fn flow_secrets_use_resolves_credential_by_slot_name() {
    assert_credential_use(Some("github-key"), "github-key", true);
}

#[test]
fn flow_secrets_use_refuses_credential_without_vault_capability() {
    assert_credential_use(Some("github-key"), "github-key", false);
}

fn assert_credential_use(slot: Option<&str>, reference: &str, credential_capable: bool) {
    let carrier = Arc::new(RecordingHost::default());
    let host = BuiltinHost::default()
        .with_secret_host(carrier.clone())
        .with_vault_capabilities(move |cap| {
            credential_capable && cap == "secret-use-credential/v1"
        });
    let mut granted = grant();
    let mut declaration = json!({
        "credential":"Key:GH.entry_1-v2",
        "target":{"scheme":"https","host":"x.test","path":"/repos/a"},
        "methods":["GET"]
    });
    if let Some(slot) = slot {
        declaration["name"] = json!(slot);
    }
    granted.secrets[0] = serde_json::from_value(declaration).unwrap();
    let args = json!({"url":"https://x.test/repos/a","options":{"secret":reference}});
    let envelope = crate::builtins::envelope(&args, &granted);
    let Dispatched::Completed(outcome) = host.dispatch(&request(envelope)).unwrap() else {
        panic!("expected a definite refusal");
    };
    if !credential_capable {
        assert_eq!(outcome.settlement, basal_proto::Settlement::Rejected);
        let refusal: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
        assert_eq!(refusal["code"], "secret_use_unsupported");
        assert_eq!(
            refusal["message"],
            "the vault can't serve this saved key yet"
        );
        assert!(carrier.0.lock().unwrap().is_empty());
        return;
    }
    let actual = carrier.0.lock().unwrap().pop().expect("vault request");
    assert_eq!(
        actual.to_string(),
        r#"{"credential":"Key:GH.entry_1-v2","method":"GET","target":{"host":"x.test","path":"/repos/a","port":443,"scheme":"https"}}"#
    );
}

#[test]
fn flow_secrets_scope_and_declaration_refuse_before_release_and_errors_drop_vault_text() {
    let carrier = Arc::new(RecordingHost::default());
    let host = BuiltinHost::default().with_secret_host(carrier.clone());
    for (url, method, name, code) in [
        (
            "https://x.test/repos/ab",
            "GET",
            "key",
            "secret_out_of_scope",
        ),
        (
            "https://x.test/repos/a",
            "POST",
            "key",
            "secret_out_of_scope",
        ),
        (
            "https://x.test/repos/a",
            "GET",
            "missing",
            "secret_not_declared",
        ),
        (
            "https://x.test/repos/a/%2e%2e/other",
            "GET",
            "key",
            "secret_out_of_scope",
        ),
    ] {
        let envelope = crate::builtins::envelope(
            &json!({"url":url,"options":{"method":method,"secret":name}}),
            &grant(),
        );
        let Dispatched::Completed(outcome) = host.dispatch(&request(envelope)).unwrap() else {
            panic!("synchronous refusal")
        };
        assert_eq!(
            serde_json::from_str::<Value>(outcome.value.as_str()).unwrap()["code"],
            code
        );
    }
    assert!(carrier.0.lock().unwrap().is_empty());
    let envelope = crate::builtins::envelope(
        &json!({"url":"https://x.test/repos/a","options":{"secret":"key"}}),
        &grant(),
    );
    let (result, logs) = {
        let capture = CapturedLogs::new();
        let result = host.dispatch(&request(envelope));
        let logs = capture
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, fields)| fields.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        (result, logs)
    };
    let Dispatched::Completed(outcome) = result.unwrap() else {
        panic!("synchronous refusal")
    };
    assert_eq!(carrier.0.lock().unwrap().len(), 1);
    assert!(!outcome.value.as_str().contains(KEY));
    assert!(!logs.contains(KEY));
    assert_eq!(
        serde_json::from_str::<Value>(outcome.value.as_str()).unwrap()["code"],
        "not_found"
    );
    // The failure is logged with its host and code, but never the path.
    for part in ["net.fetch failed", "x.test", "vault_refused", "not_found"] {
        assert!(logs.contains(part), "{part} missing from {logs}");
    }
    assert!(!logs.contains("/repos"), "{logs}");
}

#[test]
fn flow_secrets_redaction_covers_raw_base64url_padding_and_selective_percent_forms() {
    let placeholder = b"{{ck-secret:key}}";
    let mut forms = vec![KEY.as_bytes().to_vec()];
    for engine in [
        &base64::engine::general_purpose::STANDARD,
        &base64::engine::general_purpose::STANDARD_NO_PAD,
        &base64::engine::general_purpose::URL_SAFE,
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
    ] {
        forms.push(engine.encode(KEY).into_bytes());
        forms.push(
            engine
                .encode(format!("benign-prefix:{KEY}:benign-suffix"))
                .into_bytes(),
        );
    }
    forms.push(
        KEY.bytes()
            .map(|b| format!("%{b:02X}"))
            .collect::<String>()
            .into_bytes(),
    );
    forms.push(
        KEY.bytes()
            .map(|b| format!("%{b:02x}"))
            .collect::<String>()
            .into_bytes(),
    );
    forms.push(format!("%6f{}", &KEY[1..]).into_bytes());
    for form in forms {
        let input = [b"prefix=".as_slice(), &form, b"&suffix"].concat();
        assert_eq!(
            redact(&input, KEY.as_bytes(), "key"),
            [b"prefix=".as_slice(), placeholder, b"&suffix"].concat()
        );
    }
    assert_eq!(redact(b"%25%5A", b"%25Z", "key"), placeholder);
}

struct InstallVault {
    capability: bool,
    refusal: Option<&'static str>,
    calls: Mutex<Vec<(String, String, Value)>>,
}
impl Transport for InstallVault {
    fn catalog(&self) -> Result<Value, WireError> {
        let provides = if self.capability {
            vec![crate::core_consent::FLOW_INSTALL_SECRETS_V1]
        } else {
            vec![]
        };
        Ok(
            json!({"modules":[{"module_id":"prefrontal","capabilities":{"provides":provides}},
            {"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}}]}),
        )
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), op.into(), params));
        if op == "secret.request_flow_approval" {
            assert_eq!(module, "claustrum");
            if let Some(code) = self.refusal {
                return Err(WireError::Refused {
                    code: code.into(),
                    message: APPROVAL_DIAGNOSTIC.into(),
                });
            }
            Ok(
                json!({"status":"approval_required","request_id":"request-1","statement_b64url":statement_bytes(),"expires_at_ms":123456}),
            )
        } else {
            assert_eq!((module, op), ("cingulate", "consent.request"));
            Ok(json!({"elicitation_id":"el-test"}))
        }
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unscoped management only")
    }
}

fn install_flow() -> Value {
    json!({"flow_id":"test-flow","version":2,"code_hash":HASH,"install_id":"install-1"})
}

fn install_secret() -> Value {
    json!({"name":"key","target":{"scheme":"https","host":"x.test","path":"/repos/a"},"methods":["GET"]})
}

fn statement_bytes() -> String {
    // Include whitespace so a decode/re-encode cannot preserve the bytes.
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(
        "{{\n \"v\":\"ck-secret-flow-statement/v3\", \"request_id\":\"request-1\", \"flow\":{}\n}}\n",
        install_flow()
    ))
}

#[test]
fn flow_secrets_install_relays_bound_vault_statements_without_a_core_capability() {
    use crate::Consent;
    for capability in [false, true] {
        let vault = Arc::new(InstallVault {
            capability,
            refusal: None,
            calls: Mutex::new(Vec::new()),
        });
        let consent = crate::core_consent::CoreConsent::new(vault.clone());
        let (provider, _) = consent.install_catalog().unwrap();
        assert_eq!(provider, "cingulate");
        let flow = install_flow();
        let secret = install_secret();
        let prepared = consent
            .prepare_install_statement(&flow, &secret, None)
            .unwrap();
        assert_eq!(prepared.request_id, "request-1");
        assert_eq!(prepared.statement_b64url().unwrap(), statement_bytes());
        assert_eq!(prepared.expires_at_ms, 123456);
        let request = json!({"kind":"flow_install","flow_install":{"flow_identity":flow,
            "secrets":[{"request_id":prepared.request_id,"statement_b64url":prepared.statement_b64url()}]}});
        let card = crate::InstallCard {
            card_id: "card".into(),
            flow_id: "test-flow".into(),
            version: 2,
            fields: json!({}),
        };
        assert_eq!(
            consent.file_install(&provider, &request, &card).unwrap(),
            "el-test"
        );
        let calls = vault.calls.lock().unwrap();
        assert_eq!(
            calls.as_slice(),
            &[
                (
                    "claustrum".into(),
                    "secret.request_flow_approval".into(),
                    json!({"name":secret["name"], "flow":install_flow(), "target":secret["target"],"methods":["GET"]})
                ),
                ("cingulate".into(), "consent.request".into(), request),
            ]
        );
    }
}

#[test]
fn flow_secrets_install_approval_request_names_credential_and_provider_slots() {
    use crate::Consent;
    let vault = Arc::new(InstallVault {
        capability: true,
        refusal: None,
        calls: Mutex::new(Vec::new()),
    });
    let consent = crate::core_consent::CoreConsent::new(vault.clone());
    let target = install_secret()["target"].clone();
    let flow = install_flow();
    for mut declaration in [
        json!({"name":"github-key","credential":"Key:GH.entry_1-v2"}),
        json!({"provider":"github"}),
    ] {
        declaration["target"] = target.clone();
        declaration["methods"] = json!(["GET"]);
        consent
            .prepare_install_statement(&flow, &declaration, None)
            .unwrap();
    }
    let calls = vault.calls.lock().unwrap();
    let params: Vec<_> = calls.iter().map(|(_, _, params)| params).collect();
    assert_eq!(
        params,
        [
            &json!({"name":"github-key","credential":"Key:GH.entry_1-v2","flow":flow,"target":target,"methods":["GET"]}),
            &json!({"name":"github","provider":"github","flow":flow,"target":target,"methods":["GET"]}),
        ]
    );
}

#[test]
fn flow_secrets_install_vault_refusals_keep_retryability_and_display_summary() {
    use crate::Consent;
    for (code, retryable) in [
        ("invalid_params", false),
        ("limit_exceeded", false),
        ("not_found", false),
        ("secret_setup_incomplete", false),
        ("pending_limit", true),
        ("store_error", true),
    ] {
        let vault = Arc::new(InstallVault {
            capability: true,
            refusal: Some(code),
            calls: Mutex::new(Vec::new()),
        });
        let flow = install_flow();
        let mut secret = install_secret();
        secret["credential_value"] = json!(KEY);
        secret["headers"] = json!({"X-Api-Key":KEY});
        let error = crate::core_consent::CoreConsent::new(vault.clone())
            .prepare_install_statement(&flow, &secret, None)
            .unwrap_err();
        assert!(!error.to_string().contains(KEY));
        assert!(!error.to_string().contains(APPROVAL_DIAGNOSTIC));
        assert!(
            matches!(error, crate::ConsentError::Secret { code: actual, retryable: actual_retryable, vault_message: Some(message), vault_detail: None } if actual == code && actual_retryable == retryable && message == APPROVAL_DIAGNOSTIC)
        );
        let calls = vault.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].2,
            json!({"name":"key","flow":flow,"target":secret["target"],"methods":["GET"]})
        );
    }
}

const BEFORE_DEPOSIT: &str =
    include_str!("../../../test-vectors/vault-connect-flow-v1.1/before-deposit.json");
const PROVIDER_FLOW: &str =
    include_str!("../../../test-vectors/vault-connect-flow-v1/provider-flow.json");
const LIVE_BINDING: &str =
    include_str!("../../../test-vectors/vault-connect-flow-v1.1/live-binding.json");
const REPLACED_BINDING: &str =
    include_str!("../../../test-vectors/vault-connect-flow-v1.1/replaced-binding.json");

struct ProviderApprovalVector {
    params: Value,
    result: Value,
}

impl ProviderApprovalVector {
    fn by_entry() -> Self {
        let mut sample: Value = serde_json::from_str(PROVIDER_FLOW).unwrap();
        let vector = &mut sample["secret.request_flow_approval"]["by_entry"];
        let statement = &vector["statement"];
        let result = json!({"status":"approval_required","request_id":statement["request_id"],
            "statement_b64url":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(statement.to_string()),
            "expires_at_ms":statement["request_expires_at_ms"]});
        Self {
            params: vector["params"].take(),
            result,
        }
    }

    fn new(vector: &str) -> Self {
        let mut vector: Value = serde_json::from_str(vector).unwrap();
        let mut params = vector["params"].take();
        // The vault samples use the slot label "key". Basal derives the slot
        // label from the provider, so rewrite the request's name for comparison.
        params["name"] = params["provider"].clone();
        Self {
            params,
            result: vector["result"].take(),
        }
    }

    fn edit_statement(&mut self, edit: impl FnOnce(&mut Value)) {
        let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let bytes = engine
            .decode(self.result["statement_b64url"].as_str().unwrap())
            .unwrap();
        let mut statement: Value = serde_json::from_slice(&bytes).unwrap();
        edit(&mut statement);
        self.result["statement_b64url"] = json!(engine.encode(statement.to_string()));
    }

    fn for_provider(vector: &str, selector: &str) -> Self {
        let mut vector = Self::new(vector);
        let name = vector.params["name"].clone();
        // Rewrite only the matching statement slot label for Basal's request.
        vector.edit_statement(|statement| statement[selector]["name"] = name);
        vector
    }

    fn prepare(self) -> Result<crate::consent::PreparedStatement, crate::ConsentError> {
        use crate::Consent;
        let mut secret = self.params.clone();
        let flow = secret.as_object_mut().unwrap().remove("flow").unwrap();
        let connect_ref = secret.as_object_mut().unwrap().remove("connect_ref");
        if secret["provider"].is_string() {
            secret.as_object_mut().unwrap().remove("name");
        }
        crate::core_consent::CoreConsent::new(Arc::new(self)).prepare_install_statement(
            &flow,
            &secret,
            connect_ref.as_ref().and_then(Value::as_str),
        )
    }

    fn assert_prepared(self) {
        let result = self.result.clone();
        let prepared = self.prepare().unwrap();
        assert_eq!(prepared.request_id, result["request_id"]);
        assert_eq!(
            prepared.statement_b64url().unwrap(),
            result["statement_b64url"]
        );
        assert_eq!(prepared.expires_at_ms, result["expires_at_ms"]);
    }

    fn assert_refused(self, expected: &str) {
        match self.prepare() {
            Err(crate::ConsentError::Secret {
                code, retryable, ..
            }) => {
                assert_eq!(code, expected);
                assert!(!retryable);
            }
            other => panic!("expected {expected}, got {other:?}"),
        }
    }
}

impl Transport for ProviderApprovalVector {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("approval preparation needs only vault management")
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!((module, op), ("claustrum", "secret.request_flow_approval"));
        assert_eq!(params, self.params);
        Ok(self.result.clone())
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("approval preparation needs only vault management")
    }
}

#[test]
fn entry_approval_accepts_pinned_by_entry_statement() {
    ProviderApprovalVector::by_entry().assert_prepared();
}

#[test]
fn entry_approval_accepts_credential_statement_by_ordinary_provider() {
    let mut vector = ProviderApprovalVector::by_entry();
    vector.params.as_object_mut().unwrap().remove("credential");
    vector.params["provider"] = json!("openai");
    vector.params["name"] = json!("openai");
    vector.edit_statement(|statement| statement["credential"]["name"] = json!("openai"));
    let mut missing_id = ProviderApprovalVector {
        params: vector.params.clone(),
        result: vector.result.clone(),
    };
    missing_id.edit_statement(|statement| statement["credential"]["id"] = json!(""));
    missing_id.assert_refused("secret_statement_mismatch");
    vector.assert_prepared();
}

#[test]
fn entry_approval_refuses_mismatched_selector_or_scope() {
    for (object, field, wrong) in [
        ("credential", "id", "apikey:openai:other"),
        ("credential", "name", "other-slot"),
        ("use", "path_prefix", "/"),
        ("flow", "install_id", "wrong-install"),
    ] {
        let mut vector = ProviderApprovalVector::by_entry();
        vector.edit_statement(|statement| statement[object][field] = json!(wrong));
        vector.assert_refused("secret_statement_mismatch");
    }
    let mut vector = ProviderApprovalVector::by_entry();
    vector.edit_statement(|statement| statement["request_id"] = json!("wrong-request"));
    vector.assert_refused("secret_statement_mismatch");
}

#[test]
fn entry_approval_refuses_credential_statement_for_named_entry() {
    let mut vector = ProviderApprovalVector::by_entry();
    vector.params.as_object_mut().unwrap().remove("credential");
    assert!(matches!(
        vector.prepare(),
        Err(crate::ConsentError::Unavailable(_))
    ));
}

#[test]
fn entry_approval_warns_with_kind_and_status_but_not_statement_bytes() {
    let mut vector = ProviderApprovalVector::by_entry();
    vector.result["status"] = json!("unexpected_status");
    let encoded = vector.result["statement_b64url"]
        .as_str()
        .unwrap()
        .to_owned();
    let logs = CapturedLogs::new();
    assert!(vector.prepare().is_err());
    let events = logs.0.lock().unwrap();
    assert!(events.iter().any(|(level, fields)| {
        *level == tracing::Level::WARN
            && fields.contains("ck-secret-flow-credential-statement/v1")
            && fields.contains("unexpected_status")
    }));
    assert!(events.iter().all(|(_, fields)| !fields.contains(&encoded) && !fields.contains("apikey:openai:work")));
}

#[test]
fn entry_approval_does_not_send_stored_card_without_capability() {
    use crate::Consent;
    let prepared = ProviderApprovalVector::by_entry().prepare().unwrap();
    let vault = Arc::new(InstallVault {
        capability: false,
        refusal: None,
        calls: Mutex::new(Vec::new()),
    });
    let consent = crate::core_consent::CoreConsent::new(vault.clone());
    let request = json!({"kind":"flow_install","flow_install":{"secrets":[{
        "request_id":prepared.request_id,"statement_b64url":prepared.statement_b64url(),
    }]}});
    let card = crate::InstallCard {
        card_id: "card".into(),
        flow_id: "daily-fetch".into(),
        version: 7,
        fields: json!({}),
    };
    assert!(matches!(
        consent.file_install("cingulate", &request, &card),
        Err(WireError::Refused { code, .. }) if code == "secret_card_unsupported"
    ));
    assert!(vault.calls.lock().unwrap().is_empty());
}

#[test]
fn provider_approval_accepts_bound_credential_statement() {
    ProviderApprovalVector::for_provider(LIVE_BINDING, "credential").assert_prepared();
}

#[test]
fn provider_approval_accepts_connect_statement_before_deposit() {
    ProviderApprovalVector::for_provider(BEFORE_DEPOSIT, "connect").assert_prepared();
}

#[test]
fn provider_approval_accepts_connect_statement_without_optional_use() {
    let mut vector = ProviderApprovalVector::for_provider(BEFORE_DEPOSIT, "connect");
    vector.edit_statement(|statement| {
        statement.as_object_mut().unwrap().remove("use").unwrap();
    });
    vector.assert_prepared();
}

#[test]
fn provider_approval_accepts_a_supported_header_location() {
    let mut vector = ProviderApprovalVector::for_provider(LIVE_BINDING, "credential");
    vector.edit_statement(|statement| statement["use"]["location"] = json!("header:X-Api-Key"));
    vector.assert_prepared();
}

#[test]
fn provider_approval_refuses_untouched_credential_statement_slot_name() {
    ProviderApprovalVector::new(LIVE_BINDING).assert_refused("secret_statement_mismatch");
}

#[test]
fn provider_approval_refuses_a_mismatched_flow_or_request_id() {
    for (field, wrong) in [
        ("flow_id", json!("other-flow")),
        ("version", json!(999)),
        ("code_hash", json!("b".repeat(64))),
        ("install_id", json!("other-install")),
    ] {
        let mut vector = ProviderApprovalVector::for_provider(LIVE_BINDING, "credential");
        vector.edit_statement(|statement| statement["flow"][field] = wrong);
        vector.assert_refused("secret_statement_mismatch");
    }
    let mut vector = ProviderApprovalVector::for_provider(LIVE_BINDING, "credential");
    vector.edit_statement(|statement| statement["request_id"] = json!("other-request"));
    vector.assert_refused("secret_statement_mismatch");
}

#[test]
fn provider_approval_refuses_a_mismatched_use_target() {
    for (vector, selector) in [(LIVE_BINDING, "credential"), (BEFORE_DEPOSIT, "connect")] {
        for (field, wrong) in [
            ("host", json!("example.test")),
            ("path_prefix", json!("/")),
            ("methods", json!(["GET", "POST"])),
            ("location", json!("header:Host")),
        ] {
            let mut vector = ProviderApprovalVector::for_provider(vector, selector);
            vector.edit_statement(|statement| statement["use"][field] = wrong);
            vector.assert_refused("secret_statement_mismatch");
        }
    }
}

#[test]
fn provider_approval_refuses_a_key_for_another_port_and_says_why() {
    for (vector, selector) in [(LIVE_BINDING, "credential"), (BEFORE_DEPOSIT, "connect")] {
        let mut vector = ProviderApprovalVector::for_provider(vector, selector);
        vector.edit_statement(|statement| {
            statement["use"]["host"] = json!("nas.home.example");
            statement["use"]["port"] = json!(8443);
        });
        match vector.prepare() {
            Err(crate::ConsentError::Secret {
                code,
                retryable: false,
                vault_message: Some(message),
                ..
            }) => {
                assert_eq!(code, "secret_statement_mismatch");
                assert_eq!(
                    message,
                    "the key may only be sent to nas.home.example:8443, and automations reach websites on port 443 only"
                );
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn provider_approval_maps_replaced_binding_to_choice_required() {
    ProviderApprovalVector::new(REPLACED_BINDING).assert_refused("secret_vault_choice_required");
}

const CONFIRMED_REPLACEMENT: &str =
    include_str!("../../../test-vectors/vault-connect-flow-v1.2/confirmed-replacement.json");
const UNAVAILABLE_REPLACEMENT: &str =
    include_str!("../../../test-vectors/vault-connect-flow-v1.2/unavailable-replacement.json");

fn replacement_approval_vector(sample: &str) -> ProviderApprovalVector {
    let sample: Value = serde_json::from_str(sample).unwrap();
    let mut approval = sample["secret.request_flow_approval"].clone();
    if approval["statement"].is_object() {
        approval["result"]["statement_b64url"] = json!(
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(approval["statement"].to_string())
        );
        ProviderApprovalVector::for_provider(&approval.to_string(), "credential")
    } else {
        ProviderApprovalVector::new(&approval.to_string())
    }
}

#[test]
fn connect_flow_v12_confirmed_replacement_approves_bound_credential() {
    let vector = replacement_approval_vector(CONFIRMED_REPLACEMENT);
    let statement = &serde_json::from_str::<Value>(CONFIRMED_REPLACEMENT).unwrap()["secret.request_flow_approval"]
        ["statement"];
    assert_eq!(statement["credential"]["id"], "apikey:openai:work");
    vector.assert_prepared();
}

#[test]
fn connect_flow_v12_unavailable_replacement_maps_choice_required() {
    replacement_approval_vector(UNAVAILABLE_REPLACEMENT)
        .assert_refused("secret_vault_choice_required");
}

struct ReplacementRelease {
    params: Value,
    result: Value,
    calls: Mutex<usize>,
}

impl Transport for ReplacementRelease {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("release needs only vault management")
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!((module, op), ("claustrum", "secret.use"));
        assert_eq!(params, self.params);
        *self.calls.lock().unwrap() += 1;
        Ok(self.result.clone())
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("release needs only vault management")
    }
}

struct AttestedReplacement<T> {
    host: crate::mock::MockHost,
    scope: crate::flow_scope::FlowScope,
    vault: Arc<T>,
}

impl<T: Transport> Host for AttestedReplacement<T> {
    fn secret_use(
        &self,
        request: &CallRequest,
        hash: &str,
        params: Value,
    ) -> Result<Value, WireError> {
        use_attested(
            &self.host,
            self.vault.as_ref(),
            &self.scope,
            request,
            hash,
            params,
        )
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("no forwarding")
    }
    crate::live_host_services!();
}

fn dispatch_wire_vault_reply(
    ty: subc_protocol::FrameType,
    bytes: &'static [u8],
) -> Result<Dispatched, TransportError> {
    let mut dispatched = None;
    crate::transport::tests::with_secret_use_reply(ty, bytes, |vault| {
        let description = description();
        let scope = crate::flow_scope::FlowScope {
            owner: description.scope.as_ref().unwrap().owner.clone(),
            scope_ref: "flow:scope".into(),
            epoch: 7,
        };
        let mock = crate::mock::MockHost::new();
        mock.set_scope_description(scope.owner.clone(), &scope.scope_ref, Ok(description));
        let carrier = Arc::new(AttestedReplacement {
            host: mock,
            scope,
            vault,
        });
        let host = BuiltinHost::default().with_secret_host(carrier);
        let mut frozen = crate::builtins::envelope(
            &json!({"url":"https://x.test/repos/a","options":{"secret":"key"}}),
            &grant(),
        );
        frozen["flow_code_hash"] = json!(HASH);
        dispatched = Some(host.dispatch(&request(frozen)));
    });
    dispatched.expect("the wire fixture dispatched the fetch")
}

fn assert_final_vault_refusal(
    reply: Result<Dispatched, TransportError>,
    code: &str,
    message: &str,
) {
    let Dispatched::Completed(outcome) = reply.unwrap() else {
        panic!("expected a final vault refusal");
    };
    assert_eq!(outcome.settlement, basal_proto::Settlement::Rejected);
    let result: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
    assert_eq!(result["code"], code);
    assert_eq!(result.as_object().unwrap().len(), 2);
    assert_eq!(result["message"], message);
}

#[test]
fn secret_use_wire_in_body_approval_required_is_final() {
    assert_final_vault_refusal(
        dispatch_wire_vault_reply(
            subc_protocol::FrameType::Response,
            br#"{"result":{"error":{"code":"approval_required","class":"permanent","detail":{"note":"private vault detail"}}}}"#,
        ),
        "approval_required",
        "secret use was refused",
    );
}

#[test]
fn secret_use_wire_in_body_store_error_defers() {
    let reply = dispatch_wire_vault_reply(
        subc_protocol::FrameType::Response,
        br#"{"result":{"error":{"code":"store_error","class":"transient"}}}"#,
    );
    assert!(
        matches!(
            &reply,
            Err(TransportError::Refused(refusal))
                if refusal.reason == crate::flow_refusal::RefusalReason::SecretVaultUnavailable
        ),
        "{reply:?}"
    );
}

#[test]
fn secret_use_wire_protocol_error_stays_final() {
    assert_final_vault_refusal(
        dispatch_wire_vault_reply(
            subc_protocol::FrameType::Error,
            br#"{"code":"invalid_params","message":"invalid target"}"#,
        ),
        "invalid_params",
        "secret use was refused",
    );
}

#[test]
fn secret_use_wire_pending_revocations_preserve_the_code_in_the_deferral() {
    for case in ["named-flow-key", "connection-entry"] {
        let reply = dispatch_wire_vault_reply(
            subc_protocol::FrameType::Response,
            recorded_while_closed(case),
        );
        let Err(TransportError::Refused(refusal)) = reply else {
            panic!("{case}: expected a vault deferral, got {reply:?}");
        };
        let saved = serde_json::to_value(&refusal).unwrap();
        assert_eq!(saved["reason"], "secret_vault_unavailable", "{case}");
        assert_eq!(
            saved["provider_code"], "grant_revocations_pending",
            "{case}"
        );
        let restored: crate::flow_refusal::FlowRefusal = serde_json::from_value(saved).unwrap();
        assert_eq!(restored, refusal, "{case}");
    }
}

/// A flow without a grant hears so at once, also while the vault hasn't caught
/// up with delayed permission removals, so waiting never hides a missing one.
#[test]
fn secret_use_wire_missing_grant_stays_final_while_revocations_are_pending() {
    assert_final_vault_refusal(
        dispatch_wire_vault_reply(
            subc_protocol::FrameType::Response,
            recorded_while_closed("missing-flow-grant"),
        ),
        "not_found",
        "The automation could not use the saved key for this request. Check the request and its permission. If you want to restore access for a Fonso-written automation, submit a higher version for approval rather than resubmitting the same version.",
    );
}

const REVOCATIONS_PENDING: &str =
    include_str!("../../../test-vectors/vault-grant-revocations-pending-v1-pretag/cases.json");

fn recorded_while_closed(case: &str) -> &'static [u8] {
    let samples: Value = serde_json::from_str(REVOCATIONS_PENDING).unwrap();
    let case = samples["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sample| sample["case"] == case)
        .unwrap();
    serde_json::to_vec(&case["reply_while_closed"])
        .unwrap()
        .leak()
}

#[test]
fn vault_revocations_pending_recording_matches_its_checksums() {
    use sha2::{Digest, Sha256};
    const SUMS: &str =
        include_str!("../../../test-vectors/vault-grant-revocations-pending-v1-pretag/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(SUMS)),
        "0ff0627e338552c48416e2feed5e6ebc8acebab3bad5b7d6176611b809728542"
    );
    assert_eq!(
        SUMS,
        format!("{:x}  cases.json\n", Sha256::digest(REVOCATIONS_PENDING))
    );
}

#[test]
fn secret_use_wire_unknown_transient_refusal_stays_final() {
    assert_final_vault_refusal(
        dispatch_wire_vault_reply(
            subc_protocol::FrameType::Response,
            br#"{"result":{"error":{"code":"future_vault_conflict","class":"transient"}}}"#,
        ),
        "future_vault_conflict",
        "secret use was refused",
    );
}

#[test]
fn connect_flow_v12_confirmed_replacement_releases_key_and_fetches() {
    use std::io::{Read, Write};
    let sample: Value = serde_json::from_str(CONFIRMED_REPLACEMENT).unwrap();
    let release = &sample["secret.use"];
    let mut params = release["params"].clone();
    // Basal explicitly supplies the default HTTPS port in fetch requests.
    params["target"]["port"] = json!(443);
    let mut result = release["result"].clone();
    result["key_b64url"] = json!(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(KEY));
    let vault = Arc::new(ReplacementRelease {
        params,
        result,
        calls: Mutex::new(0),
    });
    let stamp = &release["params"]["stamp"];
    let description: crate::ScopeDescription = serde_json::from_value(json!({
        "status":"live", "scope_epoch":7, "daemon_incarnation":"d",
        "owner_synced":true, "owner_configured":true, "scope":stamp
    }))
    .unwrap();
    let scope = crate::flow_scope::FlowScope {
        owner: description.scope.as_ref().unwrap().owner.clone(),
        scope_ref: "H".into(),
        epoch: 7,
    };
    let mock = crate::mock::MockHost::new();
    mock.set_scope_description(scope.owner.clone(), &scope.scope_ref, Ok(description));
    let carrier = Arc::new(AttestedReplacement {
        host: mock,
        scope,
        vault: vault.clone(),
    });

    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let _ = provider.clone().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["api.openai.com".into()]).unwrap();
    let certificate = certified.cert.der().clone();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der()).into(),
        )
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let server = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(10))
                }
                Err(error) => panic!("fetch did not reach server: {error}"),
            }
        };
        // On Windows an accepted socket inherits the listener's non-blocking
        // mode, so the TLS reads below would fail with WouldBlock.
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let connection = rustls::ServerConnection::new(Arc::new(tls)).unwrap();
        let mut stream = rustls::StreamOwned::new(connection, socket);
        let mut input = Vec::new();
        while !input.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            input.push(byte[0]);
        }
        assert!(input.starts_with(b"GET /apps HTTP/1.1\r\n"));
        assert!(String::from_utf8_lossy(&input).contains(&format!("Authorization: Bearer {KEY}")));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .unwrap();
        stream.flush().unwrap();
    });
    let config = crate::builtins::BuiltinConfig {
        net: crate::builtins::net::NetConfig {
            resolver: Arc::new(crate::builtins::net::StaticResolver(
                std::collections::BTreeMap::from([("api.openai.com".into(), vec![address])]),
            )),
            trust_anchors: Some(vec![certificate.to_vec()]),
            private_hosts: std::collections::BTreeSet::from(["api.openai.com".into()]),
            proxies: Arc::new(crate::builtins::net::NoProxy),
            ..crate::builtins::net::NetConfig::default()
        },
    };
    let grant = Grant {
        hosts: vec![crate::builtins::net::HostRule { host: "api.openai.com".into(), methods: vec!["GET".into()] }],
        secrets: vec![serde_json::from_value(json!({"provider":"openai", "target":release["params"]["target"], "methods":["GET"]})).unwrap()],
        ..Grant::default()
    };
    let mut envelope = crate::builtins::envelope(
        &json!({"url":"https://api.openai.com/apps", "options":{"secret":"openai"}}),
        &grant,
    );
    let hash = stamp["attributes"]["flow_code_hash"].as_str().unwrap();
    envelope["flow_code_hash"] = json!(hash);
    let mut context = request(envelope);
    context.flow_id = "daily-fetch".into();
    context.flow_version = Some(7);
    let host = BuiltinHost::new(config).with_secret_host(carrier);
    let Dispatched::Completed(outcome) = host.dispatch(&context).unwrap() else {
        panic!("synchronous HTTP reply")
    };
    assert_eq!(outcome.settlement, basal_proto::Settlement::Fulfilled);
    let value: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
    assert_eq!(value["status"], 200);
    assert_eq!(*vault.calls.lock().unwrap(), 1);
    server.join().unwrap();
}

struct ReleaseHost(std::sync::atomic::AtomicUsize);
impl Host for ReleaseHost {
    fn secret_use(&self, _: &CallRequest, _: &str, _: Value) -> Result<Value, WireError> {
        let count = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(
            json!({"status":"released","kind":"agent_api_key","key_b64url":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(KEY),
            "location":if count == 0 { "authorization_bearer" } else { "header:X-Api-Key" }}),
        )
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("no forwarding")
    }
    crate::live_host_services!();
}

#[test]
fn flow_secrets_http_echo_is_scrubbed_before_script_delivery_and_never_follows_redirects() {
    use std::io::{Read, Write};
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let _ = provider.clone().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["x.test".into()]).unwrap();
    let certificate = certified.cert.der().clone();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der()).into(),
        )
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        for (index, expected) in [
            format!("Authorization: Bearer {KEY}"),
            format!("X-Api-Key: {KEY}"),
        ]
        .into_iter()
        .enumerate()
        {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let connection = rustls::ServerConnection::new(Arc::new(config.clone())).unwrap();
            let mut stream = rustls::StreamOwned::new(connection, socket);
            let mut input = Vec::new();
            while !input.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                input.push(byte[0]);
            }
            assert!(String::from_utf8_lossy(&input).contains(&expected));
            assert!(input.starts_with(b"GET /repos/a?day=1 HTTP/1.1\r\n"));
            let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(KEY);
            let percent = KEY.bytes().map(|b| format!("%{b:02X}")).collect::<String>();
            let body = format!("raw={KEY};encoded={encoded};percent={percent}");
            let status = if index == 0 { "200 OK" } else { "302 Found" };
            write!(stream, "HTTP/1.1 {status}\r\nX-Echo: {KEY}\r\nLocation: /repos/a/next\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            stream.flush().unwrap();
        }
    });
    let carrier = Arc::new(ReleaseHost(std::sync::atomic::AtomicUsize::new(0)));
    let config = crate::builtins::BuiltinConfig {
        net: crate::builtins::net::NetConfig {
            resolver: Arc::new(crate::builtins::net::StaticResolver(
                std::collections::BTreeMap::from([("x.test".into(), vec![address])]),
            )),
            trust_anchors: Some(vec![certificate.to_vec()]),
            private_hosts: std::collections::BTreeSet::from(["x.test".into()]),
            proxies: Arc::new(crate::builtins::net::NoProxy),
            ..crate::builtins::net::NetConfig::default()
        },
    };
    for (query_capable, expected_status) in [(false, 200), (true, 302)] {
        let host = BuiltinHost::new(config.clone())
            .with_secret_host(carrier.clone())
            .with_vault_capabilities(move |capability| {
                query_capable && vault_provides_query(capability)
            });
        let frozen = crate::builtins::envelope(
            &json!({"url":"https://x.test/repos/a?day=1","options":{"secret":"key"}}),
            &grant(),
        );
        let context = request(frozen.clone());
        let Dispatched::Completed(outcome) = host.dispatch(&context).unwrap() else {
            panic!("synchronous HTTP reply")
        };
        assert_eq!(outcome.settlement, basal_proto::Settlement::Fulfilled);
        let value: Value = serde_json::from_str(outcome.value.as_str()).unwrap();
        assert_eq!(value["status"], expected_status);
        assert_eq!(value["headers"]["x-echo"], "{{ck-secret:key}}");
        if expected_status == 200 {
            assert!(
                value["body"]
                    .as_str()
                    .unwrap()
                    .matches("{{ck-secret:key}}")
                    .count()
                    >= 3
            );
        } else {
            // The redirect stays on the same host. A followed request would
            // attempt a third connection instead of returning this response.
            assert_eq!(value["headers"]["location"], "/repos/a/next");
        }
        assert!(!outcome.value.as_str().contains(KEY));
        assert!(!context.args.as_str().contains(KEY));
        assert_eq!(
            serde_json::from_str::<Value>(context.args.as_str()).unwrap(),
            frozen
        );
    }
    assert_eq!(carrier.0.load(std::sync::atomic::Ordering::SeqCst), 2);
    server.join().unwrap();
}

#[test]
fn review_secret_request_controls_are_refused_before_vault_release() {
    let carrier = Arc::new(RecordingHost::default());
    let host = BuiltinHost::default().with_secret_host(carrier.clone());
    let mut unsafe_args = Vec::new();
    for header in [
        "Range",
        "If-Range",
        "X-Original-URL",
        "X-Rewrite-URL",
        "X-Forwarded-For",
        "Forwarded",
        "X-Unapproved",
    ] {
        unsafe_args.push(json!({"url":"https://x.test/repos/a","options":{"secret":"key","headers":{(header):"unsafe"}}}));
    }
    for query in [
        "_method=DELETE",
        "%5Fmethod=DELETE",
        "%255fmethod=DELETE",
        "x=1;_METHOD=POST",
    ] {
        unsafe_args.push(
            json!({"url":format!("https://x.test/repos/a?{query}"),"options":{"secret":"key"}}),
        );
    }
    unsafe_args.push(json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":"application/x-www-form-urlencoded"},"body":"a=1&_method=DELETE"}}));
    unsafe_args.push(json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":"multipart/form-data; boundary=x"},"body":"--x"}}));
    let mut granted = grant();
    granted.secrets[0].methods = Some(vec!["GET".into(), "POST".into()]);
    for args in unsafe_args {
        let frozen = crate::builtins::envelope(&args, &granted);
        let Dispatched::Completed(outcome) = host.dispatch(&request(frozen)).unwrap() else {
            panic!("synchronous refusal")
        };
        assert_eq!(
            serde_json::from_str::<Value>(outcome.value.as_str()).unwrap()["code"],
            "secret_request_unsafe"
        );
    }
    assert!(carrier.0.lock().unwrap().is_empty());
    for header in [
        "Accept",
        "Content-Type",
        "If-None-Match",
        "If-Modified-Since",
    ] {
        let args = json!({"url":"https://x.test/repos/a","options":{"secret":"key","headers":{(header):"safe"}}});
        host.dispatch(&request(crate::builtins::envelope(&args, &granted)))
            .unwrap();
    }
    assert_eq!(carrier.0.lock().unwrap().len(), 4);
    let ordinary = crate::builtins::parse(Primitive::NetFetch, &json!({"url":"https://x.test/repos/a?_method=DELETE","options":{"headers":{"Range":"bytes=0-2"}}})).unwrap();
    assert!(crate::builtins::authorize(&ordinary, &granted).is_ok());
}

#[test]
fn review_secret_scope_readiness_uses_no_flow_scope_without_contacting_vault() {
    let good = description();
    let scope = crate::flow_scope::FlowScope {
        owner: good.scope.as_ref().unwrap().owner.clone(),
        scope_ref: "flow:scope".into(),
        epoch: 7,
    };
    let host = crate::mock::MockHost::new();
    let vault = Arc::new(Vault::default());
    for (field, value) in [
        ("status", json!("not_live")),
        ("scope", Value::Null),
        ("owner_synced", json!(false)),
        ("owner_configured", json!(false)),
    ] {
        let mut changed = serde_json::to_value(&good).unwrap();
        changed[field] = value;
        host.set_scope_description(
            scope.owner.clone(),
            &scope.scope_ref,
            Ok(serde_json::from_value(changed).unwrap()),
        );
        let error = use_attested(
            &host,
            vault.as_ref(),
            &scope,
            &request(json!({})),
            HASH,
            json!({"name":"key"}),
        )
        .unwrap_err();
        assert!(
            matches!(error, WireError::Typed(refusal) if refusal.reason == crate::flow_refusal::RefusalReason::NoFlowScope && refusal.readiness())
        );
    }
    let ops = crate::routing::ModuleOpsHost::new(
        vault.clone(),
        Arc::new(crate::subc_catalog::SubcCatalog::new(vault.clone())),
    );
    assert!(
        matches!(ops.secret_use(&request(json!({})), HASH, json!({})), Err(WireError::Typed(refusal)) if refusal.reason == crate::flow_refusal::RefusalReason::NoFlowScope)
    );
    assert!(vault.0.lock().unwrap().is_empty());
}

struct ErrorCarrier(Mutex<Option<WireError>>);
impl Host for ErrorCarrier {
    fn secret_use(&self, _: &CallRequest, _: &str, _: Value) -> Result<Value, WireError> {
        Err(self.0.lock().unwrap().take().unwrap())
    }
    fn classify(&self, _: &CallKind) -> CallClass {
        CallClass::Query
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("not an op")
    }
    crate::live_host_services!();
}

#[test]
fn review_unknown_vault_refusals_are_final_and_keep_only_the_code() {
    for code in [
        "not_found",
        "invalid_params",
        "limit_exceeded",
        "secret_setup_incomplete",
        "pending_limit",
        "future_policy_refused",
    ] {
        let carrier = Arc::new(ErrorCarrier(Mutex::new(Some(WireError::RefusedDetails {
            code: code.into(),
            message: KEY.into(),
            detail: json!({"unsafe":KEY}),
        }))));
        let host = BuiltinHost::default().with_secret_host(carrier);
        let frozen = crate::builtins::envelope(
            &json!({"url":"https://x.test/repos/a","options":{"secret":"key"}}),
            &grant(),
        );
        let Dispatched::Completed(outcome) = host.dispatch(&request(frozen)).unwrap() else {
            panic!("final refusal")
        };
        assert_eq!(
            serde_json::from_str::<Value>(outcome.value.as_str()).unwrap()["code"],
            code
        );
        assert!(!outcome.value.as_str().contains(KEY));
    }
    for error in [
        WireError::Refused {
            code: "store_error".into(),
            message: KEY.into(),
        },
        WireError::NeverSent(KEY.into()),
    ] {
        let carrier = Arc::new(ErrorCarrier(Mutex::new(Some(error))));
        let host = BuiltinHost::default().with_secret_host(carrier);
        let frozen = crate::builtins::envelope(
            &json!({"url":"https://x.test/repos/a","options":{"secret":"key"}}),
            &grant(),
        );
        assert!(
            matches!(host.dispatch(&request(frozen)), Err(TransportError::Refused(refusal)) if refusal.reason == crate::flow_refusal::RefusalReason::SecretVaultUnavailable)
        );
    }
}

fn second_review_request_result(args: Value) -> (Value, usize) {
    let carrier = Arc::new(RecordingHost::default());
    let host = BuiltinHost::default().with_secret_host(carrier.clone());
    let mut granted = grant();
    granted.secrets[0].methods = Some(vec!["GET".into(), "POST".into()]);
    let frozen = crate::builtins::envelope(&args, &granted);
    let Dispatched::Completed(outcome) = host.dispatch(&request(frozen)).unwrap() else {
        panic!("synchronous refusal")
    };
    let calls = carrier.0.lock().unwrap().len();
    (serde_json::from_str(outcome.value.as_str()).unwrap(), calls)
}

#[test]
fn second_review_all_multipart_subtypes_are_refused_before_release() {
    for mime in [
        "multipart/mixed",
        "multipart/related",
        "Multipart/alternative; boundary=x",
        "multipart/byteranges",
        "multipart/form-data",
    ] {
        let (value, calls) = second_review_request_result(
            json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":mime},"body":"untrusted multipart payload"}}),
        );
        assert_eq!(value["code"], "secret_request_unsafe", "{mime}");
        assert_eq!(calls, 0);
    }
}

#[test]
fn second_review_php_normalized_method_names_are_refused_before_release() {
    for name in [
        ".method",
        "+method",
        "%20method",
        "%2Emethod",
        "[method",
        "%5Bmethod",
        "_MeThOd",
    ] {
        for body in [false, true] {
            let args = if body {
                json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":"application/x-www-form-urlencoded"},"body":format!("{name}=DELETE")}})
            } else {
                json!({"url":format!("https://x.test/repos/a?{name}=DELETE"),"options":{"secret":"key"}})
            };
            let (value, calls) = second_review_request_result(args);
            assert_eq!(
                value["code"], "secret_request_unsafe",
                "{name}, form={body}"
            );
            assert_eq!(calls, 0);
        }
    }
    let (value, calls) = second_review_request_result(
        json!({"url":"https://x.test/repos/a?ordinary.name=ok&balanced[x]=ok","options":{"secret":"key"}}),
    );
    assert_eq!(value["code"], "not_found");
    assert_eq!(calls, 1);
}

#[test]
fn second_review_json_method_overrides_are_refused_before_release() {
    for (mime, body) in [
        ("text/plain", r#"{"_method":"DELETE"}"#),
        ("application/json", r#"{"_METHOD":"DELETE"}"#),
        ("text/json", r#"{"_MeThOd":"DELETE"}"#),
        ("application/problem+json", r#"{"\u005fmethod":"DELETE"}"#),
        ("custom/json", r#"{"_method":"DELETE",}"#),
    ] {
        let (value, calls) = second_review_request_result(
            json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":mime},"body":body}}),
        );
        assert_eq!(value["code"], "secret_request_unsafe", "{mime}");
        assert_eq!(calls, 0);
    }
    let (value, calls) = second_review_request_result(
        json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","body":r#"{"_method":"DELETE"}"#}}),
    );
    assert_eq!(value["code"], "secret_request_unsafe");
    assert_eq!(calls, 0);
    let (value, calls) = second_review_request_result(
        json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":"application/json"},"body":r#"{"nested":{"_method":"DELETE"},"text":"x&_method=GET"}"#}}),
    );
    assert_eq!(value["code"], "not_found");
    assert_eq!(calls, 1);
    let (value, calls) = second_review_request_result(
        json!({"url":"https://x.test/repos/a","options":{"secret":"key","method":"POST","headers":{"Content-Type":"application/x-www-form-urlencoded"},"body":r#"{"text":"x&_method=DELETE&other=x"}"#}}),
    );
    assert_eq!(value["code"], "secret_request_unsafe");
    assert_eq!(calls, 0);
}

#[test]
fn second_review_epoch_changes_are_scope_changed_not_readiness() {
    let good = description();
    let scope = crate::flow_scope::FlowScope {
        owner: good.scope.as_ref().unwrap().owner.clone(),
        scope_ref: "flow:scope".into(),
        epoch: 7,
    };
    let host = crate::mock::MockHost::new();
    let vault = Vault::default();
    for stamp_epoch in [false, true] {
        let mut changed = serde_json::to_value(&good).unwrap();
        if stamp_epoch {
            changed["scope"]["scope_epoch"] = json!(8);
        } else {
            changed["scope_epoch"] = json!(8);
        }
        host.set_scope_description(
            scope.owner.clone(),
            &scope.scope_ref,
            Ok(serde_json::from_value(changed).unwrap()),
        );
        let error = use_attested(
            &host,
            &vault,
            &scope,
            &request(json!({})),
            HASH,
            json!({"name":"key"}),
        )
        .unwrap_err();
        assert!(
            matches!(error, WireError::Typed(refusal) if refusal.reason == crate::flow_refusal::RefusalReason::ScopeChanged && !refusal.readiness())
        );
    }
    assert!(vault.0.lock().unwrap().is_empty());
}
