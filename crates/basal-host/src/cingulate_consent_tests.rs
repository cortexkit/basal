use super::*;
use crate::catalog_snapshot::CatalogSnapshot;
use crate::core_consent::decision_request;
use crate::transport::WireError;
use crate::{DecisionContext, DecisionOption};
use serde_json::Value;

struct LostReply;
impl Transport for LostReply {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("the path is already recorded")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no tool call")
    }
    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        Err(WireError::Unknown("accepted but reply lost".into()))
    }
}

#[test]
fn a_lost_request_reply_still_wakes_the_owned_answer_inventory() {
    let consent = CingulateConsent::new(Arc::new(LostReply));
    let path = DecisionPath::Consent("cingulate".into());
    let before = consent.core.raised_epoch();
    assert!(consent.raise_decision_on(&path, &grant_card()).is_err());
    assert_ne!(consent.core.raised_epoch(), before);
}

#[test]
fn card_settled_forwards_to_the_owned_answer_poller() {
    let consent = CingulateConsent::new(Arc::new(LostReply));
    let before = consent.core.raised_epoch();
    consent.card_settled();
    let settled = consent.core.raised_epoch();
    assert_ne!(settled, before);
    consent.card_notices_lost();
    assert_ne!(consent.core.raised_epoch(), settled);
}

fn grant_card() -> DecisionCard {
    DecisionCard {
        dedup_key: Some("grant-loss".into()),
        flow_id: "flow".into(),
        version: 1,
        context: DecisionContext::GrantLost {
            provider: "github".into(),
            grant: "opaque".into(),
            grant_label: "Restore access".into(),
            refused_at_ms: 0,
        },
        title: "Decide".into(),
        prompt: "Check the existing grant".into(),
        no_answer: None,
        args_digest: None,
        options: vec![
            DecisionOption {
                id: "check_now".into(),
                label: "Check now".into(),
                decline: false,
            },
            DecisionOption {
                id: "keep_disabled".into(),
                label: "Keep disabled".into(),
                decline: true,
            },
        ],
        expires_in_ms: 60_000,
        require_presence: false,
        time_zone: jiff::tz::TimeZone::UTC,
    }
}

struct NoSend;
impl Transport for NoSend {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("no catalog read")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no tool call")
    }
    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("core holds no decision cards")
    }
}

#[test]
fn the_core_install_adapter_never_sends_a_decision_card() {
    let consent = CoreConsent::new(Arc::new(NoSend));
    let path = DecisionPath::Consent("cingulate".into());
    assert!(consent.decision_path().is_err());
    assert!(consent.raise_decision_on(&path, &grant_card()).is_err());
    assert!(consent.withdraw_decision_on(&path, "owned-id").is_err());
}

#[derive(Clone)]
struct RecordingTransport {
    catalog: Value,
    calls: Arc<std::sync::Mutex<Vec<(String, String, Value)>>>,
}

impl RecordingTransport {
    fn new(catalog: Value) -> Self {
        Self {
            catalog,
            calls: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    fn calls(&self) -> Vec<(String, String, Value)> {
        self.calls.lock().unwrap().clone()
    }
}

impl Transport for RecordingTransport {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(self.catalog.clone())
    }

    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        CatalogSnapshot::from_value(self.catalog.clone()).ok()
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("no tool call")
    }

    fn management(&self, provider: &str, method: &str, params: Value) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((provider.into(), method.into(), params));
        match method {
            "consent.request" => Ok(json!({"elicitation_id":"raised-id"})),
            other => panic!("unexpected management call {provider}:{other}"),
        }
    }
}

#[test]
fn missing_consent_provider_is_unavailable_without_calling_core() {
    let transport = RecordingTransport::new(json!({"modules":[]}));
    let consent = CingulateConsent::new(Arc::new(transport.clone()));

    let error = consent.decision_path().unwrap_err();

    assert!(matches!(error, ConsentError::Unavailable(message) if message.contains("consent/v1")));
    assert!(transport.calls().is_empty());
}

#[test]
fn advertised_consent_provider_receives_the_request() {
    let transport = RecordingTransport::new(json!({
        "modules":[{"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}}]
    }));
    let consent = CingulateConsent::new(Arc::new(transport.clone()));

    let path = consent.decision_path().unwrap();
    assert_eq!(path, DecisionPath::Consent("cingulate".into()));
    assert_eq!(
        consent.raise_decision_on(&path, &grant_card()).unwrap(),
        "raised-id"
    );
    assert_eq!(
        transport.calls(),
        [(
            "cingulate".into(),
            "consent.request".into(),
            decision_request(&grant_card()).unwrap()
        )]
    );
}

#[test]
fn restored_decision_request_changes_only_its_binding_and_counts_it_in_the_envelope() {
    let path = DecisionPath::Consent("cingulate".into());
    let transport = RecordingTransport::new(json!({"modules":[]}));
    let pristine = CingulateConsent::new(Arc::new(transport.clone()));
    let restored = CingulateConsent::new(Arc::new(transport.clone()));
    let store_id = "0123456789abcdef";
    restored.bind_restore_store(Some(store_id)).unwrap();
    assert!(restored.bind_restore_store(None).is_err());
    let mut card = grant_card();
    pristine.raise_decision_on(&path, &card).unwrap();
    restored.raise_decision_on(&path, &card).unwrap();
    let calls = transport.calls();
    assert!(calls[0].2.get("binding").is_none());
    assert_eq!(calls[0].2["dedup_key"], "grant-loss");
    let mut expected = calls[0].2.clone();
    expected["binding"] = json!({"restore_store":store_id});
    assert_eq!(calls[1].2, expected);

    let pristine_size =
        serde_json::to_vec(&json!({"method":"consent.request","params":calls[0].2}))
            .unwrap()
            .len();
    card.prompt.push_str(&"x".repeat(1_310_720 - pristine_size));
    pristine.raise_decision_on(&path, &card).unwrap();
    let error = restored.raise_decision_on(&path, &card).unwrap_err();
    assert!(matches!(error, ConsentError::Refused(message) if message.contains("envelope limit")));
    assert_eq!(transport.calls().len(), 3);
}

#[test]
fn decision_request_includes_no_answer_only_when_cingulate_advertises_it() {
    let text = "Checking continues in the background.";
    let mut card = grant_card();
    card.no_answer = Some(text.into());

    for (provider, cingulate_advertises, expected) in [
        ("cingulate", true, Some(text)),
        ("cingulate", false, None),
        ("other", true, None),
    ] {
        let cingulate_capabilities = if cingulate_advertises {
            vec!["consent/v1", "card-no-answer/v1"]
        } else {
            vec!["consent/v1"]
        };
        let transport = RecordingTransport::new(json!({"modules":[
            {"module_id":"cingulate","capabilities":{"provides":cingulate_capabilities}},
            {"module_id":"other","capabilities":{"provides":["consent/v1","card-no-answer/v1"]}}
        ]}));
        let consent = CingulateConsent::new(Arc::new(transport.clone()));
        let path = DecisionPath::Consent(provider.into());
        consent.raise_decision_on(&path, &card).unwrap();

        let mut calls = transport.calls();
        assert_eq!(calls.len(), 1);
        let (actual_provider, method, mut request) = calls.pop().unwrap();
        assert_eq!(actual_provider, provider);
        assert_eq!(method, "consent.request");
        assert_eq!(
            request.as_object_mut().unwrap().remove("no_answer"),
            expected.map(|text| json!(text)),
            "{provider}, capability on cingulate: {cingulate_advertises}"
        );
        assert_eq!(request, decision_request(&card).unwrap());
    }
}
