use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};

#[derive(Clone)]
pub(crate) struct FilingSample {
    params: Value,
}

impl FilingSample {
    pub(crate) fn new(text: &str) -> Self {
        let sample: Value = serde_json::from_str(text).unwrap();
        let filing = &sample["filing"];
        assert_eq!(filing["method"], "consent.request");
        assert!(filing["reply"]["result"]["elicitation_id"].is_string());
        let params = filing["params"].clone();
        assert_eq!(
            params["flow_install"]["secrets"].as_array().unwrap().len(),
            1
        );
        Self { params }
    }

    pub(crate) fn vault_reply(&self, flow: &Value) -> Value {
        let entry = &self.params["flow_install"]["secrets"][0];
        let text = String::from_utf8(
            URL_SAFE_NO_PAD
                .decode(entry["statement_b64url"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        let statement: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(statement["request_id"], entry["request_id"]);
        assert_eq!(
            statement["flow"],
            self.params["flow_install"]["flow_identity"]
        );
        // Change just the flow binding and, for Connect, the provider-derived slot name.
        // All other bytes (including the member and duration) stay as Approvals saw them.
        let mut text = replace_member(&text, "flow", &statement["flow"], flow);
        match statement["v"].as_str().unwrap() {
            "ck-secret-flow-credential-statement/v1" => {}
            "ck-secret-flow-connect-statement/v1" => {
                let mut connect = statement["connect"].clone();
                connect["name"] = connect["provider"].clone();
                text = replace_member(&text, "connect", &statement["connect"], &connect);
            }
            kind => panic!("unexpected statement kind: {kind}"),
        }
        json!({"status":"approval_required", "request_id":entry["request_id"],
            "statement_b64url":URL_SAFE_NO_PAD.encode(text),
            "expires_at_ms":statement["request_expires_at_ms"]})
    }

    pub(crate) fn assert_filed(&self, params: &Value, flow: &Value) {
        let card = &params["flow_install"];
        let mut entries = self.params["flow_install"]["secrets"].clone();
        entries[0]["statement_b64url"] = self.vault_reply(flow)["statement_b64url"].clone();
        assert_eq!(params["kind"], self.params["kind"]);
        assert_eq!(card["flow_identity"], *flow);
        // Compare whole entries, not just decoded JSON: Approvals binds the original
        // statement bytes to the request ID, and the card must not add its own members.
        assert_eq!(card["secrets"], entries);
        assert!(params.get("require_presence").is_none());
        assert!(params.get("expires_in_ms").is_none());
    }
}

fn replace_member(text: &str, key: &str, from: &Value, to: &Value) -> String {
    let from = format!("\"{key}\":{from}");
    assert_eq!(text.matches(&from).count(), 1, "sample member: {key}");
    text.replacen(&from, &format!("\"{key}\":{to}"), 1)
}
