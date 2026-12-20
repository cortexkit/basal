use super::*;
use serde_json::json;

struct Replay<'a> {
    sample: &'a Value,
    provides: bool,
}

impl Transport for Replay<'_> {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(
            json!({"modules":[{"module_id":VAULT,"capabilities":{"provides":if self.provides { vec![CAPABILITY] } else { vec![] }},"ops":[],"events":[]}]}),
        )
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        assert!(
            self.provides,
            "the status read must not be sent without a capability"
        );
        assert_eq!(module, VAULT);
        assert_eq!(op, self.sample["method"]);
        assert_eq!(params, self.sample["request"]);
        Ok(self.sample["reply"].clone())
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("the status read must use the management route")
    }
}

#[test]
fn flow_install_status_replays_every_vault_sample() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/claustrum-flow-install-status-v1-pretag/cases.json"
    ))
    .unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    let connect = Key {
        kind: Kind::Connect,
        name: "anthropic".into(),
    };
    for (sample, (name, connect_state, grant_state)) in cases.iter().zip([
        ("empty", State::Ended, State::Ended),
        ("pending", State::Pending, State::Pending),
        ("partial", State::Granted, State::Pending),
        ("all-granted", State::Granted, State::Granted),
        // A connection approved before its key is added stays pending.
        ("connect-approved-unbound", State::Pending, State::Ended),
        ("connect-bound", State::Granted, State::Ended),
        ("ended", State::Ended, State::Ended),
        ("same-name-different-kinds", State::Ended, State::Granted),
        ("request-cleaned-up", State::Ended, State::Granted),
        ("not-basal", State::Ended, State::Ended),
    ]) {
        assert_eq!(sample["case"], name);
        let transport = Replay {
            sample,
            provides: true,
        };
        let identity = serde_json::from_value(sample["request"].clone()).unwrap();
        let status = read(&transport, &identity);
        if name == "not-basal" {
            assert_eq!(status.unwrap_err().refusal_code(), Some("not_found"));
            continue;
        }
        let grant = Key {
            kind: Kind::Grant,
            name: if matches!(name, "same-name-different-kinds" | "request-cleaned-up") {
                "anthropic"
            } else {
                "fetch-key"
            }
            .into(),
        };
        let status = status.unwrap();
        assert_eq!(status.state(&connect), connect_state, "{name}");
        assert_eq!(status.state(&grant), grant_state, "{name}");
    }
    assert_eq!(cases.len(), 10);
    let sample = &cases[0];
    let identity = serde_json::from_value(sample["request"].clone()).unwrap();
    assert!(matches!(
        read(
            &Replay {
                sample,
                provides: false
            },
            &identity
        ),
        Err(WireError::NeverSent(_))
    ));
}

#[test]
fn flow_install_status_rejects_ambiguous_or_over_limit_lists() {
    let item = json!({"kind":"credential","name":"key","state":"granted"});
    assert!(decode(json!({"items":[item.clone(),item]})).is_err());
    let items: Vec<_> = (0..65)
        .map(|name| json!({"kind":"credential","name":name.to_string(),"state":"granted"}))
        .collect();
    assert!(decode(json!({"items":items})).is_err());
    assert_eq!(
        decode(json!({"error":{"code":"limit_exceeded"}}))
            .unwrap_err()
            .refusal_code(),
        Some("limit_exceeded")
    );
}
