use super::*;
use serde_json::json;

struct Replay<'a> {
    sample: &'a Value,
    provides: bool,
}

struct Review<'a>(Replay<'a>);

impl Transport for Review<'_> {
    fn cached_catalog_snapshot(
        &self,
    ) -> Option<std::sync::Arc<crate::catalog_snapshot::CatalogSnapshot>> {
        Some(self.0.catalog_snapshot().unwrap())
    }

    fn catalog(&self) -> Result<Value, WireError> {
        panic!("a restore review must not refresh the catalog")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unbounded vault read")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: std::time::Duration,
    ) -> Result<Value, WireError> {
        assert!(!timeout.is_zero() && timeout <= std::time::Duration::from_secs(30));
        self.0.management(module, op, params)
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool call")
    }
}

#[test]
fn expired_review_and_missing_capability_send_no_key_check() {
    let identity = Identity {
        flow_install_id: "install".into(),
        flow_version: 1,
        flow_code_hash: "0".repeat(64),
    };
    let unavailable = Replay {
        sample: &Value::Null,
        provides: true,
    };
    let later = Instant::now() + std::time::Duration::from_secs(30);
    assert!(matches!(
        read_for_review(&unavailable, &identity, later),
        Err(WireError::NeverSent(_))
    ));
    assert!(matches!(
        read_for_review(&Review(unavailable), &identity, Instant::now()),
        Err(WireError::NeverSent(_))
    ));
    let older = Review(Replay {
        sample: &Value::Null,
        provides: false,
    });
    assert_eq!(
        read_for_review(&older, &identity, later)
            .unwrap_err()
            .refusal_code(),
        Some(UNSUPPORTED)
    );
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
    let other_connect = Key {
        kind: Kind::Connect,
        name: "anthropic-other".into(),
    };
    for (sample, (name, connect_state, grant_state)) in cases.iter().zip([
        ("empty", State::Ended, State::Ended),
        ("pending", State::Pending, State::Pending),
        ("partial", State::Granted, State::Pending),
        ("all-granted", State::Granted, State::Granted),
        // A connection approved before its key is added stays pending.
        ("connect-approved-unbound", State::Pending, State::Ended),
        ("connect-bound", State::Granted, State::Ended),
        (
            "connect-bound-key-unavailable",
            State::Pending,
            State::Ended,
        ),
        ("connect-bound-key-removed", State::Ended, State::Ended),
        (
            "connect-same-provider-distinct-refs",
            State::Granted,
            State::Ended,
        ),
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
        let review = read_for_review(
            &Review(transport),
            &identity,
            Instant::now() + std::time::Duration::from_secs(30),
        );
        if name == "not-basal" {
            assert_eq!(review.unwrap_err().refusal_code(), Some("not_found"));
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
        assert_eq!(
            serde_json::to_value(review.unwrap()).unwrap(),
            serde_json::to_value(&status).unwrap(),
            "{name}"
        );
        assert_eq!(status.state(&connect), connect_state, "{name}");
        assert_eq!(status.state(&grant), grant_state, "{name}");
        if name == "all-granted" {
            assert_eq!(
                status.grant_state(&grant, "00000000000000000000000002020001"),
                State::Granted
            );
            assert_eq!(status.grant_state(&grant, "different"), State::Pending);
        }
        assert_eq!(
            status.can_connect(&connect),
            name == "connect-approved-unbound",
            "{name}"
        );
        assert_eq!(
            status.item(&connect).is_some_and(|item| item.bound),
            matches!(
                name,
                "partial"
                    | "all-granted"
                    | "connect-bound"
                    | "connect-bound-key-unavailable"
                    | "connect-bound-key-removed"
                    | "connect-same-provider-distinct-refs"
            ),
            "{name}"
        );
        if name == "connect-same-provider-distinct-refs" {
            assert_eq!(status.state(&other_connect), State::Pending);
            assert!(status.can_connect(&other_connect));
        }
    }
    assert_eq!(cases.len(), 13);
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
        Err(WireError::Refused { code, .. }) if code == UNSUPPORTED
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

#[test]
fn flow_install_status_only_unbound_pending_connections_can_take_keys() {
    let reply = json!({"items":[
        {"kind":"connect","name":"first","state":"pending","bound":true},
        {"kind":"connect","name":"second","state":"pending","bound":false},
        {"kind":"connect","name":"third","state":"pending"},
        {"kind":"connect","name":"unanswered","state":"pending","request_id":"synthetic-request"},
        {"kind":"connect","name":"active","state":"granted"},
        {"kind":"connect","name":"closed","state":"ended"},
        {"kind":"grant","name":"second","state":"pending"},
        {"kind":"credential","name":"third","state":"pending"}
    ]});
    let status = decode(reply).unwrap();
    let status: Status = serde_json::from_value(serde_json::to_value(status).unwrap()).unwrap();
    for (kind, name, state, can_connect) in [
        (Kind::Connect, "first", State::Pending, false),
        (Kind::Connect, "second", State::Pending, true),
        (Kind::Connect, "third", State::Pending, true),
        (Kind::Connect, "unanswered", State::Pending, false),
        (Kind::Connect, "active", State::Granted, false),
        (Kind::Connect, "closed", State::Ended, false),
        (Kind::Connect, "missing", State::Ended, false),
        (Kind::Grant, "second", State::Pending, false),
        (Kind::Credential, "third", State::Pending, false),
    ] {
        let key = Key {
            kind,
            name: name.into(),
        };
        assert_eq!(status.state(&key), state, "{key:?}");
        assert_eq!(status.can_connect(&key), can_connect, "{key:?}");
    }
    assert!(
        decode(json!({"items":[{"kind":"connect","name":"key","state":"pending","bound":"true"}]}))
            .is_err()
    );
}
