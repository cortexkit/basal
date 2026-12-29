use super::*;
use crate::transport::WireError;
use std::{sync::Mutex, time::Duration};

const HERE: &str = "agent_0000000000000040";
const AWAY: &str = "agent_0000000000000041";
const GONE: &str = "agent_ffffffffffffffff";

struct Registry {
    calls: Mutex<Vec<(&'static str, Value)>>,
    reply: Option<Value>,
    sharing: Option<Value>,
}

impl Transport for Registry {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected catalog read")
    }
    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unbounded read")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("tool call")
    }
    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!(module, "entorhinal");
        assert!(!timeout.is_zero());
        let mut calls = self.calls.lock().unwrap();
        match op {
            "agent.where_many" => {
                assert!((1..=64).contains(&params["agentIds"].as_array().unwrap().len()));
                calls.push(("where", params));
                self.reply
                    .clone()
                    .ok_or_else(|| WireError::NeverSent("unavailable".into()))
            }
            "identity_log.status" => {
                assert_eq!(params, json!({}));
                calls.push(("status", params));
                self.sharing
                    .clone()
                    .ok_or_else(|| WireError::NeverSent("unavailable".into()))
            }
            _ => panic!("unexpected op {op}"),
        }
    }
}

fn end() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

#[test]
fn mixed_hub_reply_includes_only_the_current_local_claim() {
    let registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: Some(json!({"agents":[
            {"agent_id":HERE,"cut_id":null,"epoch":1,"holder":"fedcba9876543210fedcba9876543210","holder_box":"fedcba9876543210fedcba9876543210","holder_name":null,"known":true,"read_at_ms":700,"stale":false,"status":"held_here"},
            {"agent_id":AWAY,"cut_id":null,"epoch":1,"holder":"0123456789abcdef0123456789abcdef","holder_box":"0123456789abcdef0123456789abcdef","holder_name":"Workshop machine","known":true,"read_at_ms":700,"stale":false,"status":"held_elsewhere"}
        ]})),
    };
    let homes = confirmed_here(&registry, [GONE, HERE, AWAY, HERE].into_iter(), end());
    assert_eq!(homes, BTreeMap::from([(HERE.to_owned(), 1)]));
    assert_eq!(
        locations(&registry, [GONE, HERE, AWAY, HERE].into_iter(), end()),
        BTreeMap::from([
            (HERE.to_owned(), Location::Here(1)),
            (AWAY.to_owned(), Location::Elsewhere(1)),
        ])
    );
    assert_eq!(
        *registry.calls.lock().unwrap(),
        [
            ("where", json!({"agentIds":[HERE,AWAY,GONE]})),
            ("where", json!({"agentIds":[HERE,AWAY,GONE]})),
        ]
    );
}

#[test]
fn malformed_cached_and_unverified_claims_never_count() {
    let good = json!({"agent_id":HERE,"known":true,"epoch":7,"stale":false,"status":"held_here"});
    for (field, bad) in [
        ("known", json!(false)),
        ("stale", json!(true)),
        ("status", json!("archived")),
        ("epoch", json!(0)),
        ("agent_id", json!(GONE)),
    ] {
        let mut row = good.clone();
        row[field] = bad;
        assert!(
            decode_locations(&[HERE], &json!({"agents":[row]}))
                .unwrap_or_default()
                .is_empty()
        );
        row.as_object_mut().unwrap().remove(field);
        assert!(
            decode_locations(&[HERE], &json!({"agents":[row]}))
                .unwrap_or_default()
                .is_empty()
        );
    }
    assert!(decode_locations(&[HERE], &json!({"agents":[good,good]})).is_none());
    assert!(decode_locations(&[HERE], &json!({"agents":{}})).is_none());
}

#[test]
fn replacement_fence_and_archive_provide_locations_but_not_home_claims() {
    let registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: Some(json!({"agents":[
            {"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":4,"holder":null,"holder_box":null},
            {"agent_id":GONE,"known":true,"stale":false,"status":"archived","archive_id":"archive-example"}
        ]})),
    };
    assert_eq!(
        locations(&registry, [AWAY, GONE].into_iter(), end()),
        BTreeMap::from([
            (AWAY.to_owned(), Location::Elsewhere(4)),
            (
                GONE.to_owned(),
                Location::Archived("archive-example".into())
            ),
        ])
    );
    assert!(confirmed_here(&registry, [AWAY, GONE].into_iter(), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 2);
}

#[test]
fn stale_unknown_and_malformed_rows_never_prove_a_move() {
    let away =
        json!({"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":3});
    let archived = json!({"agent_id":GONE,"known":true,"stale":false,"status":"archived","archive_id":"archive-example"});
    for (good, bad_fields) in [
        (
            away,
            vec![
                ("known", json!(false)),
                ("known", json!("true")),
                ("stale", json!(true)),
                ("stale", json!("false")),
                ("status", json!("unknown")),
                ("epoch", json!(0)),
                ("epoch", json!(-1)),
                ("epoch", json!("3")),
            ],
        ),
        (
            archived,
            vec![
                ("known", json!(false)),
                ("stale", json!(true)),
                ("archive_id", json!("")),
                ("archive_id", json!(7)),
            ],
        ),
    ] {
        let id = good["agent_id"].as_str().unwrap();
        for (field, bad) in bad_fields {
            let mut row = good.clone();
            row[field] = bad;
            assert!(
                decode_locations(&[id], &json!({"agents":[row]}))
                    .unwrap()
                    .is_empty()
            );
            row.as_object_mut().unwrap().remove(field);
            assert!(
                decode_locations(&[id], &json!({"agents":[row]}))
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn malformed_batch_discards_even_valid_move_evidence() {
    let good =
        json!({"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":3});
    for invalid in [
        json!({"agent_id":AWAY,"known":false}),
        json!({"agent_id":GONE}),
        json!({"agent_id":7}),
        json!({}),
    ] {
        let registry = Registry {
            calls: Mutex::default(),
            sharing: None,
            reply: Some(json!({"agents":[good,invalid]})),
        };
        assert!(locations(&registry, [AWAY].into_iter(), end()).is_empty());
        assert_eq!(registry.calls.lock().unwrap().len(), 1);
    }
}

#[test]
fn disconnected_reads_do_not_prove_a_location() {
    let registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: None,
    };
    assert!(locations(&registry, [HERE, AWAY, GONE].into_iter(), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 1);
    assert!(matches!(
        registry.open_residence_watch(),
        Err(WireError::NeverSent(_))
    ));
}

#[test]
fn an_unclaimed_fonso_needs_a_separate_standalone_confirmation() {
    let mut registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: Some(
            json!({"agents":[{"agent_id":HERE,"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false}]}),
        ),
    };
    for state in [
        None,
        Some(json!({})),
        Some(json!({"state":"enabled"})),
        Some(json!({"state":"disabled"})),
    ] {
        let disabled = state.as_ref().is_some_and(|s| s["state"] == "disabled");
        registry.sharing = state;
        let homes = confirmed_here(&registry, [HERE].into_iter(), end());
        assert_eq!(homes.get(HERE), disabled.then_some(&0));
        let locations = locations(&registry, [HERE].into_iter(), end());
        assert_eq!(locations.get(HERE), disabled.then_some(&Location::Here(0)));
    }
    registry.reply.as_mut().unwrap()["agents"][0]["stale"] = json!(true);
    assert!(confirmed_here(&registry, [HERE].into_iter(), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 17);
}

#[test]
fn bounded_batches_do_not_start_when_the_deadline_passed() {
    let registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: Some(json!({"agents":[]})),
    };
    let ids = (0..129)
        .map(|id| format!("agent_{id:016x}"))
        .collect::<Vec<_>>();
    assert!(confirmed_here(&registry, ids.iter().map(String::as_str), Instant::now()).is_empty());
    assert!(registry.calls.lock().unwrap().is_empty());
    assert!(confirmed_here(&registry, ids.iter().map(String::as_str), end()).is_empty());
    let calls = registry.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    for (call, batch) in calls.iter().zip(ids.chunks(64)) {
        assert_eq!(*call, ("where", json!({"agentIds":batch})));
    }
}
