use super::*;
use crate::transport::WireError;
use std::{sync::Mutex, time::Duration};

const HERE: &str = "agent_0000000000000040";
const AWAY: &str = "agent_0000000000000041";
const GONE: &str = "agent_ffffffffffffffff";

struct Registry {
    calls: Mutex<Vec<(&'static str, Value)>>,
    reply: Value,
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
                Ok(self.reply.clone())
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
        reply: json!({"agents":[
            {"agent_id":HERE,"cut_id":null,"epoch":1,"holder":"fedcba9876543210fedcba9876543210","holder_box":"fedcba9876543210fedcba9876543210","holder_name":null,"known":true,"read_at_ms":700,"stale":false,"status":"held_here"},
            {"agent_id":AWAY,"cut_id":null,"epoch":1,"holder":"0123456789abcdef0123456789abcdef","holder_box":"0123456789abcdef0123456789abcdef","holder_name":"Workshop machine","known":true,"read_at_ms":700,"stale":false,"status":"held_elsewhere"}
        ]}),
    };
    let homes = confirmed_here(&registry, [GONE, HERE, AWAY, HERE].into_iter(), end());
    assert_eq!(homes, BTreeMap::from([(HERE.to_owned(), 1)]));
    assert_eq!(
        *registry.calls.lock().unwrap(),
        [("where", json!({"agentIds":[HERE,AWAY,GONE]}))]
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
            claims(&[HERE], &json!({"agents":[row]}))
                .unwrap_or_default()
                .is_empty()
        );
        row.as_object_mut().unwrap().remove(field);
        assert!(
            claims(&[HERE], &json!({"agents":[row]}))
                .unwrap_or_default()
                .is_empty()
        );
    }
    assert!(claims(&[HERE], &json!({"agents":[good,good]})).is_none());
    assert!(claims(&[HERE], &json!({"agents":{}})).is_none());
}

#[test]
fn an_unclaimed_fonso_needs_a_separate_standalone_confirmation() {
    let mut registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: json!({"agents":[{"agent_id":HERE,"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false}]}),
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
    }
    registry.reply["agents"][0]["stale"] = json!(true);
    assert!(confirmed_here(&registry, [HERE].into_iter(), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 9);
}

#[test]
fn bounded_batches_do_not_start_when_the_deadline_passed() {
    let registry = Registry {
        calls: Mutex::default(),
        sharing: None,
        reply: json!({"agents":[]}),
    };
    let ids = (0..129)
        .map(|id| format!("agent_{id:016x}"))
        .collect::<Vec<_>>();
    assert!(confirmed_here(&registry, ids.iter().map(String::as_str), Instant::now()).is_empty());
    assert!(registry.calls.lock().unwrap().is_empty());
    assert!(confirmed_here(&registry, ids.iter().map(String::as_str), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 3);
}
