use super::*;
use crate::transport::WireError;
use std::{collections::VecDeque, time::Duration};

const BUDGET: Duration = Duration::from_secs(30);

struct Registry(Mutex<VecDeque<Value>>);

impl Transport for Registry {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected catalog read")
    }

    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unbounded read")
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool call")
    }

    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!((module, op), ("entorhinal", "agent.fleet_identity"));
        assert_eq!(params, json!({}));
        assert!(timeout > Duration::ZERO && timeout <= BUDGET);
        Ok(self.0.lock().unwrap().pop_front().expect("extra read"))
    }
}

fn head() -> Value {
    json!({"agentId":"owner", "workspace":{"id":"space"}, "role":"head", "project":{"id":"p"}})
}

#[test]
fn one_workspace_read_per_review_and_a_fresh_one_on_submission() {
    let registry = Registry(Mutex::new(VecDeque::from([
        json!({"agents":[head()]}),
        json!({"agents":[]}),
    ])));
    let review = ReviewWorkspaces::new(&registry, Instant::now() + BUDGET);
    assert_eq!(registry.0.lock().unwrap().len(), 2);
    assert_eq!(
        review.verify("owner", "space"),
        WorkspaceCheck::Verified {
            project: "p".into()
        }
    );
    for (who, space) in [("owner", "other"), ("missing", "space")] {
        assert!(matches!(
            review.verify(who, space),
            WorkspaceCheck::Refused(_)
        ));
    }
    assert_eq!(registry.0.lock().unwrap().len(), 1);
    let submit = ReviewWorkspaces::new(&registry, Instant::now() + BUDGET);
    assert!(matches!(
        submit.verify("owner", "space"),
        WorkspaceCheck::Refused(_)
    ));
    assert!(registry.0.lock().unwrap().is_empty());
}

#[test]
fn expired_or_unreadable_evidence_cannot_confirm_a_workspace() {
    let registry = Registry(Mutex::new(VecDeque::from([
        json!({"agents":null}),
        json!({"agents":[head(), head()]}),
    ])));
    let expired = ReviewWorkspaces::new(&registry, Instant::now());
    assert!(matches!(
        expired.verify("owner", "space"),
        WorkspaceCheck::Unavailable(_)
    ));
    let invalid = ReviewWorkspaces::new(&registry, Instant::now() + BUDGET);
    for name in ["owner", "other"] {
        assert!(matches!(
            invalid.verify(name, "space"),
            WorkspaceCheck::Unavailable(_)
        ));
    }
    let duplicate = ReviewWorkspaces::new(&registry, Instant::now() + BUDGET);
    assert!(matches!(
        duplicate.verify("owner", "space"),
        WorkspaceCheck::Refused(_)
    ));
    assert!(registry.0.lock().unwrap().is_empty());
}
