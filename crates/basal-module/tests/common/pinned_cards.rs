//! Comparison of today's filings with pinned install-card samples that still
//! carry `flow_install.token_usage`.

use serde_json::Value;

/// Apps pin tagged samples, and Basal resends an open card exactly as it was
/// filed, so samples captured while `flow_install.token_usage` was still sent
/// keep their bytes. New filings omit that member. This checks that `current`
/// omits it, removes it from `pinned`, and returns both so comparing them
/// proves nothing else on the card changed.
/// `flow_install_pointer` locates `flow_install` in both values.
pub fn without_token_usage(
    mut pinned: Value,
    current: Value,
    flow_install_pointer: &str,
) -> (Value, Value) {
    let current_flow = current
        .pointer(flow_install_pointer)
        .unwrap_or_else(|| panic!("current filing has no {flow_install_pointer}"));
    assert!(
        current_flow.get("token_usage").is_none(),
        "current filing still carries flow_install.token_usage"
    );
    let removed = pinned
        .pointer_mut(flow_install_pointer)
        .and_then(Value::as_object_mut)
        .and_then(|flow_install| flow_install.remove("token_usage"));
    assert!(
        removed.is_some(),
        "pinned sample at {flow_install_pointer} carries no token_usage"
    );
    (pinned, current)
}
