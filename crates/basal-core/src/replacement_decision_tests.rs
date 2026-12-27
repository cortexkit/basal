use super::*;
use serde_json::{Value, json};

fn decision(reply: &Value) -> Option<ReplacementDecision> {
    ReplacementDecision::from_registration(
        reply["machine_id"].as_str(),
        reply
            .get("counts_again_ms")
            .map(|value| value.as_u64().unwrap()),
    )
    .unwrap()
}

#[test]
fn only_a_new_decision_after_replacement_requires_a_pause() {
    use sha2::{Digest, Sha256};
    let control = include_str!("../../../test-vectors/machine-copy-v1/control.json");
    assert_eq!(
        format!("{:x}  control.json\n", Sha256::digest(control.as_bytes())),
        include_str!("../../../test-vectors/machine-copy-v1/SHA256SUMS")
    );
    let samples: Value = serde_json::from_str(control).unwrap();
    let copy = &samples["ok"]["response"];
    assert_eq!(copy["counts_since_ms"], 1_798_391_000_000_u64);
    assert!(decision(copy).is_none());

    let registration = &samples["server-describe"]["response"];
    let first = decision(registration).unwrap();
    assert_eq!(first.counts_again_ms, 1_798_391_000_001);
    assert!(first.needs_pause(None));
    let receipt = serde_json::from_slice(&serde_json::to_vec(&first).unwrap()).unwrap();
    assert!(!first.needs_pause(Some(&receipt)));

    // This program could have been stopped through both decisions.
    let mut later_copy = registration.clone();
    later_copy["counts_since_ms"] = json!(first.counts_again_ms + 100);
    let after_copy = decision(&later_copy).unwrap();
    assert!(after_copy.needs_pause(None));
    assert!(!after_copy.needs_pause(Some(&receipt)));

    later_copy["counts_again_ms"] = later_copy["counts_since_ms"].clone();
    let second = decision(&later_copy).unwrap();
    assert!(second.needs_pause(Some(&receipt)));
    assert!(!first.needs_pause(Some(&second)));
    later_copy["machine_id"] = json!("fedcba9876543210fedcba9876543210");
    let other = decision(&later_copy).unwrap();
    assert!(first.needs_pause(Some(&other)));
}

#[test]
fn a_missing_decision_is_not_a_decision_without_an_owner() {
    assert!(
        ReplacementDecision::from_registration(None, None)
            .unwrap()
            .is_none()
    );
    for bad in [None, Some(""), Some(" ")] {
        assert!(ReplacementDecision::from_registration(bad, Some(1)).is_err());
        assert!(
            serde_json::from_value::<ReplacementDecision>(
                json!({"machine_id":bad,"counts_again_ms":1})
            )
            .is_err()
        );
    }
    for bad in [json!(-1), Value::Null, json!("1")] {
        assert!(
            serde_json::from_value::<ReplacementDecision>(
                json!({"machine_id":"a","counts_again_ms":bad})
            )
            .is_err()
        );
    }
}
