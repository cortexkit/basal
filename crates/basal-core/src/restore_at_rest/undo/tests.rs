use serde_json::{Value, json};

use super::{transaction::validate_handoff, *};

fn record() -> Value {
    json!({
        "source": {"kind": "local_job", "seq": 1},
        "flow_id": "example",
        "install_id": "install-one",
        "scope": {"kind": "one_version", "version": 2},
        "version": 2,
        "catalog": false,
        "retirement": true,
        "disposition": "confirmed",
    })
}

fn effects(removals: Vec<Value>) -> Value {
    json!({
        "version": 1,
        "run_id": "restore",
        "restored_at_ms": 10,
        "undone_at_ms": 20,
        "replacement_use": "used",
        "removals": removals,
    })
}

#[test]
fn undo_effects_never_started_validates_binding_and_clock_range() {
    let captured = UndoEffects::never_started("restore", 10, 9).unwrap();
    let value = captured.effects;
    assert_eq!(value.run_id(), "restore");
    assert_eq!(value.restored_at_ms(), 10);
    assert_eq!(value.undone_at_ms(), 9);
    assert_eq!(value.replacement_use(), ReplacementUse::Unused);
    assert!(value.removals().is_empty());
    assert_eq!(captured.digest, value.digest());
    assert_eq!(
        crate::ids::hex(&captured.digest),
        "a06eab8f6b6e9a27d09e6197721a76cad25458b567b493a7ae9d425e31b12713"
    );
    assert!(UndoEffects::never_started("", 10, 9).is_err());
    assert!(UndoEffects::never_started("restore", -1, 9).is_err());
    assert!(UndoEffects::never_started("restore", 10, -1).is_err());
    assert!(UndoEffects::never_started("restore", 10, i64::MAX).is_err());
}

fn handoff(digest: UndoEffectsDigest) -> ApplyInputs<'static> {
    ApplyInputs {
        exchange_id: "exchange-1",
        run_id: "restore",
        restored_at_ms: 10,
        undone_at_ms: 20,
        effects_digest: digest,
    }
}

#[test]
fn handoff_rejects_empty_exchange_id_and_mismatched_binding() {
    let captured = UndoEffects::never_started("restore", 10, 20).unwrap();
    let inputs = handoff(captured.digest);
    validate_handoff(inputs, &captured.effects).unwrap();
    assert!(matches!(
        validate_handoff(ApplyInputs { exchange_id: "", ..inputs }, &captured.effects),
        Err(CoreError::Invalid(reason)) if reason.contains("exchange id is empty")
    ));
    for wrong in [
        ApplyInputs {
            run_id: "other-run",
            ..inputs
        },
        ApplyInputs {
            restored_at_ms: 11,
            ..inputs
        },
        ApplyInputs {
            undone_at_ms: 9,
            ..inputs
        },
    ] {
        assert!(matches!(
            validate_handoff(wrong, &captured.effects),
            Err(CoreError::Invalid(reason)) if reason.contains("binding does not match")
        ));
    }
}

#[test]
fn handoff_accepts_matching_reverse_window_but_not_invalid_times() {
    let captured = UndoEffects::never_started("restore", 10, 9).unwrap();
    let inputs = ApplyInputs {
        undone_at_ms: 9,
        ..handoff(captured.digest)
    };
    validate_handoff(inputs, &captured.effects).unwrap();

    for time in [-1, i64::MAX] {
        for (restored_at_ms, undone_at_ms) in [(time, 9), (10, time)] {
            let mut effects = captured.effects.clone();
            effects.restored_at_ms = restored_at_ms;
            effects.undone_at_ms = undone_at_ms;
            let invalid = ApplyInputs {
                restored_at_ms,
                undone_at_ms,
                effects_digest: effects.digest(),
                ..inputs
            };
            assert!(matches!(
                validate_handoff(invalid, &effects),
                Err(CoreError::Invalid(reason)) if reason.contains("outside the scheduler's range")
            ));
        }
    }
}

#[test]
fn handoff_revalidates_typed_removals_even_if_the_digest_matches() {
    let valid: UndoEffects = serde_json::from_value(effects(vec![record()])).unwrap();
    let mut mismatched = valid.clone();
    mismatched.removals[0].scope = RemovalScope::OneVersion {
        version: std::num::NonZeroU32::new(3).unwrap(),
    };
    let mut conflicting = valid;
    let mut duplicate = conflicting.removals[0].clone();
    duplicate.disposition = RemovalDisposition::DefiniteFailure;
    conflicting.removals.push(duplicate);

    for (effects, expected) in [
        (mismatched, "selector does not match"),
        (conflicting, "duplicate"),
    ] {
        assert!(matches!(
            validate_handoff(handoff(effects.digest()), &effects),
            Err(CoreError::Invalid(reason)) if reason.contains(expected)
        ));
    }
}

#[test]
fn undo_effects_all_versions_round_trip_and_nested_denial_never_becomes_a_job() {
    let mut transferred_denial = record();
    transferred_denial["source"] =
        json!({"kind":"transferred", "exchange_id":"prior", "position":0});
    transferred_denial["scope"] = json!({"kind":"all_versions"});
    transferred_denial["disposition"] = json!("denial_only");
    let value: UndoEffects =
        serde_json::from_value(effects(vec![record(), transferred_denial])).unwrap();
    assert_eq!(value.removals()[1].scope, RemovalScope::AllVersions {});
    assert_eq!(
        value.removals()[1].disposition,
        RemovalDisposition::DenialOnly
    );
    let encoded = value.canonical_json();
    assert_eq!(
        std::str::from_utf8(&encoded).unwrap(),
        concat!(
            r#"{"version":1,"run_id":"restore","restored_at_ms":10,"undone_at_ms":20,"replacement_use":"used","removals":["#,
            r#"{"source":{"kind":"local_job","seq":1},"flow_id":"example","install_id":"install-one","scope":{"kind":"one_version","version":2},"version":2,"catalog":false,"retirement":true,"disposition":"confirmed"},"#,
            r#"{"source":{"kind":"transferred","exchange_id":"prior","position":0},"flow_id":"example","install_id":"install-one","scope":{"kind":"all_versions"},"version":2,"catalog":false,"retirement":true,"disposition":"denial_only"}]}"#,
        )
    );
    let round_trip: UndoEffects = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(round_trip, value);
    assert_eq!(round_trip.digest(), value.digest());
    let unused: UndoEffects = serde_json::from_value({
        let mut edited = serde_json::to_value(&value).unwrap();
        edited["replacement_use"] = json!("unused");
        edited
    })
    .unwrap();
    assert_ne!(unused.digest(), value.digest());
}

#[test]
fn undo_effects_requires_explicit_positive_matching_selector() {
    let mut missing = record();
    missing.as_object_mut().unwrap().remove("scope");
    assert!(serde_json::from_value::<UndoEffects>(effects(vec![missing])).is_err());
    for selector in [
        json!({"kind":"one_version"}),
        json!({"kind":"one_version", "version":0}),
        json!({"kind":"one_version", "version":3}),
        json!({"kind":"all_versions", "version":2}),
        json!({"kind":"future_scope"}),
        Value::Null,
    ] {
        let mut r = record();
        r["scope"] = selector.clone();
        assert!(
            serde_json::from_value::<UndoEffects>(effects(vec![r])).is_err(),
            "accepted selector {selector}"
        );
    }
}

#[test]
fn undo_effects_refuses_duplicate_identities_but_allows_independent_jobs() {
    let mut conflict = record();
    conflict["disposition"] = json!("definite_failure");
    conflict["install_id"] = json!("other");
    assert!(serde_json::from_value::<UndoEffects>(effects(vec![record(), conflict])).is_err());
    assert!(serde_json::from_value::<UndoEffects>(effects(vec![record(), record()])).is_err());

    let mut second = record();
    second["source"]["seq"] = json!(2);
    assert!(
        serde_json::from_value::<UndoEffects>(effects(vec![second.clone(), record()])).is_err()
    );
    assert!(serde_json::from_value::<UndoEffects>(effects(vec![record(), second])).is_ok());
}

#[test]
fn undo_effects_rejects_non_object_and_unknown_or_repeated_fields() {
    let mut unknown_version = effects(vec![]);
    unknown_version["version"] = json!(2);
    let mut extra = record();
    extra["request"] = json!({});
    for value in [
        unknown_version,
        effects(vec![extra]),
        json!([1, "restore", 10, 20, "unused", []]),
        effects(vec![
            json!([{"kind":"local_job","seq":1}, "example", "install-one",
            {"kind":"one_version","version":2}, 2, false, true, "confirmed"]),
        ]),
    ] {
        assert!(
            serde_json::from_value::<UndoEffects>(value.clone()).is_err(),
            "accepted {value}"
        );
    }
    assert!(serde_json::from_str::<UndoEffects>(
        r#"{"version": 1, "version": 1, "run_id": "restore", "restored_at_ms": 10, "undone_at_ms": 20, "replacement_use": "used", "removals": []}"#
    ).is_err());
}
