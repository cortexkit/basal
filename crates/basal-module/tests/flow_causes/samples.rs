use std::{collections::BTreeMap, path::PathBuf};

use cortexkit_causes::{CauseList, Causes};
use serde_json::Value;

use crate::phone_vector_rows::{strip_new_phone_fields, strip_new_phone_fields_in_all};

pub(crate) fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/flows-causes-v1-pretag")
}

pub(crate) fn pin(name: &str, value: &impl serde::Serialize) {
    let path = dir().join(name);
    let mut value = serde_json::to_value(value).unwrap();
    strip_new_phone_fields_in_all(&mut value);
    let encoded = serde_json::to_string_pretty(&value).unwrap() + "\n";
    if std::env::var_os("BASAL_CAPTURE_FLOW_CAUSES").is_some() {
        std::fs::write(&path, &encoded).unwrap();
    }
    let expected = std::fs::read_to_string(&path).unwrap();
    assert_eq!(encoded, expected, "whole answer changed: {name}");
}

fn strip(object: &mut Value) -> bool {
    let Some(wire) = object.get("causes") else {
        return false;
    };
    let list = CauseList::parse(include_bytes!("../../causes-basal.json")).unwrap();
    let causes = Causes::from_object(object).expect("nonempty list of causes");
    causes.check().unwrap();
    assert_eq!(causes.len(), wire.as_array().unwrap().len());
    for (cause, entry) in causes.as_slice().iter().zip(wire.as_array().unwrap()) {
        list.allows(cause).unwrap();
        assert_eq!(&cause.to_json_value(), entry);
    }
    object.as_object_mut().unwrap().remove("causes");
    true
}

fn strip_row(row: &mut Value) {
    strip(row);
    for field in ["disabled", "last_run"] {
        if let Some(value) = row.get_mut(field) {
            strip(value);
        }
    }
}

pub(crate) fn legacy_overview(overview: &mut Value) {
    if let Some(flows) = overview.get_mut("flows").and_then(Value::as_array_mut) {
        flows.iter_mut().for_each(strip_row);
    }
}

pub(crate) fn legacy_details(details: &mut Value) {
    strip_row(details);
    if let Some(runs) = details.get_mut("runs").and_then(Value::as_array_mut) {
        runs.iter_mut().for_each(|run| {
            strip(run);
        });
    }
}

pub(crate) fn legacy_error(error: &mut Value) {
    if let Some(detail) = error.get_mut("detail")
        && strip(detail)
        && detail.as_object().unwrap().is_empty()
    {
        error.as_object_mut().unwrap().remove("detail");
    }
}

/// A bare answer in the phone fixtures: overview, detail, error, or an
/// unchanged answer from another operation.
pub(crate) fn legacy_phone(answer: &mut Value) {
    if let Some(error) = answer.get_mut("error") {
        legacy_error(error);
    } else if answer.get("flows").is_some() {
        legacy_overview(answer);
    } else if answer.get("runs").is_some() {
        legacy_details(answer);
    }
}

pub(crate) fn pin_phone_changes<K: Clone + Ord + serde::Serialize>(
    name: &str,
    answers: &mut BTreeMap<K, Value>,
) {
    let changed = answers
        .iter_mut()
        .filter_map(|(name, answer)| {
            strip_new_phone_fields(answer);
            let raw = answer.clone();
            legacy_phone(answer);
            (raw != *answer).then(|| (name.clone(), raw))
        })
        .collect::<BTreeMap<_, _>>();
    pin(name, &changed);
}

pub(crate) fn legacy_catalog_exchanges(exchanges: &mut BTreeMap<String, String>, sample: &str) {
    let mut changed = BTreeMap::new();
    for (name, exchange) in exchanges {
        let mut raw: Value = serde_json::from_str(exchange).unwrap();
        let method = raw["request"]["method"].as_str().unwrap_or_default();
        if !matches!(method, "flow.overview" | "flow.details") {
            continue;
        }
        strip_new_phone_fields(&mut raw["response"]["result"]);
        let mut legacy = raw.clone();
        match raw["request"]["method"].as_str() {
            Some("flow.overview") => legacy_overview(&mut legacy["response"]["result"]),
            Some("flow.details") => legacy_details(&mut legacy["response"]["result"]),
            _ => continue,
        }
        if raw != legacy {
            changed.insert(name.clone(), raw);
        }
        *exchange = serde_json::to_string_pretty(&legacy).unwrap() + "\n";
    }
    pin(sample, &changed);
}
