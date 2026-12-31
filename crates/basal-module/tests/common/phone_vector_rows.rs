use serde_json::Value;

/// Compare a live phone reply with a recording from before the additive row
/// fields. Keep nested manifests, names, provenance and run history intact.
pub(crate) fn strip_new_phone_fields(reply: &mut Value) {
    fn strip_row(row: &mut Value) {
        if let Some(fields) = row.as_object_mut() {
            for name in ["kind", "summary", "next_run_at_ms"] {
                fields.remove(name);
            }
        }
    }

    if let Some(rows) = reply.get_mut("flows").and_then(Value::as_array_mut) {
        rows.iter_mut().for_each(strip_row);
    }
    if let Some(rows) = reply.get_mut("templates").and_then(Value::as_array_mut) {
        for fields in rows.iter_mut().filter_map(Value::as_object_mut) {
            fields.remove("summary");
        }
    }
    if reply.get("flow_id").is_some() && reply.get("allowed_actions").is_some() {
        strip_row(reply);
    }
}

/// The same for a recording that holds several replies under names of its own.
pub(crate) fn strip_new_phone_fields_in_all(recording: &mut Value) {
    strip_new_phone_fields(recording);
    match recording {
        Value::Object(fields) => fields.values_mut().for_each(strip_new_phone_fields_in_all),
        Value::Array(items) => items.iter_mut().for_each(strip_new_phone_fields_in_all),
        _ => (),
    }
}
