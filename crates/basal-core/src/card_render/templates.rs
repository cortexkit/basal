use super::RenderError;
use serde_json::Value;

use super::Fact;

/// Labels what a setting decides for each copy. A schedule's settings get no such
/// row, because the Runs row says that each Fonso sets them.
const SET_PER_COPY: &str = "Set for each copy";

/// Render the approved script's manifest bytes, whose hash the install card
/// verifies. Basal's separate summary fields are not evidence of the bounds
/// the operator is approving.
pub(super) fn append_facts(manifest: &Value, facts: &mut Vec<Fact>) -> Result<(), RenderError> {
    let Some(params) = manifest.get("params") else {
        return Ok(());
    };
    let invalid =
        |field: &str| RenderError::new("template_bound_invalid", format!("invalid {field}"));
    let params = params.as_object().ok_or_else(|| invalid("params"))?;
    let template = manifest
        .get("template")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("template"))?;
    let mut row = |label: String, value: String| facts.push(Fact { label, value });
    for (name, declaration) in params {
        row(
            format!("Setting: {name}"),
            super::fact_text::parameter(declaration),
        );
    }
    for (key, label) in [
        ("max_per_agent", "Copies per Fonso"),
        ("max_live", "Copies on this computer"),
        ("max_lifetime", "How long a copy lives"),
    ] {
        if let Some(value) = template.get(key) {
            row(label.into(), super::fact_text::template_limit(value));
        } else if key != "max_live" {
            return Err(invalid(&format!("template.{key}")));
        }
    }
    for (pointer, meaning) in [
        ("/fs/read", "is the one file it may read"),
        ("/fs/write", "is the one file it may write"),
        ("/git/read", "is the one Git repository it may read"),
    ] {
        if let Some(values) = manifest.pointer(pointer).and_then(Value::as_array) {
            for value in values {
                if let Some(name) = placeholder(value) {
                    row(SET_PER_COPY.into(), format!("{name} {meaning}"));
                }
            }
        }
    }
    if let Some(fetches) = manifest.pointer("/net/fetch").and_then(Value::as_array) {
        for fetch in fetches {
            if let Some(name) = fetch.get("host").and_then(placeholder) {
                row(
                    SET_PER_COPY.into(),
                    format!("{name} names the website it may load from, any page there"),
                );
            }
        }
    }
    Ok(())
}

fn placeholder(value: &Value) -> Option<&str> {
    value.as_str()?.strip_prefix("$params.")
}
