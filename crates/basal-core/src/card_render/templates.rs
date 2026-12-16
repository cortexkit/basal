use super::RenderError;
use serde_json::Value;

use super::Fact;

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
            format!("Parameter {name}"),
            super::fact_text::parameter(declaration),
        );
    }
    for (key, label) in [
        ("max_per_agent", "Instances per agent"),
        ("max_live", "Live instances"),
        ("max_lifetime", "Instance lifetime"),
    ] {
        if let Some(value) = template.get(key) {
            row(label.into(), super::fact_text::template_limit(value));
        } else if key != "max_live" {
            return Err(invalid(&format!("template.{key}")));
        }
    }
    for (pointer, narrowing) in [
        ("/fs/read", "file reads to one canonical path"),
        ("/fs/write", "file writes to one canonical path"),
        ("/git/read", "repository reads to one canonical repository"),
    ] {
        if let Some(values) = manifest.pointer(pointer).and_then(Value::as_array) {
            for value in values {
                if let Some(name) = placeholder(value) {
                    row(
                        "Set per instance".into(),
                        format!("{name} limits {narrowing}"),
                    );
                }
            }
        }
    }
    if let Some(fetches) = manifest.pointer("/net/fetch").and_then(Value::as_array) {
        for fetch in fetches {
            if let Some(name) = fetch.get("host").and_then(placeholder) {
                row(
                    "Set per instance".into(),
                    format!(
                        "{name} limits web fetches to the URL's host only, not the individual URL"
                    ),
                );
            }
        }
    }
    for (key, meaning) in [
        ("interval", "sets how often it runs"),
        ("at", "sets the one-shot fire time"),
        (
            "cron",
            "sets the time and days it runs, at most once an hour",
        ),
        ("tz", "sets the time zone"),
    ] {
        if let Some(name) = manifest
            .pointer(&format!("/trigger/schedule/{key}"))
            .and_then(placeholder)
        {
            row("Set per instance".into(), format!("{name} {meaning}"));
        }
    }
    Ok(())
}

fn placeholder(value: &Value) -> Option<&str> {
    value.as_str()?.strip_prefix("$params.")
}
