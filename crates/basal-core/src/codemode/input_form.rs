//! Explain a rejected call using the validator's existing branch errors. This
//! never decides whether to accept a call or compiles a second schema.

use jsonschema::ValidationError;
use jsonschema::error::{TypeKind, ValidationErrorKind};
use serde_json::{Value, json};

use super::{INPUT_ERRORS, InputSchema, diagnostic_text, input_error};

pub(super) struct Form {
    pub selector: String,
    pub properties: Vec<String>,
    pub required: Vec<String>,
}

pub(super) fn select(
    schema: &InputSchema,
    input: &Value,
    error: &ValidationError<'_>,
) -> Option<(Form, Vec<Value>)> {
    let (path, context) = match error.kind() {
        ValidationErrorKind::AnyOf { context } => ("/anyOf", context),
        ValidationErrorKind::OneOfNotValid { context } => ("/oneOf", context),
        _ => return None,
    };
    if error.schema_path().as_str() != path {
        return None;
    }
    let forms = schema.source.pointer(path)?.as_array()?;
    if forms.len() != context.len() {
        return None;
    }
    // A form can accept several values, such as both "create" and "append".
    // Use a selector only if every form constrains it and just one matches.
    let (index, selector) = forms
        .first()?
        .get("properties")?
        .as_object()?
        .keys()
        .find_map(|name| {
            let value = input.get(name)?.as_str()?;
            let mut selected = None;
            for (i, form) in forms.iter().enumerate() {
                let field = form.get("properties")?.get(name)?;
                let matches = if let Some(fixed) = field.get("const") {
                    fixed == value
                } else {
                    field.get("enum")?.as_array()?.iter().any(|v| v == value)
                };
                if matches && selected.replace(i).is_some() {
                    return None;
                }
            }
            Some((selected?, diagnostic_text(&format!("{name}={value}"), 72)))
        })?;
    if context[index].is_empty() {
        return None;
    }
    let selected = &forms[index];
    let mut required = schema.required.clone();
    for name in selected["required"].as_array().into_iter().flatten() {
        if let Some(name) = name.as_str()
            && !required.iter().any(|known| known == name)
        {
            required.push(name.to_owned());
        }
    }
    // A schema that declares its fields at the top uses the forms only for the
    // rules of each action, so a form alone would name too few fields.
    let properties = if schema.properties.is_empty() {
        let fields = selected.get("properties")?.as_object()?;
        fields.keys().cloned().collect()
    } else {
        let forbidden = forbidden_fields(&selected["not"]);
        let allowed = |name: &&String| !forbidden.contains(&name.as_str());
        schema.properties.iter().filter(allowed).cloned().collect()
    };
    let errors = context[index]
        .iter()
        .take(INPUT_ERRORS)
        .map(|e| describe(e, schema))
        .collect();
    Some((
        Form {
            selector,
            properties,
            required,
        },
        errors,
    ))
}

/// The fields that a `not` rule forbids one by one: `{"required":[field]}`, or
/// an `anyOf` of those. A rule that forbids a combination names none, because
/// each of its fields is allowed on its own.
fn forbidden_fields(rule: &Value) -> Vec<&str> {
    fn single(rule: &Value) -> Option<&str> {
        let fields = rule["required"].as_array()?;
        (rule.as_object()?.len() == 1 && fields.len() == 1).then(|| fields[0].as_str())?
    }
    match rule["anyOf"].as_array() {
        Some(rules) if rule.as_object().is_some_and(|keys| keys.len() == 1) => {
            rules.iter().filter_map(single).collect()
        }
        _ => single(rule).into_iter().collect(),
    }
}

fn describe(error: &ValidationError<'_>, schema: &InputSchema) -> Value {
    let path = error.instance_path().to_string();
    if let ValidationErrorKind::Not { schema: rule } = error.kind()
        && let Some(field) = forbidden_fields(rule)
            .into_iter()
            .find(|field| error.instance().get(field).is_some())
    {
        let field = field.replace('~', "~0").replace('/', "~1");
        return json!({"path":diagnostic_text(&format!("{path}/{field}"), 32), "message":"not allowed for this action"});
    }
    match error.kind() {
        ValidationErrorKind::AdditionalProperties { unexpected } if !unexpected.is_empty() => {
            let field = unexpected[0].replace('~', "~0").replace('/', "~1");
            json!({"path":diagnostic_text(&format!("{path}/{field}"), 32), "message":"unexpected field"})
        }
        ValidationErrorKind::Type {
            kind: TypeKind::Single(expected),
        } => {
            let actual = match error.instance().as_ref() {
                Value::Null => "null",
                Value::Bool(_) => "boolean",
                Value::Number(_) => "number",
                Value::String(_) => "string",
                Value::Array(_) => "array",
                Value::Object(_) => "object",
            };
            json!({"path":diagnostic_text(&path, 32), "message":format!("expected {expected}, got {actual}")})
        }
        ValidationErrorKind::Required { .. } | ValidationErrorKind::Enum { .. } => {
            input_error(error, schema)
        }
        _ => {
            json!({"path":diagnostic_text(&path, 32), "message":diagnostic_text(&error.masked().to_string(), 72)})
        }
    }
}
