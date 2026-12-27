//! Shared decoding for provider tools with a declared reply format.

use crate::transport::WireError;
use cortexkit_role_tool_provider::result::{ContentPart, ResultFormat, ToolResult};
use serde_json::Value;

/// Keep the full record when it fits. If the app's translation data alone
/// would displace a retry hint or a refusal reason, keep the original fields.
pub(crate) fn bounded_detail(detail: &Value, limit: usize) -> Option<Value> {
    if detail.to_string().len() <= limit {
        return Some(detail.clone());
    }
    let fields = detail.as_object()?;
    if !fields.contains_key("causes") || fields.len() == 1 {
        return None;
    }
    let rest = Value::Object(
        fields
            .iter()
            .filter(|(key, _)| *key != "causes")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    );
    (rest.to_string().len() <= limit).then_some(rest)
}

/// Remove only the app metadata from a copy of a refusal, never from a
/// successful tool value. True means the whole detail was removed.
pub fn omit_app_causes(item: &mut Value) -> bool {
    let Some(fields) = item.as_object_mut() else {
        return false;
    };
    if let Some(detail) = fields.get_mut("detail").and_then(Value::as_object_mut)
        && detail.remove("causes").is_some()
        && detail.is_empty()
    {
        fields.remove("detail");
        return true;
    }
    false
}

/// Do not let a previously readable refusal become an unknown outcome just
/// because the provider started including translations.
pub fn refusal_text(
    error: &mut Value,
) -> Result<basal_proto::JsonText, basal_proto::ValueTooLarge> {
    let full = basal_proto::JsonText::new(error.to_string());
    if full.is_err() && error.pointer("/detail/causes").is_some() {
        omit_app_causes(error);
        return basal_proto::JsonText::new(error.to_string());
    }
    full
}

pub enum Reply {
    Final(Result<Value, WireError>),
    /// `reason` is the provider's snake_case reason, such as `consent`.
    Held {
        reason: String,
        detail: Option<Value>,
    },
}

/// A reply as its declared format reads it, with nothing taken out yet.
#[derive(Clone)]
pub enum Decoded {
    /// The reply of a tool without a declared format: any JSON.
    Value(Value),
    Result(ToolResult),
    /// As in [`Reply::Held`].
    Held {
        reason: String,
        detail: Option<Value>,
    },
    /// Not what the tool's format says. The text can quote the reply.
    Unreadable(String),
}

/// Decode only tools with the tool-result/v1 contract. Legacy JSON is opaque
/// even when it has members named content or held.
pub fn decode(value: Value, format: Option<&ResultFormat>) -> Decoded {
    if !matches!(format, Some(ResultFormat::ToolResultV1)) {
        return Decoded::Value(value);
    }
    let decoded = match serde_json::from_value::<ToolResult>(value) {
        Ok(decoded) => decoded,
        Err(error) => return Decoded::Unreadable(error.to_string()),
    };
    if let Err(error) = cortexkit_role_tool_provider::result::validate(&decoded) {
        return Decoded::Unreadable(error.to_string());
    }
    if let Some(held) = decoded.held() {
        return Decoded::Held {
            reason: held.reason.clone(),
            detail: held.detail.clone(),
        };
    }
    Decoded::Result(decoded)
}

pub fn classify(value: Value, format: Option<&ResultFormat>) -> Reply {
    decode(value, format).into_reply()
}

impl Decoded {
    /// What a caller gets that takes one value or one error.
    pub fn into_reply(self) -> Reply {
        let decoded = match self {
            Self::Value(value) => return Reply::Final(Ok(value)),
            Self::Unreadable(error) => return Reply::Final(Err(WireError::Unreadable(error))),
            Self::Held { reason, detail } => return Reply::Held { reason, detail },
            Self::Result(decoded) => decoded,
        };
        let text = decoded
            .content
            .iter()
            .filter_map(|part| match part {
                ContentPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        if decoded.is_error == Some(true) {
            let code = decoded.error_code.unwrap_or_else(|| "tool_error".into());
            Reply::Final(Err(match decoded.structured_content {
                Some(detail) => WireError::RefusedDetails {
                    code,
                    message: text,
                    detail: Value::Object(detail),
                },
                None => WireError::Refused {
                    code,
                    message: text,
                },
            }))
        } else {
            Reply::Final(Ok(decoded
                .structured_content
                .map(Value::Object)
                .unwrap_or(Value::String(text))))
        }
    }
}
