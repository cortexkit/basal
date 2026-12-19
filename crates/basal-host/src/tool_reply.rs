//! Shared decoding for provider tools with a declared reply format.

use crate::transport::WireError;
use cortexkit_role_tool_provider::result::{ContentPart, ResultFormat, ToolResult};
use serde_json::Value;

pub enum Reply {
    Final(Result<Value, WireError>),
    /// `reason` is the provider's snake_case reason, such as `consent`.
    Held {
        reason: String,
        detail: Option<Value>,
    },
}

/// Decode only tools with the tool-result/v1 contract. Legacy JSON is opaque
/// even when it has members named content or held.
pub fn classify(value: Value, format: Option<&ResultFormat>) -> Reply {
    if !matches!(format, Some(ResultFormat::ToolResultV1)) {
        return Reply::Final(Ok(value));
    }
    let decoded = match serde_json::from_value::<ToolResult>(value) {
        Ok(decoded) => decoded,
        Err(error) => return Reply::Final(Err(WireError::Unreadable(error.to_string()))),
    };
    if let Err(error) = cortexkit_role_tool_provider::result::validate(&decoded) {
        return Reply::Final(Err(WireError::Unreadable(error.to_string())));
    }
    if let Some(held) = decoded.held() {
        return Reply::Held {
            reason: held.reason.clone(),
            detail: held.detail.clone(),
        };
    }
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
