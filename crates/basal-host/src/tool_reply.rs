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
