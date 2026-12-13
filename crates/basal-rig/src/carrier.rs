//! Driver requests understood only by the rig's supervised runner stand-in.

use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use subc_protocol::scope::ScopeSelector;

pub const MODULE: &str = "broca";
pub const RELAY: &str = "rig.head_call";
pub const PROBE: &str = "ckdev-runscope-probe";
const TOKEN_FILE: &str = "basal-driver-token";

pub fn read_token(runtime: &Path) -> Result<String, String> {
    let token = std::fs::read_to_string(runtime.join(TOKEN_FILE))
        .map_err(|error| format!("could not read the rig driver fixture token: {error}"))?;
    if token.len() != 64 || !token.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("invalid rig driver fixture token".into());
    }
    Ok(token)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RelayRequest {
    pub token: String,
    pub agent_id: String,
    pub call: HeadCall,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum HeadCall {
    Observe,
    CheckAuthor {
        author: Value,
    },
    Management {
        module: String,
        method: String,
        params: Value,
    },
    Tool {
        module: String,
        request: Value,
    },
    ClosedRunProbe {
        selector: ScopeSelector,
        request: Value,
    },
}
