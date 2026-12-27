//! A test peer whose support for copies without end dates can change.

use std::sync::Mutex;

use basal_host::transport::{Transport, WireError};
use serde_json::{Value, json};

pub(crate) struct Coordination(pub(crate) Mutex<Option<bool>>);

impl Transport for Coordination {
    fn catalog(&self) -> Result<Value, WireError> {
        let Some(supported) = *self.0.lock().unwrap() else {
            return Err(WireError::TimedOut("catalog unavailable".into()));
        };
        let provides = if supported {
            vec!["flow-instances-without-end/v1"]
        } else {
            vec![]
        };
        Ok(json!({"modules":[{
            "module_id":"prefrontal","capabilities":{"provides":provides}
        },{
            "module_id":"other","capabilities":{"provides":["flow-instances-without-end/v1"]}
        }]}))
    }

    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        let reply = crate::unconfigured::no_waiting_reply(module, op, &params)
            .unwrap_or_else(|| panic!("unexpected management call: {module}.{op}"));
        Ok(reply)
    }

    fn tool(&self, module: &str, name: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool call: {module}.{name}");
    }
}
