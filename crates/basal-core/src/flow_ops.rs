//! Intake-only checks of the operations a module serves to flows.

use basal_host::{Catalog, subc_catalog::Surface};
use serde_json::Value;

use crate::InstallError;

pub(crate) fn validate(
    catalog: &dyn Catalog,
    module: &str,
    op: &str,
    tool: Option<&Value>,
) -> Result<(), InstallError> {
    validate_with_catalog_errors(catalog, module, op, tool, false)
}

pub(crate) fn validate_with_catalog_errors(
    catalog: &dyn Catalog,
    module: &str,
    op: &str,
    tool: Option<&Value>,
    retry_transient: bool,
) -> Result<(), InstallError> {
    if basal_host::core_host::is_core_carrier_op(module, op) {
        return Ok(());
    }
    let refused = |surface, allowed, reason| InstallError::FlowOpNotServed {
        module: module.into(),
        op: op.into(),
        surface,
        allowed,
        reason,
    };
    if let Some(tool) = tool {
        // An omitted modes field means classic-only in the provider contract.
        if !tool["modes"]
            .as_array()
            .is_some_and(|modes| modes.iter().any(|mode| mode == "flow"))
        {
            return Err(refused(
                Surface::Tool,
                None,
                "tool.catalog modes do not include flow".into(),
            ));
        }
    } else if let Some(allowed) = catalog.flow_operations(module).map_err(|error| {
        if retry_transient {
            return InstallError::OpCatalogUnavailable {
                module: module.into(),
                op: op.into(),
                reason: format!("cannot read management flow_operations: {error}"),
                module_missing: false,
            };
        }
        refused(
            Surface::Management,
            None,
            format!("cannot read management flow_operations: {error}"),
        )
    })? && !allowed.iter().any(|allowed| allowed == op)
    {
        return Err(refused(
            Surface::Management,
            Some(allowed),
            "not listed in the module's flow_operations".into(),
        ));
    }
    if !catalog.supports_flow_calls(module) {
        return Err(InstallError::FlowScopeUnsupported {
            module: module.into(),
            op: op.into(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use basal_host::catalog::{EventDecl, OpDecl};
    use basal_host::transport::WireError;

    /// A catalog whose provider can't be asked.
    struct Unreachable;

    fn lost<T>() -> Result<T, WireError> {
        Err(WireError::NeverSent("the connection is closed".into()))
    }

    impl Catalog for Unreachable {
        fn flow_operations(&self, _: &str) -> Result<Option<Vec<String>>, WireError> {
            lost()
        }
        fn tool_contract(&self, _: &str, _: &str) -> Result<Option<Value>, WireError> {
            lost()
        }
        fn event(&self, _: &str, _: &str, _: u32) -> Option<EventDecl> {
            None
        }
        fn op(&self, _: &str, _: &str) -> Option<OpDecl> {
            None
        }
        fn agent_known(&self, _: &str) -> Result<bool, WireError> {
            lost()
        }
        fn agent_id(&self, _: &str) -> Result<Option<String>, WireError> {
            lost()
        }
        fn resolve_agents(&self, _: &[&str]) -> Result<Vec<Option<String>>, WireError> {
            lost()
        }
    }

    #[test]
    fn a_provider_that_cannot_be_asked_is_named_in_plain_words() {
        let manifest = crate::Manifest::parse_stored(
            r#"{"id":"f","version":1,"state_epoch":1,"purpose":"p","explanation":"Reads the notes every minute, without other effects.","trigger":{"schedule":{"interval":"1m"}}}"#,
        )
        .unwrap();
        let contract = crate::classify_cost::policy_for(&manifest, &Unreachable, "notes", "read");
        let mut texts = vec![contract.unwrap_err().to_string()];
        for retry_transient in [false, true] {
            let refused =
                validate_with_catalog_errors(&Unreachable, "notes", "read", None, retry_transient);
            texts.push(refused.unwrap_err().to_string());
        }
        for text in texts {
            assert!(
                text.contains("not sent: the connection is closed"),
                "{text}"
            );
            assert!(!text.contains("NeverSent"), "{text}");
        }
    }
}
