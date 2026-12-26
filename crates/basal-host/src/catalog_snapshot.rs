//! Immutable daemon declarations for one request. Acquisition is separate from
//! lookup so the transport's catalog watch can hand every request the same
//! shared snapshot without changing callers.
use std::collections::BTreeMap;
use std::sync::Arc;
use subc_client_rs::consumer::CatalogList;
use subc_protocol::manifest::{EventDeclaration, ProviderRole};

/// The process with which a module registered. Older daemons omit both fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registration {
    incarnation: Option<String>,
    spawn: Option<u64>,
}

#[derive(Debug)]
pub struct Module {
    /// The product name operators see, rather than the routing id.
    pub display_name: Option<String>,
    /// The daemon's lifecycle state for the module. Older daemons omit it.
    /// The daemon also lists a disabled module here, from its last
    /// registration, so a listed module is not necessarily reachable.
    pub state: Option<subc_client_rs::CatalogState>,
    /// Whether the entry holds anything the module declared itself. The daemon
    /// also lists a supervised module that has never registered, with its id
    /// and state only. Until it registers, nothing is known about what it
    /// offers.
    pub registered: bool,
    pub roles: Vec<ProviderRole>,
    pub provides: Vec<String>,
    pub events: Option<Vec<EventDeclaration>>,
    pub flow_operations: Option<Vec<String>>,
    registration: Registration,
    tools: BTreeMap<String, Option<(usize, usize)>>,
}

impl Module {
    /// The module's present registration, or `None` while it isn't connected.
    /// Another value than before means that the module was started again.
    pub fn registration(&self) -> Option<&Registration> {
        let connected = matches!(
            self.state,
            None | Some(subc_client_rs::CatalogState::Running)
        );
        (self.registered && connected).then_some(&self.registration)
    }

    pub fn provides(&self, capability: &str) -> bool {
        self.provides.iter().any(|c| c == capability)
    }
    pub fn tool_schema(
        &self,
        name: &str,
    ) -> Result<Option<&serde_json::Value>, crate::transport::WireError> {
        match self.tools.get(name) {
            None => Ok(None),
            Some(None) => Err(crate::transport::WireError::Unreadable(
                "ambiguous tool declaration".into(),
            )),
            Some(Some((role, tool))) => match &self.roles[*role] {
                ProviderRole::ToolProvider { tools, .. } => Ok(Some(&tools[*tool].schema)),
                _ => unreachable!("tool index points to a tool provider"),
            },
        }
    }
}

#[derive(Debug)]
pub struct CatalogSnapshot {
    pub generation: u64,
    modules: BTreeMap<String, Module>,
}

impl CatalogSnapshot {
    /// Adapter for Value-based test transports. Production starts with the
    /// daemon client's typed list and never serializes it back to JSON.
    pub fn from_value(
        mut value: serde_json::Value,
    ) -> Result<Arc<Self>, crate::transport::WireError> {
        use crate::transport::WireError;
        value
            .as_object_mut()
            .ok_or_else(|| WireError::Unreadable("catalog is not an object".into()))?
            .entry("generation")
            .or_insert(serde_json::json!(0));
        let modules = value["modules"]
            .as_array_mut()
            .ok_or_else(|| WireError::Unreadable("catalog modules missing".into()))?;
        for module in modules {
            if let Some(module) = module.as_object_mut() {
                module.entry("control_ops").or_insert(serde_json::json!([]));
                // Test catalogs often list a module only for its capabilities.
                module.entry("roles").or_insert(serde_json::json!([]));
                // Test catalogs may omit an event's filter hints; that doesn't
                // change whether the event is declared.
                if let Some(events) = module.get_mut("events").and_then(|e| e.as_array_mut()) {
                    for event in events.iter_mut().filter_map(|e| e.as_object_mut()) {
                        event.entry("headers").or_insert(serde_json::json!([]));
                    }
                }
            }
        }
        serde_json::from_value(value)
            .map(Self::new)
            .map_err(|e| WireError::Unreadable(format!("catalog: {e}")))
    }
    pub fn new(catalog: CatalogList) -> Arc<Self> {
        Arc::new(Self {
            generation: catalog.generation,
            modules: catalog
                .modules
                .into_iter()
                .map(|m| {
                    let mut tools = BTreeMap::new();
                    for (r, role) in m.roles.iter().enumerate() {
                        if let ProviderRole::ToolProvider {
                            tools: declared, ..
                        } = role
                        {
                            for (t, tool) in declared.iter().enumerate() {
                                tools
                                    .entry(tool.name.clone())
                                    .and_modify(|position| *position = None)
                                    .or_insert(Some((r, t)));
                            }
                        }
                    }
                    (
                        m.module_id,
                        Module {
                            display_name: m.display_name,
                            state: m.state,
                            // A manifest always has a version. The other
                            // fields cover daemons that don't pass it on.
                            registered: m.module_version.is_some()
                                || !m.roles.is_empty()
                                || m.capabilities.is_some()
                                || m.events.is_some(),
                            roles: m.roles,
                            provides: m.capabilities.map(|c| c.provides).unwrap_or_default(),
                            events: m.events,
                            flow_operations: m.flow_operations,
                            registration: Registration {
                                incarnation: m.incarnation,
                                spawn: m.spawn,
                            },
                            tools,
                        },
                    )
                })
                .collect(),
        })
    }

    pub fn module(&self, id: &str) -> Option<&Module> {
        self.modules.get(id)
    }

    pub fn modules(&self) -> impl Iterator<Item = (&str, &Module)> {
        self.modules
            .iter()
            .map(|(id, module)| (id.as_str(), module))
    }
}
