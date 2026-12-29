//! Daemon scope records and the local slots used to dispatch under them.
use crate::flow_refusal::{FlowRefusal, RefusalReason};
use crate::transport::WireError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::collections::HashMap;
use subc_protocol::{
    BindIdentity, Principal,
    scope::{
        ScopeAttributes, ScopeCarrier, ScopeEnd, ScopeKind, ScopeRecord, ScopeRecordOutcome,
        ScopeRecordResult, ScopeSelector,
    },
};

pub fn basal_principal() -> Principal {
    Principal::Reserved {
        module_id: "basal".into(),
    }
}

fn carriers(targets: &BTreeSet<String>) -> Vec<ScopeCarrier> {
    if targets.is_empty() {
        // An empty list is invalid and an untargeted carrier can call anything.
        return Vec::new();
    }
    vec![ScopeCarrier::new(basal_principal()).with_targets(Some(targets.iter().cloned().collect()))]
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadScope {
    pub flow: String,
    pub version: u32,
    pub code_hash: String,
    pub install_id: String,
    pub agent: Option<String>,
    pub targets: BTreeSet<String>,
}

impl HeadScope {
    pub fn reference(&self) -> String {
        format!("flow/{}", self.install_id)
    }

    pub fn record(&self, reference: String, epoch: u64) -> ScopeRecord {
        ScopeRecord::new(reference, epoch, ScopeKind::Head)
            .with_carriers(carriers(&self.targets))
            .with_attributes(
                ScopeAttributes::new()
                    .with_agent_id(self.agent.clone())
                    .with_delegates(self.agent.is_some())
                    .with_flow_id(Some(self.flow.clone()))
                    .with_flow_version(Some(u64::from(self.version)))
                    .with_flow_code_hash(Some(self.code_hash.clone()))
                    .with_flow_install_id(Some(self.install_id.clone())),
            )
    }
}

pub fn target_record(
    selector: &FlowScope,
    flow: String,
    agent: String,
    delegates: bool,
    expires_at_ms: u64,
    targets: &BTreeSet<String>,
) -> ScopeRecord {
    ScopeRecord::new(
        selector.scope_ref.clone(),
        selector.epoch,
        ScopeKind::Ephemeral,
    )
    .with_expires_at_ms(Some(expires_at_ms))
    .with_carriers(carriers(targets))
    .with_attributes(
        ScopeAttributes::new()
            .with_flow_id(Some(flow))
            .with_agent_id(Some(agent))
            .with_delegates(delegates),
    )
}

pub fn registered(record: &ScopeRecord) -> RegisteredScope {
    RegisteredScope {
        selector: FlowScope {
            owner: basal_principal(),
            scope_ref: record.scope_ref.clone(),
            epoch: record.scope_epoch,
        },
        targets: record
            .carriers
            .iter()
            .flat_map(|entry| entry.targets.iter().flatten())
            .cloned()
            .collect(),
    }
}

#[derive(Default)]
pub(crate) struct ScopeAuthority {
    connection: u64,
    generation: u64,
    synced: bool,
    refs: HashMap<String, ScopeRef>,
}

struct ScopeRef {
    epoch: u64,
    generation: u64,
    state: RefState,
    record: Option<ScopeRecord>,
}

enum RefState {
    Pending,
    Accepted,
    Ended,
}

#[derive(Clone, Copy)]
pub struct ScopeSession {
    pub connection: u64,
    pub synced: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct ScopeBatch {
    connection: u64,
    pub generation: u64,
    full: bool,
}

impl ScopeAuthority {
    pub fn session(&self) -> ScopeSession {
        ScopeSession {
            connection: self.connection,
            synced: self.synced,
        }
    }

    pub fn reconnect(&mut self) {
        self.connection += 1;
        self.synced = false;
        self.refs.clear();
    }

    pub fn begin(
        &mut self,
        connection: u64,
        full: bool,
        records: &[ScopeRecord],
        ends: &[ScopeEnd],
    ) -> Result<ScopeBatch, WireError> {
        if connection != self.connection || full == self.synced {
            return Err(WireError::NeverSent("flow scope session changed".into()));
        }
        if records.iter().any(|record| {
            self.refs.get(&record.scope_ref).is_some_and(|entry| {
                entry.epoch > record.scope_epoch
                    || (entry.epoch == record.scope_epoch && matches!(entry.state, RefState::Ended))
            })
        }) {
            return Err(WireError::NeverSent("flow scope epoch ended".into()));
        }
        self.generation += 1;
        let generation = self.generation;
        for record in records {
            self.refs.insert(
                record.scope_ref.clone(),
                ScopeRef {
                    epoch: record.scope_epoch,
                    generation,
                    state: RefState::Pending,
                    record: Some(record.clone()),
                },
            );
        }
        for end in ends {
            self.end(&end.scope_ref, end.scope_epoch);
        }
        Ok(ScopeBatch {
            connection,
            generation,
            full,
        })
    }

    pub fn end(&mut self, reference: &str, epoch: u64) {
        if !self
            .refs
            .get(reference)
            .is_some_and(|entry| entry.epoch > epoch)
        {
            self.refs.insert(
                reference.into(),
                ScopeRef {
                    epoch,
                    generation: self.generation,
                    state: RefState::Ended,
                    record: None,
                },
            );
        }
    }

    pub fn finish(&mut self, batch: ScopeBatch, generation: u64) -> Result<(), WireError> {
        if self.connection != batch.connection || batch.generation != generation {
            return Err(WireError::NeverSent("stale flow scope reply".into()));
        }
        if batch.full {
            self.synced = true;
        }
        Ok(())
    }

    pub fn result(&mut self, batch: ScopeBatch, result: &ScopeRecordResult) -> bool {
        if self.connection != batch.connection {
            return false;
        }
        let Some(entry) = self.refs.get_mut(&result.scope_ref) else {
            return false;
        };
        if entry.generation != batch.generation
            || entry.epoch != result.scope_epoch
            || !matches!(entry.state, RefState::Pending)
        {
            return false;
        }
        if result.outcome != ScopeRecordOutcome::Refused {
            entry.state = RefState::Accepted;
        }
        true
    }

    pub fn accepted(&self, scope: &FlowScope) -> bool {
        self.synced
            && self.refs.get(&scope.scope_ref).is_some_and(|entry| {
                entry.epoch == scope.epoch && matches!(entry.state, RefState::Accepted)
            })
    }

    pub fn accepted_record(&self, record: &ScopeRecord) -> bool {
        self.synced
            && self.refs.get(&record.scope_ref).is_some_and(|entry| {
                matches!(entry.state, RefState::Accepted) && entry.record.as_ref() == Some(record)
            })
    }
}

/// An ordinary flow's registration is pinned to its installed version. The
/// length prefix keeps flow ids containing separators from aliasing other keys.
pub fn flow_route_key(flow_id: &str, version: u32) -> String {
    format!("flow:{}:{flow_id}:{version}", flow_id.len())
}

/// A catalog grant can change without a version change. Keep the two host
/// routes distinct while calls admitted under either grant can still arrive.
pub fn catalog_flow_route_key(flow: &str, version: u32, install: &str) -> String {
    format!("{}:catalog:{install}", flow_route_key(flow, version))
}

/// Codemode and offline simulations have no installed flow version and keep
/// their own opaque keys. Installed runs always carry a version at admission.
pub fn route_key(flow_id: &str, version: Option<u32>) -> String {
    version.map_or_else(
        || flow_id.to_owned(),
        |version| flow_route_key(flow_id, version),
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowScope {
    #[serde(deserialize_with = "decode_owner")]
    pub owner: Principal,
    #[serde(rename = "ref")]
    pub scope_ref: String,
    pub epoch: u64,
}

fn decode_owner<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Principal, D::Error> {
    let owner = serde_json::Value::deserialize(deserializer)?;
    // Use the protocol's strict scope-principal decoder, not Principal's
    // forward-compatible attribution decoder, for authority-bearing input.
    let selector: ScopeSelector = serde_json::from_value(
        serde_json::json!({"owner":owner,"ref":"owner-decoder","scope_epoch":0}),
    )
    .map_err(serde::de::Error::custom)?;
    Ok(selector.owner)
}

pub struct ScopedRoutes<H> {
    flows: HashMap<String, (RegisteredScope, ScopeKey)>,
    scope_users: HashMap<ScopeKey, usize>,
    routes: HashMap<RouteKey, (FlowScope, Option<H>, String)>,
    connection_generation: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct RouteKey {
    scope: ScopeKey,
    module: String,
    tool: bool,
    /// A route for the checks of tool calls, which is bound with a role version
    /// that a tool route to the same module doesn't have.
    hooks: bool,
    identity: Option<(String, String)>,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ScopeKey {
    owner: (u8, String),
    reference: String,
    epoch: u64,
}
impl From<&FlowScope> for ScopeKey {
    fn from(scope: &FlowScope) -> Self {
        Self {
            owner: match &scope.owner {
                Principal::Reserved { module_id } => (0, module_id.clone()),
                Principal::Direct => (1, String::new()),
                Principal::Unverified => (2, String::new()),
            },
            reference: scope.scope_ref.clone(),
            epoch: scope.epoch,
        }
    }
}
pub(crate) struct RoutePlan<H> {
    pub key: RouteKey,
    pub scope: FlowScope,
    pub handle: Option<H>,
    generation: u64,
}
impl<H> Default for ScopedRoutes<H> {
    fn default() -> Self {
        Self {
            flows: HashMap::new(),
            scope_users: HashMap::new(),
            routes: HashMap::new(),
            connection_generation: 0,
        }
    }
}

impl<H: Copy + Eq> ScopedRoutes<H> {
    pub(crate) fn clear_basal_slots(&mut self) {
        let keys: Vec<_> = self
            .flows
            .iter()
            .filter(|(_, (scope, _))| scope.selector.owner == basal_principal())
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.configure(&key, None);
        }
    }

    pub(crate) fn clear_epoch(&mut self, reference: &str, epoch: u64) -> Vec<H> {
        let keys: Vec<_> = self
            .flows
            .iter()
            .filter(|(_, (scope, _))| {
                scope.selector.owner == basal_principal()
                    && scope.selector.scope_ref == reference
                    && scope.selector.epoch == epoch
            })
            .map(|(key, _)| key.clone())
            .collect();
        keys.into_iter()
            .flat_map(|key| self.configure(&key, None))
            .collect()
    }

    pub(crate) fn configured(&self, key: &str) -> bool {
        self.flows.contains_key(key) && !self.ended(key)
    }

    pub(crate) fn configured_scope(&self, key: &str, selector: &FlowScope) -> bool {
        self.flows
            .get(key)
            .is_some_and(|(scope, _)| &scope.selector == selector && !self.ended(key))
    }

    pub fn retain_flow_routes_for(
        &mut self,
        flow_id: &str,
        live: &std::collections::HashSet<String>,
    ) -> Vec<H> {
        let prefix = format!("flow:{}:{flow_id}:", flow_id.len());
        let retired: Vec<_> = self
            .flows
            .keys()
            .filter(|key| key.starts_with(&prefix) && !live.contains(*key))
            .cloned()
            .collect();
        retired
            .into_iter()
            .flat_map(|key| self.configure(&key, None))
            .collect()
    }
    /// Daemon control pushes name a channel list, or a module on older
    /// daemons. They do not carry a route epoch or a single route_channel.
    pub fn control_push(
        &mut self,
        push: &subc_client_rs::consumer::ControlPush,
        channel: impl Fn(H) -> u16,
    ) {
        if push.op != "route.closed" {
            return;
        }
        let scope_close = push
            .body
            .get("reason")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|reason| reason.starts_with("scope_"));
        let channels = push
            .body
            .get("channels")
            .and_then(serde_json::Value::as_array);
        let module = push
            .body
            .get("module_id")
            .and_then(serde_json::Value::as_str);
        let handles: Vec<_> = self
            .routes
            .values()
            .filter_map(|(_, handle, target)| {
                let handle = (*handle)?;
                let matches = match channels {
                    Some(channels) => channels
                        .iter()
                        .any(|c| c.as_u64() == Some(u64::from(channel(handle)))),
                    None if push.body.get("channels").is_none() => module == Some(target.as_str()),
                    None => false,
                };
                matches.then_some(handle)
            })
            .collect();
        for handle in handles {
            self.closed(handle, scope_close);
        }
    }
    pub fn connection_restored(&mut self) {
        // Closed-scope tombstones survive a connection restart. Live handles
        // do not: their next use opens a scoped route on the new connection.
        self.routes.retain(|_, (_, handle, _)| handle.is_none());
        self.connection_generation = self.connection_generation.wrapping_add(1);
    }
    pub fn configure(&mut self, flow: &str, scope: Option<RegisteredScope>) -> Vec<H> {
        if let Some((_, key)) = self.flows.remove(flow) {
            let users = self
                .scope_users
                .get_mut(&key)
                .expect("registered scope count");
            *users -= 1;
        }
        if let Some(scope) = scope {
            let key = ScopeKey::from(&scope.selector);
            *self.scope_users.entry(key.clone()).or_default() += 1;
            self.flows.insert(flow.into(), (scope, key));
        }
        let mut dropped = Vec::new();
        self.routes.retain(|key, (_, handle, _)| {
            let live = self.scope_users.get(&key.scope).is_some_and(|n| *n > 0);
            if !live && let Some(handle) = handle {
                dropped.push(*handle);
            }
            live
        });
        self.scope_users.retain(|_, users| *users > 0);
        dropped
    }

    /// The caller serializes opening per route identity. When the daemon
    /// closes a route because its scope ended, the route is kept as a
    /// tombstone that refuses every use with `scope_ended` instead of
    /// reopening under the same selector. It stays until prefrontal
    /// re-registers the flow's scope with a different selector (a new epoch,
    /// for example), which `configure` records.
    pub fn route(
        &mut self,
        flow: &str,
        target: &subc_protocol::RouteTarget,
        open: impl FnOnce(&FlowScope) -> Result<H, WireError>,
    ) -> Result<Option<H>, WireError> {
        self.route_with_identity(flow, target, None, open)
    }

    /// Broca keeps conversation history under the bind identity. Only reads
    /// and subscriptions belonging to that same model call may reuse its route.
    pub fn route_for_identity(
        &mut self,
        flow: &str,
        target: &subc_protocol::RouteTarget,
        identity: &BindIdentity,
        open: impl FnOnce(&FlowScope) -> Result<H, WireError>,
    ) -> Result<Option<H>, WireError> {
        self.route_with_identity(flow, target, Some(identity), open)
    }

    fn route_with_identity(
        &mut self,
        flow: &str,
        target: &subc_protocol::RouteTarget,
        identity: Option<&BindIdentity>,
        open: impl FnOnce(&FlowScope) -> Result<H, WireError>,
    ) -> Result<Option<H>, WireError> {
        let plan = self.prepare(flow, target, identity)?;
        if let Some(handle) = plan.handle {
            return Ok(Some(handle));
        }
        let handle = open(&plan.scope)?;
        self.install(flow, plan, handle).map(Some)
    }

    pub(crate) fn prepare(
        &self,
        flow: &str,
        target: &subc_protocol::RouteTarget,
        identity: Option<&BindIdentity>,
    ) -> Result<RoutePlan<H>, WireError> {
        self.prepare_for(flow, target, identity, false)
    }

    /// [`Self::prepare`], for a route that carries checks of tool calls if
    /// `hooks` is set.
    pub(crate) fn prepare_for(
        &self,
        flow: &str,
        target: &subc_protocol::RouteTarget,
        identity: Option<&BindIdentity>,
        hooks: bool,
    ) -> Result<RoutePlan<H>, WireError> {
        let (module, tool) = match target {
            subc_protocol::RouteTarget::ManagementSurface { module_id } => {
                (module_id.as_str(), false)
            }
            subc_protocol::RouteTarget::ToolProvider { module_id } => (module_id.as_str(), true),
            _ => return Err(WireError::NeverSent("unsupported flow target".into())),
        };
        self.ready(flow, module, "route.open")
            .map_err(WireError::Typed)?;
        let (registered, scope_key) = self.flows.get(flow).unwrap();
        let scope = registered.selector.clone();
        let key = RouteKey {
            scope: scope_key.clone(),
            module: module.into(),
            tool,
            hooks,
            identity: identity.map(|id| (id.harness.clone(), id.session.clone())),
        };
        if let Some((_, handle, _)) = self.routes.get(&key) {
            return handle
                .map(|handle| RoutePlan {
                    key,
                    scope,
                    handle: Some(handle),
                    generation: self.connection_generation,
                })
                .ok_or_else(|| {
                    WireError::Typed(FlowRefusal::new(
                        RefusalReason::ScopeEnded,
                        module,
                        "route.open",
                    ))
                });
        }
        Ok(RoutePlan {
            key,
            scope,
            handle: None,
            generation: self.connection_generation,
        })
    }

    pub(crate) fn install(
        &mut self,
        flow: &str,
        plan: RoutePlan<H>,
        handle: H,
    ) -> Result<H, WireError> {
        // The route is opened outside the table lock, so two things may have
        // changed while the daemon was answering the open: the flow's scope
        // registration (prefrontal re-registered or removed it, and
        // `configure` recorded that) and the connection generation (the
        // daemon connection dropped and was restored, so handles from the old
        // connection are dead). Install the handle only if both still match
        // what the open was planned against.
        self.ready(flow, &plan.key.module, "route.open")
            .map_err(WireError::Typed)?;
        if self.connection_generation != plan.generation
            || self
                .flows
                .get(flow)
                .is_none_or(|(_, key)| key != &plan.key.scope)
        {
            return Err(WireError::NeverSent(
                "scope or connection changed during route open".into(),
            ));
        }
        if let Some((_, existing, _)) = self.routes.get(&plan.key) {
            return existing.ok_or_else(|| {
                WireError::Typed(FlowRefusal::new(
                    RefusalReason::ScopeEnded,
                    &plan.key.module,
                    "route.open",
                ))
            });
        }
        let module = plan.key.module.clone();
        self.routes
            .insert(plan.key, (plan.scope, Some(handle), module));
        Ok(handle)
    }

    pub fn closed(&mut self, handle: H, scope_close: bool) {
        self.routes.retain(|_, (_, current, _)| {
            if *current != Some(handle) {
                return true;
            }
            if scope_close {
                *current = None;
                true
            } else {
                false
            }
        });
    }

    pub fn ready(&self, flow: &str, module: &str, action: &str) -> Result<(), FlowRefusal> {
        let Some((scope, _)) = self.flows.get(flow) else {
            return Err(FlowRefusal::new(RefusalReason::NoFlowScope, module, action));
        };
        if !scope.targets.iter().any(|target| target == module) {
            // Name the registered targets, so a scope built without this
            // module reads differently from a daemon-side refusal.
            let mut refusal =
                FlowRefusal::new(RefusalReason::TargetFlowUnsupported, module, action);
            refusal.detail = Some(serde_json::json!({
                "cause": "not_in_flow_scope",
                "scope_targets": scope.targets,
            }));
            return Err(refusal);
        }
        Ok(())
    }

    pub fn ended(&self, flow: &str) -> bool {
        self.flows.get(flow).is_some_and(|(_, scope)| {
            self.routes
                .iter()
                .any(|(key, (_, handle, _))| &key.scope == scope && handle.is_none())
        })
    }
    pub fn targets(&self, flow: &str) -> Option<BTreeSet<String>> {
        self.flows.get(flow).map(|(scope, _)| scope.targets.clone())
    }
}

impl FlowScope {
    pub fn selector(&self) -> ScopeSelector {
        ScopeSelector::new(self.owner.clone(), self.scope_ref.clone(), Some(self.epoch))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredScope {
    pub selector: FlowScope,
    pub targets: BTreeSet<String>,
}

/// The fields are absent together before registration. Null is not absence:
/// accepting it would conceal a broken authority-bearing reply from core.
pub fn decode(value: &serde_json::Value) -> Result<Option<RegisteredScope>, String> {
    let (scope, targets) = match (value.get("scope"), value.get("flow_scope_targets")) {
        (None, None) => return Ok(None),
        (Some(scope), Some(targets)) => (scope, targets),
        _ => return Err("scope and flow_scope_targets must be present together".into()),
    };
    let selector: FlowScope = serde_json::from_value(scope.clone()).map_err(|e| e.to_string())?;
    if !matches!(selector.owner, Principal::Reserved { .. }) || selector.scope_ref.trim().is_empty()
    {
        return Err("invalid flow scope selector".into());
    }
    let modules: Vec<String> =
        serde_json::from_value(targets.clone()).map_err(|e| e.to_string())?;
    if modules.iter().any(|m| m.trim().is_empty())
        || modules.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err("flow_scope_targets must be sorted unique module ids".into());
    }
    Ok(Some(RegisteredScope {
        selector,
        targets: modules.into_iter().collect(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_head_scope_records_match_pinned_wire_samples() {
        for (flow, agent, sample) in [
            (
                "flow-x",
                Some("ag_fixture"),
                include_str!("../../../test-vectors/flow-scope-v1/registered-scope.json"),
            ),
            (
                "global",
                None,
                include_str!("../../../test-vectors/flow-scope-v1/registered-global-scope.json"),
            ),
        ] {
            let mut expected: serde_json::Value = serde_json::from_str(sample).unwrap();
            expected["owner"] = serde_json::json!(basal_principal());
            let record = HeadScope {
                flow: flow.into(),
                version: 1,
                agent: agent.map(str::to_owned),
                code_hash: "a".repeat(64),
                install_id: "install-1".into(),
                targets: ["broca", "plexus", "prefrontal-core", "striatum"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
            }
            .record("0123456789abcdef0123456789abcdef".into(), 1);
            assert_eq!(
                serde_json::json!({"owner":super::registered(&record).selector.owner,"record":record}),
                expected
            );
        }
    }

    fn created(record: &ScopeRecord) -> ScopeRecordResult {
        serde_json::from_value(serde_json::json!({"ref":record.scope_ref,"scope_epoch":record.scope_epoch,"outcome":"created","version":1})).unwrap()
    }

    #[test]
    fn scope_replies_are_current_per_ref_and_epoch_not_the_global_generation() {
        let mut authority = ScopeAuthority::default();
        let mut routes = ScopedRoutes::<u64>::default();
        let session = authority.session();
        let first = authority.begin(session.connection, true, &[], &[]).unwrap();
        authority.finish(first, first.generation).unwrap();
        let a = ScopeRecord::new("target/a", 2, ScopeKind::Ephemeral);
        let b = ScopeRecord::new("target/b", 3, ScopeKind::Ephemeral);
        let older = authority
            .begin(session.connection, false, std::slice::from_ref(&a), &[])
            .unwrap();
        let newer = authority
            .begin(session.connection, false, std::slice::from_ref(&b), &[])
            .unwrap();
        assert!(newer.generation > older.generation && older.generation > first.generation);
        for (batch, record) in [(newer, &b), (older, &a)] {
            authority.finish(batch, batch.generation).unwrap();
            assert!(authority.result(batch, &created(record)));
            assert!(authority.accepted_record(record));
            routes.configure(&record.scope_ref, Some(super::registered(record)));
        }
        assert!(routes.configured(&a.scope_ref));
        assert!(routes.configured(&b.scope_ref));
        let outstanding = authority
            .begin(session.connection, false, std::slice::from_ref(&a), &[])
            .unwrap();
        authority
            .begin(
                session.connection,
                false,
                &[],
                &[ScopeEnd::new(&a.scope_ref, a.scope_epoch)],
            )
            .unwrap();
        assert!(!authority.result(outstanding, &created(&a)));
        routes.clear_epoch(&a.scope_ref, a.scope_epoch);
        assert!(!authority.accepted_record(&a));
        assert!(authority.accepted_record(&b));
        assert!(!routes.configured(&a.scope_ref));
        assert!(routes.configured(&b.scope_ref));
        authority.reconnect();
        assert!(authority.finish(newer, newer.generation).is_err());
        assert!(!authority.accepted_record(&b));
    }
    use serde_json::json;

    fn fixture() -> serde_json::Value {
        json!({"scope":{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"flow:a","epoch":7},"flow_scope_targets":["broca","cerebellum"]})
    }
    fn registered(selector: FlowScope) -> RegisteredScope {
        RegisteredScope {
            selector,
            targets: ["broca".into()].into_iter().collect(),
        }
    }
    #[test]
    fn install_scope_fields_are_absent_or_a_complete_registered_selector() {
        assert_eq!(decode(&json!({})).unwrap(), None);
        let decoded = decode(&fixture()).unwrap().unwrap();
        assert_eq!(decoded.selector.epoch, 7);
        assert_eq!(decoded.selector.scope_ref, "flow:a");
        let mut zero = fixture();
        zero["scope"]["epoch"] = json!(0);
        assert_eq!(decode(&zero).unwrap().unwrap().selector.epoch, 0);
        let mut unknown_owner = fixture();
        unknown_owner["scope"]["owner"]["unknown_constraint"] = json!(true);
        assert!(decode(&unknown_owner).is_err());
        assert_eq!(
            decoded.targets,
            ["broca".into(), "cerebellum".into()].into_iter().collect()
        );
        for bad in [
            json!({"scope":null}),
            json!({"scope":null,"flow_scope_targets":null}),
            json!({"scope":fixture()["scope"],"flow_scope_targets":null}),
            json!({"scope":fixture()["scope"],"flow_scope_targets":["cerebellum","broca"]}),
            json!({"scope":fixture()["scope"],"flow_scope_targets":["broca","broca"]}),
        ] {
            assert!(decode(&bad).is_err(), "{bad}");
        }
        for field in ["owner", "ref", "epoch"] {
            let mut bad = fixture();
            bad["scope"].as_object_mut().unwrap().remove(field);
            assert!(decode(&bad).is_err(), "{bad}");
        }
    }
    #[test]
    fn a_target_missing_from_the_scope_is_refused_naming_the_scope_targets() {
        let mut routes = ScopedRoutes::<u64>::default();
        routes.configure(
            "a",
            Some(registered(decode(&fixture()).unwrap().unwrap().selector)),
        );
        assert!(routes.ready("a", "broca", "diagnostics.findings").is_ok());
        let refusal = routes
            .ready("a", "synapse", "diagnostics.findings")
            .unwrap_err();
        assert_eq!(refusal.reason, RefusalReason::TargetFlowUnsupported);
        assert_eq!(
            refusal.detail,
            Some(json!({"cause":"not_in_flow_scope","scope_targets":["broca"]}))
        );
    }
    #[test]
    fn a_scope_closed_route_is_not_reopened_under_the_same_selector() {
        let mut routes = ScopedRoutes::<u64>::default();
        let scope = decode(&fixture()).unwrap().unwrap().selector;
        routes.configure("a", Some(registered(scope.clone())));
        let target = subc_protocol::RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        };
        assert_eq!(routes.route("a", &target, |_| Ok(1)).unwrap(), Some(1));
        routes.closed(1, true);
        assert!(matches!(
            routes.route("a", &target, |_| panic!("scope close reopened")),
            Err(WireError::Typed(_))
        ));
        routes.configure("a", Some(registered(scope.clone())));
        assert!(
            routes
                .route("a", &target, |_| panic!(
                    "same selector reopened after install status"
                ))
                .is_err()
        );
        let mut next = scope;
        next.epoch += 1;
        routes.configure("a", Some(registered(next)));
        assert_eq!(routes.route("a", &target, |_| Ok(2)).unwrap(), Some(2));
    }
    #[test]
    fn an_open_reply_cannot_install_after_scope_or_connection_changes() {
        let mut routes = ScopedRoutes::<u64>::default();
        let scope = decode(&fixture()).unwrap().unwrap();
        let target = subc_protocol::RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        };
        routes.configure("a", Some(scope.clone()));
        let plan = routes.prepare("a", &target, None).unwrap();
        routes.connection_restored();
        assert!(matches!(
            routes.install("a", plan, 1),
            Err(WireError::NeverSent(_))
        ));
        let plan = routes.prepare("a", &target, None).unwrap();
        let mut next = scope;
        next.selector.epoch += 1;
        routes.configure("a", Some(next));
        assert!(matches!(
            routes.install("a", plan, 2),
            Err(WireError::NeverSent(_))
        ));
        assert_eq!(routes.route("a", &target, |_| Ok(3)).unwrap(), Some(3));
    }
}
