//! Scope publication and readiness for persisted flow versions.
use crate::error::Result;
use crate::restore_at_rest::undo::denial::{denied, run_denied};
use basal_host::flow_refusal::FlowRefusal;
use basal_host::flow_scope::{catalog_flow_route_key, flow_route_key, route_key};
use rusqlite::{Transaction, params};

#[path = "flow_scope_publisher.rs"]
mod publisher;
#[path = "flow_scope_source.rs"]
mod source;
#[path = "flow_scope_target.rs"]
mod target;
pub(crate) use publisher::ScopeProgress;
pub(crate) use publisher::trim_ended_sessions;
pub use publisher::{ScopeIssue, ScopePublisher};
pub use source::template_required_modules;

type DispatchKey = (String, u64);

#[derive(Default)]
pub(crate) struct ScopeDispatches {
    connection: Option<u64>,
    active: std::collections::BTreeMap<DispatchKey, AuthorizedScope>,
}

struct AuthorizedScope {
    connection: u64,
    candidate: source::Candidate,
    target: Option<String>,
    target_lease: Option<(String, u64)>,
    retained: bool,
}

// Registration is ordered with Catalog writes. The guard owns no lock during
// transport and removes its entry when dispatch returns, even if it did not send.
pub(crate) struct ScopeDispatch {
    runtime: crate::Runtime,
    key: DispatchKey,
}

impl Drop for ScopeDispatch {
    fn drop(&mut self) {
        let removed = basal_proto::util::lock(&self.runtime.shared.scope_dispatches)
            .active
            .remove(&self.key);
        if removed.is_some_and(|scope| scope.retained) {
            self.runtime.request_flow_scope_pass();
        }
    }
}

// Unmanaged scopes also retain work without an approval row. Only exclude
// denied identities here, not work whose installation cannot be resolved.
macro_rules! retained_versions {
    ($run:literal, $from:literal, $where:literal) => {
        concat!(
            "SELECT DISTINCT ",
            $run,
            ".flow_version FROM ",
            $from,
            " LEFT JOIN catalog_run_installs c ON c.run_id=",
            $run,
            ".run_id AND c.flow_id=",
            $run,
            ".flow_id
              LEFT JOIN instance_install_ids p ON p.flow_id=",
            $run,
            ".flow_id AND p.version=",
            $run,
            ".flow_version
              LEFT JOIN installs i ON i.flow_id=",
            $run,
            ".flow_id AND i.version=",
            $run,
            ".flow_version
              WHERE ",
            $run,
            ".flow_id=?1",
            $where,
            " AND NOT ",
            run_denied!(concat!($run, ".run_id")),
            " AND NOT ",
            denied!(
                "COALESCE(c.install_id,p.install_id,i.install_id)",
                concat!($run, ".flow_version")
            )
        )
    };
}
const LIVE_RUN_VERSIONS_SQL: &str = retained_versions!("live_runs", "live_runs", "");
const OPEN_OBLIGATION_VERSIONS_SQL: &str = retained_versions!(
    "run_history",
    "run_history JOIN obligations o USING(run_id)",
    " AND o.state<>'settled'"
);

impl crate::runtime::Runtime {
    pub(crate) fn retain_dispatch_scope(
        &self,
        conn: &rusqlite::Connection,
        run: &crate::run_store_sql::LiveRun,
        position: u64,
        target: Option<String>,
    ) -> Result<Option<ScopeDispatch>> {
        let mut dispatches = basal_proto::util::lock(&self.shared.scope_dispatches);
        let Some(connection) = dispatches.connection else {
            return Ok(None);
        };
        let Some(candidate) = source::catalog_dispatch(
            conn,
            self.config.clock.now_ms(),
            &run.flow_id,
            run.flow_version,
            &run.run_id,
        )?
        else {
            return Ok(None);
        };
        let key = (run.run_id.clone(), position);
        dispatches.active.insert(
            key.clone(),
            AuthorizedScope {
                connection,
                candidate,
                target,
                target_lease: None,
                retained: false,
            },
        );
        Ok(Some(ScopeDispatch {
            runtime: self.clone(),
            key,
        }))
    }

    pub(crate) fn sink_identity(
        &self,
        flow: &str,
        version: u32,
        run: &str,
    ) -> Result<Option<basal_host::core_host::FlowIdentity>> {
        let now = self.config.clock.now_ms();
        let Some(candidate) = self
            .store()
            .read(|c| source::for_run(c, now, flow, version, run))?
        else {
            return Ok(None);
        };
        let agent_id = candidate
            .scope_agent(&candidate.manifest()?, |author| {
                self.catalog().agent_id(author)
            })
            .map_err(|error| {
                crate::CoreError::Unavailable(format!("flow author lookup: {error}"))
            })?;
        Ok(Some(basal_host::core_host::FlowIdentity {
            flow_id: candidate.flow,
            flow_version: candidate.version,
            flow_install_id: candidate.install,
            code_hash: crate::ids::hex(&candidate.hash),
            agent_id,
        }))
    }

    pub(crate) fn run_route(&self, flow: &str, version: Option<u32>, run: &str) -> Result<String> {
        if let Some(version) = version
            && let Some(id) = self
                .store()
                .read(|c| source::catalog_run_install(c, flow, run))?
        {
            return Ok(catalog_flow_route_key(flow, version, &id));
        }
        Ok(route_key(flow, version))
    }

    pub(crate) fn configure_flow_version(
        &self,
        flow: &str,
        version: u32,
        scope: Option<basal_host::flow_scope::RegisteredScope>,
    ) {
        let _routes = self
            .shared
            .flow_routes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.configure_route_locked(&flow_route_key(flow, version), scope);
    }

    fn configure_route(&self, key: &str, scope: Option<basal_host::flow_scope::RegisteredScope>) {
        let _routes = self
            .shared
            .flow_routes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.configure_route_locked(key, scope);
    }

    fn configure_route_locked(
        &self,
        key: &str,
        scope: Option<basal_host::flow_scope::RegisteredScope>,
    ) {
        let owned = scope
            .as_ref()
            .is_some_and(|s| s.selector.owner == basal_host::flow_scope::basal_principal());
        let clearing = scope.is_none();
        self.shared.host.configure_flow(key, scope);
        let mut slots = self
            .shared
            .flow_head_slots
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if owned && self.shared.host.flow_head_configured(key) {
            slots.insert(key.into());
        } else if clearing || owned {
            slots.remove(key);
        }
    }

    pub(crate) fn manages_flow_scopes(&self) -> bool {
        self.shared
            .flow_scope_enabled
            .load(std::sync::atomic::Ordering::Acquire)
    }
    /// Recovery is the only caller that has no particular flow to retire.
    pub(crate) fn release_unused_flow_routes(&self) -> Result<()> {
        let flows = self.store().read(|c| {
            Ok(c.prepare("SELECT flow_id FROM flows")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for flow in flows {
            self.release_unused_flow_routes_for(&flow)?;
        }
        Ok(())
    }

    pub(crate) fn release_unused_flow_routes_for(&self, flow: &str) -> Result<()> {
        let _routes = self
            .shared
            .flow_routes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let live = self.store().read(|c| {
            if self.manages_flow_scopes() {
                return source::route_keys(c, self.config.clock.now_ms(), flow);
            }
            let mut live = std::collections::HashSet::new();
            let installed = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND removed=0)",
                [flow],
                |r| r.get::<_, bool>(0),
            )?;
            if installed
                && let Some(approved) = crate::install::approved(c, flow)?
                && crate::install::revocation(c, flow, approved.version)?.is_none()
            {
                live.insert(basal_host::flow_scope::flow_route_key(
                    flow,
                    approved.version,
                ));
            }
            let versions = [LIVE_RUN_VERSIONS_SQL, OPEN_OBLIGATION_VERSIONS_SQL];
            for sql in versions {
                // Recovery checks routes for every flow on this connection.
                for version in c
                    .prepare_cached(sql)?
                    .query_map([flow], |r| r.get::<_, u32>(0))?
                {
                    let version = version?;
                    if crate::install::revocation(c, flow, version)?.is_none() {
                        live.insert(basal_host::flow_scope::flow_route_key(flow, version));
                    }
                }
            }
            Ok(live)
        })?;
        // RunStore::close_impl drains every dispatch entrant before the terminal
        // transaction removes live_runs. No entrant can outlive its live row.
        // After close, outstanding obligations can still retain routes.
        // Route configuration is serialized here; host calls hold no SQLite lock.
        self.shared.host.retain_flow_routes(flow, &live);
        let prefix = format!("flow:{}:{flow}:", flow.len());
        self.shared
            .flow_head_slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|route| !route.starts_with(&prefix) || live.contains(route));
        Ok(())
    }
}

#[cfg(test)]
#[path = "flow_scope_tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) use tests::wake::assert_home_confirmation_publishes;

pub(crate) fn health(tx: &Transaction, flow: &str, refusal: &FlowRefusal) -> Result<()> {
    let value = serde_json::json!({"reason":refusal.reason,"provider":refusal.provider,"action":refusal.action,"message":refusal.message(),"detail":refusal.detail});
    tx.execute(
        "UPDATE flows SET scope_health=?2 WHERE flow_id=?1",
        params![flow, value.to_string()],
    )?;
    Ok(())
}
