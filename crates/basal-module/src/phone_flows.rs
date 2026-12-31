//! Operator projections for the phone. Store snapshots contain no network calls;
//! registry decoration and reach filtering happen after the snapshot is released.

use super::*;
use basal_core::agent_move::waiting::Reason;
use basal_core::display::{BOUND_PARAMS, Name, instance_title};
use basal_core::flow_actions::FlowFacts;
use basal_core::manifest::{Audience, Trigger};
use basal_host::catalog::AgentProfile;
use basal_host::core_identity::CORE_MODULE;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::types::Null;
use serde::Serialize;
use std::cell::OnceCell;
use std::collections::{BTreeMap, btree_map::Entry as MapEntry};
use std::time::Instant;

fn read_failure(caller: &Caller, error: OpError) -> OpError {
    flow_causes::error(caller, error, Fact::ReadFailed, Stage::Read)
}

/// A flow read slower than this logs one WARN line naming its slow stage.
/// The desktop waits 10 s before it reports a stall; basal reports at 2 s
/// so the slow stage is visible while the desktop is still waiting.
const SLOW_FLOW_READ_MS: u64 = 2_000;

/// Log one line for a slow `flow.overview` or `flow.details` call. Only
/// counts and timings are logged, never agent ids, names or flow ids.
#[allow(clippy::too_many_arguments)]
fn log_slow_flow_read(
    op: &str,
    total_ms: u64,
    entries_ms: u64,
    agents_ms: u64,
    workspaces: usize,
    workspaces_ms: u64,
    membership_ms: u64,
    last_runs_ms: u64,
    rows: usize,
) {
    if total_ms > SLOW_FLOW_READ_MS {
        tracing::warn!(
            op = op,
            total_ms = total_ms,
            entries_ms = entries_ms,
            agents_ms = agents_ms,
            workspaces = workspaces,
            workspaces_ms = workspaces_ms,
            membership_ms = membership_ms,
            last_runs_ms = last_runs_ms,
            rows = rows,
            "slow flow read"
        );
    }
}

struct Entry {
    value: Value,
    package: Option<String>,
    /// The values the flow runs with, which word its name.
    bound_params: Value,
    manifest: Option<Manifest>,
    copy_display: Option<Arc<Manifest>>,
    family_title: Option<String>,
    raw_manifest: Value,
    catalog_approved_card: Option<String>,
    removed: bool,
}

#[derive(Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct RemovedKey(Option<i64>, String);

impl RemovedKey {
    fn decode(cursor: &str) -> Result<Self, OpError> {
        URL_SAFE_NO_PAD
            .decode(cursor)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Self>(&bytes).ok())
            .filter(|key| !key.1.is_empty())
            .ok_or_else(|| invalid_params("invalid removed_cursor"))
    }

    fn encode(&self) -> String {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).expect("removal key serializes"))
    }
}

/// Which rows [`entries`] reads.
enum Rows<'a> {
    /// Flows that aren't removed, and first-use copies without a flow row yet.
    Current,
    Flows(&'a [String]),
}

/// Whom a removed flow belonged to and reached, for the overview's filters.
struct RemovedFlow {
    key: RemovedKey,
    owner: Option<String>,
    reach: Arc<Reach>,
}

#[derive(Default)]
struct Reach {
    audience: Option<Audience>,
    /// The agents its digests name, as the manifest writes them.
    digests: Vec<String>,
}

impl Reach {
    fn of(manifest: Option<&Manifest>) -> Self {
        manifest.map_or_else(Self::default, |m| Self {
            audience: m.audience.clone(),
            // The owner already matches before digest recipients are looked up.
            digests: m
                .digest_sinks()
                .filter(|sink| sink.agent != "$self")
                .map(|sink| sink.agent.clone())
                .collect(),
        })
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OverviewParams {
    agent_id: Option<String>,
    workspace_id: Option<String>,
    #[serde(default)]
    include_removed: bool,
    #[serde(default)]
    only_removed: bool,
    removed_limit: Option<u32>,
    removed_cursor: Option<String>,
}

fn overview_params(
    caller: &Caller,
    params: Value,
) -> Result<(OverviewParams, Option<RemovedKey>), OpError> {
    operator(caller, "flow.overview")?;
    let mut p: OverviewParams = decode(params)?;
    p.include_removed |= p.only_removed;
    if p.agent_id.as_deref().is_some_and(|id| !stable_agent_id(id)) {
        return Err(invalid_params("agent_id must be a stable agent_ id"));
    }
    if p.removed_limit.is_some_and(|n| !(1..=200).contains(&n)) {
        return Err(invalid_params("removed_limit must be from 1 to 200"));
    }
    let cursor = p
        .removed_cursor
        .as_deref()
        .map(RemovedKey::decode)
        .transpose()?;
    Ok((p, cursor))
}

impl Module {
    /// The params with every default filled in, so that two forms of the same
    /// request come out equal, and whether the watch asks for changes only.
    /// Only the admission looks at the caller: every admitted caller gets the
    /// same answer to the same params, which is why overview watches can share
    /// one read.
    pub(crate) fn overview_watch_params(
        &self,
        caller: &Caller,
        mut params: Value,
    ) -> Result<(Value, bool), OpError> {
        let changes = params.as_object_mut().and_then(|p| p.remove("changes"));
        let (p, _) = overview_params(caller, params)?;
        let changes = match changes {
            None => false,
            Some(Value::Bool(changes)) => changes,
            Some(_) => return Err(invalid_params("changes must be true or false")),
        };
        if p.only_removed {
            return Err(invalid_params(
                "flow.overview_watch doesn't take only_removed; read flow.overview",
            ));
        }
        // A page of removed rows moves with every removal.
        if changes && p.include_removed {
            return Err(invalid_params(
                "changes can't be combined with include_removed",
            ));
        }
        Ok((json!(p), changes))
    }

    pub(super) fn op_overview(&self, caller: &Caller, params: Value) -> OpResult {
        let (p, cursor) = overview_params(caller, params)?;
        // Stage timings use a monotonic clock so a slow stage cannot hide
        // behind a wall-clock step. The runtime clock still stamps as_of_ms.
        let total_start = Instant::now();
        // Entorhinal owns live placement. Read it once, before opening even a
        // read snapshot, so a slow registry never holds the store connection.
        let membership_start = Instant::now();
        let membership = p
            .agent_id
            .as_deref()
            .map(|id| self.catalog.workspaces_of(id));
        let membership_ms = membership_start.elapsed().as_millis() as u64;
        let membership_unavailable = membership.as_ref().is_some_and(Result::is_err);
        let workspaces = membership.and_then(Result::ok).unwrap_or_default();
        let now = self.rt.config().clock.now_ms();
        let held = self.automations_held();
        // Reconcile candidates are an in-memory snapshot, counted only in the total.
        let candidates = self.rt.reconcile_candidates();
        let removed_limit = p.removed_limit.unwrap_or(50) as usize;
        let filtered = p.agent_id.is_some() || p.workspace_id.is_some();
        let entries_start = Instant::now();
        // Ended reminders stay stored as removed flows, so their number keeps
        // growing. Read in full only the ones this reply shows.
        let mut removed_count = 0;
        let mut removed_page = Vec::new();
        let mut removed_flows = Vec::new();
        let mut entries = self
            .read_restore_rows(held && !filtered && !p.only_removed, |c, review| {
                let reconcile = basal_core::ops::reconcile_flows(c, &candidates)?;
                let mut rows = if p.only_removed {
                    Vec::new()
                } else {
                    entries(c, Rows::Current, &reconcile, now, held)?
                };
                if filtered {
                    removed_flows = removed_reach(c, now)?;
                } else {
                    removed_count = count_removed(c, now)?;
                    if p.include_removed {
                        removed_page = newest_removed(c, cursor.as_ref(), removed_limit + 1, now)?;
                        let shown = page_ids(&removed_page, removed_limit);
                        rows.extend(entries(c, Rows::Flows(&shown), &reconcile, now, held)?);
                    }
                }
                if let Some(review) = review {
                    for entry in &mut rows {
                        add_restore_row(&mut entry.value, review);
                    }
                }
                Ok(rows)
            })
            .map_err(|e| read_failure(caller, self.core_error(e)))?;
        let mut entries_ms = entries_start.elapsed().as_millis() as u64;
        // The same scan supplies copy-owner names and resolves digest-sink
        // agent names for flows without an explicit audience.
        // Most requests do not need either, and none of these calls hold SQLite.
        let agents: OnceCell<Option<basal_host::catalog::AgentDirectory>> = OnceCell::new();
        let mut agents_ms: u64 = 0;
        let mut directory = || -> Option<&basal_host::catalog::AgentDirectory> {
            let start = Instant::now();
            let scanned = agents.get_or_init(|| self.catalog.agent_directory());
            // Cached hits add ~0 ms; the first scan dominates the total.
            agents_ms += start.elapsed().as_millis() as u64;
            scanned.as_ref()
        };
        let mut workspace_names = BTreeMap::new();
        let mut workspaces_ms: u64 = 0;
        let mut agent_names = BTreeMap::new();
        if filtered {
            let mut kept = Vec::new();
            for entry in entries {
                let reach = Reach::of(entry.manifest.as_ref());
                let owner = entry.value["owner"].as_str();
                if self
                    .overview_matches(&p, &workspaces, owner, &reach, &mut directory)
                    .map_err(|e| read_failure(caller, e))?
                {
                    kept.push(entry);
                }
            }
            entries = kept;
            for flow in removed_flows {
                let owner = flow.owner.as_deref();
                if !self
                    .overview_matches(&p, &workspaces, owner, &flow.reach, &mut directory)
                    .map_err(|e| read_failure(caller, e))?
                {
                    continue;
                }
                removed_count += 1;
                if p.include_removed
                    && removed_page.len() <= removed_limit
                    && cursor.as_ref().is_none_or(|cursor| flow.key < *cursor)
                {
                    removed_page.push(flow.key);
                }
            }
            let shown = page_ids(&removed_page, removed_limit);
            if !shown.is_empty() {
                let removed_start = Instant::now();
                let removed = self
                    .rt
                    .store()
                    .read(|c| {
                        let reconcile = basal_core::ops::reconcile_flows(c, &candidates)?;
                        self::entries(c, Rows::Flows(&shown), &reconcile, now, held)
                    })
                    .map_err(|e| read_failure(caller, self.core_error(e)))?;
                // A flow installed again since the first read is no longer removed.
                entries.extend(removed.into_iter().filter(|entry| entry.removed));
                entries_ms += removed_start.elapsed().as_millis() as u64;
            }
        }
        let removed_next_cursor =
            (removed_page.len() > removed_limit).then(|| removed_page[removed_limit - 1].encode());
        for entry in &mut entries {
            self.decorate(
                entry,
                &mut workspace_names,
                &mut agent_names,
                |id| match directory() {
                    Some(agents) => agents.profile(id),
                    None => self.agent_display_profile(id),
                },
                &mut workspaces_ms,
            );
        }
        // Filtering may need the live catalog. Look up history only after it
        // has picked the visible rows, with no catalog I/O in the store read.
        let last_runs_start = Instant::now();
        let flows = self
            .rt
            .store()
            .read(|c| {
                add_kinds(c, &mut entries, now)?;
                let mut flows: Vec<_> = entries.into_iter().map(|entry| entry.value).collect();
                last_runs(c, &mut flows)?;
                Ok(flows)
            })
            .map_err(|e| read_failure(caller, self.core_error(e)))?;
        let last_runs_ms = last_runs_start.elapsed().as_millis() as u64;
        let total_ms = total_start.elapsed().as_millis() as u64;
        let rows = flows.len();
        log_slow_flow_read(
            "flow.overview",
            total_ms,
            entries_ms,
            agents_ms,
            workspace_names.len(),
            workspaces_ms,
            membership_ms,
            last_runs_ms,
            rows,
        );
        let mut reply = json!({"as_of_ms":now,"flows":flows,"removed_count":removed_count,"removed_next_cursor":removed_next_cursor});
        if membership_unavailable {
            reply["workspace_membership"] = json!("unavailable");
        }
        Ok(reply)
    }

    /// Whether a flow belongs in an overview limited to one workspace or agent.
    fn overview_matches<'a>(
        &self,
        p: &OverviewParams,
        workspaces: &[String],
        owner: Option<&str>,
        reach: &Reach,
        directory: &mut impl FnMut() -> Option<&'a basal_host::catalog::AgentDirectory>,
    ) -> Result<bool, OpError> {
        if let Some(workspace) = &p.workspace_id
            && !matches!(&reach.audience, Some(Audience::Workspace { id }) if id == workspace)
        {
            return Ok(false);
        }
        let Some(agent) = &p.agent_id else {
            return Ok(true);
        };
        if owner == Some(agent) {
            return Ok(true);
        }
        Ok(match &reach.audience {
            Some(Audience::Global {}) => true,
            Some(Audience::Workspace { id }) => workspaces.contains(id),
            Some(Audience::Agent { id }) => id == agent,
            None if reach.digests.contains(agent) => true,
            None if reach.digests.is_empty() => false,
            None => {
                let targets: Vec<_> = reach.digests.iter().map(String::as_str).collect();
                match directory() {
                    Some(agents) => agents.resolve(&targets),
                    None => self.catalog.resolve_agents(&targets),
                }
                .map_err(|e| agent_registry_unavailable(&e))?
                .iter()
                .flatten()
                .any(|id| id == agent)
            }
        })
    }

    pub(super) fn op_templates(&self, caller: &Caller, params: Value) -> OpResult {
        // Prefrontal needs this read-only listing to build configuration pages.
        if *caller != Caller::Core {
            operator(caller, "flow.templates")?;
        }
        #[derive(Default, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {}
        let _: Params = decode(params)?;
        let now = self.rt.config().clock.now_ms();
        let templates = self
            .rt
            .store()
            .read(|c| templates(c, now))
            .map_err(|e| self.core_error(e))?;
        Ok(json!({"templates":templates}))
    }

    pub(super) fn op_details(&self, caller: &Caller, params: Value) -> OpResult {
        operator(caller, "flow.details")?;
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
            runs: Option<u32>,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let limit = p.runs.unwrap_or(20);
        if !(1..=50).contains(&limit) {
            return Err(invalid_params("runs must be from 1 to 50"));
        }
        // Details has no membership filter and no shared directory scan:
        // per-agent names come from direct profile lookups. The run-history
        // page is the details equivalent of the overview's last-run read, so
        // its store read is the last_runs stage; the single-row last_run fill
        // inside the entries transaction stays in entries_ms.
        let total_start = Instant::now();
        let membership_ms: u64 = 0;
        let now = self.rt.config().clock.now_ms();
        let held = self.automations_held();
        let candidates = self.rt.reconcile_candidates();
        let last_runs_start = Instant::now();
        let log_runs = self
            .rt
            .recent_runs_for_flow(&p.flow_id, limit)
            .map_err(|e| read_failure(caller, self.core_error(e)))?;
        let last_runs_ms = last_runs_start.elapsed().as_millis() as u64;
        let entries_start = Instant::now();
        let result = self
            .read_restore_rows(held, |c, review| {
                let reconcile = basal_core::ops::reconcile_flows(c, &candidates)?;
                let flow = std::slice::from_ref(&p.flow_id);
                let Some(mut entry) = entries(c, Rows::Flows(flow), &reconcile, now, held)?.pop()
                else {
                    return Ok(None);
                };
                if let Some(review) = review {
                    add_restore_row(&mut entry.value, review);
                }
                add_kinds(c, std::slice::from_mut(&mut entry), now)?;
                last_runs(c, std::slice::from_mut(&mut entry.value))?;
                entry.value["manifest"] = entry.raw_manifest.clone();
                let mut history = if let Some(card_id) = entry.catalog_approved_card.as_deref() {
                    let history = catalog_history(c, &p.flow_id)?;
                    let Some(current) = history.first() else {
                        return Err(CoreError::Corrupt(format!(
                            "missing catalog history for {}",
                            p.flow_id
                        )));
                    };
                    let mut approval = current["approval"].clone();
                    approval["card_id"] = json!(card_id);
                    entry.value["approval"] = approval;
                    history
                } else {
                    installs(c, &p.flow_id)?
                };
                let key_declines = catalog_key_declines(c, &p.flow_id)?;
                if !key_declines.is_empty() {
                    history.extend(key_declines);
                    history.sort_by_key(|row| {
                        std::cmp::Reverse((row["decided_at_ms"].as_i64(), row["version"].as_u64()))
                    });
                }
                entry.value["installs"] = json!(history);
                entry.value["runs"] = json!(runs(limit, &log_runs)?);
                Ok(Some(entry))
            })
            .map_err(|e| read_failure(caller, self.core_error(e)))?;
        let entries_ms = entries_start.elapsed().as_millis() as u64;
        let agents_ms: u64 = 0;
        let Some(mut entry) = result else {
            return Err(flow_causes::error(
                caller,
                OpError::new("not_found", format!("no flow {}", p.flow_id)),
                Fact::NotFound,
                Stage::Read,
            ));
        };
        let mut workspace_names = BTreeMap::new();
        let mut workspaces_ms: u64 = 0;
        self.decorate(
            &mut entry,
            &mut workspace_names,
            &mut BTreeMap::new(),
            |id| self.agent_display_profile(id),
            &mut workspaces_ms,
        );
        let total_ms = total_start.elapsed().as_millis() as u64;
        log_slow_flow_read(
            "flow.details",
            total_ms,
            entries_ms,
            agents_ms,
            workspace_names.len(),
            workspaces_ms,
            membership_ms,
            last_runs_ms,
            1,
        );
        Ok(entry.value)
    }

    pub(super) fn op_display(&self, caller: &Caller, params: Value) -> OpResult {
        if !matches!(caller, Caller::Operator) {
            return Err(OpError::new(
                "not_permitted",
                "flow.display requires an attested unscoped callosum route",
            ));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
            flow_version: Option<u32>,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        let row = self.rt.store().read(|c| {
            Ok(c.query_row(
                &format!("SELECT COALESCE(i.manifest,p.manifest,ct.manifest),
                         CASE WHEN ?2 IS NULL THEN {PENDING_DISPLAY_MANIFEST} END,
                          f.approved_version IS NOT NULL OR pin.version IS NOT NULL,f.package,{BOUND_PARAMS}
                     FROM flows f
                      {RESTORED_PIN_JOIN}
                     LEFT JOIN installs i ON i.flow_id=f.flow_id AND i.version=COALESCE(?2,{DEFAULT_DISPLAY_VERSION})
                      LEFT JOIN package_versions p ON p.package=f.package AND p.version=f.approved_version
                          AND (?2 IS NULL OR p.version=?2)
                      LEFT JOIN template_instances t ON t.flow_id=f.flow_id
                      LEFT JOIN catalog_installs ct ON ct.package=f.package AND ct.version=t.current_version
                          AND (?2 IS NULL OR ct.version=?2) AND json_type(ct.manifest,'$.params')='object'
                     WHERE f.flow_id=?1"),
                rusqlite::params![p.flow_id, p.flow_version],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, bool>(2)?,
                        r.get::<_, Option<String>>(3)?, r.get::<_, Option<String>>(4)?)),
            ).optional()?)
        }).map_err(|e| self.core_error(e))?;
        let Some((manifest, pending, approved, package, bound)) = row else {
            return Err(OpError::new(
                "flow_unknown",
                format!("no flow {}", p.flow_id),
            ));
        };
        // A stored copy can keep its bindings even when its manifest isn't
        // available here. An explicit version still has to exist.
        let instance_title = (manifest.is_some() || p.flow_version.is_none())
            .then(|| instance_title(package.as_deref()?, &parse_json(bound.as_deref()?).ok()?))
            .flatten();
        let Some(manifest) = manifest else {
            return match p.flow_version {
                Some(version) => Err(OpError::new(
                    "flow_unknown",
                    format!("no version {version} of flow {}", p.flow_id),
                )),
                None => Ok(json!({"title":instance_title.unwrap_or(p.flow_id)})),
            };
        };
        let manifest = Manifest::parse_stored(&manifest)
            .map_err(|e| self.core_error(CoreError::Corrupt(e.to_string())))?;
        if let Some(title) = instance_title {
            return Ok(json!({"title":title}));
        }
        let title = display_title(
            &p.flow_id,
            &manifest,
            approved || p.flow_version.is_some(),
            pending.as_deref(),
        )
        .map_err(|e| self.core_error(e))?;
        Ok(json!({"title":title}))
    }

    pub(super) fn op_uninstall(&self, caller: &Caller, params: Value) -> OpResult {
        let actor = operator_actor(caller, "flow.uninstall")?;
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Params {
            flow_id: String,
        }
        let p: Params = serde_json::from_value(params).map_err(invalid_params)?;
        self.check_removal_hold(Some(caller), |conn| {
            basal_core::agent_move::refuse_removal_while_held(conn, &p.flow_id)
        })?;
        let changed = self
            .rt
            .uninstall_flow_as(&p.flow_id, &actor)
            .map_err(|e| self.flow_change_error(caller, e))?;
        Ok(json!({"flow_id":p.flow_id,"removed":true,"changed":changed}))
    }

    fn decorate(
        &self,
        entry: &mut Entry,
        workspace_names: &mut BTreeMap<String, Option<String>>,
        agent_names: &mut BTreeMap<String, Option<String>>,
        agent_profile: impl FnOnce(&str) -> Option<AgentProfile>,
        workspaces_ms: &mut u64,
    ) {
        if let (Some(flow), Some(version)) = (
            entry.value["flow_id"].as_str(),
            entry.value["version"].as_u64(),
        ) && let Some(hold) = self.rt.install_hold(flow, version as u32)
        {
            entry.value["install_hold"] = json!(hold);
            if let Some(row) = entry.value.as_object_mut() {
                row.remove("next_run_at_ms");
            }
        }
        if let Some(Audience::Workspace { id }) =
            entry.manifest.as_ref().and_then(|m| m.audience.as_ref())
        {
            // Time each distinct workspace-name lookup so a slow registry
            // shows up as workspaces_ms rather than inflating entries_ms.
            let name = if let Some(cached) = workspace_names.get(id) {
                cached.clone()
            } else {
                let start = Instant::now();
                let name = self.catalog.workspace_name(id).ok().flatten();
                *workspaces_ms += start.elapsed().as_millis() as u64;
                workspace_names.insert(id.clone(), name.clone());
                name
            };
            entry.value["audience"]["name"] = json!(name);
        }
        if let Some(manifest) = &entry.copy_display {
            if let Some(icon) = display_icon(manifest) {
                entry.value["icon"] = json!(icon);
            }
            if entry.value.get("name").is_none()
                && let Some(name) = copy_display::copy_name(
                    manifest,
                    &entry.bound_params,
                    entry.value["owner"].as_str(),
                    agent_names,
                    agent_profile,
                )
            {
                entry.value["name"] = json!(name);
            }
        }
        if entry.value.get("name").is_none()
            && let Some(title) = entry.family_title.take()
        {
            entry.value["name"] = json!(Name::plain(title));
        }
    }
}

pub(super) fn operator(caller: &Caller, method: &str) -> Result<(), OpError> {
    // The daemon-stamped operator app can use the phone operations and the
    // overview watch. Other operator-only operations treat it as local.
    match caller {
        Caller::Operator | Caller::OperatorApp => Ok(()),
        // A local route without the daemon's stamp is usually a desktop build
        // the person hasn't trusted yet. Prefrontal, Occipital and Magic
        // Context answer that case with this code too, so the app can show one
        // "trust this build" notice for all of them.
        Caller::Local => Err(OpError::new(
            "operator_carrier_required",
            format!(
                "calling {method} needs the operator, or a desktop app the daemon has stamped as trusted"
            ),
        )),
        _ => Err(OpError::not_permitted(method, caller)),
    }
}

/// The actor recorded for a change to a flow that [`operator`] admits. The
/// desktop app acts as `operator:local-direct`, matching core's actor label
/// for it, not as `operator:operator`.
pub(super) fn operator_actor(caller: &Caller, method: &str) -> Result<Actor, OpError> {
    operator(caller, method)?;
    Ok(Actor::Operator(
        match caller {
            Caller::OperatorApp => "local-direct",
            _ => "operator",
        }
        .into(),
    ))
}

fn decode<T: serde::de::DeserializeOwned + Default>(params: Value) -> Result<T, OpError> {
    if params.is_null() {
        Ok(T::default())
    } else {
        serde_json::from_value(params).map_err(invalid_params)
    }
}

pub(super) fn stable_agent_id(id: &str) -> bool {
    id.strip_prefix("agent_").is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    })
}

fn parse_json(text: &str) -> basal_core::Result<Value> {
    serde_json::from_str(text).map_err(|e| CoreError::Corrupt(e.to_string()))
}

fn display_icon(manifest: &Manifest) -> Option<&str> {
    manifest.display.as_ref()?.icon.as_deref()
}

const DEFAULT_DISPLAY_VERSION: &str = "COALESCE(f.approved_version,pin.version,
    (SELECT MAX(version) FROM installs WHERE flow_id=f.flow_id))";

const RESTORED_PIN_JOIN: &str = "LEFT JOIN restored_customs w ON w.flow_id=f.flow_id
    LEFT JOIN installs pin ON pin.flow_id=w.flow_id AND pin.version=w.version
    AND f.removed=0 AND pin.revoked_at IS NULL AND NOT EXISTS (
        SELECT 1 FROM revoked_install_ids revoked WHERE revoked.install_id=pin.install_id)";

const PENDING_DISPLAY_MANIFEST: &str = "(SELECT manifest FROM installs pending
    WHERE pin.version IS NULL AND pending.flow_id=f.flow_id AND pending.version>COALESCE(f.approved_version,0)
    AND pending.state='validated' AND NOT EXISTS(SELECT 1 FROM install_cards
        WHERE flow_id=pending.flow_id AND version=pending.version AND state<>'pending')
    ORDER BY version DESC LIMIT 1)";

fn display_title(
    fallback: &str,
    manifest: &Manifest,
    use_manifest_title: bool,
    pending: Option<&str>,
) -> basal_core::Result<String> {
    let pending = pending.map(parse_json).transpose()?;
    Ok(use_manifest_title
        .then_some(manifest.title.as_deref())
        .flatten()
        .or_else(|| pending.as_ref().and_then(|p| p["title"].as_str()))
        .unwrap_or(fallback)
        .to_owned())
}

fn registered_family_title(
    c: &rusqlite::Connection,
    package: &str,
) -> basal_core::Result<Option<String>> {
    // Ownership is recorded once per package, not per version. Use the exact
    // package key, since one owner can register multiple unrelated templates.
    Ok(c.query_row(
        "SELECT json_extract(v.manifest,'$.title')
         FROM package_owners o JOIN package_versions v ON v.package=o.package
         WHERE o.package=?1 AND json_type(v.manifest,'$.title')='text'
         ORDER BY v.version DESC LIMIT 1",
        [package],
        |r| r.get(0),
    )
    .optional()?)
}

fn add_kinds(c: &rusqlite::Connection, entries: &mut [Entry], now: i64) -> basal_core::Result<()> {
    // Current and removed rows share these caches; aliases can share the
    // same approved wording even when the copies run different versions.
    let mut successors = BTreeMap::new();
    let mut ids = BTreeMap::new();
    let mut approved = BTreeMap::new();
    for entry in entries {
        let Some(package) = &entry.package else {
            continue;
        };
        let id = match ids.entry(package) {
            MapEntry::Occupied(entry) => entry.into_mut(),
            MapEntry::Vacant(entry) => entry.insert(kind_id(c, package, &mut successors)?),
        };
        let kind = match approved.entry(id.clone()) {
            MapEntry::Occupied(entry) => entry.into_mut(),
            MapEntry::Vacant(entry) => entry.insert(
                kind_manifest(c, id, now)?
                    .as_deref()
                    .map(parse_json)
                    .transpose()?
                    .map(|manifest| kind_words(id, &manifest)),
            ),
        };
        // Without shared package wording, use the manifest this row already shows.
        entry.value["kind"] = kind
            .clone()
            .unwrap_or_else(|| kind_words(id, &entry.raw_manifest));
    }
    Ok(())
}

fn kind_manifest(
    c: &rusqlite::Connection,
    id: &str,
    now: i64,
) -> basal_core::Result<Option<String>> {
    if let Some(manifest) = basal_core::display::approved_source(c, id, None)? {
        return Ok(Some(manifest));
    }
    // Installation in the Catalog approves the wording, independently of
    // copy approvals. If it was uninstalled, a live copy may still pin it.
    Ok(c.prepare_cached(
        "SELECT COALESCE(
           (SELECT manifest FROM catalog_installs WHERE package=?1 AND installed=1 AND revoked_at IS NULL),
           (SELECT ci.manifest FROM catalog_installs ci WHERE ci.package=?1 AND ci.revoked_at IS NULL
             AND EXISTS (SELECT 1 FROM flows f LEFT JOIN template_instances t USING(flow_id)
                 WHERE f.package=ci.package AND f.approved_version=ci.version AND f.removed=0
                   AND (t.expires_at IS NULL OR t.expires_at>?2))
            ORDER BY ci.version DESC LIMIT 1))",
    )?
    .query_row(rusqlite::params![id, now], |r| r.get(0))?)
}

fn kind_id(
    c: &rusqlite::Connection,
    package: &str,
    successors: &mut BTreeMap<String, Option<String>>,
) -> basal_core::Result<String> {
    let mut id = package.to_owned();
    for _ in 0..32 {
        if !successors.contains_key(&id) {
            let next = c
                .prepare_cached("SELECT superseded_by FROM package_owners WHERE package=?1")?
                .query_row([&id], |r| r.get::<_, Option<String>>(0))
                .optional()?
                .flatten();
            successors.insert(id.clone(), next);
        }
        let Some(next) = &successors[&id] else {
            return Ok(id);
        };
        id.clone_from(next);
    }
    // A chain that doesn't end may have a cycle. Keep the row's stored id.
    Ok(package.to_owned())
}

fn kind_words(id: &str, manifest: &Value) -> Value {
    let mut kind = json!({"id":id});
    if let Some(title) = manifest["title"].as_str() {
        kind["title"] = json!(title);
    }
    if let Some(summary) = manifest["purpose"].as_str().and_then(purpose_summary) {
        kind["summary"] = json!(summary);
    }
    kind
}

#[derive(Default, Deserialize)]
struct TemplateListing {
    #[serde(default, deserialize_with = "parameter_rows")]
    params: Vec<Value>,
    #[serde(flatten)]
    manifest_fields: Value,
}

fn parameter_rows<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Value>, D::Error> {
    struct Parameters;
    impl<'de> serde::de::Visitor<'de> for Parameters {
        type Value = Vec<Value>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map of template parameter declarations")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut rows = Vec::new();
            while let Some((name, mut declaration)) = map.next_entry::<String, Value>()? {
                // Keep the author's type, bounds and optional wording together.
                declaration["name"] = json!(name);
                declaration["required"] = json!(true);
                rows.push(declaration);
            }
            Ok(rows)
        }
    }

    // The parsed Manifest uses a sorted map. Read the stored text to keep the
    // author's order, including for parameter names that are not alphabetical.
    d.deserialize_map(Parameters)
}

/// The newest installed version of each template: its name, version, manifest
/// text and number of live copies. A startable listing omits unchecked Catalog
/// rows and does not substitute a registered template for one that waits.
fn available_templates(
    c: &rusqlite::Connection,
    now: i64,
    startable_only: bool,
) -> basal_core::Result<Vec<(String, u32, String, i64)>> {
    let mut statement = c.prepare(
        "WITH newest AS (
            SELECT a.package, MAX(a.version) AS version FROM package_approvals a
            JOIN package_versions v USING(package,version)
            WHERE a.state='approved' AND a.code_hash=v.code_hash
              AND NOT EXISTS(SELECT 1 FROM package_owners o WHERE o.package=a.package AND o.superseded_by IS NOT NULL)
            GROUP BY a.package
         ), available AS (
            SELECT package,version,manifest FROM newest JOIN package_versions USING(package,version)
            WHERE NOT ?2 OR NOT EXISTS(SELECT 1 FROM catalog_installs i
                WHERE i.package=newest.package AND i.installed=1 AND i.awaiting_local_check=1)
            UNION ALL
            SELECT package,version,manifest FROM catalog_installs
            WHERE installed=1 AND revoked_at IS NULL AND json_type(manifest,'$.params')='object'
              AND (NOT ?2 OR awaiting_local_check=0)
         ), live AS (
            SELECT f.package, COUNT(*) AS copies FROM flows f
            LEFT JOIN template_instances t USING(flow_id)
            WHERE f.package IS NOT NULL AND f.removed=0 AND (t.expires_at IS NULL OR t.expires_at>?1)
            GROUP BY f.package
         )
         SELECT package,version,manifest,COALESCE(live.copies,0) FROM available
         LEFT JOIN live USING(package) ORDER BY package",
    )?;
    let rows = statement.query_map(rusqlite::params![now, startable_only], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// One line for each template an agent can start, with the settings it takes.
pub(super) fn startable_templates(
    c: &rusqlite::Connection,
    now: i64,
) -> basal_core::Result<Vec<String>> {
    let mut lines = Vec::new();
    for (name, _, text, _) in available_templates(c, now, true)? {
        let manifest =
            Manifest::parse_stored(&text).map_err(|e| CoreError::Corrupt(e.to_string()))?;
        if !basal_core::templates::agent_instantiable(&manifest) {
            continue;
        }
        let settings = basal_core::templates::parameter_list(&manifest)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let limit = basal_core::templates::policy(&manifest)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let lifetime = if limit.max_lifetime == "until_stopped" {
            "Until stopped: omit expires_in for no end, or give a duration".into()
        } else {
            format!("give expires_in up to {}", limit.max_lifetime)
        };
        lines.push(format!("{name}: {settings}; {lifetime}"));
    }
    Ok(lines)
}

fn templates(c: &rusqlite::Connection, now: i64) -> basal_core::Result<Vec<Value>> {
    let mut personas = c.prepare(
        "SELECT persona_id,title FROM package_personas WHERE package=?1 AND version=?2 ORDER BY persona_id",
    )?;
    let mut templates = Vec::new();
    for (name, version, text, copies) in available_templates(c, now, false)? {
        let manifest =
            Manifest::parse_stored(&text).map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let listing: TemplateListing =
            serde_json::from_str(&text).map_err(|e| CoreError::Corrupt(e.to_string()))?;
        let modules = basal_core::flow_scope::template_required_modules(&listing.manifest_fields)?;
        let mut made_by = json!({});
        if basal_core::templates::agent_instantiable(&manifest) {
            made_by["agents"] = json!(true);
        }
        let bindings = personas
            .query_map(rusqlite::params![name, version], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !bindings.is_empty() {
            made_by["personas"] = json!(bindings.iter().map(|(id, _)| id).collect::<Vec<_>>());
        }
        let titles: BTreeMap<_, _> = bindings
            .into_iter()
            .filter_map(|(id, title)| title.map(|title| (id, title)))
            .collect();
        if !titles.is_empty() {
            made_by["persona_titles"] = json!(titles);
        }
        let mut entry = json!({"name":name,"version":version,"title":manifest.title,
            "purpose":manifest.purpose,"params":listing.params,"copies":copies,"made_by":made_by,
            "requires":{"modules":modules}});
        if let Some(summary) = purpose_summary(&manifest.purpose) {
            entry["summary"] = json!(summary);
        }
        if let Some(icon) = display_icon(&manifest) {
            entry["icon"] = json!(icon);
        }
        templates.push(entry);
    }
    Ok(templates)
}

/// A SQL condition on the flow `f` with the template instance `t`, if it has
/// one: the overview shows it as removed at `?3`. That is also an instance whose
/// time is up, like one that ended by itself, although its row isn't marked as
/// removed. While a run of it is under way or waits for the person's answer, it
/// stays among the live flows. If it is started again, it gets a later end and
/// is live again. The result is never `NULL`.
fn gone() -> String {
    format!(
        "(f.removed=1 OR COALESCE(({FLOW_OVER}) IN ('expired','revoked') AND t.expires_at<=?3
            AND NOT EXISTS (SELECT 1 FROM live_runs r WHERE r.flow_id=f.flow_id),0))"
    )
}

/// When a flow for which [`gone`] holds was removed, or its time was up.
const GONE_AT: &str = "CASE WHEN f.removed=1 THEN f.removed_at ELSE t.expires_at END";

/// Removed flows the overview counts. Copies from the catalog are left out,
/// because a copy that is turned off isn't listed as removed.
fn removed_condition() -> String {
    format!(
        "{} AND NOT EXISTS (SELECT 1 FROM catalog_copies cc
            WHERE cc.flow_id=f.flow_id AND cc.package=f.package AND cc.agent_id=f.owner)",
        gone()
    )
}

fn count_removed(c: &rusqlite::Connection, now: i64) -> basal_core::Result<u64> {
    let count: i64 = c.query_row(
        &format!(
            "SELECT COUNT(*) FROM flows f LEFT JOIN template_instances t ON t.flow_id=f.flow_id
             WHERE {}",
            removed_condition()
        ),
        rusqlite::params![Null, Null, now],
        |r| r.get(0),
    )?;
    Ok(count.unsigned_abs())
}

/// The newest removed flows that come after `cursor`.
fn newest_removed(
    c: &rusqlite::Connection,
    cursor: Option<&RemovedKey>,
    limit: usize,
    now: i64,
) -> basal_core::Result<Vec<RemovedKey>> {
    // Rows without a removal time come last, as in RemovedKey's own order.
    let mut statement = c.prepare(&format!(
        "SELECT {GONE_AT} AS gone_at,f.flow_id
         FROM flows f LEFT JOIN template_instances t ON t.flow_id=f.flow_id WHERE {}
         AND (?2 IS NULL OR {GONE_AT}<?1 OR ({GONE_AT} IS NULL AND ?1 IS NOT NULL)
              OR ({GONE_AT} IS ?1 AND f.flow_id<?2))
         ORDER BY gone_at DESC,f.flow_id DESC LIMIT ?4",
        removed_condition()
    ))?;
    Ok(statement
        .query_map(
            rusqlite::params![
                cursor.and_then(|key| key.0),
                cursor.map(|key| &key.1),
                now,
                limit as i64
            ],
            |r| Ok(RemovedKey(r.get(0)?, r.get(1)?)),
        )?
        .collect::<rusqlite::Result<_>>()?)
}

fn page_ids(keys: &[RemovedKey], limit: usize) -> Vec<String> {
    keys.iter().take(limit).map(|key| key.1.clone()).collect()
}

/// Every removed flow with its reach, newest first. Instances of one template
/// version share its manifest, so each version is read only once.
fn removed_reach(c: &rusqlite::Connection, now: i64) -> basal_core::Result<Vec<RemovedFlow>> {
    type Version = (Option<String>, Option<u32>, Option<u32>);
    let mut statement = c.prepare(&format!(
        "SELECT {GONE_AT} AS gone_at,f.flow_id,COALESCE(i.author,f.owner),i.version,
                f.package,f.approved_version,t.current_version
         FROM flows f
         {RESTORED_PIN_JOIN}
         LEFT JOIN installs i ON i.flow_id=f.flow_id AND i.version={DEFAULT_DISPLAY_VERSION}
         LEFT JOIN template_instances t ON t.flow_id=f.flow_id
         WHERE {} ORDER BY gone_at DESC,f.flow_id DESC",
        removed_condition()
    ))?;
    let mut own = c.prepare("SELECT manifest FROM installs WHERE flow_id=?1 AND version=?2")?;
    let mut shared = c.prepare(
        "SELECT COALESCE((SELECT manifest FROM package_versions WHERE package=?1 AND version=?2),
            (SELECT manifest FROM catalog_installs WHERE package=?1 AND version=?3
                AND json_type(manifest,'$.params')='object'))",
    )?;
    let reach = |text: Option<String>| {
        let manifest = text
            .as_deref()
            .map(Manifest::parse_stored)
            .transpose()
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        Ok::<_, CoreError>(Arc::new(Reach::of(manifest.as_ref())))
    };
    let mut versions = BTreeMap::<Version, Arc<Reach>>::new();
    let mut removed = Vec::new();
    let mut rows = statement.query(rusqlite::params![Null, Null, now])?;
    while let Some(r) = rows.next()? {
        let key = RemovedKey(r.get(0)?, r.get(1)?);
        let reach = if let Some(version) = r.get::<_, Option<u32>>(3)? {
            reach(own.query_row(rusqlite::params![key.1, version], |r| r.get(0))?)?
        } else {
            let version: Version = (r.get(4)?, r.get(5)?, r.get(6)?);
            match versions.get(&version) {
                Some(known) => known.clone(),
                None => {
                    let params = rusqlite::params![version.0, version.1, version.2];
                    let read = reach(shared.query_row(params, |r| r.get(0))?)?;
                    versions.insert(version, read.clone());
                    read
                }
            }
        };
        removed.push(RemovedFlow {
            key,
            owner: r.get(2)?,
            reach,
        });
    }
    Ok(removed)
}

fn add_restore_row(value: &mut Value, review: &basal_core::restore_at_rest::review::Review) {
    if let Some(restore) = value["flow_id"].as_str().and_then(|id| review.row(id)) {
        if value["flow_id"]
            .as_str()
            .is_some_and(|id| review.timing_unknown(id))
        {
            hide_restore_timing(value);
        }
        value["restore"] = restore;
    }
}

fn hide_restore_timing(value: &mut Value) {
    value["trigger"] = Value::Null;
    value["when"] = Value::Null;
    let row = value.as_object_mut().expect("flow row");
    row.remove("ends");
    row.remove("expires_at_ms");
}

fn stored_text(value: rusqlite::types::ValueRef<'_>) -> Option<String> {
    value.as_str().ok().map(str::to_owned)
}

fn entries(
    c: &rusqlite::Connection,
    rows: Rows<'_>,
    log_reconcile: &std::collections::BTreeSet<String>,
    now: i64,
    held: bool,
) -> basal_core::Result<Vec<Entry>> {
    use super::restored_resume::read::{CARD_COLUMNS, CARD_JOIN, Card, Phase};

    let (scope, flows) = match rows {
        Rows::Current => ("removed=0", None),
        Rows::Flows([]) => return Ok(Vec::new()),
        Rows::Flows(ids) => (
            "flow_id IN (SELECT value FROM json_each(?1))",
            Some(json!(ids).to_string()),
        ),
    };
    let moved = basal_core::agent_move::waiting::reasons(c, flows.as_deref(), now)?;
    let gone = gone();
    let not_held = basal_core::agent_move::not_held("f.flow_id");
    let reconcile_sql = { "0" };
    let action_facts = basal_core::flow_actions::columns();
    let resume_blocked = basal_core::install::restored_resume_blocked_sql();
    let saved_author_waits = basal_core::install::restored_resume_author_waits_sql();
    let undo_skip = basal_core::templates::undo_skip_is_reminder_sql();
    // An agent can also instantiate its own copies of the package. Only the
    // flow id in the current ensure reply identifies the reconciled copy.
    // `first_use` holds the copies whose approved card still waits for keys, or
    // ended that way, before they serve. Such a copy has no flow row yet, or only
    // the removed one that a move left as a placeholder.
    let mut statement = c.prepare(&format!(
        "WITH first_use AS (
            SELECT cc.flow_id,cc.agent_id,cc.package,a.version,ci.manifest
            FROM catalog_copies cc JOIN catalog_copy_cards a ON a.card_id=(
                SELECT n.card_id FROM catalog_copy_cards n WHERE n.flow_id=cc.flow_id AND n.intent_seq=cc.intent_seq
                AND (n.sending=1 OR n.send_result IN ('filed','unknown'))
                ORDER BY n.created_at DESC,n.version DESC,n.attempt DESC LIMIT 1)
            JOIN catalog_installs ci ON ci.package=cc.package AND ci.version=a.version AND ci.code_hash=a.code_hash
            WHERE ?1 IS NULL AND cc.intent='on' AND cc.version IS NULL AND a.author=cc.agent_id
              AND NOT EXISTS (SELECT 1 FROM flows f WHERE f.flow_id=cc.flow_id
                  AND (f.removed=0 OR f.package IS NOT cc.package OR f.owner IS NOT cc.agent_id))
              AND ((a.state='pending' AND a.disposition=?2) OR
                   (a.state='declined' AND a.rejected_reason IN ('keys_ended','keys_deadline_elapsed')))
         ), flow_rows AS (
            SELECT flow_id,approved_version,state,removed,owner,disabled_by,disabled_reason,package,made_by,removed_at,persona_id,removed_by,agent_retirement,params FROM flows
            WHERE {scope}
            UNION ALL SELECT flow_id,NULL,'enabled',0,agent_id,NULL,NULL,package,
                json_object('kind','module','module',?4),NULL,NULL,NULL,NULL,NULL FROM first_use
         )
         SELECT f.flow_id,f.approved_version,f.state,f.removed,f.owner,f.disabled_by,f.disabled_reason,
            COALESCE(ci.manifest,i.manifest,p.manifest,ct.manifest,fu.manifest),i.author,COALESCE(cc.version,i.version,f.approved_version,fu.version),f.package,t.params,t.expires_at,
             {reconcile_sql},
             {PENDING_DISPLAY_MANIFEST},
            pp.persona_id,json_extract(pp.source,'$.kind'),po.persona_id IS NOT NULL,pp.reason,
              json_extract(pp.source,'$.module'),f.made_by,f.removed_at,pp.title,
                (g.package IS NOT NULL OR fu.flow_id IS NOT NULL),f.persona_id,pkg_owner.owner,
                cc.approved_card_id, target.version, cc.update_code, a.card_id, a.disposition,
                local_card.version, local_card.card_id, local_card.state, local_card.disposition,
                latest.state, latest.disposition,
                CASE WHEN cc.flow_id IS NULL AND local_card.state='declined' THEN local_card.rejected_reason
                     WHEN latest.state='declined' THEN latest.rejected_reason END,
                  fu.flow_id IS NOT NULL, local_card.install_id, latest.card_id, latest.install_id, a.install_id,
                  p.version IS NOT NULL,{action_facts},{BOUND_PARAMS} AS bound_params,
                    {gone} AS gone, schedule.next_due_ms,
                   COALESCE(local_card.state='pending' AND local_card.disposition IS NULL
                      AND local_card.sending=0 AND local_card.send_result='filed',0) AS card_waiting,
                     pin.version IS NOT NULL AS restored, {resume_blocked} AS resume_blocked,
                       {saved_author_waits} AS saved_author_waits,
                      {CARD_COLUMNS}, {undo_skip} AS undo_skip,
                      residence_hold.agent_id AS residence_owner
          FROM flow_rows f
           LEFT JOIN schedules schedule ON schedule.flow_id=f.flow_id AND schedule.state='active' AND {not_held}
           LEFT JOIN first_use fu ON fu.flow_id=f.flow_id
           LEFT JOIN catalog_copies cc ON cc.flow_id=f.flow_id AND cc.package=f.package AND cc.agent_id=f.owner
           LEFT JOIN agent_move_flow_agents move_owner ON move_owner.flow_id=f.flow_id
           LEFT JOIN agent_move_holds residence_hold
             ON residence_hold.agent_id=COALESCE(move_owner.agent_id, cc.agent_id) AND residence_hold.kind='moved'
          LEFT JOIN catalog_installs ci ON ci.package=cc.package AND ci.version=cc.version
          LEFT JOIN catalog_installs target ON target.package=cc.package AND target.version=cc.update_version
             AND target.installed=1 AND target.revoked_at IS NULL
          LEFT JOIN catalog_copy_cards a ON a.flow_id=cc.flow_id AND a.version=target.version
             AND a.attempt=(SELECT MAX(attempt) FROM catalog_copy_cards
                            WHERE flow_id=cc.flow_id AND version=target.version)
             AND a.origin='update' AND a.state='pending' AND a.intent_seq=cc.intent_seq
              AND a.code_hash=target.code_hash AND a.author=cc.agent_id
           LEFT JOIN catalog_copy_cards latest ON latest.card_id=(
                SELECT n.card_id FROM catalog_copy_cards n
                WHERE n.flow_id=cc.flow_id AND n.intent_seq=cc.intent_seq AND n.version>=COALESCE(cc.version,0)
                AND (n.sending=1 OR n.send_result IN ('filed','unknown'))
                ORDER BY n.created_at DESC,n.version DESC,n.attempt DESC LIMIT 1)
           {RESTORED_PIN_JOIN}
           LEFT JOIN install_cards local_card ON pin.version IS NULL AND local_card.card_id=(
                 SELECT n.card_id FROM install_cards n WHERE n.flow_id=f.flow_id AND n.version>=COALESCE(f.approved_version,0)
                AND (n.sending=1 OR n.send_result IN ('filed','unknown'))
                ORDER BY n.created_at DESC,n.version DESC,n.attempt DESC LIMIT 1)
           {CARD_JOIN}
          LEFT JOIN installs i ON i.flow_id=f.flow_id AND i.version={DEFAULT_DISPLAY_VERSION}
          LEFT JOIN package_versions p ON p.package=f.package AND p.version=f.approved_version
          LEFT JOIN template_instances t ON t.flow_id=f.flow_id
          LEFT JOIN catalog_installs ct ON ct.package=f.package AND ct.version=t.current_version
              AND CASE WHEN json_valid(ct.manifest) THEN json_type(ct.manifest,'$.params')='object' END
          LEFT JOIN package_personas pp ON pp.package=f.package AND pp.version=f.approved_version
           AND pp.persona_id=COALESCE(f.persona_id, (SELECT CASE WHEN COUNT(*)=1 THEN MIN(pins.persona_id) END
               FROM package_personas pins WHERE pins.package=f.package AND pins.version=f.approved_version))
         LEFT JOIN persona_off po ON po.package=pp.package AND po.persona_id=pp.persona_id
         LEFT JOIN instance_generations g ON g.package=f.package AND g.agent_id=f.owner
            AND g.operation='ensure' AND json_extract(g.reply,'$.flow_id')=f.flow_id
         LEFT JOIN package_owners pkg_owner ON pkg_owner.package=g.package
           WHERE (cc.flow_id IS NULL OR fu.flow_id IS NOT NULL OR (cc.intent='on' AND cc.version=f.approved_version AND f.removed=0))
             AND (?1 IS NOT NULL OR NOT {gone})
          ORDER BY {gone}, CASE WHEN {gone} THEN {GONE_AT} END DESC,
                   CASE WHEN {gone} THEN f.flow_id END DESC, f.flow_id"))?;
    let rows = statement.query_and_then(rusqlite::params![flows, basal_core::cards::WAITING_ON_KEYS, now, CORE_MODULE], |r| {
        let flow_id: String = r.get(0)?;
        let approved: Option<u32> = r.get(1)?;
        let state: String = r.get(2)?;
        let removed: bool = r.get("gone")?;
        let restored: bool = r.get("restored")?;
        let author: Option<String> = r.get::<_, Option<String>>(8)?.or(r.get(4)?);
        let owner = author.filter(|a| a != "operator" && a != LOCAL_AUTHOR);
        let disabled_by: Option<String> = r.get(5)?;
        let disabled_reason: Option<String> = r.get(6)?;
        let restore_paused = disabled_by.as_deref() == Some(basal_core::restore_at_rest::RESTORE_HOLD);
        let reconcile: bool = log_reconcile.contains(&flow_id);
        // The released apps look for the stored code to say that the flow waits for
        // the person's approval. They get it only where that is the reason.
        let moved = if restored { None } else { moved.get(&flow_id) };
        let waits = moved.filter(|reason| !reason.waits_for_approval());
        let state = if removed { "removed" } else if restored { "disabled" } else if approved.is_none() { "pending_approval" } else if state == "disabled" { "disabled" } else if reconcile { "needs_reconcile" } else { "enabled" };
        let awaiting_restart = held && !removed && state == "enabled";
        let state = if awaiting_restart { "disabled" } else { state };
        let package: Option<String> = r.get(10)?;
        let move_stop = disabled_by.as_deref() == Some(basal_core::agent_move::MOVE_ACTOR);
        let disabled = if awaiting_restart {
            json!({"by":"restore","code":"restored","reason":OpError::RESTORE_RESTART_PENDING})
        } else if let Some(by) = disabled_by {
            let replacement = basal_core::flow_actions::replacement_pause(c, &flow_id, &by, disabled_reason.as_deref())?;
            let mut disabled = json!({
                "by":disabled_kind(&by),
                "reason":super::disabled_reason(&by, disabled_reason.as_deref(), waits.map(Reason::sentence_to_person), replacement),
            });
            // For an app that says it in its own words.
            if let (Some(moved), true) = (moved, move_stop) {
                disabled["code"] = json!(moved.code);
            }
            if by == basal_core::restore_at_rest::RESTORE_HOLD {
                disabled["code"] = json!("restored");
            }
            if !removed {
                flow_causes::disabled(&mut disabled, &by, disabled_reason.as_deref(), moved, replacement);
            }
            disabled
        } else {
            Value::Null
        };
        let mut value = json!({
            "flow_id":flow_id,"owner":owner,"version":r.get::<_,Option<u32>>(9)?,"state":state,
            "disabled":disabled,
            "audience":null,"last_run":null,
        });
        if state == "enabled" && moved.is_none()
            && let Some(due) = r.get::<_, Option<i64>>("next_due_ms")?
        {
            value["next_run_at_ms"] = json!(due);
        }
        let projected = r.get::<_, bool>(38)?;
        if projected {
            value["projected"] = json!(true);
        }
        let facts = FlowFacts::read(r, 44)?;
        let home_unconfirmed = facts.restore_home_unconfirmed() || r.get::<_, bool>("saved_author_waits")?;
        let mut actions = if held || projected || removed {
            Vec::new()
        } else {
            facts.allowed(now)
        };
        let mut waiting_attempt = None;
        if let Some(version) = r.get::<_, Option<u32>>(27)? {
            if let Some(code) = r.get::<_, Option<String>>(28)? {
                value["update_pending"] = json!({"version":version,"card_id":null,"code":code});
            } else if let Some(card_id) = r.get::<_, Option<String>>(29)? {
                value["update_pending"] = json!({"version":version,"card_id":card_id});
                if r.get::<_, Option<String>>(30)?.as_deref() == Some(basal_core::cards::WAITING_ON_KEYS) {
                    value["update_pending"]["waiting_on"] = json!("keys");
                    waiting_attempt = r.get::<_, Option<String>>(42)?.map(|install| (card_id, install, true));
                }
            }
        }
        let waiting = |state: Option<String>, disposition: Option<String>| {
            state.as_deref() == Some("pending") && disposition.as_deref() == Some(basal_core::cards::WAITING_ON_KEYS)
        };
        if restored {
            let card = Card::read(r)?;
            let fact = match card.phase() {
                Phase::Paused | Phase::Unconfirmed => None,
                Phase::Confirmed(_) => Some(Fact::WaitingForCard),
                Phase::Keys => {
                    value["waiting_on"] = json!("keys");
                    waiting_attempt = card.card_id.zip(card.install_id).map(|(card, install)| (card, install, false));
                    Some(Fact::WaitingForKey)
                }
                Phase::Declined(Some(reason)) => {
                    value["install_decline_reason"] = json!(reason);
                    Some(Fact::KeyNotGranted)
                }
                Phase::Declined(None) => Some(Fact::ApprovalDeclined),
                Phase::Expired => Some(Fact::ApprovalExpired),
            };
            if let Some(fact) = fact {
                if let Some(disabled) = value["disabled"].as_object_mut() {
                    disabled.remove("causes");
                }
                flow_causes::row(&mut value, fact);
            }
            if actions.contains(&basal_core::flow_actions::UNINSTALL)
                && !home_unconfirmed
                && !matches!(fact, Some(Fact::WaitingForCard | Fact::WaitingForKey))
                && !r.get::<_, bool>("resume_blocked")?
            {
                actions.insert(0, basal_core::flow_actions::RESUME);
            }
        } else if !removed {
            let mut first_key_waiting = false;
            if waiting(r.get(33)?, r.get(34)?) {
                let card_id: String = r.get(32)?;
                if approved.is_some() {
                    value["update_pending"] = json!({"version":r.get::<_,u32>(31)?,"card_id":card_id,"waiting_on":"keys"});
                } else {
                    value["waiting_on"] = json!("keys");
                    first_key_waiting = true;
                }
                waiting_attempt = r.get::<_, Option<String>>(39)?.map(|install| (card_id, install, approved.is_some()));
            } else if approved.is_none() && waiting(r.get(35)?, r.get(36)?) {
                value["waiting_on"] = json!("keys");
                first_key_waiting = true;
                let card_id: String = r.get(40)?;
                waiting_attempt = r.get::<_, Option<String>>(41)?.map(|install| (card_id, install, false));
            }
            let reason: Option<String> = r.get(37)?;
            let key_decline = reason.as_deref().and_then(basal_core::cards::key_decline_reason);
            if let Some(reason) = key_decline {
                value["install_decline_reason"] = json!(reason);
            }
            if approved.is_none() && (!move_stop || moved.is_some()) {
                flow_causes::first_approval(&mut value, moved, key_decline.is_some(), first_key_waiting, r.get("card_waiting")?);
            } else if state == "needs_reconcile" {
                flow_causes::row(&mut value, Fact::NeedsReconcile);
            }
        }
        if removed && disabled_reason.as_deref() == Some("restore_missed") {
            value["over_reason"] = json!(flow_causes::RESTORE_MISSED);
            flow_causes::row(&mut value, Fact::ReminderMissedByRestore);
        } else if let Some(reminder) = r.get::<_, Option<bool>>("undo_skip")? {
            let (sentence, fact) = flow_causes::undo_skip(reminder);
            value["over_reason"] = json!(sentence);
            flow_causes::row(&mut value, fact);
        }
        if !removed
            && let Some(disabled) = flow_causes::residence_hold(c, r.get("residence_owner")?)?
        {
            value["disabled"] = disabled;
        } else if !held && !removed && home_unconfirmed && value["disabled"].is_object() {
            value["disabled"]["reason"] = json!(flow_causes::RESTORE_HOME_UNCONFIRMED);
            flow_causes::row(&mut value["disabled"], Fact::RestoreHomeUnconfirmed);
        }
        let unreadable_schedule = !held && !removed && facts.restore_schedule_unreadable(c, &flow_id)?;
        if unreadable_schedule {
            value["disabled"] = json!({
                "by":"restore", "code":"restored",
                "reason":basal_core::flow_actions::RESTORE_SCHEDULE_UNREADABLE,
            });
            flow_causes::row(&mut value["disabled"], Fact::RestoreScheduleUnreadable);
            actions.retain(|&action| action != basal_core::flow_actions::RESUME);
        }
        value["allowed_actions"] = json!(actions);
        let persona_title: Option<String> = r.get(22)?;
        if let Some(id) = r.get::<_, Option<String>>(15)? {
            let source_kind: String = r.get(16)?;
            value["persona"] = json!({
                "package": package,
                "id": id,
                "source_kind": source_kind,
                "off": r.get::<_, bool>(17)?,
                "reason": r.get::<_, Option<String>>(18)?,
            });
            if source_kind == "module" {
                value["persona"]["module"] = json!(r.get::<_, String>(19)?);
            }
            if let Some(title) = &persona_title {
                value["persona"]["title"] = json!(title);
            }
        }
        let manager = if r.get::<_, bool>(23)? {
            Some((r.get::<_, Option<String>>(24)?, persona_title, r.get::<_, Option<String>>(25)?))
        } else {
            None
        };
        let text = if restore_paused { stored_text(r.get_ref(7)?) } else { r.get(7)? };
        let params = if restore_paused { stored_text(r.get_ref(11)?) } else { r.get(11)? };
        let bound = if restore_paused { stored_text(r.get_ref("bound_params")?) } else { r.get("bound_params")? };
        let expires_at = if restore_paused {
            r.get_ref(12)?.as_i64().ok().filter(|&at| jiff::Timestamp::from_millisecond(at).is_ok())
        } else {
            r.get(12)?
        };
        Ok((value, text, package, params, expires_at,r.get::<_,Option<String>>(14)?,approved.is_some(),restored,r.get::<_,Option<String>>(20)?,manager,r.get::<_,Option<String>>(26)?,removed,waiting_attempt,r.get::<_,bool>(43)?,bound,restore_paused,unreadable_schedule))
    })?.collect::<basal_core::Result<Vec<_>>>()?;
    let mut entries = Vec::new();
    let mut display_cache = copy_display::ApprovedDisplays::default();
    let mut family_titles = BTreeMap::new();
    for (
        mut value,
        text,
        package,
        params,
        expires_at,
        pending,
        approved,
        restored,
        maker,
        manager,
        catalog_approved_card,
        removed,
        waiting_attempt,
        registered,
        bound,
        restore_paused,
        unreadable_schedule,
    ) in rows
    {
        let flow_id = value["flow_id"].as_str().expect("flow id").to_owned();
        if !removed
            && let Some((card_id, install_id, update)) = waiting_attempt
            && let Some(needed) =
                basal_core::cards::connect_needed(c, &flow_id, &card_id, &install_id, now)?
        {
            let attempt = if update {
                &mut value["update_pending"]
            } else {
                &mut value
            };
            attempt["connect_needed"] = needed;
        }
        let read_json = |text: Option<&str>| {
            let value = text.map(parse_json).transpose();
            if restore_paused {
                Ok(value.unwrap_or_default())
            } else {
                value
            }
        };
        let manifest = text
            .as_deref()
            .map(Manifest::parse_stored)
            .transpose()
            .map_err(|e| CoreError::Corrupt(e.to_string()));
        let mut manifest = if restore_paused {
            manifest.unwrap_or_default()
        } else {
            manifest?
        };
        let raw_manifest = read_json(text.as_deref())?.unwrap_or(Value::Null);
        let params = read_json(params.as_deref())?;
        let bound = read_json(bound.as_deref())?;
        let maker = maker.as_deref().map(parse_json).transpose()?;
        let copy_display = if let Some(package) = &package {
            value["params"] = bound.clone().unwrap_or_else(|| json!({}));
            if let Some((persona_id, title, package_owner)) = manager {
                value["managed_by"] =
                    copy_manager(persona_id, title, maker.as_ref(), package_owner.as_deref());
            }
            // Before its first approval a copy shows the version it asks for.
            let version = value["version"].as_u64().filter(|_| approved);
            if restore_paused && manifest.is_none() {
                None
            } else {
                display_cache.get(c, package, version.map(|version| version as u32))?
            }
        } else {
            None
        };
        if let Some(maker) = maker {
            value["made_by"] = maker;
        }
        let mut family_title = None;
        if let Some(m) = &mut manifest {
            // A copy that core keeps has its values too, but no instance row. The
            // row can also show a newer version that waits for its approval, with a
            // setting that the copy has no value for yet.
            if let Some(bound) = bound.as_ref().filter(|bound| {
                m.params
                    .iter()
                    .flat_map(BTreeMap::keys)
                    .all(|name| !bound[name].is_null())
            }) {
                basal_core::templates::effective(m, bound);
            }
            if params.is_some() {
                value["template"] = json!(package);
                if let Some(deadline) =
                    expires_at.and_then(basal_core::templates::instance_deadline)
                {
                    value["expires_at_ms"] = json!(deadline);
                }
                if registered
                    && m.title.is_none()
                    && let Some(package) = &package
                {
                    if !family_titles.contains_key(package) {
                        family_titles.insert(package.clone(), registered_family_title(c, package)?);
                    }
                    family_title = family_titles[package].clone();
                }
            }
            value["title"] = json!(display_title(
                family_title.as_deref().unwrap_or(&flow_id),
                m,
                approved || restored,
                pending.as_deref(),
            )?);
            value["purpose"] = json!(m.purpose);
            if let Some(summary) = purpose_summary(&m.purpose) {
                value["summary"] = json!(summary);
            }
            value["trigger"] = json!(render_trigger(&m.trigger));
            value["when"] = trigger_when(&m.trigger);
            if let Some(ends) = m.ends() {
                value["ends"] = json!(ends);
            }
            // An agent-owned manifest may address its own agent as `$self`.
            // The stored manifest keeps the placeholder; the reader must see
            // the flow's owner instead. That agent is the same
            // one the entry's `owner` names (the flows.owner column the row
            // query stored there), not a re-resolved alias. No other audience
            // kind carries a placeholder, so only the `$self` agent audience
            // is rewritten; with no owner there is no agent to send.
            value["audience"] = match &m.audience {
                Some(Audience::Agent { id }) if id == "$self" => match value["owner"].as_str() {
                    Some(owner) => json!({"kind": "agent", "id": owner}),
                    None => Value::Null,
                },
                _ => json!(m.audience),
            };
            if matches!(m.audience, Some(Audience::Workspace { .. })) {
                value["audience"]["name"] = Value::Null;
            }
        } else {
            value["title"] = json!(flow_id);
            value["purpose"] = Value::Null;
            value["trigger"] = Value::Null;
        }
        if let (Some(package), Some(bound)) = (&package, &bound)
            && let Some(title) = instance_title(package, bound)
        {
            value["title"] = json!(title);
            value["name"] = json!(Name::plain(title));
        }
        if unreadable_schedule {
            hide_restore_timing(&mut value);
        }
        entries.push(Entry {
            value,
            package,
            bound_params: bound.unwrap_or_default(),
            manifest,
            copy_display,
            family_title,
            raw_manifest,
            catalog_approved_card,
            removed,
        });
    }
    Ok(entries)
}

fn copy_manager(
    persona_id: Option<String>,
    title: Option<String>,
    maker: Option<&Value>,
    package_owner: Option<&str>,
) -> Value {
    if let Some(id) = persona_id {
        let mut manager = json!({"kind":"persona","persona_id":id});
        if let Some(title) = title {
            manager["title"] = json!(title);
        }
        return manager;
    }
    // Older copies can lack a recorded maker. Infer who reconciles them from
    // ensure admission: the reserved package owner, or prefrontal for operator-owned
    // and ownerless packages.
    let module = maker
        .filter(|maker| maker["kind"] == "module")
        .and_then(|maker| maker["module"].as_str())
        .or_else(|| package_owner.and_then(|owner| owner.strip_prefix("reserved:")))
        .unwrap_or(CORE_MODULE);
    json!({"kind":"module","module":module})
}

fn last_runs(c: &rusqlite::Connection, flows: &mut [Value]) -> basal_core::Result<()> {
    if flows.is_empty() {
        return Ok(());
    }
    // A newer pending run can be cancelled before an older run finishes.
    // Keep completion order, not admission order, in the phone projection.
    let mut statement = c.prepare_cached("SELECT ended_at,state FROM run_history WHERE flow_id=?1 ORDER BY ended_at DESC,admit_seq DESC,run_id DESC LIMIT 1")?;
    for flow in flows {
        let id = flow["flow_id"].as_str().expect("flow id");
        flow["last_run"] = statement
            .query_row([id], |r| {
                let outcome: String = r.get(1)?;
                let mut row = json!({"at_ms":r.get::<_,i64>(0)?,"outcome":outcome});
                // Keep showing an unrecognized stored outcome as before, but
                // don't attach a cause unless it is a known run state.
                if let Ok(state) = basal_core::RunState::parse(&outcome) {
                    flow_causes::run(&mut row, state);
                }
                Ok(row)
            })
            .optional()?
            .unwrap_or(Value::Null);
    }
    Ok(())
}

fn installs(c: &rusqlite::Connection, flow_id: &str) -> basal_core::Result<Vec<Value>> {
    let mut statement = c.prepare(
        "SELECT i.version,i.code_hash,i.author,i.installed_at,COALESCE(i.approval_kind,CASE WHEN c.card_id IS NOT NULL THEN 'card' ELSE 'unknown' END),i.approval_rule,
            i.state,i.approved_at,c.state,c.decided_at,c.disposition,c.rejected_reason
         FROM installs i LEFT JOIN install_cards c ON c.card_id=(
            SELECT card_id FROM install_cards WHERE flow_id=i.flow_id AND version=i.version ORDER BY created_at DESC,card_id DESC LIMIT 1)
         WHERE i.flow_id=?1 ORDER BY i.version DESC")?;
    Ok(statement.query_map([flow_id], |r| {
        let stored_state: String = r.get(6)?;
        let card_state: Option<String> = r.get(8)?;
        let state = match stored_state.as_str() {
            "approved" | "superseded" => "approved",
            _ => card_state.as_deref().unwrap_or("pending"),
        };
        let author: String = r.get(2)?;
        let requested_by = if author == LOCAL_AUTHOR { "local" } else { &author };
        let hash: Vec<u8> = r.get(1)?;
        let hash: String = hash.iter().map(|b| format!("{b:02x}")).collect();
        let kind: String = r.get::<_,Option<String>>(4)?.unwrap_or_else(||"unknown".into());
        let mut approval = json!({"kind":kind});
        if let Some(rule) = r.get::<_,Option<String>>(5)? {
            approval["rule"] = json!(rule);
        }
        let mut value = json!({"version":r.get::<_,u32>(0)?,"code_hash":hash,"requested_by":requested_by,
            "requested_at_ms":r.get::<_,i64>(3)?,"approval":approval,"state":state});
        if let Some(at) = r.get::<_,Option<i64>>(9)?.or(r.get(7)?) {
            value["decided_at_ms"] = json!(at);
        }
        if state == "pending" && r.get::<_,Option<String>>(10)?.as_deref() == Some(basal_core::cards::WAITING_ON_KEYS) {
            value["waiting_on"] = json!("keys");
        }
        let reason: Option<String> = r.get(11)?;
        if state == "declined" && let Some(reason) = reason.as_deref().and_then(basal_core::cards::key_decline_reason) {
            value["reason"] = json!(reason);
        }
        Ok(value)
    })?.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn catalog_key_declines(c: &rusqlite::Connection, flow_id: &str) -> basal_core::Result<Vec<Value>> {
    let mut statement = c.prepare(
        "SELECT version,lower(hex(code_hash)),card_id,author,created_at,decided_at,rejected_reason
         FROM catalog_copy_cards WHERE flow_id=?1 AND state='declined'
         AND rejected_reason IN ('keys_ended','keys_deadline_elapsed') ORDER BY decided_at DESC,attempt DESC",
    )?;
    Ok(statement.query_map([flow_id], |r| Ok(json!({
        "version":r.get::<_,u32>(0)?,"code_hash":r.get::<_,String>(1)?,
        "approval":{"kind":"flow_install","card_id":r.get::<_,String>(2)?},
        "requested_by":r.get::<_,String>(3)?,"requested_at_ms":r.get::<_,i64>(4)?,
        "decided_at_ms":r.get::<_,i64>(5)?,"state":"declined","reason":r.get::<_,String>(6)?,
    })))?.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn catalog_history(c: &rusqlite::Connection, flow_id: &str) -> basal_core::Result<Vec<Value>> {
    let mut statement = c.prepare(
        "SELECT version,lower(hex(code_hash)),via,card_id,from_version,
                requested_by,requested_at,decided_at,state
         FROM catalog_copy_history WHERE flow_id=?1 ORDER BY seq DESC",
    )?;
    Ok(statement
        .query_map([flow_id], |r| {
            let mut approval = json!({"kind":"flow_install","card_id":r.get::<_,String>(3)?});
            if r.get::<_, String>(2)? == "no_growth" {
                approval["via"] = json!("no_growth");
                approval["from_version"] = json!(r.get::<_, u32>(4)?);
            }
            Ok(json!({
                "version":r.get::<_,u32>(0)?,"code_hash":r.get::<_,String>(1)?,"approval":approval,
                "requested_by":r.get::<_,String>(5)?,"requested_at_ms":r.get::<_,i64>(6)?,
                "decided_at_ms":r.get::<_,i64>(7)?,"state":r.get::<_,String>(8)?,
            }))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

fn runs(limit: u32, log_runs: &[basal_core::RunSummary]) -> basal_core::Result<Vec<Value>> {
    log_runs.iter().rev().take(limit as usize).map(|run| {
        let trigger=parse_json(run.trigger.as_str())?;
        let label=if trigger["kind"]=="schedule" {"schedule".to_owned()} else if let Some(subject)=trigger["event_notice"]["subject"].as_str(){basal_core::events::parse_subject_identity(subject)?.1.to_owned()}else{"manual".to_owned()};
        let mut row = json!({"run_id":run.run_id,"trigger":label,"admitted_at_ms":run.admitted_at,"ended_at_ms":run.ended_at,"outcome":run.state.as_str(),"error_kind":run.error_kind,"error":run.error_detail.as_ref().map(|d|one_line(d,200))});
        flow_causes::run(&mut row, run.state);
        Ok(row)
    }).collect()
}

/// The longest failure line `flow.list` shows, in characters, ellipsis included.
const FAILURE_LINE_CHARS: usize = 200;

const SUMMARY_CHARS: usize = 80;

fn purpose_summary(purpose: &str) -> Option<String> {
    let plain = purpose.replace(
        |ch| matches!(ch, '\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{206f}'),
        "",
    );
    let mut line = one_line(&plain, usize::MAX);
    if line.is_empty() {
        return None;
    }
    let end = line.char_indices().find_map(|(i, ch)| {
        if !matches!(ch, '.' | '!' | '?') {
            return None;
        }
        let end = i + 1;
        let rest = &line[end..];
        // These abbreviations can introduce a capitalized example.
        let word = line[..end].rsplit(' ').next().unwrap_or_default();
        let abbreviation = ch == '.' && matches!(word, "e.g." | "i.e." | "E.g." | "I.e.");
        (rest.is_empty()
            || (!abbreviation
                && rest
                    .strip_prefix(' ')
                    .and_then(|next| next.chars().next())
                    .is_some_and(char::is_uppercase)))
        .then_some(end)
    });
    if let Some(end) = end {
        line.truncate(end);
    }
    if line.chars().count() > SUMMARY_CHARS {
        let (end, _) = line.char_indices().nth(SUMMARY_CHARS - 1)?;
        // If even the first word won't fit, cut it at a character boundary.
        let word_end = if line.as_bytes()[end] == b' ' {
            end
        } else {
            line[..end].rfind(' ').unwrap_or(end)
        };
        line.truncate(word_end);
        line.push('…');
    }
    Some(line)
}

/// A run's stored error detail as `flow.list` shows it: flattened to one plain
/// line like the phone's run list, then cut to [`FAILURE_LINE_CHARS`]
/// characters, ending in an ellipsis when anything was cut.
pub(super) fn failure_line(detail: &str) -> String {
    let line = one_line(detail, usize::MAX);
    if line.chars().count() <= FAILURE_LINE_CHARS {
        return line;
    }
    let mut cut: String = line.chars().take(FAILURE_LINE_CHARS - 1).collect();
    cut.truncate(cut.trim_end().len());
    cut.push('…');
    cut
}

/// Keep registry text and failure details on one plain line, bounded by UTF-8
/// bytes rather than characters so a phone never receives half a code point.
fn one_line(text: &str, max_bytes: usize) -> String {
    let mut plain = String::new();
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else if ch == '\u{1b}' && chars.peek() == Some(&']') {
            chars.next();
            while let Some(next) = chars.next() {
                if next == '\u{7}' {
                    break;
                }
                if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                    chars.next();
                    break;
                }
            }
        } else {
            plain.push(ch);
        }
    }
    let mut line = String::new();
    for word in plain
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|s| !s.is_empty())
    {
        if !line.is_empty() {
            if line.len() == max_bytes {
                break;
            }
            line.push(' ');
        }
        for ch in word.chars() {
            if line.len() + ch.len_utf8() > max_bytes {
                return line.trim_end().to_owned();
            }
            line.push(ch);
        }
    }
    line.trim_end().to_owned()
}

fn trigger_when(trigger: &Trigger) -> Value {
    let one_shot = trigger.events.as_ref().is_none_or(Vec::is_empty)
        && trigger.schedule.as_ref().is_some_and(|s| s.at.is_some());
    let mut when = json!({"repeats": !one_shot});
    if let Some(schedule) = &trigger.schedule {
        let mut fields = serde_json::Map::new();
        for (key, value) in [
            ("cron", &schedule.cron),
            ("interval", &schedule.interval),
            ("at", &schedule.at),
            ("tz", &schedule.tz),
        ] {
            if let Some(value) = value {
                fields.insert(key.into(), json!(value));
            }
        }
        when["schedule"] = Value::Object(fields);
    }
    if let Some(events) = &trigger.events {
        when["events"] = events
            .iter()
            .map(|event| json!({"module":event.module,"name":event.name}))
            .collect::<Vec<_>>()
            .into();
    }
    when
}

fn render_trigger(trigger: &Trigger) -> String {
    let mut parts = Vec::new();
    if let Some(schedule) = &trigger.schedule {
        if let Some(interval) = &schedule.interval {
            let (n, unit) = interval.split_at(interval.len().saturating_sub(1));
            let word = match unit {
                "s" => "second",
                "m" => "minute",
                "h" => "hour",
                "d" => "day",
                _ => "unit",
            };
            parts.push(format!(
                "every {n} {word}{}",
                if n == "1" { "" } else { "s" }
            ));
        }
        if let Some(cron) = &schedule.cron {
            parts.push(format!(
                "cron {cron}, {}",
                schedule.tz.as_deref().unwrap_or("UTC")
            ));
        }
        if let Some(at) = &schedule.at {
            let at = at
                .parse::<jiff::Timestamp>()
                .map(|t| {
                    t.to_zoned(jiff::tz::TimeZone::UTC)
                        .strftime("%Y-%m-%d %H:%M:%S UTC")
                        .to_string()
                })
                .unwrap_or_else(|_| at.clone());
            parts.push(format!("at {at}"));
        }
        for part in &mut parts {
            *part = one_line(part, usize::MAX);
        }
    }
    for event in trigger.events.iter().flatten() {
        let mut line = format!("on {} {}", event.module, event.name);
        if !event.header_match.is_empty() {
            line.push_str(" (");
            line.push_str(
                &event
                    .header_match
                    .iter()
                    .map(|(key, value)| {
                        let label = if value == "$self" {
                            "this Fonso"
                        } else {
                            value
                        };
                        format!("{key} {label}")
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            line.push(')');
        }
        if let Some(max_age) = &event.max_age {
            line.push_str(&format!(" (ignores events older than {max_age})"));
        }
        // Versions can share a description. Compare the full display text so
        // different filters and age limits stay visible in declaration order.
        let line = one_line(&line, usize::MAX);
        if !parts.contains(&line) {
            parts.push(line);
        }
    }
    parts.join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phone_flows_summary_uses_first_sentence_and_word_boundaries() {
        for (purpose, expected) in [
            (
                "Open e.g. README.md in v2.1. Check again.",
                "Open e.g. README.md in v2.1.",
            ),
            ("Open config.json!\nÉdit it next.", "Open config.json!"),
            ("Ready? yes. Next step.", "Ready? yes."),
            (
                "Use\tRea\u{202e}dme\u{0000}now.\x1b[31m\nAnother line.",
                "Use Readme now.",
            ),
            (
                "Uses an unpunctuated purpose",
                "Uses an unpunctuated purpose",
            ),
        ] {
            assert_eq!(
                purpose_summary(purpose).as_deref(),
                Some(expected),
                "{purpose}"
            );
        }
        assert_eq!(purpose_summary("\n\x1b[31m\u{202e}"), None);
        assert_eq!(purpose_summary(&"é".repeat(80)), Some("é".repeat(80)));
        assert_eq!(
            purpose_summary(&"é".repeat(81)),
            Some(format!("{}…", "é".repeat(79)))
        );
        assert_eq!(
            purpose_summary(&format!("{} Next word", "é".repeat(79))),
            Some(format!("{}…", "é".repeat(79)))
        );
    }

    #[test]
    fn phone_flows_kind_resolves_chains_and_bounds_cycles() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE package_owners(package TEXT PRIMARY KEY, superseded_by TEXT);
             INSERT INTO package_owners VALUES ('old','middle'),('middle','current'),('one','two'),('two','one');",
        )
        .unwrap();
        let mut successors = BTreeMap::new();
        assert_eq!(kind_id(&c, "old", &mut successors).unwrap(), "current");
        assert_eq!(kind_id(&c, "middle", &mut successors).unwrap(), "current");
        assert_eq!(kind_id(&c, "one", &mut successors).unwrap(), "one");
        assert_eq!(kind_words("current", &Value::Null), json!({"id":"current"}));
    }

    fn render(value: Value) -> String {
        render_trigger(&serde_json::from_value(value).unwrap())
    }

    #[test]
    fn combined_trigger_render_shows_both_parts() {
        let manifest = Manifest::parse(
            &json!({
                "id":"diagnosis", "version":1, "purpose":"Receive findings with a backstop.",
                "explanation":"Read findings after a notice or on the slow schedule.",
                "trigger":{"schedule":{"interval":"6h"},
                    "events":[{"module":"synapse","name":"findings_changed","version":1}]}
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            render_trigger(&manifest.trigger),
            "every 6 hours; on synapse findings_changed"
        );
        assert_eq!(
            trigger_when(&manifest.trigger),
            json!({"schedule":{"interval":"6h"},"events":[{"module":"synapse","name":"findings_changed"}],"repeats":true})
        );
    }

    #[test]
    fn phone_trigger_renderer_covers_schedules_and_multiple_events() {
        for (spec, expected) in [
            (json!({"interval":"5m"}), "every 5 minutes"),
            (json!({"interval":"1h"}), "every 1 hour"),
            (json!({"interval":"90s"}), "every 90 seconds"),
            (json!({"interval":"2d"}), "every 2 days"),
            (
                json!({"cron":"*/5 * * * *","tz":"Europe/Madrid"}),
                "cron */5 * * * *, Europe/Madrid",
            ),
            (json!({"cron":"0 * * * *"}), "cron 0 * * * *, UTC"),
            (
                json!({"at":"2026-10-24T09:00:00Z"}),
                "at 2026-10-24 09:00:00 UTC",
            ),
        ] {
            assert_eq!(render(json!({"schedule":spec})), expected);
        }
        assert_eq!(
            render(json!({"events":[
                {"module":"plexus","name":"github_ci_job_failed","version":1,"match":{"repo":"cortexkit/*"}},
                {"module":"broca","name":"run.ended","version":1}
            ]})),
            "on plexus github_ci_job_failed (repo cortexkit/*); on broca run.ended"
        );
        assert_eq!(
            render(
                json!({"events":[{"module":"plexus","name":"changed","version":1,"max_age":"6h"}]})
            ),
            "on plexus changed (ignores events older than 6h)"
        );
    }

    #[test]
    fn event_versions_share_one_description_but_keep_their_subscriptions() {
        let names = [
            "github_pr_changed",
            "github_issue_changed",
            "github_release_published",
        ];
        let mut events = Vec::new();
        for version in [1, 2] {
            for name in names {
                events.push(json!({"module":"plexus", "name":name, "version":version,
                    "match":{"repo":"example/project"}}));
            }
        }
        let trigger = serde_json::from_value(json!({"events": events})).unwrap();
        assert_eq!(
            render_trigger(&trigger),
            "on plexus github_pr_changed (repo example/project); on plexus github_issue_changed (repo example/project); on plexus github_release_published (repo example/project)"
        );
        let structured = trigger_when(&trigger);
        let rows = structured["events"].as_array().unwrap();
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[..3], rows[3..]);
    }

    #[test]
    fn event_descriptions_keep_distinct_filters_and_age_limits() {
        assert_eq!(
            render(json!({"schedule":{"interval":"6h"},"events":[
                {"module":"news","name":"changed","version":1,"match":{"topic":"a"}},
                {"module":"news","name":"changed","version":2,"match":{"topic":"b"}},
                {"module":"news","name":"changed","version":3,"match":{"topic":"a"},"max_age":"1h"},
                {"module":"news","name":"changed","version":4,"match":{"topic":"  a"}},
                {"module":"news","name":"changed","version":5,"match":{"topic":"a"},"max_age":"1h"}
            ]})),
            "every 6 hours; on news changed (topic a); on news changed (topic b); on news changed (topic a) (ignores events older than 1h)"
        );
    }

    #[test]
    fn phone_failure_line_is_plain_bounded_utf8() {
        let line = one_line(&format!("broken\n\t\u{1b}[31m{}", "é".repeat(200)), 200);
        assert!(!line.chars().any(char::is_control));
        assert!(line.len() <= 200);
        assert!(line.starts_with("broken é"));
        assert_eq!(
            one_line(
                "a\u{1b}]8;;https://example.invalid\u{7}link\u{1b}]8;;\u{1b}\\z",
                200
            ),
            "alinkz"
        );
        assert_eq!(one_line(" \n hello\rworld\t", 200), "hello world");
    }

    #[test]
    fn list_failure_line_is_one_line_and_cut_with_an_ellipsis() {
        assert_eq!(
            failure_line("HostError: no\n    at run"),
            "HostError: no at run"
        );
        let exact = "é".repeat(FAILURE_LINE_CHARS);
        assert_eq!(failure_line(&exact), exact);
        let cut = failure_line(&format!("{exact}x"));
        assert_eq!(cut.chars().count(), FAILURE_LINE_CHARS);
        assert_eq!(cut, format!("{}…", "é".repeat(FAILURE_LINE_CHARS - 1)));
    }

    struct SlowMembershipCatalog {
        inner: basal_host::MockCatalog,
        delay: std::time::Duration,
    }

    impl basal_host::Catalog for SlowMembershipCatalog {
        fn event(
            &self,
            module: &str,
            name: &str,
            version: u32,
        ) -> Option<basal_host::catalog::EventDecl> {
            self.inner.event(module, name, version)
        }
        fn op(&self, module: &str, op: &str) -> Option<basal_host::catalog::OpDecl> {
            self.inner.op(module, op)
        }
        fn agent_known(&self, agent: &str) -> Result<bool, basal_host::transport::WireError> {
            self.inner.agent_known(agent)
        }
        fn agent_id(
            &self,
            agent: &str,
        ) -> Result<Option<String>, basal_host::transport::WireError> {
            self.inner.agent_id(agent)
        }
        fn resolve_agents(
            &self,
            agents: &[&str],
        ) -> Result<Vec<Option<String>>, basal_host::transport::WireError> {
            self.inner.resolve_agents(agents)
        }
        fn workspaces_of(
            &self,
            agent_id: &str,
        ) -> Result<Vec<String>, basal_host::transport::WireError> {
            std::thread::sleep(self.delay);
            self.inner.workspaces_of(agent_id)
        }
    }

    fn slow_read_module(catalog: std::sync::Arc<dyn basal_host::Catalog>) -> Module {
        use crate::module::{Hosts, ModuleConfig};
        use crate::pool::{PoolConfig, ProcessSpawner};
        use crate::process::WorkerLaunch;
        use basal_core::{Clock, Config, Durability, InstallGate, NoHooks};
        use std::sync::Arc;
        let dir = basal_core::test_support::timestamp_scratch("phone-flows-slow", "sdk");
        let mut pool = PoolConfig::new(dir.join("unused-worker"), WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let spawner = Arc::new(ProcessSpawner::new(&pool));
        Module::start(
            ModuleConfig {
                store_path: dir.join("store.db"),
                durability: Durability::throwaway(),
                runtime: Config {
                    clock: Clock::manual(1_777_593_600_000),
                    install_gate: InstallGate::Off,
                    ..Config::default()
                },
                pool,
                engine: Default::default(),
                dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry-run")),
            },
            Hosts {
                host: Arc::new(basal_host::mock::MockHost::new()),
                transport: Arc::new(crate::unconfigured::UnconfiguredTransport),
                catalog,
                consent: Arc::new(basal_host::MockConsent::new()),
                hooks: Arc::new(NoHooks),
            },
            spawner,
        )
        .unwrap()
    }

    #[test]
    fn slow_membership_lookup_logs_one_slow_flow_read_line() {
        use basal_host::test_support::logs::CapturedLogs;
        use std::sync::Arc;
        let catalog: Arc<dyn basal_host::Catalog> = Arc::new(SlowMembershipCatalog {
            inner: basal_host::MockCatalog::standard(),
            delay: std::time::Duration::from_millis(2_100),
        });
        let module = slow_read_module(catalog);
        let logs = CapturedLogs::default();
        let reply = module
            .handle(
                &Caller::Operator,
                "flow.overview",
                json!({"agent_id": "agent_slow"}),
            )
            .unwrap();
        assert!(reply.get("flows").is_some());
        let events = logs.0.lock().unwrap();
        assert_eq!(
            events.len(),
            1,
            "expected one slow-read line, got {events:?}"
        );
        assert_eq!(events[0].0, tracing::Level::WARN);
        let line = &events[0].1;
        for field in [
            "slow flow read",
            "flow.overview",
            "total_ms=",
            "entries_ms=",
            "agents_ms=",
            "workspaces=",
            "workspaces_ms=",
            "membership_ms=",
            "last_runs_ms=",
            "rows=",
        ] {
            assert!(line.contains(field), "missing {field}: {line}");
        }
        assert!(
            !line.contains("agent_slow"),
            "slow line must not carry agent ids: {line}"
        );
    }

    #[test]
    fn fast_overview_logs_nothing() {
        use basal_host::test_support::logs::CapturedLogs;
        use std::sync::Arc;
        let catalog: Arc<dyn basal_host::Catalog> = Arc::new(basal_host::MockCatalog::standard());
        let module = slow_read_module(catalog);
        let logs = CapturedLogs::default();
        module
            .handle(&Caller::Operator, "flow.overview", json!({}))
            .unwrap();
        let events = logs.0.lock().unwrap();
        assert!(events.is_empty(), "fast call must log nothing: {events:?}");
    }
}
