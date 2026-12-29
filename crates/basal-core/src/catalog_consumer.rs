//! Installed catalog bytes are not package approvals. This module prepares a
//! generation with the writer free, then applies the prepared data atomically.

use basal_host::catalog::OpKind;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use crate::classify_cost::{self, ToolPolicies, ToolPolicy};
use crate::grant_growth::{self, GrantVersion, Growth};
use crate::manifest::{IntakeKind, ManifestError};
use crate::packages::RegistrationIntake;
use crate::persona::{BoundViolation, OpKinds, OpObservation};
use crate::restore_at_rest::catalog::{DeniedPin, Marker};
use crate::{CoreError, InstallError, Manifest, RestoreHold, Runtime, install, packages};
use confirmation::{ReleasedCatalogPosition, released_marker};
use held::GenerationEvidence;

pub mod confirmation;
pub mod held;

#[derive(Debug)]
pub enum Error {
    Content { field: String, reason: String },
    Transient(InstallError),
    Store(CoreError),
}

impl Error {
    fn content(field: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Content {
            field: field.into(),
            reason: reason.into(),
        }
    }
}

impl From<CoreError> for Error {
    fn from(error: CoreError) -> Self {
        Self::Store(error)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        CoreError::from(error).into()
    }
}

fn validate_error(error: InstallError) -> Error {
    if install::catalog_validation_unavailable(&error) {
        return Error::Transient(error);
    }
    let field: &str = match &error {
        InstallError::Manifest(ManifestError::TemplateBoundInvalid { field, reason }) => {
            return Error::content(field.as_str(), format!("template_bound_invalid: {reason}"));
        }
        InstallError::UnknownAgent { field, .. } | InstallError::MissingRoot { field, .. } => field,
        InstallError::ScriptTooLarge { .. } => "script",
        _ => "manifest",
    };
    Error::content(field, error.to_string())
}

pub struct Root {
    pub item_id: String,
    pub incarnation: String,
    pub catalog_semver: String,
    pub archive_sha256: String,
    pub package: String,
    pub version: u32,
    pub script: String,
    pub manifest: String,
}

pub struct RevokedPin<'a> {
    pub item_id: &'a str,
    pub catalog_semver: &'a str,
    pub archive_sha256: &'a str,
}

impl RevokedPin<'_> {
    fn matches_root(&self, root: &Root) -> bool {
        self.item_id == root.item_id
            && self.catalog_semver == root.catalog_semver
            && self.archive_sha256 == root.archive_sha256
    }
}

pub struct PreparedRoot {
    root: Root,
    hash: [u8; 32],
    manifest: Manifest,
    observed: Option<Observations>,
    connect_ref: Option<String>,
}

impl PreparedRoot {
    pub fn root(&self) -> &Root {
        &self.root
    }

    pub fn providers(&self) -> impl Iterator<Item = &str> {
        self.manifest
            .secrets
            .iter()
            .flatten()
            .filter_map(|secret| secret.provider())
    }

    /// Only an installed generation entry supplies the vault connection reference.
    pub fn with_generation_connect_ref(mut self, connect_ref: Option<String>) -> Self {
        self.connect_ref = connect_ref.filter(|value| !value.is_empty());
        self
    }
}

#[derive(Debug, Serialize)]
pub struct Update {
    pub wider: bool,
    pub clears_values: bool,
    pub growth: Vec<Growth>,
}

pub struct Review {
    pub code_hash: [u8; 32],
    pub previous: Option<(String, String)>,
    pub update: Option<Update>,
    /// Whether this is an update that needs no new grant, secret or trigger.
    pub asks_nothing_new: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Progress {
    /// Basal's local commit sequence, seeded from the stored value on upgrade.
    pub committed: i64,
    pub committed_id: Option<String>,
    /// The latest settled local sequence, including one skipped or refused upstream.
    pub acked: i64,
}

pub enum ActiveReconcile {
    Complete,
    SupersededRead,
    Held(Vec<String>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Commit {
    Ignored,
    SupersededRead,
    Applied {
        observation_changed: bool,
        reserved_cards: bool,
        kind_changes: Vec<KindChange>,
    },
}

#[derive(Clone, Copy)]
pub enum ReleasedCatalogTarget {
    Ready,
    Active,
    ActiveForWaitingInstall,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindChange {
    pub package: String,
    pub from_version: u32,
    pub to_version: u32,
}

#[derive(Serialize, Deserialize)]
struct StoredKind {
    module: String,
    op: String,
    kind: String,
}

struct Observations {
    kinds: OpKinds,
    policies: ToolPolicies,
}

impl Observations {
    fn encode_kinds(&self) -> crate::Result<String> {
        let rows: Vec<_> = self
            .kinds
            .iter()
            .filter_map(|((module, op), observation)| {
                let OpObservation::Resolved { kind, .. } = observation else {
                    return None;
                };
                Some(StoredKind {
                    module: module.clone(),
                    op: op.clone(),
                    kind: kind.as_str().into(),
                })
            })
            .collect();
        serde_json::to_string(&rows).map_err(|e| CoreError::Corrupt(e.to_string()))
    }

    fn load(conn: &Connection, package: &str, version: u32, text: &str) -> crate::Result<Self> {
        let rows: Vec<StoredKind> = serde_json::from_str(text)
            .map_err(|e| CoreError::Corrupt(format!("catalog op kinds: {e}")))?;
        let policies = classify_cost::load_catalog(conn, package, version)?;
        let mut kinds = OpKinds::new();
        for row in rows {
            let key = (row.module, row.op);
            let kind = match row.kind.as_str() {
                "query" => OpKind::Query,
                "mutate" => OpKind::Mutate,
                _ => {
                    return Err(CoreError::Corrupt(format!(
                        "unknown catalog op kind {}",
                        row.kind
                    )));
                }
            };
            let model_tool = policies.get(&key) == Some(&ToolPolicy::Classify);
            kinds.insert(key, OpObservation::Resolved { kind, model_tool });
        }
        Ok(Self { kinds, policies })
    }

    fn grant<'a>(&'a self, manifest: &'a Manifest) -> GrantVersion<'a> {
        GrantVersion {
            manifest,
            kinds: Some(&self.kinds),
            policies: &self.policies,
        }
    }

    fn disagrees(&self, stored: &Self) -> bool {
        self.kinds
            .iter()
            .any(|(op, kind)| stored.kinds.get(op).is_some_and(|old| old != kind))
            || self
                .policies
                .iter()
                .any(|(op, policy)| stored.policies.get(op).is_some_and(|old| old != policy))
    }
}

pub(crate) struct StoredGrants {
    pub(crate) manifest: Manifest,
    observed: Observations,
}

impl StoredGrants {
    // Waiting history is not evidence that an existing approval covers an update.
    pub(crate) fn checked_previous(
        conn: &Connection,
        package: &str,
        version: u32,
    ) -> crate::Result<Option<Self>> {
        let waiting = conn.query_row(
            "SELECT awaiting_local_check FROM catalog_installs WHERE package=?1 AND version=?2",
            params![package, version],
            |row| row.get::<_, bool>(0),
        )?;
        if waiting {
            return Ok(None);
        }
        Self::load(conn, package, version).map(Some)
    }

    pub(crate) fn load(conn: &Connection, package: &str, version: u32) -> crate::Result<Self> {
        let (manifest, kinds): (String, String) = conn.query_row(
            "SELECT manifest,op_kinds FROM catalog_installs WHERE package=?1 AND version=?2",
            params![package, version],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(Self {
            manifest: Manifest::parse_stored(&manifest)
                .map_err(|error| CoreError::Corrupt(error.to_string()))?,
            observed: Observations::load(conn, package, version, &kinds)?,
        })
    }

    pub(crate) fn growth_from(&self, previous: &Self) -> Vec<Growth> {
        grant_growth::compare(
            previous.observed.grant(&previous.manifest),
            self.observed.grant(&self.manifest),
        )
    }
}

/// The version's manifest if installing its package also approves a copy that
/// starts with it now, or changes to it. Select the active version before this.
pub(crate) fn catalog_install_approval(
    conn: &Connection,
    package: &str,
    version: u32,
    hash: &[u8],
) -> crate::Result<Option<Manifest>> {
    install_approval(conn, package, version, hash, |manifest, kinds| {
        crate::persona::persona_bound(manifest, kinds)?;
        crate::persona::catalog_install_bound(manifest, kinds)
    })
}

/// Whether a run may go on under the older version that its copy was approved
/// with, while the package is installed. An earlier build also covered changes
/// outside Agent Coordination; what it approved stands until the run ends.
pub(crate) fn catalog_install_covers_run(
    conn: &Connection,
    package: &str,
    version: u32,
    hash: &[u8],
) -> crate::Result<bool> {
    let approval = install_approval(conn, package, version, hash, crate::persona::persona_bound)?;
    Ok(approval.is_some())
}

fn install_approval(
    conn: &Connection,
    package: &str,
    version: u32,
    hash: &[u8],
    check_bound: impl FnOnce(&Manifest, &OpKinds) -> Result<(), BoundViolation>,
) -> crate::Result<Option<Manifest>> {
    let stored: Option<(String, String)> = conn.query_row(
        "SELECT manifest,op_kinds FROM checked_catalog_installs i
         WHERE package=?1 AND version=?2 AND code_hash=?3 AND revoked_at IS NULL
         AND connect_refs IS NULL
          AND EXISTS (SELECT 1 FROM checked_catalog_installs active
                      WHERE active.package=i.package AND active.installed=1 AND active.revoked_at IS NULL)",
        params![package, version, hash],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let Some((manifest, kinds)) = stored else {
        return Ok(None);
    };
    let manifest =
        Manifest::parse_stored(&manifest).map_err(|error| CoreError::Corrupt(error.to_string()))?;
    let reason = catalog_install_uncovered_reason(
        conn,
        package,
        version,
        &manifest,
        &kinds,
        false,
        check_bound,
    )?;
    Ok(reason.is_none().then_some(manifest))
}

/// Check the grants of a version already selected from the catalog store.
pub(crate) fn catalog_install_uncovered_reason(
    conn: &Connection,
    package: &str,
    version: u32,
    manifest: &Manifest,
    kinds: &str,
    has_connect_refs: bool,
    check_bound: impl FnOnce(&Manifest, &OpKinds) -> Result<(), BoundViolation>,
) -> crate::Result<Option<&'static str>> {
    if manifest.secrets.is_some() {
        return Ok(Some("secrets"));
    }
    if has_connect_refs {
        return Ok(Some("connect_ref"));
    }
    let observed = Observations::load(conn, package, version, kinds)?;
    Ok(check_bound(manifest, &observed.kinds)
        .is_err()
        .then_some("bound"))
}

pub(crate) fn owns(conn: &Connection, package: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1)",
        [package],
        |row| row.get(0),
    )
}

fn progress(conn: &Connection) -> crate::Result<Progress> {
    Ok(conn.query_row(
        "SELECT committed, committed_id, acked FROM catalog_generation",
        [],
        |row| {
            Ok(Progress {
                committed: row.get(0)?,
                committed_id: row.get(1)?,
                acked: row.get(2)?,
            })
        },
    )?)
}

// Repeated under the write lock: another writer could register the id or
// store this version while validation was reading the catalogs.
fn check_identity(conn: &Connection, root: &Root, hash: &[u8; 32]) -> Result<Option<i64>, Error> {
    if packages::is_registered(conn, &root.package)? {
        return Err(Error::content(
            "id",
            format!("{} is already registered", root.package),
        ));
    }
    let stored = conn
        .query_row(
            "SELECT code_hash,generation FROM catalog_installs WHERE package=?1 AND version=?2",
            params![root.package, root.version],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get(1)?)),
        )
        .optional()?;
    match stored {
        Some((stored, _)) if stored != hash => Err(Error::content(
            "version",
            "this version already has different bytes",
        )),
        Some((_, generation)) => Ok(Some(generation)),
        None => Ok(None),
    }
}

fn held_review_unavailable() -> CoreError {
    CoreError::Unavailable("restore Catalog evidence is unavailable".into())
}

fn pending_withdrawal(marker: &Marker, package: &str) -> bool {
    marker
        .selection
        .as_ref()
        .is_some_and(|selection| selection.pending_withdrawals.contains(package))
}

impl Runtime {
    pub fn catalog_progress(&self) -> crate::Result<Progress> {
        self.store().read(progress)
    }

    pub fn prepare_catalog_root(&self, root: Root) -> Result<PreparedRoot, Error> {
        self.prepare_catalog_root_inner(root, false)
    }

    /// Validate a flow for display only if its exact version is already installed.
    pub fn prepare_present_catalog_root(&self, root: Root) -> Result<PreparedRoot, Error> {
        self.prepare_catalog_root_inner(root, true)
    }

    /// Whether any version of a catalog package is installed on this
    /// computer, matched by its Basal id `package` or its catalog name
    /// `item_id`.
    pub fn catalog_package_installed(&self, package: &str, item_id: &str) -> Result<bool, Error> {
        Ok(self.read_catalog_review(|conn, held| {
            if let Some(marker) = held {
                let mut stmt = conn.prepare_cached(
                    "SELECT package FROM catalog_installs
                     WHERE installed=1 AND (package=?1 OR item_id=?2) AND generation>?3",
                )?;
                let mut matches =
                    stmt.query(params![package, item_id, marker.preparation_sequence])?;
                while let Some(row) = matches.next()? {
                    let name: String = row.get(0)?;
                    if !pending_withdrawal(marker, &name) {
                        return Ok(true);
                    }
                }
                return Ok(false);
            }
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_installs
                 WHERE installed=1 AND (package=?1 OR item_id=?2))",
                params![package, item_id],
                |row| row.get(0),
            )?)
        })?)
    }

    fn read_catalog_review<T>(
        &self,
        read: impl FnOnce(&Connection, Option<&Marker>) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let store = self.store();
        match store.restore_hold() {
            RestoreHold::Absent => store.read(|conn| read(conn, None)),
            RestoreHold::Invalid(_) => Err(held_review_unavailable()),
            RestoreHold::Held(summary) => store.read(|conn| {
                let tx = conn.unchecked_transaction()?;
                let state = store
                    .read_held_catalog_state(&tx)?
                    .filter(|state| state.position.run_id() == summary.run_id)
                    .ok_or_else(held_review_unavailable)?;
                let result = read(&tx, Some(&state.marker))?;
                tx.commit()?;
                Ok(result)
            }),
        }
    }

    fn catalog_intake(&self, root: &Root) -> Result<RegistrationIntake, Error> {
        let RegistrationIntake { manifest, hash } =
            RegistrationIntake::new(&root.script, &root.manifest).map_err(|error| match error {
                packages::PackageError::Install(error) => validate_error(error),
                _ => Error::content("id", format!("{error:?}")),
            })?;
        if manifest.id != root.package {
            return Err(Error::content(
                "id",
                "the manifest id differs from the catalog mapping",
            ));
        }
        if manifest.version != root.version {
            return Err(Error::content(
                "version",
                "the manifest version differs from the catalog mapping",
            ));
        }
        // Check even previously stored versions, which skip observation below.
        if !self.config().catalog_secrets
            && manifest.secrets.as_ref().is_some_and(|secrets| {
                manifest.params.is_some()
                    || secrets.is_empty()
                    || secrets.iter().any(|secret| secret.provider().is_none())
            })
        {
            return Err(Error::content(
                "secrets",
                "catalog_secrets_unsupported: Flows that declare secrets cannot be installed \
                 through the catalog yet. Install this flow as your own flow instead.",
            ));
        }
        Ok(RegistrationIntake { manifest, hash })
    }

    fn prepare_catalog_root_inner(
        &self,
        root: Root,
        require_present: bool,
    ) -> Result<PreparedRoot, Error> {
        let intake = self.catalog_intake(&root)?;
        let reuse = self.read_catalog_review(|conn, held| {
            if require_present {
                // Historical rows do not prove this catalog version is installed now.
                let matches: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1 AND version=?2
                     AND item_id=?3 AND catalog_semver=?4 AND code_hash=?5 AND installed=1)",
                    params![
                        root.package,
                        root.version,
                        root.item_id,
                        root.catalog_semver,
                        intake.hash.as_slice()
                    ],
                    |row| row.get(0),
                )?;
                if !matches {
                    return Ok(Err(Error::content(
                        "status",
                        "not installed at this version with these bytes",
                    )));
                }
            }
            Ok(check_identity(conn, &root, &intake.hash).map(|stored| {
                // A present entry is for display, not a review of a new grant.
                stored.is_some_and(|generation| {
                    require_present
                        || held.is_none_or(|marker| generation > marker.preparation_sequence)
                })
            }))
        })??;
        self.finish_catalog_preparation(root, intake, reuse)
    }

    fn finish_catalog_preparation(
        &self,
        root: Root,
        RegistrationIntake { manifest, hash }: RegistrationIntake,
        reuse_observation: bool,
    ) -> Result<PreparedRoot, Error> {
        let observed = if reuse_observation {
            None
        } else {
            Some(self.observe_catalog_root(&manifest)?)
        };
        Ok(PreparedRoot {
            root,
            manifest,
            hash,
            observed,
            connect_ref: None,
        })
    }

    fn observe_catalog_root(&self, manifest: &Manifest) -> Result<Observations, Error> {
        manifest
            .check_for_intake(IntakeKind::CatalogPackage)
            .map_err(InstallError::Manifest)
            .map_err(validate_error)?;
        let mut kinds = OpKinds::new();
        let validation = install::validate_observed(
            manifest,
            crate::decisions::OPERATOR_ACTOR,
            self.catalog(),
            &self.config().shell_denylist,
            false,
            true,
            Some(&mut kinds),
        )
        .map_err(validate_error)?;
        // $self is resolved only when a specific agent asks to use the flow.
        let agents: Vec<_> = manifest
            .agents()
            .into_iter()
            .filter(|(_, agent)| *agent != "$self")
            .collect();
        if !agents.is_empty() {
            let names: Vec<_> = agents.iter().map(|(_, agent)| *agent).collect();
            let resolved = self.catalog().resolve_agents(&names).map_err(|error| {
                Error::Transient(InstallError::AgentRegistryUnavailable(format!("{error:?}")))
            })?;
            if resolved.len() != names.len() {
                return Err(Error::Transient(InstallError::AgentRegistryUnavailable(
                    "incomplete agent registry reply".into(),
                )));
            }
            for ((field, agent), stable) in agents.into_iter().zip(resolved) {
                let stable = stable
                    .ok_or_else(|| Error::content(field, format!("unknown agent {agent}")))?;
                if field == "audience.id" && stable != agent {
                    return Err(Error::content(
                        field,
                        "the audience must name a stable agent id",
                    ));
                }
            }
        }
        Ok(Observations {
            kinds,
            policies: validation.tool_policies,
        })
    }

    pub fn review_catalog_root(&self, prepared: &PreparedRoot) -> Result<Review, Error> {
        let epoch = &self.store().held_catalog_evidence_epoch;
        let before = epoch.load(Ordering::Acquire);
        Ok(self.read_catalog_review(|conn, held| {
            let package = &prepared.root.package;
            let copied_through = held.map(|marker| marker.preparation_sequence);
            let new_review = || Review { code_hash: prepared.hash, previous: None, update: None, asks_nothing_new: false };
            if held.is_some_and(|marker| pending_withdrawal(marker, package)) {
                return Ok(new_review());
            }
            let active = conn.query_row(
                "SELECT version,manifest,script,op_kinds FROM checked_catalog_installs
                 WHERE package=?1 AND installed=1 AND (?2 IS NULL OR generation>?2)",
                params![package, copied_through], |row| Ok((row.get::<_, u32>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?)),
            ).optional()?;
            let Some((version, previous, script, kinds)) = active else {
                return Ok(new_review());
            };
            let (update, asks_nothing_new) = if version == prepared.root.version { (None, false) } else {
                let prev = Manifest::parse_stored(&previous).map_err(|e| CoreError::Corrupt(e.to_string()))?;
                let prev_observed = Observations::load(conn, package, version, &kinds)?;
                let target_waits: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1 AND version=?2
                      AND awaiting_local_check=1)",
                    params![package, prepared.root.version], |row| row.get(0),
                )?;
                if target_waits {
                    return Ok(Review { previous: Some((previous, script)), ..new_review() });
                }
                let stored;
                let next_observed = if let Some(observed) = &prepared.observed { observed } else {
                    let kinds: String = conn.query_row(
                        "SELECT op_kinds FROM checked_catalog_installs WHERE package=?1 AND version=?2
                         AND (?3 IS NULL OR generation>?3)",
                        params![package, prepared.root.version, copied_through], |row| row.get(0),
                    ).map_err(|error| match error {
                        rusqlite::Error::QueryReturnedNoRows if held.is_some() => held_review_unavailable(),
                        other => other.into(),
                    })?;
                    stored = Observations::load(conn, package, prepared.root.version, &kinds)?;
                    &stored
                };
                let growth = grant_growth::compare(prev_observed.grant(&prev), next_observed.grant(&prepared.manifest));
                // An absent `asks` member is the safe default: Entorhinal leaves the
                // decision to a person. Emit false only for an actual update with no
                // grant growth and no secret/key needs in either manifest. Grant growth
                // compares trigger publisher modules, not whole triggers, so exact
                // trigger equality also guards schedules, creation runs and event
                // filters without changing the update-card comparison.
                let asks_nothing_new = growth.is_empty()
                    && prev.trigger == prepared.manifest.trigger
                    && prev.secrets.is_none()
                    && prepared.manifest.secrets.is_none();
                let asks_nothing_new = if let Some(marker) = held.filter(|_| asks_nothing_new) {
                    match (&marker.selection, &marker.confirmation) {
                        (Some(selection), Some(confirmation)) => confirmation
                            .packages.get(package).is_some_and(|identity| identity.version == version)
                            && held::selected_rows_match(conn, selection)?
                            // An entire evidence save can race this SQLite snapshot.
                            && before & 1 == 0 && epoch.load(Ordering::Acquire) == before,
                        _ => false,
                    }
                } else {
                    asks_nothing_new
                };
                (Some(Update {
                    wider: !growth.is_empty(),
                    clears_values: prev.state_epoch != prepared.manifest.state_epoch,
                    growth,
                }), asks_nothing_new)
            };
            Ok(Review { code_hash: prepared.hash, previous: Some((previous, script)), update, asks_nothing_new })
        })?)
    }

    /// Whether this store lacks a flow package of an active generation, or its
    /// exact version. `flows` lists catalog names, catalog versions and archive
    /// digests. If this store has committed the generation before, it lacks
    /// nothing: the rows of replaced versions are kept, and a package stays
    /// installed for as long as the active generation names it.
    pub fn catalog_lacks_any(&self, flows: &[(&str, &str, &str)]) -> crate::Result<bool> {
        self.catalog_lacks(flows, false)
    }

    pub fn catalog_lacks_checked_or_absent(
        &self,
        flows: &[(&str, &str, &str)],
    ) -> crate::Result<bool> {
        self.catalog_lacks(flows, true)
    }

    fn catalog_lacks(
        &self,
        flows: &[(&str, &str, &str)],
        ignore_waiting: bool,
    ) -> crate::Result<bool> {
        self.store().read(|conn| {
            let mut lacks = conn.prepare(
                "SELECT NOT EXISTS(SELECT 1 FROM catalog_installs WHERE item_id=?1 AND installed=1)
                     OR NOT EXISTS(SELECT 1 FROM catalog_installs
                         WHERE item_id=?1 AND catalog_semver=?2 AND archive_sha256=?3)",
            )?;
            for (item_id, semver, archive) in flows {
                if ignore_waiting
                    && let Some(package) = basal_host::catalog_consumer::map_name(item_id)
                    && conn.prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM catalog_installs
                         WHERE package=?1 AND installed=1 AND awaiting_local_check=1 AND revoked_at IS NULL)",
                    )?.query_row([package], |row| row.get::<_, bool>(0))?
                {
                    continue;
                }
                if lacks.query_row(params![item_id, semver, archive], |row| row.get(0))? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    pub fn commit_catalog_generation(
        &self,
        expected_committed: i64,
        id: &str,
        roots: &[PreparedRoot],
        revoked_pins: &[RevokedPin<'_>],
    ) -> Result<Commit, Error> {
        self.commit_generation(expected_committed, id, roots, revoked_pins, false, None)
    }

    /// Commit a generation that is active already. Every consumer has
    /// acknowledged it, this one too, so no acknowledgement is owed for it.
    pub fn commit_active_catalog_generation(
        &self,
        expected_committed: i64,
        id: &str,
        roots: &[PreparedRoot],
        revoked_pins: &[RevokedPin<'_>],
    ) -> Result<Commit, Error> {
        self.commit_generation(expected_committed, id, roots, revoked_pins, true, None)
    }

    pub fn commit_released_catalog_generation(
        &self,
        position: &ReleasedCatalogPosition,
        id: &str,
        roots: &[PreparedRoot],
        target: ReleasedCatalogTarget,
    ) -> Result<Commit, Error> {
        self.commit_generation(
            position.progress().committed,
            id,
            roots,
            &[],
            !matches!(target, ReleasedCatalogTarget::Ready),
            Some((position, target)),
        )
    }

    fn commit_generation(
        &self,
        expected_committed: i64,
        id: &str,
        roots: &[PreparedRoot],
        revoked_pins: &[RevokedPin<'_>],
        acknowledged: bool,
        released: Option<(&ReleasedCatalogPosition, ReleasedCatalogTarget)>,
    ) -> Result<Commit, Error> {
        let mut revoked_runs = Vec::new();
        let result = self.store().write(|tx| {
            let mut released_marker = Marker::load_released(tx)?;
            let progress = progress(tx)?;
            // A read started before another local commit must not replace it,
            // even if the stale ready id has never been committed before.
            if progress.committed != expected_committed {
                return Ok(Ok(Commit::SupersededRead));
            }
            if let Some((position, _)) = released
                && !position.matches_released(&progress, released_marker.as_ref())
            {
                return Ok(Ok(Commit::SupersededRead));
            }
            if progress.committed_id.as_deref() == Some(id) {
                return Ok(Ok(Commit::Ignored));
            }
            if matches!(
                released,
                Some((_, ReleasedCatalogTarget::ActiveForWaitingInstall))
            ) {
                let mut checked_other_version = tx.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM checked_catalog_installs
                     WHERE package=?1 AND installed=1 AND version<>?2)",
                )?;
                for entry in roots {
                    if checked_other_version
                        .query_row(params![entry.root.package, entry.root.version], |row| {
                            row.get::<_, bool>(0)
                        })?
                    {
                        return Ok(Ok(Commit::Ignored));
                    }
                }
            }
            let sequence = next_sequence(&progress)?;
            let mut packages = BTreeSet::new();
            let mut existing = Vec::with_capacity(roots.len());
            for entry in roots {
                if !packages.insert(entry.root.package.as_str()) {
                    return Ok(Err(Error::content(
                        "id",
                        format!("generation repeats {}", entry.root.package),
                    )));
                }
                match check_identity(tx, &entry.root, &entry.hash) {
                    Ok(stored) => existing.push(stored),
                    Err(Error::Store(error)) => return Err(error),
                    // The same identity already passed preparation. Read
                    // again so a new conflict is reported for its package,
                    // rather than refusing the generation on stale evidence.
                    Err(Error::Content { .. })
                        if acknowledged
                            && released
                                .is_some_and(|(position, _)| position.awaiting_local_check()) =>
                    {
                        return Ok(Ok(Commit::SupersededRead));
                    }
                    Err(error) => return Ok(Err(error)),
                }
            }

            let mut observation_changed = false;
            for entry in roots {
                if !observation_changed && let Some(observed) = &entry.observed {
                    observation_changed = observation_disagrees(tx, observed, None)?;
                }
            }
            // A ready target can change the installed version of a package it
            // includes, but it cannot uninstall an omitted package.
            let previous = tx
                .prepare(
                    "SELECT package,version,awaiting_local_check,
                            CASE WHEN awaiting_local_check=0 OR json_valid(manifest)
                                 THEN json_type(manifest,'$.params') IS 'object' END
                     FROM catalog_installs WHERE installed=1",
                )?
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        (
                            row.get::<_, u32>(1)?,
                            row.get::<_, bool>(2)?,
                            row.get::<_, Option<bool>>(3)?,
                        ),
                    ))
                })?
                .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
            let now = self.config().clock.now_ms();
            let tracking = crate::restore_at_rest::undo::tracking_first_use(tx)?;
            let mut install_changed = false;
            let mut reserved_cards = false;
            let mut settled_changed = false;
            let mut kind_changes = Vec::new();
            for (entry, stored) in roots.iter().zip(existing) {
                let root = &entry.root;
                let prior = previous.get(&root.package).copied();
                let write = if stored.is_some() {
                    InstallWrite::Reuse
                } else {
                    InstallWrite::Insert
                };
                if tracking && !install_changed {
                    install_changed = catalog_install_changes(tx, entry, write)?;
                }
                let waiting = write_catalog_install(tx, entry, sequence, write)?;
                // A generation can install a pin denied during restore or
                // reported revoked by Catalog. Revoke it before copies can use it.
                let denied_during_restore = released_marker.as_ref().is_some_and(|marker| {
                    marker.denials.contains(&DeniedPin {
                        item_id: root.item_id.clone(),
                        catalog_semver: root.catalog_semver.clone(),
                        archive_sha256: root.archive_sha256.clone(),
                    })
                });
                if (denied_during_restore || revoked_pins.iter().any(|pin| pin.matches_root(root)))
                    && let Some((_, runs)) = packages::update_catalog_install_pin(
                        tx,
                        &root.package,
                        root.version,
                        packages::CatalogPinState::Revoked,
                        now,
                        now,
                        Some(sequence),
                    )?
                {
                    revoked_runs.extend(runs);
                }
                let replaced = prior.filter(|&(version, _, _)| version != root.version);
                if let Some((version, _, Some(was_template))) = replaced
                    && was_template != entry.manifest.params.is_some()
                {
                    kind_changes.push(KindChange {
                        package: root.package.clone(),
                        from_version: version,
                        to_version: root.version,
                    });
                }
                if waiting {
                    if prior.is_some_and(|(_, was_waiting, _)| !was_waiting) {
                        crate::catalog_copy_cards::supersede_package_attempts_for_check(
                            tx,
                            &root.package,
                            now,
                        )?;
                    }
                    continue;
                }
                if replaced.is_some() {
                    reserved_cards |=
                        packages::catalog_copies::replace_first_use(tx, &root.package, now)?;
                    reserved_cards |= packages::catalog_copies::replace_approved_copies(
                        tx,
                        &root.package,
                        now,
                        &self.config().schedule,
                    )?;
                }
                // Instances that moved here may wait for exactly this version.
                crate::agent_move::recheck(tx, None, Some(&root.package), now)?;
                // A revoked version is not a successful replacement. Keep the
                // last usable version as the basis for the next comparison.
                if let Some(marker) = released_marker.as_mut()
                    && crate::catalog_templates::version_status(tx, &root.package, None)?
                        .is_some_and(|row| row.version == root.version && !row.revoked)
                {
                    settled_changed |= marker.settle_version(&root.package, root.version);
                }
            }
            if let Some(marker) = released_marker.filter(|_| settled_changed) {
                marker.save(tx)?;
            }
            // With no flows in either the new or previous install set, nothing
            // needs an acknowledgement. Still advance the local sequence so an
            // older in-flight read can't reinstall flows after this commit.
            let no_ack_needed = acknowledged || (roots.is_empty() && previous.is_empty());
            write_catalog_progress(tx, sequence, id, no_ack_needed)?;
            if tracking && (install_changed || reserved_cards) {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            Ok(Ok(Commit::Applied {
                observation_changed,
                reserved_cards,
                kind_changes,
            }))
        })??;
        if matches!(result, Commit::Applied { .. }) {
            self.removal_captured(&revoked_runs)?;
            self.shared.signal.bump();
            // Otherwise the acknowledgement drains these removals.
            if acknowledged && !revoked_runs.is_empty() {
                self.drain_catalog_removals(expected_committed + 1)?;
            }
        }
        Ok(result)
    }

    /// Reconcile an active read, unless another local commit superseded it or
    /// the consumer is still holding startup omissions. The caller must skip
    /// reconciliation if the active generation is known not to require this
    /// module's acknowledgement.
    pub fn reconcile_active_catalog(
        &self,
        expected_committed: i64,
        retained: &BTreeSet<String>,
        hold_until_ms: Option<i64>,
    ) -> crate::Result<ActiveReconcile> {
        self.reconcile_active_catalog_inner(expected_committed, retained, hold_until_ms, None)
    }

    pub fn reconcile_released_active_catalog(
        &self,
        position: &ReleasedCatalogPosition,
        evidence: &GenerationEvidence<'_>,
        retained: &BTreeSet<String>,
        hold_until_ms: Option<i64>,
    ) -> crate::Result<ActiveReconcile> {
        let waiting = evidence.retained_for_waiting_omissions();
        self.reconcile_active_catalog_inner(
            position.progress().committed,
            retained,
            hold_until_ms,
            Some((position, waiting.as_ref())),
        )
    }

    fn reconcile_active_catalog_inner(
        &self,
        expected_committed: i64,
        retained: &BTreeSet<String>,
        hold_until_ms: Option<i64>,
        released: Option<(&ReleasedCatalogPosition, Option<&BTreeSet<String>>)>,
    ) -> crate::Result<ActiveReconcile> {
        let is_omitted = |package: &String, waiting| match released {
            Some((_, proof)) if waiting => proof.is_some_and(|names| !names.contains(package)),
            _ => !retained.contains(package),
        };
        // Most refreshes have nothing to detach. Avoid taking the store's
        // writer unless the active read would actually remove a package.
        let omitted = self.store().read(|conn| {
            let mut packages = conn
                .prepare(
                    "SELECT package,awaiting_local_check FROM catalog_installs
                          WHERE installed=1 ORDER BY package",
                )?
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if progress(conn)?.committed != expected_committed {
                return Ok(None);
            }
            packages.retain(|(package, waiting)| is_omitted(package, *waiting));
            Ok(Some(
                packages
                    .into_iter()
                    .map(|(package, _)| package)
                    .collect::<Vec<_>>(),
            ))
        })?;
        let Some(omitted) = omitted else {
            return Ok(ActiveReconcile::SupersededRead);
        };
        if omitted.is_empty() {
            return Ok(ActiveReconcile::Complete);
        }
        // Our own downtime can let the catalog activate a generation without
        // our packages. Give it time to rebuild before detaching anything.
        if hold_until_ms.is_some_and(|until| self.config().clock.now_ms() < until) {
            return Ok(ActiveReconcile::Held(omitted));
        }
        let mut detached_runs = Vec::new();
        let mut detached_flows = Vec::new();
        let detached = self.store().write(|tx| {
            if progress(tx)?.committed != expected_committed {
                return Ok(None);
            }
            if let Some((position, _)) = released
                && released_marker(tx, position)?.is_none()
            {
                return Ok(None);
            }
            let now = self.config().clock.now_ms();
            let mut detached = false;
            let mut released_marker = Marker::load_released(tx)?;
            let mut settled_changed = false;
            for package in &omitted {
                let waiting = tx.query_row(
                    "SELECT awaiting_local_check FROM catalog_installs WHERE package=?1 AND installed=1",
                    [package], |row| row.get::<_, bool>(0),
                ).optional()?;
                if !waiting.is_some_and(|waiting| is_omitted(package, waiting)) {
                    continue;
                }
                if tx.execute(
                    "UPDATE catalog_installs SET installed=0 WHERE package=?1 AND installed=1",
                    [package],
                )? == 0
                {
                    continue;
                }
                if let Some(marker) = released_marker.as_mut() {
                    settled_changed |= marker.settled_versions.remove(package).is_some();
                }
                packages::catalog_copies::detach_package(
                    tx,
                    package,
                    expected_committed,
                    now,
                    &mut detached_runs,
                    &mut detached_flows,
                )?;
                detached_runs.extend(crate::catalog_templates::end_instances(
                    tx,
                    package,
                    None,
                    Some(expected_committed),
                    now,
                )?);
                detached = true;
            }
            if let Some(marker) = released_marker.filter(|_| settled_changed) {
                marker.save(tx)?;
            }
            if detached {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            Ok(Some(detached))
        })?;
        let Some(detached) = detached else {
            return Ok(ActiveReconcile::SupersededRead);
        };
        if detached {
            self.removal_captured(&detached_runs)?;
            self.shared.signal.bump();
            for flow in detached_flows {
                self.release_unused_flow_routes_for(&flow)?;
            }
            // The generation is already active. No acknowledgement will drain
            // these removals, so start the drain here.
            if !detached_runs.is_empty() {
                self.drain_catalog_removals(expected_committed)?;
            }
        }
        Ok(ActiveReconcile::Complete)
    }

    /// Returns false if the active status was read before another local commit.
    pub fn revoke_catalog_pins(
        &self,
        expected_committed: i64,
        active_id: &str,
        pins: &[RevokedPin<'_>],
    ) -> crate::Result<bool> {
        self.revoke_catalog_pins_with(active_id, pins, |tx| {
            let progress = progress(tx)?;
            if progress.committed != expected_committed {
                return Ok(None);
            }
            Ok(Some(legacy_revocation_generation(&progress, active_id)))
        })
    }

    fn revoke_catalog_pins_with(
        &self,
        active_id: &str,
        pins: &[RevokedPin<'_>],
        guard: impl FnOnce(&Transaction<'_>) -> crate::Result<Option<Option<i64>>>,
    ) -> crate::Result<bool> {
        let now = self.config().clock.now_ms();
        let mut removed_runs = Vec::new();
        let revocations = self.store().write(|tx| {
            let Some(legacy_generation) = guard(tx)? else {
                return Ok(None);
            };
            let mut changed = false;
            let mut legacy_matches = Vec::new();
            let mut lookup = tx.prepare(
                "SELECT package, version, archive_sha256 IS NULL FROM catalog_installs
                 WHERE item_id=?1 AND revoked_at IS NULL
                   AND ((catalog_semver=?2 AND archive_sha256=?3)
                     OR (catalog_semver IS NULL AND archive_sha256 IS NULL AND installed=1 AND generation=?4))",
            )?;
            for pin in pins {
                let matches = lookup
                    .query_map(
                        params![pin.item_id, pin.catalog_semver, pin.archive_sha256, legacy_generation],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?, row.get::<_, bool>(2)?)),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (package, version, legacy) in matches {
                    if let Some((true, runs)) = packages::update_catalog_install_pin(
                        tx, &package, version, packages::CatalogPinState::Revoked, now, now, None,
                    )? {
                        removed_runs.extend(runs);
                        changed = true;
                        if legacy {
                            legacy_matches.push((pin.item_id, version));
                        }
                    }
                }
            }
            Ok(Some((changed, legacy_matches)))
        })?;
        let Some((changed, legacy_matches)) = revocations else {
            return Ok(false);
        };
        for (item_id, version) in legacy_matches {
            tracing::warn!(
                item_id,
                version,
                active_id,
                "matched a legacy catalog pin by name in the committed generation"
            );
        }
        if changed {
            self.shared.signal.bump();
        }
        if !removed_runs.is_empty() {
            self.removal_captured(&removed_runs)?;
            self.settle_run_removals()?;
            self.flush_refusals()?;
        }
        Ok(true)
    }

    /// Settle the pending acknowledgement on success or a terminal refusal.
    pub fn record_catalog_ack(&self, sequence: i64, id: &str) -> crate::Result<()> {
        self.store().write(|tx| {
            settle_catalog_ack(tx, sequence, id)?;
            Ok(())
        })
    }
}

fn legacy_revocation_generation(progress: &Progress, active_id: &str) -> Option<i64> {
    // A pre-upgrade row has no catalog identity beyond its name. Only
    // the same activation can confirm the version for such a row.
    (progress.committed_id.as_deref() == Some(active_id)).then_some(progress.committed)
}

#[derive(Clone, Copy)]
enum InstallWrite {
    Insert,
    Reuse,
    RepairCopy,
}

/// A new Catalog sequence can commit identical install facts. Compare the
/// selected version, archive identity and access fields, not the sequence.
fn catalog_install_changes(
    tx: &Transaction<'_>,
    entry: &PreparedRoot,
    write: InstallWrite,
) -> crate::Result<bool> {
    if matches!(write, InstallWrite::Insert) {
        return Ok(true);
    }
    let root = &entry.root;
    let connect_refs = entry
        .connect_ref
        .as_ref()
        .map(|reference| serde_json::json!(reference).to_string());
    let repaired_kinds = match (write, &entry.observed) {
        (InstallWrite::RepairCopy, Some(observed)) => Some(observed.encode_kinds()?),
        _ => None,
    };
    Ok(tx
        .prepare_cached(
            "SELECT installed=0 OR item_id IS NOT ?3 OR incarnation IS NOT ?4
             OR catalog_semver IS NOT ?5 OR archive_sha256 IS NOT ?6
             OR connect_refs IS NOT ?7 OR (?8 IS NOT NULL AND op_kinds IS NOT ?8)
         FROM catalog_installs WHERE package=?1 AND version=?2",
        )?
        .query_row(
            params![
                root.package,
                root.version,
                root.item_id,
                root.incarnation,
                root.catalog_semver,
                root.archive_sha256,
                connect_refs,
                repaired_kinds
            ],
            |row| row.get(0),
        )?)
}

fn write_catalog_install(
    tx: &Transaction<'_>,
    entry: &PreparedRoot,
    sequence: i64,
    write: InstallWrite,
) -> crate::Result<bool> {
    let root = &entry.root;
    // Take the wait from the installed row before giving its place to the
    // target. A reused target can also be waiting in its own right.
    let inherited_wait = tx
        .query_row(
            "UPDATE catalog_installs SET installed=0 WHERE package=?1 AND version<>?2 AND installed=1
             RETURNING awaiting_local_check",
            params![root.package, root.version],
            |row| row.get::<_, bool>(0),
        )
        .optional()?
        .unwrap_or(false);
    let connect_refs = entry
        .connect_ref
        .as_ref()
        .map(|reference| serde_json::json!(reference).to_string());
    let waiting =
        if matches!(write, InstallWrite::Insert) {
            inherited_wait
        } else {
            tx.query_row(
            "UPDATE catalog_installs SET item_id=?3, incarnation=?4, generation=?5, installed=1,
                catalog_semver=?6, archive_sha256=?7, connect_refs=?8,
                awaiting_local_check=max(awaiting_local_check, ?9) WHERE package=?1 AND version=?2
              RETURNING awaiting_local_check",
            params![root.package, root.version, root.item_id, root.incarnation, sequence,
                root.catalog_semver, root.archive_sha256, connect_refs, inherited_wait],
            |row| row.get::<_, bool>(0),
        )?
        };
    if matches!(write, InstallWrite::Reuse) {
        return Ok(waiting);
    }
    let observed = entry.observed.as_ref().ok_or_else(|| {
        let reason = match write {
            InstallWrite::RepairCopy => "copied catalog version needs a fresh observation",
            _ => "catalog version disappeared after preparation",
        };
        CoreError::Corrupt(reason.into())
    })?;
    let kinds = observed.encode_kinds()?;
    if matches!(write, InstallWrite::RepairCopy) {
        tx.execute(
            "UPDATE catalog_installs SET script=?3, manifest=?4, state_epoch=?5, op_kinds=?6
             WHERE package=?1 AND version=?2
               AND (script<>?3 OR manifest<>?4 OR state_epoch<>?5 OR op_kinds<>?6)",
            params![
                root.package,
                root.version,
                root.script,
                root.manifest,
                entry.manifest.state_epoch,
                kinds
            ],
        )?;
        classify_cost::repair_catalog(tx, &root.package, root.version, &observed.policies)?;
        return Ok(waiting);
    }
    tx.execute(
        "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed,catalog_semver,archive_sha256,connect_refs,awaiting_local_check)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,1,?11,?12,?13,?14)",
        params![root.package, root.version, root.item_id, root.incarnation, entry.hash.as_slice(), root.script,
            root.manifest, entry.manifest.state_epoch, kinds, sequence,
            root.catalog_semver, root.archive_sha256, connect_refs, waiting],
    )?;
    classify_cost::record_catalog(tx, &root.package, root.version, &observed.policies)?;
    Ok(waiting)
}

fn next_sequence(progress: &Progress) -> crate::Result<i64> {
    progress
        .committed
        .checked_add(1)
        .ok_or_else(|| CoreError::Corrupt("catalog commit sequence exhausted".into()))
}

fn write_catalog_progress(
    tx: &Transaction<'_>,
    sequence: i64,
    id: &str,
    no_ack_needed: bool,
) -> crate::Result<()> {
    tx.execute(
        "UPDATE catalog_generation SET committed=?1, committed_id=?2,
        acked=CASE WHEN ?3 THEN ?1 ELSE acked END",
        params![sequence, id, no_ack_needed],
    )?;
    Ok(())
}

fn settle_catalog_ack(tx: &Transaction<'_>, sequence: i64, id: &str) -> crate::Result<bool> {
    Ok(tx.execute(
        "UPDATE catalog_generation SET acked=?1 WHERE committed=?1 AND committed_id=?2 AND acked<?1",
        params![sequence, id],
    )? != 0)
}

fn observation_disagrees(
    conn: &Connection,
    observed: &Observations,
    after_sequence: Option<i64>,
) -> crate::Result<bool> {
    if observed.kinds.is_empty() {
        return Ok(false);
    }
    let mut statement = conn.prepare(
        "SELECT package,version,op_kinds FROM checked_catalog_installs WHERE op_kinds != '[]'
         AND (?1 IS NULL OR generation > ?1)",
    )?;
    let mut rows = statement.query([after_sequence])?;
    while let Some(row) = rows.next()? {
        let package: String = row.get(0)?;
        let kinds: String = row.get(2)?;
        if observed.disagrees(&Observations::load(conn, &package, row.get(1)?, &kinds)?) {
            return Ok(true);
        }
    }
    Ok(false)
}
