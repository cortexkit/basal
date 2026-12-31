//! Immutable package bytes and generation-ordered persona instances.
//! Instances share code, never state: all state remains keyed by flow id.

use basal_host::{
    consent::InstallKind,
    core_identity::{CORE_MODULE, CORE_PRINCIPAL},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::cards::{self, Filing};
use crate::ids::{code_hash, hex};
use crate::install::{self, Approved};
use crate::install_policy::PersonaIntake;
use crate::manifest::{IntakeKind, Manifest};
use crate::persona::{Persona, PersonaSource, PersonaStatus};
use crate::schedule::{self, ScheduledFlow};
use crate::{CoreError, InstallError, Runtime};

const INSTANCE_SUFFIX_BYTES: usize = 16;
const MAX_PACKAGE_ID_BYTES: usize = crate::manifest::MAX_FLOW_ID_BYTES - 1 - INSTANCE_SUFFIX_BYTES;

#[path = "package_persona.rs"]
mod persona_admission;

#[path = "catalog_copies.rs"]
pub(crate) mod catalog_copies;
pub use catalog_copies::CatalogEnsureOptions;

#[cfg(test)]
#[path = "package_persona_tests.rs"]
mod persona_tests;

#[derive(Debug)]
pub enum PackageError {
    Refused {
        code: &'static str,
        current: Option<i64>,
    },
    InvalidField {
        field: &'static str,
        message: &'static str,
    },
    CatalogCopyRequired,
    CatalogCopyNotCovered {
        reason: &'static str,
        package: String,
        version: Option<u32>,
    },
    CatalogFirstUseRefused(String),
    TemplateMoved {
        target: String,
    },
    OwnedByOtherModule {
        owner: String,
    },
    PersonaRefused {
        refusal: Box<PackageError>,
        status: Option<PersonaStatus>,
    },
    Install(InstallError),
    Store(CoreError),
}

pub(crate) fn refused(code: &'static str) -> PackageError {
    PackageError::Refused {
        code,
        current: None,
    }
}

fn with_persona_status(
    conn: &Connection,
    package: &str,
    version: u32,
    persona_id: &str,
    refusal: PackageError,
) -> PackageError {
    match refusal {
        PackageError::Store(_) | PackageError::OwnedByOtherModule { .. } => refusal,
        _ => match persona_admission::status(conn, package, version, persona_id) {
            Ok(status) => PackageError::PersonaRefused {
                refusal: Box::new(refusal),
                status,
            },
            Err(error) => error.into(),
        },
    }
}

/// The daemon-attested caller admitted to reconcile package instances.
#[derive(Clone, Copy)]
pub enum PackageReconciler<'a> {
    Core,
    Module(&'a str),
}

#[derive(serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstanceMaker<'a> {
    Agent { agent_id: &'a str },
    Module { module: &'a str },
    Operator,
}

impl InstanceMaker<'_> {
    pub(crate) fn stored(&self) -> String {
        serde_json::to_string(self).expect("instance maker serializes")
    }
}

impl PackageReconciler<'_> {
    fn owns(self, owner: &str) -> bool {
        match self {
            Self::Core => owner == CORE_PRINCIPAL,
            Self::Module(id) => owner.strip_prefix("reserved:") == Some(id),
        }
    }
}

/// Registration also admits the operator, without transferring existing ownership.
#[derive(Clone, Copy)]
pub enum PackageRegistrar<'a> {
    Reconciler(PackageReconciler<'a>),
    Operator,
}

impl PackageRegistrar<'_> {
    pub fn check_persona_source(self, persona: &Persona) -> Result<(), PackageError> {
        let matches_source = match &persona.source {
            PersonaSource::Module { module } => {
                self.owner_label().strip_prefix("reserved:") == Some(module.as_str())
            }
            PersonaSource::Person {} => matches!(self, Self::Reconciler(PackageReconciler::Core)),
            PersonaSource::Catalog { .. } | PersonaSource::Agent { .. } => true,
        };
        if matches_source {
            Ok(())
        } else {
            Err(refused("persona_source_mismatch"))
        }
    }

    fn owner_label(self) -> String {
        match self {
            Self::Reconciler(PackageReconciler::Core) => CORE_PRINCIPAL.into(),
            Self::Reconciler(PackageReconciler::Module(id)) => format!("reserved:{id}"),
            Self::Operator => "operator".into(),
        }
    }

    fn check_owner(self, conn: &Connection, package: &str) -> Result<bool, PackageError> {
        let Some(owner) = package_owner(conn, package)? else {
            return Ok(true);
        };
        match self {
            Self::Reconciler(caller) if !caller.owns(&owner) => {
                Err(PackageError::OwnedByOtherModule { owner })
            }
            _ => Ok(false),
        }
    }
}

fn package_owner(conn: &Connection, package: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT owner FROM package_owners WHERE package=?1",
        [package],
        |row| row.get(0),
    )
    .optional()
}

pub(crate) fn superseded_by(conn: &Connection, package: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT superseded_by FROM package_owners WHERE package=?1",
        [package],
        |row| row.get::<_, Option<String>>(0),
    )
    .optional()
    .map(Option::flatten)
}

fn check_not_superseded(conn: &Connection, package: &str) -> Result<(), PackageError> {
    if let Some(target) = superseded_by(conn, package)? {
        return Err(PackageError::TemplateMoved { target });
    }
    Ok(())
}

fn check_instance_owner(
    conn: &Connection,
    package: &str,
    caller: PackageReconciler<'_>,
) -> Result<(), PackageError> {
    match (package_owner(conn, package)?, caller) {
        (None, PackageReconciler::Core) => Ok(()),
        (None, PackageReconciler::Module(_)) => Err(refused("package_unregistered")),
        (Some(owner), caller)
            if caller.owns(&owner)
                || (matches!(caller, PackageReconciler::Core) && owner == "operator") =>
        {
            Ok(())
        }
        (Some(owner), _) => Err(PackageError::OwnedByOtherModule { owner }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogPinState {
    Fresh,
    Stale,
    Revoked,
}

pub struct Registration {
    pub package: String,
    pub version: u32,
    pub code_hash: [u8; 32],
    pub new: bool,
    pub validated_for_card: bool,
    pub persona: Option<PersonaStatus>,
}

impl From<CoreError> for PackageError {
    fn from(e: CoreError) -> Self {
        Self::Store(e)
    }
}
impl From<rusqlite::Error> for PackageError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Store(e.into())
    }
}

/// Length-framed stable identity; neither names nor versions enter it.
pub fn instance_id(package: &str, agent_id: &str) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"basal-instance-id-v1\0");
    for value in [package, agent_id] {
        h.update(&(value.len() as u64).to_le_bytes());
        h.update(value.as_bytes());
    }
    format!(
        "{package}_{}",
        &h.finalize().to_hex()[..INSTANCE_SUFFIX_BYTES]
    )
}

pub fn get(conn: &Connection, package: &str, version: u32) -> crate::Result<Option<Approved>> {
    let row = conn.prepare_cached(
        "SELECT code_hash, script, manifest FROM package_versions WHERE package=?1 AND version=?2",
    )?.query_row(
        params![package, version],
        |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
    ).optional()?;
    row.map(|(hash, script, manifest)| {
        Ok(Approved {
            version,
            code_hash: crate::model::digest(hash)?,
            script,
            manifest,
        })
    })
    .transpose()
}

fn stored_manifest(
    conn: &Connection,
    package: &str,
    version: u32,
) -> Result<Manifest, PackageError> {
    let stored = get(conn, package, version)?.ok_or_else(|| refused("not_found"))?;
    Manifest::parse_stored(&stored.manifest).map_err(|e| CoreError::Corrupt(e.to_string()).into())
}

pub(crate) fn approved(conn: &Connection, flow_id: &str) -> crate::Result<Option<Approved>> {
    Ok(crate::standing::serving_packaged_approval(conn, flow_id)?.map(|(_, approved)| approved))
}

pub(crate) fn is_registered(conn: &Connection, package: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM package_versions WHERE package=?1)",
        [package],
        |r| r.get(0),
    )
}

/// Verify that the derived id is free or already belongs to this pair.
pub(crate) fn check_instance_id(
    conn: &Connection,
    id: &str,
    package: &str,
    agent: &str,
) -> Result<bool, PackageError> {
    let identity: Option<(Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT package, owner FROM flows WHERE flow_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if is_registered(conn, id)?
        || identity.as_ref().is_some_and(|(p, owner)| {
            p.as_deref() != Some(package) || owner.as_deref() != Some(agent)
        })
    {
        return Err(refused("instance_id_conflict"));
    }
    Ok(identity.is_some())
}

pub(crate) fn newest_approved(conn: &Connection, package: &str) -> crate::Result<Option<u32>> {
    Ok(conn.query_row(
        "SELECT MAX(a.version) FROM package_approvals a JOIN package_versions v USING(package,version) \
         WHERE a.package=?1 AND a.state='approved' AND a.catalog_held=0 AND a.code_hash=v.code_hash",
        [package],
        |r| r.get(0),
    )?)
}

// The rule on a pending row records why it needs local approval, not approval
// provenance. A card or persona approval replaces it with its own rule.
pub(crate) const RESTORE_APPROVAL_PENDING: &str = "restore_pending";
const RESTORE_CARD_RETRY_MS: i64 = 24 * 60 * 60 * 1_000;

/// A flow `f` whose serving registered version has no matching approval.
pub(crate) const FLOW_VERSION_UNAPPROVED: &str = "EXISTS (
    SELECT 1 FROM package_versions p LEFT JOIN package_approvals a USING(package,version)
    WHERE p.package=f.package AND p.version=f.approved_version
      AND (a.state IS NOT 'approved' OR a.code_hash IS NOT p.code_hash))";

/// A pending registered version that used to be approved on the backup's computer.
pub(crate) fn restoring_approval(
    conn: &Connection,
    package: &str,
    version: u32,
) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM package_approvals WHERE package=?1 AND version=?2
                       AND state='pending' AND approval_rule=?3)",
        params![package, version, RESTORE_APPROVAL_PENDING],
        |r| r.get(0),
    )?)
}

pub(crate) fn version_refusal(
    conn: &Connection,
    package: &str,
    version: u32,
    allow_held: bool,
) -> crate::Result<Option<&'static str>> {
    version_refusal_at(conn, package, version, allow_held, None)
}

/// Treat a restored version's expired card as pending for ensure after the wait.
fn version_refusal_at(
    conn: &Connection,
    package: &str,
    version: u32,
    allow_held: bool,
    ensure_now: Option<i64>,
) -> crate::Result<Option<&'static str>> {
    let row = conn
        .query_row(
            "SELECT a.state, a.catalog_held, a.code_hash=v.code_hash, c.state, c.rejected_reason, \
                    a.approval_rule IS ?3, c.decided_at \
         FROM package_versions v JOIN package_approvals a USING(package,version) \
         LEFT JOIN package_cards c USING(package,version) WHERE v.package=?1 AND v.version=?2",
            params![package, version, RESTORE_APPROVAL_PENDING],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, bool>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, bool>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                ))
            },
        )
        .optional()?;
    Ok(match row {
        None => Some("not_found"),
        Some((state, held, exact, card, reason, restoring, decided_at)) => {
            let declined = card.as_deref() == Some("declined")
                || (card.as_deref() == Some("rejected") && reason.is_none());
            let eligible = exact && (allow_held || !held);
            let retry = restoring
                && ensure_now
                    .zip(decided_at)
                    .is_some_and(|(now, at)| now.saturating_sub(at) >= RESTORE_CARD_RETRY_MS);
            let waiting_to_retry = card.as_deref() == Some("expired") && !retry;
            match state.as_str() {
                "revoked" => Some("version_revoked"),
                "approved" if eligible => None,
                "pending" if exact && !declined && !waiting_to_retry => Some("version_pending"),
                _ => Some("version_not_approved"),
            }
        }
    })
}

pub(crate) fn ensure_can_file_restore_card(
    conn: &Connection,
    package: &str,
    version: u32,
    now: i64,
) -> crate::Result<bool> {
    Ok(restoring_approval(conn, package, version)?
        && version_refusal_at(conn, package, version, true, Some(now))? == Some("version_pending"))
}

pub(crate) fn approval_events(
    tx: &Transaction,
    package: &str,
    version: u32,
    now: i64,
) -> crate::Result<()> {
    use install::{VersionChange::Active, VersionSource, record_version_change};

    record_version_change(tx, VersionSource::Package, (package, version), Active, now)?;
    if version_refusal(tx, package, version, false)?.is_some() {
        return Ok(());
    }
    // Existing instances waited for the parent's approval. A materialized
    // older version can still have work, but an ended or revoked one cannot.
    let mut stmt = tx.prepare(
        "SELECT i.flow_id FROM instance_install_ids i JOIN flows f USING(flow_id)
         LEFT JOIN template_instances t USING(flow_id)
         WHERE f.package=?1 AND i.version=?2 AND f.removed=0
           AND (t.expires_at IS NULL OR t.expires_at>?3)
           AND NOT EXISTS (SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)
         ORDER BY i.flow_id",
    )?;
    let ids = stmt.query_map(params![package, version, now], |r| r.get::<_, String>(0))?;
    for id in ids {
        record_version_change(tx, VersionSource::Instance, (&id?, version), Active, now)?;
    }
    Ok(())
}

pub(crate) fn materialize_version(
    tx: &Transaction,
    id: &str,
    version: u32,
    now: i64,
) -> crate::Result<()> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT install_id FROM instance_install_ids WHERE flow_id=?1 AND version=?2",
            params![id, version],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(install_id) = existing {
        if crate::restore_at_rest::undo::denial::is_denied(tx, &install_id, version)? {
            return Err(CoreError::Invalid(format!(
                "installation for {id} v{version} was revoked"
            )));
        }
    } else {
        let install_id = cards::mint_install_id(tx)?;
        tx.execute(
            "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES (?1,?2,?3)",
            params![id, version, install_id],
        )?;
        install::record_version_change(
            tx,
            install::VersionSource::Instance,
            (id, version),
            install::VersionChange::Active,
            now,
        )?;
    }
    Ok(())
}

pub fn removed(conn: &Connection, flow_id: &str) -> crate::Result<bool> {
    Ok(conn
        .query_row(
            "SELECT removed FROM flows WHERE flow_id=?1",
            [flow_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

// Domain refusals commit no partial changes: all validation precedes writes.
fn decide<T>(
    rt: &Runtime,
    f: impl FnOnce(&Transaction) -> Result<T, PackageError>,
) -> Result<T, PackageError> {
    let result = rt
        .store()
        .write(|tx| match f(tx) {
            Err(PackageError::Store(e)) => Err(e),
            other => Ok(other),
        })
        .map_err(PackageError::Store)?;
    rt.shared.signal.bump();
    result
}

pub(crate) fn update_catalog_install_pin(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
    state: CatalogPinState,
    observed_at_ms: i64,
    now_ms: i64,
    generation: Option<i64>,
) -> crate::Result<Option<(bool, Vec<String>)>> {
    let row = tx.query_row(
        "SELECT revoked_at, catalog_observed_at_ms FROM catalog_installs WHERE package=?1 AND version=?2",
        params![package, version],
        |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
    ).optional()?;
    let Some((revoked, watermark)) = row else {
        return Ok(None);
    };
    if revoked.is_some()
        || (state != CatalogPinState::Revoked && watermark.is_some_and(|at| observed_at_ms <= at))
    {
        return Ok(Some((false, Vec::new())));
    }
    tx.execute(
        "UPDATE catalog_installs SET revoked_at=?3, catalog_observed_at_ms=?4 WHERE package=?1 AND version=?2",
        params![package, version, (state == CatalogPinState::Revoked).then_some(now_ms), observed_at_ms.max(watermark.unwrap_or(observed_at_ms))],
    )?;
    let runs = if state == CatalogPinState::Revoked {
        catalog_copies::stop_revoked_version(tx, package, version)?;
        let runs = crate::catalog_templates::end_instances(
            tx,
            package,
            Some(version),
            generation,
            now_ms,
        )?;
        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
        runs
    } else {
        Vec::new()
    };
    Ok(Some((true, runs)))
}

fn generation(
    conn: &Connection,
    package: &str,
    agent: &str,
    incoming: i64,
    op: &str,
    version: Option<u32>,
) -> Result<Option<Value>, PackageError> {
    let row = conn.query_row(
        "SELECT generation, operation, version, reply FROM instance_generations WHERE package=?1 AND agent_id=?2",
        params![package, agent], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<u32>>(2)?, r.get::<_, String>(3)?)),
    ).optional()?;
    if let Some((current, operation, stored_version, reply)) = row {
        if incoming < current {
            return Err(PackageError::Refused {
                code: "generation_stale",
                current: Some(current),
            });
        }
        if incoming == current {
            if operation != op || stored_version != version {
                return Err(refused("generation_conflict"));
            }
            return Ok(Some(
                serde_json::from_str(&reply).map_err(|e| CoreError::Corrupt(e.to_string()))?,
            ));
        }
    }
    Ok(None)
}

fn record_generation(
    tx: &Transaction,
    package: &str,
    agent: &str,
    generation: i64,
    operation: &str,
    version: Option<u32>,
    reply: &Value,
) -> Result<(), PackageError> {
    tx.execute("INSERT INTO instance_generations (package,agent_id,generation,operation,version,reply) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(package,agent_id) DO UPDATE SET generation=excluded.generation,operation=excluded.operation,version=excluded.version,reply=excluded.reply",
        params![package,agent,generation,operation,version,reply.to_string()])?;
    Ok(())
}

/// Gives the ensured copy `flow` of `package` other values for its settings. A
/// repeated ensure is answered with its stored reply, so that reply has to name
/// them too.
pub(crate) fn set_copy_params(
    tx: &Transaction<'_>,
    flow: &str,
    package: &str,
    agent: &str,
    values: &str,
) -> crate::Result<()> {
    // A registered copy keeps its values with the flow, one from the Catalog
    // with the record of the copy.
    for table in ["flows", "catalog_copies"] {
        tx.execute(
            &format!("UPDATE {table} SET params=?2 WHERE flow_id=?1 AND params IS NOT NULL"),
            params![flow, values],
        )?;
    }
    for table in ["instance_generations", "catalog_ensure_generations"] {
        tx.execute(
            &format!(
                "UPDATE {table} SET reply=json_set(reply,'$.params',json(?3))
                 WHERE package=?1 AND agent_id=?2 AND operation='ensure'
                   AND json_type(reply,'$.params') IS NOT NULL"
            ),
            params![package, agent, values],
        )?;
    }
    Ok(())
}

fn check_new_version_text(conn: &Connection, manifest: &Manifest) -> Result<(), PackageError> {
    let has_earlier_version =
        crate::card_render::earlier_package_version(conn, &manifest.id, manifest.version)?;
    manifest
        .check_version_text(has_earlier_version)
        .map_err(|error| PackageError::Install(InstallError::Manifest(error)))
}

pub fn valid_catalog_install_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(crate) struct RegistrationIntake {
    pub(crate) manifest: Manifest,
    pub(crate) hash: [u8; 32],
}

impl RegistrationIntake {
    pub(crate) fn new(script: &str, text: &str) -> Result<Self, PackageError> {
        if script.len() > basal_proto::MAX_SCRIPT_BYTES {
            return Err(PackageError::Install(InstallError::ScriptTooLarge {
                bytes: script.len(),
                cap: basal_proto::MAX_SCRIPT_BYTES,
            }));
        }
        let manifest =
            Manifest::decode(text).map_err(|e| PackageError::Install(InstallError::Manifest(e)))?;
        if manifest.id.len() > MAX_PACKAGE_ID_BYTES {
            return Err(refused("package_id_too_long"));
        }
        let hash = code_hash(script, text);
        Ok(Self { manifest, hash })
    }
}

// A stored version skips intake: its bytes were accepted under the rules of
// their day, so an identical re-send (for example to bind it to one more
// persona) must not fail rules added since, such as the required explanation.
// If it needs a new card, it still has to pass current catalog validation.
fn registration_needs_validation(
    conn: &Connection,
    manifest: &Manifest,
    hash: &[u8; 32],
    intake_error: Option<&crate::manifest::ManifestError>,
) -> Result<(bool, bool), PackageError> {
    let flow_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1)",
        [&manifest.id],
        |r| r.get(0),
    )?;
    if flow_exists {
        return Err(refused("flow_id_taken"));
    }
    let existing = get(conn, &manifest.id, manifest.version)?;
    let same_bytes = existing.as_ref().is_some_and(|p| &p.code_hash == hash);
    if let Some(error) = intake_error
        && (!same_bytes || matches!(error, crate::manifest::ManifestError::SecretIntake { .. }))
    {
        return Err(PackageError::Install(InstallError::Manifest(error.clone())));
    }
    if same_bytes {
        let filing = cards::filing(conn, InstallKind::Package, &manifest.id, manifest.version)
            .map_err(PackageError::Install)?;
        return Ok((false, matches!(filing, Filing::New)));
    }
    if manifest.agents().iter().any(|(_, agent)| *agent != "$self") {
        return Err(refused("package_names_agent"));
    }
    check_new_version_text(conn, manifest)?;
    if existing.is_some() {
        return Err(refused("package_version_conflict"));
    }
    Ok((true, true))
}

impl Runtime {
    /// Returns the version to file on first use after replacing a computer.
    pub fn restored_package_hash(
        &self,
        package: &str,
        version: u32,
    ) -> crate::Result<Option<[u8; 32]>> {
        self.store().read(|conn| {
            if !restoring_approval(conn, package, version)? {
                return Ok(None);
            }
            Ok(get(conn, package, version)?.map(|p| p.code_hash))
        })
    }

    pub fn package_registered(&self, id: &str) -> crate::Result<bool> {
        self.store().read(|conn| Ok(is_registered(conn, id)?))
    }

    pub fn supersede_package(
        &self,
        caller: PackageRegistrar<'_>,
        package: &str,
        by: &str,
    ) -> Result<Value, PackageError> {
        decide(self, |tx| {
            // A recorded supersede is a fact: an identical retry succeeds even
            // when the replacement is no longer installed. Otherwise the
            // caller must tell "the catalog template is not installed here
            // yet" (wait for the install) apart from "the template is
            // installed and the old package never existed here" (nothing to
            // move), so the missing install is reported before the missing
            // package.
            if let Some(target) = superseded_by(tx, package)?
                && target == by
            {
                return Ok(json!({"package":package,"by":by}));
            }
            if !crate::catalog_templates::installed(tx, by)? {
                return Err(refused("supersede_target_not_installed"));
            }
            let Some(owner) = package_owner(tx, package)? else {
                return Err(refused("package_unregistered"));
            };
            if owner != caller.owner_label() {
                return Err(PackageError::OwnedByOtherModule { owner });
            }
            if let Some(target) = superseded_by(tx, package)? {
                return if target == by {
                    Ok(json!({"package":package,"by":by}))
                } else {
                    Err(PackageError::TemplateMoved { target })
                };
            }
            let is_template: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM package_versions WHERE package=?1
                 AND json_type(manifest,'$.params')='object')",
                [package],
                |row| row.get(0),
            )?;
            if !is_template {
                return Err(refused("package_not_template"));
            }
            tx.execute(
                "UPDATE package_owners SET superseded_by=?2 WHERE package=?1",
                params![package, by],
            )?;
            cards::withdraw_package_cards(tx, package, self.config().clock.now_ms())?;
            crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            Ok(json!({"package":package,"by":by}))
        })
    }

    pub fn check_package_not_superseded(&self, package: &str) -> Result<(), PackageError> {
        self.store()
            .read(|conn| Ok(check_not_superseded(conn, package)))?
    }

    pub fn validate_package_for_card(
        &self,
        package: &str,
        version: u32,
    ) -> Result<(), PackageError> {
        let stored = self
            .store()
            .read(|conn| get(conn, package, version))?
            .ok_or_else(|| refused("not_found"))?;
        let manifest = Manifest::parse_stored(&stored.manifest)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        self.validate_package_catalog(&manifest)?;
        Ok(())
    }

    fn validate_package_catalog(
        &self,
        manifest: &Manifest,
    ) -> Result<install::Validation, PackageError> {
        install::validate_inner(
            manifest,
            "operator",
            self.catalog(),
            &self.config().shell_denylist,
            false,
            true,
        )
        .map_err(PackageError::Install)
    }

    pub fn register_package(&self, script: &str, text: &str) -> Result<Value, PackageError> {
        let registration = self.register_package_as(
            PackageRegistrar::Reconciler(PackageReconciler::Core),
            script,
            text,
        )?;
        Ok(
            json!({"package":registration.package,"version":registration.version,"code_hash":hex(&registration.code_hash),"new":registration.new}),
        )
    }

    pub fn register_package_as(
        &self,
        caller: PackageRegistrar<'_>,
        script: &str,
        text: &str,
    ) -> Result<Registration, PackageError> {
        self.register_package_with_persona(caller, script, text, None)
    }

    pub fn register_package_with_persona(
        &self,
        caller: PackageRegistrar<'_>,
        script: &str,
        text: &str,
        persona: Option<PersonaIntake<'_>>,
    ) -> Result<Registration, PackageError> {
        self.register_package_inner(
            caller,
            script,
            text,
            persona,
            #[cfg(test)]
            || {},
        )
    }

    fn register_package_inner(
        &self,
        caller: PackageRegistrar<'_>,
        script: &str,
        text: &str,
        persona_intake: Option<PersonaIntake<'_>>,
        #[cfg(test)] before_decide: impl FnOnce(),
    ) -> Result<Registration, PackageError> {
        let persona = persona_intake.map(|intake| intake.persona);
        let intake = RegistrationIntake::new(script, text)?;
        let manifest = &intake.manifest;
        let hash = intake.hash;
        let intake_error = manifest.check_for_intake(IntakeKind::Package).err();
        let check = |conn: &Connection| -> Result<_, PackageError> {
            if crate::catalog_consumer::owns(conn, &manifest.id)? {
                return Err(refused("catalog_conflict"));
            }
            let unowned = caller.check_owner(conn, &manifest.id)?;
            check_not_superseded(conn, &manifest.id)?;
            if let Some(persona) = persona {
                caller.check_persona_source(persona)?;
            }
            let (new, needs_validation) =
                registration_needs_validation(conn, manifest, &hash, intake_error.as_ref())
                    .map_err(|error| {
                        if let Some(persona) = persona {
                            with_persona_status(
                                conn,
                                &manifest.id,
                                manifest.version,
                                &persona.id,
                                error,
                            )
                        } else {
                            error
                        }
                    })?;
            Ok((new, needs_validation, unowned))
        };
        let (new, needs_validation, unowned) = self.store().read(|conn| Ok(check(conn)))??;
        let registration = |new, validated_for_card, persona| Registration {
            package: manifest.id.clone(),
            version: manifest.version,
            code_hash: hash,
            new,
            validated_for_card,
            persona,
        };
        let validated_for_card = if persona.is_some() {
            new
        } else {
            needs_validation
        };
        let validation = validated_for_card
            .then(|| self.validate_package_catalog(manifest))
            .transpose()?;
        if persona.is_none() && !new && !unowned {
            return Ok(registration(false, validated_for_card, None));
        }
        let prepared = if let Some(persona) = persona {
            persona_admission::prepare(
                self,
                manifest,
                persona,
                validation.as_ref().map(|v| &v.tool_policies),
            )?
        } else {
            None
        };
        #[cfg(test)]
        before_decide();
        decide(self, |tx| {
            let (new, _, unowned) = check(tx)?;
            let transition = persona_intake
                .map(|intake| {
                    Ok::<_, PackageError>((
                        intake.persona,
                        persona_admission::transition(tx, manifest, intake, prepared)?,
                    ))
                })
                .transpose()?;
            if new {
                let install_id = cards::mint_install_id(tx)?;
                tx.execute("INSERT INTO package_versions (package,version,script,manifest,code_hash,registered_at) VALUES (?1,?2,?3,?4,?5,?6)", params![manifest.id,manifest.version,script,text,hash.as_slice(),self.config().clock.now_ms()])?;
                tx.execute("INSERT INTO package_approvals(package,version,code_hash,install_id) VALUES (?1,?2,?3,?4)", params![manifest.id,manifest.version,hash.as_slice(),install_id])?;
                crate::classify_cost::record_package(
                    tx,
                    &manifest.id,
                    manifest.version,
                    &validation
                        .as_ref()
                        .expect("new version was validated")
                        .tool_policies,
                )?;
            }
            if unowned {
                tx.execute(
                    "INSERT INTO package_owners (package, owner) VALUES (?1, ?2)",
                    params![manifest.id, caller.owner_label()],
                )?;
            }
            let status = if let Some((persona, transition)) = transition {
                transition.apply(tx, manifest, persona, self.config().clock.now_ms())?
            } else {
                None
            };
            if new || unowned {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            Ok(registration(new, validated_for_card, status))
        })
    }

    /// Applies a pin report without changing the version's approval, except to revoke it.
    pub fn report_package_catalog_status(
        &self,
        package: &str,
        version: u32,
        state: CatalogPinState,
        observed_at_ms: i64,
        catalog: Option<&Value>,
    ) -> Result<bool, PackageError> {
        let catalog = match state {
            CatalogPinState::Fresh => None,
            _ => catalog.map(Value::to_string),
        };
        let now_ms = self.config().clock.now_ms();
        let mut removed_runs = Vec::new();
        let result = decide(self, |tx| {
            if crate::catalog_consumer::owns(tx, package)? {
                let (changed, runs) = update_catalog_install_pin(
                    tx,
                    package,
                    version,
                    state,
                    observed_at_ms,
                    now_ms,
                    None,
                )?
                .ok_or_else(|| refused("version_unregistered"))?;
                removed_runs = runs;
                return Ok(changed);
            }
            let row = tx
                .query_row(
                    "SELECT catalog_values IS NOT NULL, state='revoked', catalog_observed_at_ms, catalog_held \
                      FROM package_approvals WHERE package=?1 AND version=?2",
                    params![package, version],
                    |r| {
                        Ok((
                            r.get::<_, bool>(0)?,
                            r.get::<_, bool>(1)?,
                            r.get::<_, Option<i64>>(2)?,
                            r.get::<_, bool>(3)?,
                        ))
                    },
                )
                .optional()?;
            let Some((registered_with_catalog, revoked, watermark, held)) = row else {
                return Err(refused("version_unregistered"));
            };
            if !registered_with_catalog {
                return Err(refused("invalid_params"));
            }
            if revoked {
                return Ok(false);
            }
            // Revocation must take effect even if a newer observation arrived first.
            if state == CatalogPinState::Revoked {
                if !install::revoke(tx, package, version, "catalog pin revoked", now_ms)? {
                    return Ok(false);
                }
            } else if watermark.is_some_and(|watermark| observed_at_ms <= watermark) {
                return Ok(false);
            }
            tx.execute(
                "UPDATE package_approvals SET catalog_held=?3, catalog=?4, catalog_observed_at_ms=?5 \
                 WHERE package=?1 AND version=?2",
                params![package, version, state == CatalogPinState::Stale, catalog, observed_at_ms],
            )?;
            if held != (state == CatalogPinState::Stale) || state == CatalogPinState::Revoked {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            Ok(true)
        })?;
        if !removed_runs.is_empty() {
            self.removal_captured(&removed_runs)?;
            self.settle_run_removals()?;
            self.flush_refusals()?;
        }
        Ok(result)
    }

    pub fn get_package(&self, package: &str, version: u32) -> Result<Value, PackageError> {
        self.store().read(|c| {
            let Some(p) = get(c, package, version)? else { return Ok(None); };
            let epoch = Manifest::parse_stored(&p.manifest).map_err(|e| CoreError::Corrupt(e.to_string()))?.state_epoch;
            let epochs = c.prepare("SELECT flow_id,state_epoch FROM flows WHERE package=?1 ORDER BY flow_id")?
                .query_map([package], |r| Ok((r.get::<_,String>(0)?,r.get::<_,u32>(1)?)))?
                .collect::<rusqlite::Result<std::collections::BTreeMap<_,_>>>()?;
            let mut reply = json!({"package":package,"version":version,"script":p.script,"manifest":p.manifest,"code_hash":hex(&p.code_hash),"state_epoch":epoch});
            if !epochs.is_empty() { reply["instance_state_epochs"] = json!(epochs); }
            Ok(Some(reply))
        })?.ok_or_else(|| refused("package_unknown"))
    }

    /// Check package ownership before inspecting any state about the target agent.
    pub fn check_package_instance_owner(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
    ) -> Result<(), PackageError> {
        self.store()
            .read(|conn| Ok(check_instance_owner(conn, package, caller)))?
    }

    pub fn ensure_instance(
        &self,
        package: &str,
        version: u32,
        agent: &str,
        incoming: i64,
    ) -> Result<Value, PackageError> {
        self.ensure_instance_as(PackageReconciler::Core, package, version, agent, incoming)
    }

    pub fn ensure_instance_as(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
        version: u32,
        agent: &str,
        incoming: i64,
    ) -> Result<Value, PackageError> {
        self.ensure_instance_with_persona(caller, package, version, agent, incoming, None)
    }

    pub fn ensure_instance_with_persona(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
        version: u32,
        agent: &str,
        incoming: i64,
        persona: Option<PersonaIntake<'_>>,
    ) -> Result<Value, PackageError> {
        self.ensure_instance_inner(
            caller,
            (package, version),
            agent,
            incoming,
            persona,
            #[cfg(test)]
            || {},
        )
    }

    fn ensure_instance_inner(
        &self,
        caller: PackageReconciler<'_>,
        (package, version): (&str, u32),
        agent: &str,
        incoming: i64,
        persona_intake: Option<PersonaIntake<'_>>,
        #[cfg(test)] before_commit: impl FnOnce(),
    ) -> Result<Value, PackageError> {
        let persona = persona_intake.map(|intake| intake.persona);
        // Check before the agent registry read and again under the writer.
        let version_refusal = |conn: &Connection| {
            version_refusal_at(
                conn,
                package,
                version,
                true,
                Some(self.config().clock.now_ms()),
            )
        };
        let preflight = |conn: &Connection| -> Result<_, PackageError> {
            check_instance_owner(conn, package, caller)?;
            crate::restore_at_rest::home_wait::refuse_owner(conn, agent)?;
            if let Some(persona) = persona {
                PackageRegistrar::Reconciler(caller).check_persona_source(persona)?;
                if let Some(code) = version_refusal(conn)? {
                    if code == "not_found" {
                        return Err(refused(code));
                    }
                    if persona_admission::status(conn, package, version, &persona.id)?.is_none() {
                        return Err(PackageError::PersonaRefused {
                            refusal: Box::new(refused(code)),
                            status: None,
                        });
                    }
                }
                // A resend can renew approval invalidated by restore without
                // changing its recorded generation. Other resends are read-only.
                let retry = restoring_approval(conn, package, version)?;
                match generation(conn, package, agent, incoming, "ensure", Some(version)) {
                    Ok(prior) if prior.is_none() || retry => {
                        let manifest = stored_manifest(conn, package, version)?;
                        manifest
                            .check_package_secret_eligibility()
                            .map_err(|e| PackageError::Install(InstallError::Manifest(e)))?;
                        return Ok(Some(manifest));
                    }
                    Err(PackageError::Store(e)) => return Err(e.into()),
                    Ok(_) | Err(_) => {}
                }
            } else if let Some(code) = version_refusal(conn)? {
                return Err(refused(code));
            }
            Ok(None)
        };
        let to_prepare = self.store().read(|conn| Ok(preflight(conn)))??;
        let prepared = to_prepare
            .as_ref()
            .zip(persona)
            .map(|(manifest, persona)| persona_admission::prepare(self, manifest, persona, None))
            .transpose()?
            .flatten();
        use crate::agent_retirement as identity;
        let seen = identity::before_read(self, agent)?;
        // The catalog may page core's agent list over the network. Resolve it
        // before holding the store's writer, so journal commits do not wait on core.
        // A failed read stays distinct from an answered read without the agent.
        let mut liveness_changed = false;
        let known_agent = self
            .catalog()
            .agent_id(agent)
            .map(|id| id.as_deref() == Some(agent));
        #[cfg(test)]
        before_commit();
        let commit = |tx: &Transaction<'_>, reconfirmed| {
            crate::agent_move::refuse_held(tx, agent)?;
            let cached = if persona.is_some() {
                generation(tx, package, agent, incoming, "ensure", Some(version))
            } else {
                Ok(None)
            };
            // A concurrent owner claim must not expose that owner's generation.
            check_instance_owner(tx, package, caller)?;
            crate::restore_at_rest::home_wait::refuse_owner(tx, agent)?;
            let cached = cached?;
            let mut manifest = None;
            let retry = restoring_approval(tx, package, version)?;
            let status = if let Some(intake) = persona_intake.filter(|_| cached.is_none() || retry)
            {
                // A version that stays pending still records why. This does not
                // consume the generation: an ensure can retry after approval.
                let stored = stored_manifest(tx, package, version)?;
                let transition = persona_admission::transition(tx, &stored, intake, prepared)?;
                let status =
                    transition.apply(tx, &stored, intake.persona, self.config().clock.now_ms())?;
                manifest = Some(stored);
                status
            } else {
                None
            };
            if let Some(code) = version_refusal(tx)? {
                return Err(refused(code));
            }
            let id = instance_id(package, agent);
            let exists = check_instance_id(tx, &id, package, agent)?;
            if install::revocation(tx, &id, version)?.is_some() {
                return Err(refused("version_revoked"));
            }
            let cached = if persona.is_some() {
                cached
            } else {
                generation(tx, package, agent, incoming, "ensure", Some(version))?
            };
            if let Some(reply) = cached {
                return Ok(reply);
            }
            let mut manifest = match manifest {
                Some(manifest) => manifest,
                None => stored_manifest(tx, package, version)?,
            };
            if manifest.params.is_some() && !crate::templates::ensure_template_eligible(&manifest) {
                return Err(refused("package_has_params"));
            }
            manifest
                .check_package_secret_eligibility()
                .map_err(|e| PackageError::Install(InstallError::Manifest(e)))?;
            manifest
                .check_package_notice_eligibility()
                .map_err(|e| PackageError::Install(InstallError::Manifest(e)))?;
            match if reconfirmed { Ok(true) } else { known_agent } {
                Ok(true) => {}
                Ok(false) => return Err(refused("agent_unknown")),
                // Refused before any write, so no generation is recorded and
                // core can resend the same generation once the registry answers.
                Err(_) => return Err(refused(basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE)),
            }
            // A move back can bring no copy of a package that ran here before.
            // `removed_by` says so even if `removed` is 0: the stored row can be
            // from a build that cleared only `removed` in an ensure, and left
            // the flow stopped by the move.
            let (previous, stored_values, replaced): (Option<u32>, Option<String>, bool) = tx
                .query_row(
                    "SELECT approved_version,params,removed_by IS ?2 FROM flows WHERE flow_id=?1",
                    [id.as_str(), crate::agent_move::REPLACED],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
                .unwrap_or_default();
            let new = !exists;
            let was_removed = removed(tx, &id)?;
            liveness_changed = previous != Some(version) || was_removed;
            let now = self.config().clock.now_ms();
            let values = crate::templates::ensured_values(
                &id,
                &manifest,
                stored_values.as_deref(),
                previous == Some(version),
                now,
            )?;
            let canonical = values.as_ref().map(crate::templates::canonical_params);
            let params_changed = stored_values != canonical;
            if let Some(values) = &values {
                crate::templates::effective(&mut manifest, values);
            }
            let made_by = InstanceMaker::Module {
                module: match caller {
                    PackageReconciler::Core => CORE_MODULE,
                    PackageReconciler::Module(module) => module,
                },
            }
            .stored();
            crate::agent_move::residence::changes::before(tx, agent, now)?;
            tx.execute(
                "INSERT INTO flows (flow_id,owner,approved_version,created_at,package,first_approved_at,persona_id,made_by,params)
                 VALUES (?1,?2,?3,?4,?5,?4,?6,?7,?8) ON CONFLICT(flow_id) DO UPDATE SET
                    approved_version=excluded.approved_version,params=excluded.params,
                    first_approved_at=COALESCE(flows.first_approved_at,excluded.first_approved_at),
                    removed=0,removed_by=NULL,removed_at=NULL,
                    persona_id=COALESCE(excluded.persona_id, (SELECT p.persona_id FROM package_personas p
                        WHERE p.package=excluded.package AND p.version=excluded.approved_version
                          AND p.persona_id=flows.persona_id))",
                params![id, agent, version, now, package, persona.map(|persona| persona.id.as_str()), made_by, canonical],
            )?;
            if was_removed {
                crate::events::refuse_waiting(tx, &id)?;
            }
            materialize_version(tx, &id, version, now)?;
            crate::attribution::flow_approved(tx, &id, false, now)?;
            crate::agent_move::lift_ensured(tx, &id, was_removed, now)?;
            if replaced {
                crate::agent_move::lift_replaced(tx, &id, now)?;
            }
            // A same-version generation changes only ordering and removal.
            // In particular, a disabled schedule must not be reset by a resend.
            if previous != Some(version) {
                let time = jiff::Timestamp::from_millisecond(now)
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
                if let Some(spec) = manifest.trigger.schedule {
                    schedule::table::approve_instance(
                        tx,
                        &ScheduledFlow {
                            flow_id: id.clone(),
                            version: u64::from(version),
                            spec,
                        },
                        time,
                        &self.config().schedule,
                    )?;
                } else {
                    schedule::table::remove(tx, &id)?;
                }
                // Nothing checks for a permission that the old version lost.
                crate::grant_loss::resume_under_new_approval(tx, &id, now)?;
                if install::is_disabled(tx, &id)? {
                    schedule::table::disable(tx, &id, time)?;
                }
            }
            if (was_removed || replaced) && !install::is_disabled(tx, &id)? {
                // Removal pauses a schedule without disabling its flow. Resume
                // after now, so time spent removed never becomes catch-up work.
                let now = jiff::Timestamp::from_millisecond(self.config().clock.now_ms())
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
                schedule::table::enable(tx, &id, now)?;
            }
            crate::persona_off::reconcile_instance(tx, &id, now)?;
            let mut reply =
                json!({"flow_id":id,"generation":incoming,"new":new,"previous_version":previous});
            if let Some(values) = values {
                reply["params"] = values;
            }
            if persona_admission::approved(tx, package, version)? {
                reply["approval"] = json!({"kind":"persona"});
            }
            if let Some(status) = status {
                reply["persona"] = json!(status);
            }
            record_generation(
                tx,
                package,
                agent,
                incoming,
                "ensure",
                Some(version),
                &reply,
            )?;
            if new || liveness_changed || replaced || params_changed {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            Ok(reply)
        };
        let result = identity::write(
            self,
            agent,
            seen,
            |r| refused(r.code()),
            |tx, reconfirmed| match (commit(tx, reconfirmed), persona) {
                (Err(PackageError::Store(error)), _) => Err(error),
                (Err(refusal), Some(persona)) => {
                    match with_persona_status(tx, package, version, &persona.id, refusal) {
                        PackageError::Store(error) => Err(error),
                        refusal => Ok(Err(refusal)),
                    }
                }
                (outcome, _) => Ok(outcome),
            },
        )?;
        self.shared.signal.bump();
        result.and_then(|reply| {
            if liveness_changed {
                self.release_unused_flow_routes_for(&instance_id(package, agent))
                    .map_err(PackageError::Store)?;
            }
            Ok(reply)
        })
    }

    pub fn remove_instance(
        &self,
        package: &str,
        agent: &str,
        incoming: i64,
    ) -> Result<Value, PackageError> {
        self.remove_instance_as(PackageReconciler::Core, package, agent, incoming)
    }

    pub fn remove_instance_as(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
        agent: &str,
        incoming: i64,
    ) -> Result<Value, PackageError> {
        self.remove_instance_inner(
            caller,
            package,
            agent,
            incoming,
            #[cfg(test)]
            || {},
        )
    }

    fn remove_instance_inner(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
        agent: &str,
        incoming: i64,
        #[cfg(test)] before_decide: impl FnOnce(),
    ) -> Result<Value, PackageError> {
        self.check_package_instance_owner(caller, package)?;
        #[cfg(test)]
        before_decide();
        let mut changed_liveness = false;
        let mut targets = Vec::new();
        decide(self, |tx| {
            check_instance_owner(tx, package, caller)?;
            crate::agent_move::refuse_agent_removal_while_held(tx, agent)?;
            let id = instance_id(package, agent);
            let now_ms = self.config().clock.now_ms();
            if crate::catalog_consumer::owns(tx, package)? {
                let (reply, removed) = catalog_copies::turn_off(tx, package, agent, incoming, now_ms)?;
                changed_liveness = removed;
                if removed {
                    let now = jiff::Timestamp::from_millisecond(now_ms)
                        .map_err(|e| CoreError::Invalid(e.to_string()))?;
                    schedule::table::disable(tx, &id, now)?;
                    targets = crate::run_removal::capture(tx, &id, now_ms)?;
                }
                return Ok(reply);
            }
            if let Some(reply) = generation(tx, package, agent, incoming, "remove", None)? {
                return Ok(reply);
            }
            let changed = tx.execute(
                "UPDATE flows SET removed=1,removed_at=?2 WHERE flow_id=?1 AND package IS NOT NULL AND removed=0",
                params![id, now_ms],
            )?;
            changed_liveness = changed != 0;
            if changed != 0 {
                let now = jiff::Timestamp::from_millisecond(now_ms)
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
                schedule::table::disable(tx, &id, now)?;
                targets = crate::run_removal::capture(tx, &id, now_ms)?;
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            }
            let reply = json!({"flow_id":id,"generation":incoming,"removed":changed!=0});
            record_generation(tx, package, agent, incoming, "remove", None, &reply)?;
            Ok(reply)
        })
        .and_then(|reply| {
            self.removal_captured(&targets)
                .map_err(PackageError::Store)?;
            self.settle_run_removals().map_err(PackageError::Store)?;
            self.flush_refusals().map_err(PackageError::Store)?;
            if changed_liveness {
                self.release_unused_flow_routes_for(&instance_id(package, agent))
                    .map_err(PackageError::Store)?;
            }
            Ok(reply)
        })
    }
}

#[cfg(test)]
#[path = "package_ownership_tests.rs"]
mod ownership_tests;

#[cfg(test)]
mod catalog_status_tests {
    use super::*;
    use crate::run_driver::Gate;
    use crate::runtime_authorization_regressions::TestRuntime;
    use crate::{Admission, RevokeCause};
    use basal_proto::JsonText;

    #[test]
    fn catalog_status_holds_and_revokes_instance_runs() {
        let fixture = TestRuntime::new();
        let rt = &fixture.rt;
        rt.recover().unwrap();
        let manifest = json!({
            "id":"watch", "version":1, "purpose":"Test catalog pins",
            "explanation":"Exercises catalog holds and revocation without a live reporter.",
            "trigger":{"schedule":{"interval":"1m"}}
        });
        rt.register_package("return 1;", &manifest.to_string())
            .unwrap();
        rt.seed_legacy_package_catalog(
            "watch",
            1,
            "watch-v1",
            &json!({"name":"@example/watch","version":"1.0.0","abilities":[]}),
        )
        .unwrap();

        let apply = |state, at, catalog| {
            rt.report_package_catalog_status("watch", 1, state, at, catalog)
                .unwrap()
        };
        let stored = || {
            rt.store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT state, catalog_held, catalog, catalog_observed_at_ms \
                         FROM package_approvals WHERE package='watch' AND version=1",
                        [],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, bool>(1)?,
                                r.get::<_, Option<String>>(2)?,
                                r.get::<_, Option<i64>>(3)?,
                            ))
                        },
                    )?)
                })
                .unwrap()
        };
        let stale = json!({"state":"held","code":"catalog_status_stale","stale_since_ms":20});
        assert!(apply(CatalogPinState::Stale, 20, Some(&stale)));
        assert_eq!(
            stored(),
            ("pending".into(), true, Some(stale.to_string()), Some(20))
        );

        rt.approve_package_fixture("watch", 1).unwrap();
        let instance = rt.ensure_instance("watch", 1, "ALF", 1).unwrap();
        let flow = instance["flow_id"].as_str().unwrap();
        rt.set_test_flow_head_ready(flow, 1, true);
        let Admission::Admitted { run_id } =
            rt.admit_trigger(flow, "queued", JsonText::null()).unwrap()
        else {
            panic!("expected an admitted instance run");
        };
        let live = rt
            .store()
            .read(|c| crate::run_store_sql::live(c, &run_id))
            .unwrap()
            .unwrap();
        let gate = || rt.check_install_gate(&live).unwrap();

        assert!(matches!(gate(), Gate::Deferred));
        assert!(!apply(CatalogPinState::Fresh, 19, None));
        assert!(!apply(CatalogPinState::Fresh, 20, None));
        assert_eq!(
            stored(),
            ("approved".into(), true, Some(stale.to_string()), Some(20))
        );
        assert!(matches!(gate(), Gate::Deferred));

        assert!(apply(CatalogPinState::Fresh, 21, None));
        assert_eq!(stored(), ("approved".into(), false, None, Some(21)));
        assert!(matches!(gate(), Gate::Open));
        let cards: u32 = rt
            .store()
            .read(|c| Ok(c.query_row("SELECT count(*) FROM package_cards", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(cards, 0);

        let revoked = json!({"state":"revoked","reason":"compromised"});
        assert!(apply(CatalogPinState::Revoked, 21, Some(&revoked)));
        assert!(!apply(CatalogPinState::Fresh, 22, None));
        assert!(!apply(CatalogPinState::Stale, 23, Some(&stale)));
        assert!(!apply(CatalogPinState::Revoked, 24, None));
        assert_eq!(
            stored(),
            ("revoked".into(), false, Some(revoked.to_string()), Some(21))
        );
        assert!(matches!(
            gate(),
            Gate::Revoked {
                cause: RevokeCause::AlreadyRevoked,
                ..
            }
        ));
        assert_eq!(rt.flow(flow).unwrap().unwrap().approved_version, None);
        let (schedule, revocations) = rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT state, (SELECT count(*) FROM instance_revocations WHERE flow_id=?1 AND version=1) \
                     FROM schedules WHERE flow_id=?1",
                    [flow],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
                )?)
            })
            .unwrap();
        assert_eq!((schedule.as_str(), revocations), ("disabled", 1));
    }
}
