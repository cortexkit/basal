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

#[path = "catalog_card_approval.rs"]
mod catalog_card_approval;
#[path = "pack_binding.rs"]
pub(crate) mod pack_binding;
#[path = "package_persona.rs"]
mod persona_admission;
pub use catalog_card_approval::CatalogCardProof;
pub use pack_binding::PackBindingRequest;

/// A request for a catalog card whose status may be unreadable or not approved.
pub struct CatalogCardRegistration<'a> {
    pub agent_id: Option<&'a str>,
    pub proof: Option<&'a CatalogCardProof>,
}

#[cfg(test)]
#[path = "package_persona_tests.rs"]
mod persona_tests;

#[derive(Debug)]
pub enum PackageError {
    Refused {
        code: &'static str,
        current: Option<i64>,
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

fn refused(code: &'static str) -> PackageError {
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

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRegistration {
    install_id: String,
    name: String,
    version: String,
    abilities: Vec<String>,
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
    pub scoped_catalog_card_id: Option<String>,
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

fn derived_install_id(domain: &[u8], parts: &[&[u8]]) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(domain);
    for part in parts {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part);
    }
    hash.finalize().to_hex()[..32].to_owned()
}

/// A provider package stores the first digest in its existing install ID slot.
/// A catalog install can cover several packages, each with a separate digest.
pub fn provider_package_install_id(catalog_id: &str, package: &str, version: u32) -> String {
    derived_install_id(
        b"basal-provider-package-install-id-v1\0",
        &[
            catalog_id.as_bytes(),
            package.as_bytes(),
            &version.to_le_bytes(),
        ],
    )
}

pub fn provider_instance_install_id(package_install_id: &str, agent_id: &str) -> String {
    derived_install_id(
        b"basal-provider-instance-install-id-v1\0",
        &[package_install_id.as_bytes(), agent_id.as_bytes()],
    )
}

pub fn get(conn: &Connection, package: &str, version: u32) -> crate::Result<Option<Approved>> {
    let row = conn.query_row(
        "SELECT code_hash, script, manifest FROM package_versions WHERE package=?1 AND version=?2",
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
    let pair = conn.query_row(
        "SELECT package, approved_version FROM flows WHERE flow_id=?1 AND package IS NOT NULL AND approved_version IS NOT NULL AND removed=0 AND NOT EXISTS (SELECT 1 FROM instance_revocations r WHERE r.flow_id=flows.flow_id AND r.version=flows.approved_version)",
        [flow_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
    ).optional()?;
    match pair {
        Some((p, v)) => get(conn, &p, v),
        None => Ok(None),
    }
}

pub(crate) fn is_registered(conn: &Connection, package: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM package_versions WHERE package=?1)",
        [package],
        |r| r.get(0),
    )
}

pub(crate) fn newest_approved(conn: &Connection, package: &str) -> crate::Result<Option<u32>> {
    Ok(conn.query_row(
        "SELECT MAX(a.version) FROM package_approvals a JOIN package_versions v USING(package,version) \
         WHERE a.package=?1 AND a.state='approved' AND a.catalog_held=0 AND a.code_hash=v.code_hash",
        [package],
        |r| r.get(0),
    )?)
}

/// Check before the agent registry read and again under the store's write lock.
pub(crate) fn version_refusal(
    conn: &Connection,
    package: &str,
    version: u32,
    allow_held: bool,
) -> crate::Result<Option<&'static str>> {
    version_refusal_for_agent(conn, package, version, allow_held, None)
}

fn version_refusal_for_agent(
    conn: &Connection,
    package: &str,
    version: u32,
    allow_held: bool,
    agent: Option<&str>,
) -> crate::Result<Option<&'static str>> {
    let row = conn
        .query_row(
            "SELECT a.state, a.catalog_held, a.code_hash=v.code_hash, c.state, c.rejected_reason, \
                EXISTS (SELECT 1 FROM package_catalog_card_approvals ca WHERE ca.package=a.package \
                        AND ca.version=a.version AND ca.agent_id=?3 AND ca.agent_id<>'') \
         FROM package_versions v JOIN package_approvals a USING(package,version) \
         LEFT JOIN package_cards c USING(package,version) WHERE v.package=?1 AND v.version=?2",
            params![package, version, agent],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, bool>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, bool>(5)?,
                ))
            },
        )
        .optional()?;
    Ok(match row {
        None => Some("not_found"),
        Some((state, held, exact, card, reason, scoped)) => {
            let declined = card.as_deref() == Some("declined")
                || (card.as_deref() == Some("rejected") && reason.is_none());
            let eligible = exact && (allow_held || !held);
            match state.as_str() {
                "revoked" => Some("version_revoked"),
                "approved" if eligible => None,
                "pending" if scoped && !declined && eligible => None,
                "pending" if exact && !declined && card.as_deref() != Some("expired") => {
                    Some("version_pending")
                }
                _ => Some("version_not_approved"),
            }
        }
    })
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
    materialize_version_with_id(tx, id, version, now, None)
}

fn materialize_version_with_id(
    tx: &Transaction,
    id: &str,
    version: u32,
    now: i64,
    install_id: Option<String>,
) -> crate::Result<()> {
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM instance_install_ids WHERE flow_id=?1 AND version=?2)",
        params![id, version],
        |r| r.get::<_, bool>(0),
    )? {
        let install_id = match install_id {
            Some(id) => id,
            None => cards::mint_install_id()?,
        };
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

fn check_new_version_text(conn: &Connection, manifest: &Manifest) -> Result<(), PackageError> {
    let has_earlier_version =
        crate::card_render::earlier_package_version(conn, &manifest.id, manifest.version)?;
    manifest
        .check_version_text(has_earlier_version)
        .map_err(|error| PackageError::Install(InstallError::Manifest(error)))
}

fn check_catalog(
    conn: &Connection,
    manifest: &Manifest,
    catalog: &CatalogRegistration,
    existing: bool,
) -> Result<(), PackageError> {
    let id = &catalog.stored_install_id(manifest);
    if existing {
        let stored: (Option<String>, Option<String>) = conn.query_row(
            "SELECT install_id,catalog_values FROM package_approvals WHERE package=?1 AND version=?2",
            params![manifest.id, manifest.version],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        // Exported catalog values may use different JSON whitespace or key order.
        let stored_values = stored
            .1
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        if stored.0.as_ref() != Some(id) || stored_values.as_ref() != Some(&catalog.values()) {
            return Err(refused("catalog_conflict"));
        }
    } else if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM installs WHERE install_id=?1) \
         OR EXISTS(SELECT 1 FROM package_approvals WHERE install_id=?1) \
         OR EXISTS(SELECT 1 FROM instance_install_ids WHERE install_id=?1) \
         OR EXISTS(SELECT 1 FROM revoked_install_ids WHERE install_id=?1)",
        [id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(refused("catalog_conflict"));
    }
    Ok(())
}

impl CatalogRegistration {
    fn values(&self) -> Value {
        json!({"name":self.name,"version":self.version,"abilities":self.abilities})
    }

    fn validate(&self, manifest: &Manifest) -> Result<(), PackageError> {
        if !valid_catalog_install_id(&self.install_id)
            || self.abilities.iter().any(|key| {
                !manifest
                    .abilities
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .any(|ability| ability.key == *key)
            })
        {
            return Err(refused("invalid_params"));
        }
        Ok(())
    }

    fn stored_install_id(&self, manifest: &Manifest) -> String {
        if manifest.has_provider_secrets() {
            provider_package_install_id(&self.install_id, &manifest.id, manifest.version)
        } else {
            self.install_id.clone()
        }
    }
}

pub fn valid_catalog_install_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

struct RegistrationIntake {
    manifest: Manifest,
    hash: [u8; 32],
}

impl RegistrationIntake {
    fn new(script: &str, text: &str) -> Result<Self, PackageError> {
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

    fn card_facts(&self, agent: Option<&str>) -> Value {
        let mut facts = json!({
            "basal_id": self.manifest.id,
            "version": self.manifest.version,
            "code_hash": hex(&self.hash),
            "audience": self.manifest.audience,
        });
        if let Some(agent) = agent {
            facts["agent_id"] = json!(agent);
        }
        facts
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
    catalog: Option<&CatalogRegistration>,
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
        && (!same_bytes
            || manifest.is_pack()
            || matches!(error, crate::manifest::ManifestError::SecretIntake { .. }))
    {
        return Err(PackageError::Install(InstallError::Manifest(error.clone())));
    }
    if same_bytes {
        if let Some(catalog) = catalog {
            check_catalog(conn, manifest, catalog, true)?;
        }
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
    if let Some(catalog) = catalog {
        check_catalog(conn, manifest, catalog, false)?;
    }
    Ok((true, true))
}

impl Runtime {
    pub fn package_registered(&self, id: &str) -> crate::Result<bool> {
        self.store().read(|conn| Ok(is_registered(conn, id)?))
    }

    pub fn preview_package_card_facts(
        &self,
        package: &str,
        version: u32,
        script: &str,
        text: &str,
        agent: Option<&str>,
        include_approval_requirement: bool,
    ) -> Result<(Value, Vec<basal_host::secrets::Secret>), PackageError> {
        let intake = RegistrationIntake::new(script, text)?;
        let manifest = &intake.manifest;
        if (package, version) != (manifest.id.as_str(), manifest.version) {
            return Err(refused("invalid_params"));
        }
        let intake_error = manifest.check_for_intake(IntakeKind::CatalogPackage).err();
        // An identical stored version can bypass ordinary revalidation, but
        // only declarations that pass catalog intake may reach the vault.
        if let Some(error) = &intake_error
            && manifest.secrets.as_ref().is_some_and(|s| !s.is_empty())
        {
            return Err(PackageError::Install(InstallError::Manifest(error.clone())));
        }
        let (needs_validation, requires_basal_approval) = self.store().read(|conn| {
            Ok((|| {
                PackageRegistrar::Reconciler(PackageReconciler::Core).check_owner(conn, package)?;
                let (_, needs_validation) = registration_needs_validation(
                    conn,
                    manifest,
                    &intake.hash,
                    intake_error.as_ref(),
                    None,
                )?;
                let requires_basal_approval = include_approval_requirement
                    && catalog_card_approval::template_requires_basal_approval(
                        conn,
                        manifest,
                        agent.unwrap_or_default(),
                    )?;
                Ok::<_, PackageError>((needs_validation, requires_basal_approval))
            })())
        })??;
        if needs_validation {
            self.validate_package_catalog(manifest)?;
        }
        if manifest.has_provider_secrets() && agent.is_none() {
            return Err(refused("secret_requires_agent"));
        }
        let mut facts = intake.card_facts(agent);
        if requires_basal_approval {
            facts["requires_basal_approval"] = json!(true);
        }
        Ok((facts, intake.manifest.secrets.unwrap_or_default()))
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
        let registration = self.register_package_with_catalog(script, text, None)?;
        Ok(
            json!({"package":registration.package,"version":registration.version,"code_hash":hex(&registration.code_hash),"new":registration.new}),
        )
    }

    pub fn register_package_with_catalog(
        &self,
        script: &str,
        text: &str,
        catalog: Option<&CatalogRegistration>,
    ) -> Result<Registration, PackageError> {
        self.register_package_as(
            PackageRegistrar::Reconciler(PackageReconciler::Core),
            script,
            text,
            catalog,
        )
    }

    pub fn register_package_as(
        &self,
        caller: PackageRegistrar<'_>,
        script: &str,
        text: &str,
        catalog: Option<&CatalogRegistration>,
    ) -> Result<Registration, PackageError> {
        self.register_package_with_persona(caller, script, text, catalog, None)
    }

    pub fn register_package_with_persona(
        &self,
        caller: PackageRegistrar<'_>,
        script: &str,
        text: &str,
        catalog: Option<&CatalogRegistration>,
        persona: Option<PersonaIntake<'_>>,
    ) -> Result<Registration, PackageError> {
        self.register_package_with_catalog_card(caller, script, text, catalog, persona, None)
    }

    pub fn register_package_with_catalog_card(
        &self,
        caller: PackageRegistrar<'_>,
        script: &str,
        text: &str,
        catalog: Option<&CatalogRegistration>,
        persona: Option<PersonaIntake<'_>>,
        card: Option<CatalogCardRegistration<'_>>,
    ) -> Result<Registration, PackageError> {
        self.register_package_inner(
            caller,
            script,
            text,
            (catalog, card),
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
        (catalog, card): (
            Option<&CatalogRegistration>,
            Option<CatalogCardRegistration<'_>>,
        ),
        persona_intake: Option<PersonaIntake<'_>>,
        #[cfg(test)] before_decide: impl FnOnce(),
    ) -> Result<Registration, PackageError> {
        let persona = persona_intake.map(|intake| intake.persona);
        let intake = RegistrationIntake::new(script, text)?;
        let manifest = &intake.manifest;
        let hash = intake.hash;
        let provider_secrets = manifest.has_provider_secrets();
        let core = matches!(
            caller,
            PackageRegistrar::Reconciler(PackageReconciler::Core)
        );
        let requested_agent = card.as_ref().and_then(|card| card.agent_id);
        let matching_card = card
            .as_ref()
            .and_then(|card| card.proof)
            .filter(|proof| requested_agent == proof.agent_id.as_deref() && proof.matches(&intake));
        let catalog_intake = core
            && persona.is_none()
            && ((!provider_secrets && catalog.is_some())
                || if manifest.secrets.is_some() {
                    card.is_some()
                } else {
                    matching_card.is_some()
                });
        let intake_error = manifest
            .check_for_intake(if catalog_intake {
                IntakeKind::CatalogPackage
            } else {
                IntakeKind::Package
            })
            .err();
        let card = if provider_secrets {
            if let Some(error) = intake_error.as_ref() {
                return Err(PackageError::Install(InstallError::Manifest(error.clone())));
            }
            if requested_agent.is_none() {
                return Err(refused("secret_requires_agent"));
            }
            if catalog.is_none() {
                return Err(refused("invalid_params"));
            }
            Some(matching_card.ok_or_else(|| refused("version_not_approved"))?)
        } else {
            matching_card.filter(|_| core && manifest.secrets.is_none())
        };
        let check = |conn: &Connection| -> Result<_, PackageError> {
            let unowned = caller.check_owner(conn, &manifest.id)?;
            if let Some(persona) = persona {
                caller.check_persona_source(persona)?;
            }
            let validate = || {
                if let Some(catalog) = catalog {
                    catalog.validate(manifest)?;
                }
                registration_needs_validation(conn, manifest, &hash, intake_error.as_ref(), catalog)
            };
            let (new, needs_validation) = validate().map_err(|error| {
                if let Some(persona) = persona {
                    with_persona_status(conn, &manifest.id, manifest.version, &persona.id, error)
                } else {
                    error
                }
            })?;
            Ok((new, needs_validation, unowned))
        };
        let (new, needs_validation, unowned) = self.store().read(|conn| Ok(check(conn)))??;
        let registration =
            |new, validated_for_card, persona, scoped_catalog_card_id| Registration {
                package: manifest.id.clone(),
                version: manifest.version,
                code_hash: hash,
                new,
                validated_for_card,
                persona,
                scoped_catalog_card_id,
            };
        let validated_for_card = if persona.is_some() {
            new
        } else {
            needs_validation
        };
        let validation = validated_for_card
            .then(|| self.validate_package_catalog(manifest))
            .transpose()?;
        if persona.is_none() && card.is_none() && !new && !unowned {
            return Ok(registration(false, validated_for_card, None, None));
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
                let (install_id, values) = match catalog {
                    Some(catalog) => (
                        catalog.stored_install_id(manifest),
                        Some(catalog.values().to_string()),
                    ),
                    None => (cards::mint_install_id()?, None),
                };
                tx.execute("INSERT INTO package_versions (package,version,script,manifest,code_hash,registered_at) VALUES (?1,?2,?3,?4,?5,?6)", params![manifest.id,manifest.version,script,text,hash.as_slice(),self.config().clock.now_ms()])?;
                tx.execute("INSERT INTO package_approvals(package,version,code_hash,install_id,catalog_values) VALUES (?1,?2,?3,?4,?5)", params![manifest.id,manifest.version,hash.as_slice(),install_id,values])?;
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
            let scoped_card = if let Some(card) = card {
                catalog_card_approval::record(tx, &intake, card, self.config().clock.now_ms())?
            } else {
                None
            };
            // These declarations are only approved by the catalog card. Do not
            // leave a pending version for the ordinary package card filer.
            if provider_secrets && scoped_card.is_none() {
                return Err(PackageError::Store(CoreError::Invalid(
                    "provider secrets require a recorded scoped catalog approval".into(),
                )));
            }
            Ok(registration(new, validated_for_card, status, scoped_card))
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
        decide(self, |tx| {
            let row = tx
                .query_row(
                    "SELECT catalog_values IS NOT NULL OR EXISTS (SELECT 1 FROM package_catalog_card_approvals c \
                         WHERE c.package=a.package AND c.version=a.version), state='revoked', catalog_observed_at_ms \
                     FROM package_approvals a WHERE package=?1 AND version=?2",
                    params![package, version],
                    |r| {
                        Ok((
                            r.get::<_, bool>(0)?,
                            r.get::<_, bool>(1)?,
                            r.get::<_, Option<i64>>(2)?,
                        ))
                    },
                )
                .optional()?;
            let Some((registered_with_catalog, revoked, watermark)) = row else {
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
            Ok(true)
        })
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
        let version_refusal = |conn: &Connection| {
            version_refusal_for_agent(conn, package, version, true, Some(agent))
        };
        let preflight = |conn: &Connection| -> Result<_, PackageError> {
            check_instance_owner(conn, package, caller)?;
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
                // A resend or rejected generation cannot write a persona record.
                // The writer still checks generation and current version state.
                match generation(conn, package, agent, incoming, "ensure", Some(version)) {
                    Ok(None) => {
                        let manifest = stored_manifest(conn, package, version)?;
                        manifest
                            .check_package_secret_eligibility()
                            .map_err(|e| PackageError::Install(InstallError::Manifest(e)))?;
                        return Ok(Some(manifest));
                    }
                    Err(PackageError::Store(e)) => return Err(e.into()),
                    Ok(Some(_)) | Err(_) => {}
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
            let cached = if persona.is_some() {
                generation(tx, package, agent, incoming, "ensure", Some(version))
            } else {
                Ok(None)
            };
            // A concurrent owner claim must not expose that owner's generation.
            check_instance_owner(tx, package, caller)?;
            let cached = cached?;
            let mut manifest = None;
            let status = if let Some(intake) = persona_intake.filter(|_| cached.is_none()) {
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
            let identity: Option<(Option<String>, Option<String>)> = tx
                .query_row(
                    "SELECT package, owner FROM flows WHERE flow_id=?1",
                    [&id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if is_registered(tx, &id)?
                || identity.as_ref().is_some_and(|(p, owner)| {
                    p.as_deref() != Some(package) || owner.as_deref() != Some(agent)
                })
            {
                return Err(refused("instance_id_conflict"));
            }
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
            let manifest = match manifest {
                Some(manifest) => manifest,
                None => stored_manifest(tx, package, version)?,
            };
            if manifest.params.is_some() {
                return Err(refused("package_has_params"));
            }
            let provider_install_id = if manifest.has_provider_secrets() {
                let digest: String = tx
                    .query_row(
                        "SELECT install_id FROM package_approvals a
                     JOIN package_catalog_card_approvals c USING(package,version)
                     WHERE a.package=?1 AND a.version=?2 AND c.agent_id=?3",
                        params![package, version, agent],
                        |row| row.get(0),
                    )
                    .optional()?
                    .ok_or_else(|| refused("version_not_approved"))?;
                Some(provider_instance_install_id(&digest, agent))
            } else {
                manifest
                    .check_package_secret_eligibility()
                    .map_err(|e| PackageError::Install(InstallError::Manifest(e)))?;
                None
            };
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
            let previous: Option<u32> = tx
                .query_row(
                    "SELECT approved_version FROM flows WHERE flow_id=?1",
                    [&id],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            let new = identity.is_none();
            let was_removed = removed(tx, &id)?;
            liveness_changed = previous != Some(version) || was_removed;
            let now = self.config().clock.now_ms();
            let made_by = InstanceMaker::Module {
                module: match caller {
                    PackageReconciler::Core => CORE_MODULE,
                    PackageReconciler::Module(module) => module,
                },
            }
            .stored();
            tx.execute(
                "INSERT INTO flows (flow_id,owner,approved_version,created_at,package,first_approved_at,persona_id,made_by)
                 VALUES (?1,?2,?3,?4,?5,?4,?6,?7) ON CONFLICT(flow_id) DO UPDATE SET
                    approved_version=excluded.approved_version,
                    first_approved_at=COALESCE(flows.first_approved_at,excluded.first_approved_at),removed=0,
                    persona_id=COALESCE(excluded.persona_id, (SELECT p.persona_id FROM package_personas p
                        WHERE p.package=excluded.package AND p.version=excluded.approved_version
                          AND p.persona_id=flows.persona_id))",
                params![id, agent, version, now, package, persona.map(|persona| persona.id.as_str()), made_by],
            )?;
            materialize_version_with_id(tx, &id, version, now, provider_install_id)?;
            crate::attribution::flow_approved(tx, &id, false, now)?;
            // A same-version generation changes only ordering and removal.
            // In particular, a disabled schedule must not be reset by a resend.
            if previous != Some(version) {
                if let Some(spec) = manifest.trigger.schedule {
                    let now = jiff::Timestamp::from_millisecond(self.config().clock.now_ms())
                        .map_err(|e| CoreError::Invalid(e.to_string()))?;
                    schedule::table::approve_instance(
                        tx,
                        &ScheduledFlow {
                            flow_id: id.clone(),
                            version: u64::from(version),
                            spec,
                        },
                        now,
                        &self.config().schedule,
                    )?;
                    if install::is_disabled(tx, &id)? {
                        schedule::table::disable(tx, &id, now)?;
                    }
                } else {
                    schedule::table::remove(tx, &id)?;
                }
            }
            if was_removed && !install::is_disabled(tx, &id)? {
                // Removal pauses a schedule without disabling its flow. Resume
                // after now, so time spent removed never becomes catch-up work.
                let now = jiff::Timestamp::from_millisecond(self.config().clock.now_ms())
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
                schedule::table::enable(tx, &id, now)?;
            }
            crate::persona_off::reconcile_instance(tx, &id, now)?;
            let mut reply =
                json!({"flow_id":id,"generation":incoming,"new":new,"previous_version":previous});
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
            if let Some(reply) = generation(tx, package, agent, incoming, "remove", None)? {
                return Ok(reply);
            }
            let id = instance_id(package, agent);
            let now_ms = self.config().clock.now_ms();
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
            }
            let reply = json!({"flow_id":id,"generation":incoming,"removed":changed!=0});
            record_generation(tx, package, agent, incoming, "remove", None, &reply)?;
            Ok(reply)
        })
        .and_then(|reply| {
            self.removal_captured(&targets)
                .map_err(PackageError::Store)?;
            self.resume_run_removals().map_err(PackageError::Store)?;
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
        let registration = CatalogRegistration {
            install_id: "watch-v1".into(),
            name: "@example/watch".into(),
            version: "1.0.0".into(),
            abilities: vec![],
        };
        rt.register_package_with_catalog("return 1;", &manifest.to_string(), Some(&registration))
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
