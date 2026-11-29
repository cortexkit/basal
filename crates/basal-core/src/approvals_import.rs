//! Imports one complete prefrontal approvals snapshot in a single transaction.

use basal_host::approvals_export::{
    self, Approval, ExportError, Package, Record, Snapshot, State, Version,
};
use basal_host::transport::Transport;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use crate::install::{self, ApprovalProof, ApprovalProvenance};
use crate::manifest::{Audience, Manifest};
use crate::{CoreError, Result, Runtime, cards};

const REASON: &str = "import_revoked";
const REF: &str = "prefrontal:approvals_export";
const FINDINGS_KEY: &str = "approvals_import_findings";

pub(crate) fn done(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta WHERE key='approvals_import_done' AND value='1')",
        [],
        |row| row.get(0),
    )?)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    AlreadyDone,
    Committed,
    Blocked(ExportError),
}

pub struct Backoff(Duration);

impl Default for Backoff {
    fn default() -> Self {
        Self(Duration::from_secs(30))
    }
}

impl Backoff {
    pub fn on_failure(&mut self) -> Duration {
        let wait = self.0;
        self.0 = (wait * 2).min(Duration::from_secs(15 * 60));
        wait
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Finding {
    pub kind: String,
    pub id: String,
    pub version: u32,
    pub code: String,
}

pub struct Diagnostics {
    pub done: bool,
    pub owed: u64,
    pub findings: Vec<Finding>,
    pub refile_findings: Vec<Finding>,
}

impl Runtime {
    pub fn approvals_import_done(&self) -> Result<bool> {
        self.store().read(done)
    }

    pub fn approvals_import_diagnostics(&self) -> Result<Diagnostics> {
        self.store().read(|conn| {
            let encoded: Option<String> = conn
                .query_row(
                    "SELECT value FROM meta WHERE key=?1",
                    [FINDINGS_KEY],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(Diagnostics {
                done: done(conn)?,
                owed: conn.query_row("SELECT count(*) FROM owed_card_refiles", [], |row| {
                    crate::store::read_unsigned(row, 0)
                })?,
                findings: encoded
                    .map(|s| serde_json::from_str(&s))
                    .transpose()
                    .map_err(|e| CoreError::Corrupt(e.to_string()))?
                    .unwrap_or_default(),
                refile_findings: crate::switch_refile::findings(conn)?,
            })
        })
    }

    /// Export errors leave the store untouched. Recheck the marker inside the
    /// write in case another importer committed while this one read pages.
    pub fn import_approvals(&self, transport: &dyn Transport) -> Result<Outcome> {
        if self.approvals_import_done()? {
            return Ok(Outcome::AlreadyDone);
        }
        let snapshot = match approvals_export::read(transport) {
            Ok(snapshot) => snapshot,
            Err(error) => return Ok(Outcome::Blocked(error)),
        };
        let committed = self.store().write(|tx| {
            if done(tx)? {
                return Ok(false);
            }
            reconcile(self, tx, snapshot)?;
            Ok(true)
        })?;
        if committed {
            self.shared
                .gate_backoff
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clear();
            self.shared.signal.bump();
        }
        Ok(if committed {
            Outcome::Committed
        } else {
            Outcome::AlreadyDone
        })
    }
}

struct Import<'a, 'conn> {
    tx: &'a Transaction<'conn>,
    now: i64,
    findings: Vec<Finding>,
    released_ids: HashSet<String>,
}

fn reconcile(rt: &Runtime, tx: &Transaction<'_>, snapshot: Snapshot) -> Result<()> {
    let mut import = Import {
        tx,
        now: rt.config().clock.now_ms(),
        findings: Vec::new(),
        released_ids: HashSet::new(),
    };
    let mut exported_flows = BTreeMap::new();
    let mut exported_packages = BTreeMap::new();
    let mut exported_revokes = Vec::new();
    for record in snapshot.records {
        let version = match &record {
            Record::Flow { version, .. } => Some(version),
            Record::Package(p) | Record::Template(p) => Some(&p.version),
            _ => None,
        };
        if let Some(version) = version
            && version.state == State::Revoked
            && let Some(id) = &version.install_id
        {
            exported_revokes.push(id.clone());
        }
        match record {
            Record::Flow { flow_id, version } => {
                exported_flows.insert((flow_id, version.version), version);
            }
            Record::Package(p) | Record::Template(p) => {
                exported_packages.insert((p.package_id.clone(), p.version.version), p);
            }
            Record::TemplateInstance {
                instance_id,
                template,
                version,
                agent_id,
            } => {
                let held: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM instance_install_ids i JOIN flows f USING(flow_id)
                      WHERE i.flow_id=?1 AND i.version=?2 AND f.package=?3 AND f.owner=?4)",
                    params![instance_id, version, template, agent_id],
                    |r| r.get(0),
                )?;
                if !held {
                    import.finding("instance", &instance_id, version, "version_not_stored");
                }
            }
            Record::InstallPolicy { .. } => unreachable!("the export reader separates policy"),
        }
    }

    for (id, versions) in flow_versions(tx)? {
        let mut pending = Vec::new();
        let approved = versions.first().and_then(|local| local.approved);
        for local in versions {
            let exported = exported_flows.remove(&(id.clone(), local.version));
            if let Some(p) = import.flow_version(&id, local, exported.as_ref())? {
                pending.push(p);
            }
        }
        // Revocation can clear the approved pointer, but must not make an
        // older version eligible again. The candidates use the original floor.
        import.finish_flow(rt, &id, approved, pending)?;
    }
    for ((id, version), _) in exported_flows {
        import.finding("flow", &id, version, "version_not_stored");
    }
    import.packages(&mut exported_packages)?;
    for ((id, version), _) in exported_packages {
        import.finding("package", &id, version, "version_not_stored");
    }

    tx.execute_batch("INSERT INTO revoked_install_ids(install_id)
        SELECT install_id FROM (
            SELECT install_id FROM installs WHERE revoked_at IS NOT NULL
            UNION SELECT install_id FROM package_approvals WHERE state='revoked'
            UNION SELECT i.install_id FROM instance_revocations r JOIN instance_install_ids i USING(flow_id,version)
        ) WHERE true ORDER BY install_id ON CONFLICT(install_id) DO NOTHING;")?;
    for id in exported_revokes {
        if !version_holds(tx, &id)? {
            tx.execute("INSERT INTO revoked_install_ids(install_id) VALUES (?1) ON CONFLICT(install_id) DO NOTHING", [&id])?;
        }
    }
    let policy =
        serde_json::to_string(&snapshot.policy).map_err(|e| CoreError::Invalid(e.to_string()))?;
    let findings =
        serde_json::to_string(&import.findings).map_err(|e| CoreError::Invalid(e.to_string()))?;
    tx.execute("INSERT INTO meta(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![crate::install_policy::IMPORTED_INSTALL_SETTINGS_KEY,policy])?;
    tx.execute(
        "INSERT INTO meta(key,value) VALUES(?1,?2)",
        params![FINDINGS_KEY, findings],
    )?;
    tx.execute("INSERT INTO meta(key,value) VALUES('approvals_import_done','1') ON CONFLICT(key) DO UPDATE SET value=excluded.value", [])?;
    Ok(())
}

fn version_holds(tx: &Transaction<'_>, id: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM installs WHERE install_id=?1)
        OR EXISTS(SELECT 1 FROM package_approvals WHERE install_id=?1)
        OR EXISTS(SELECT 1 FROM instance_install_ids WHERE install_id=?1)",
        [id],
        |r| r.get(0),
    )?)
}

#[derive(PartialEq, Eq)]
enum Match {
    Same,
    Different,
    Collision,
}

fn compare(import: &Import<'_, '_>, local: Option<&str>, export: Option<&str>) -> Result<Match> {
    let Some(export) = export else {
        return Ok(Match::Same);
    };
    if local == Some(export) {
        return Ok(Match::Same);
    }
    if import.released_ids.contains(export)
        || version_holds(import.tx, export)?
        || import.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM revoked_install_ids WHERE install_id=?1)",
            [export],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(Match::Collision);
    }
    Ok(if local.is_some() {
        Match::Different
    } else {
        Match::Same
    })
}

#[derive(Debug)]
struct LocalFlow {
    version: u32,
    hash: Vec<u8>,
    install_id: Option<String>,
    state: String,
    revoked: bool,
    approved: Option<u32>,
    removed: bool,
    card_state: Option<String>,
    card_attempt: Option<u32>,
    refusal: Option<String>,
}

fn flow_versions(tx: &Transaction<'_>) -> Result<BTreeMap<String, Vec<LocalFlow>>> {
    let mut flows = BTreeMap::<_, Vec<_>>::new();
    let mut stmt = tx.prepare(
        "SELECT i.flow_id,i.version,i.code_hash,i.install_id,i.state,i.revoked_at IS NOT NULL,
        f.approved_version,f.removed,c.state,c.attempt,c.rejected_reason
        FROM installs i JOIN flows f USING(flow_id) LEFT JOIN install_cards c USING(flow_id,version)
        WHERE f.package IS NULL ORDER BY i.flow_id,i.version",
    )?;
    for row in stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            LocalFlow {
                version: r.get(1)?,
                hash: r.get(2)?,
                install_id: r.get(3)?,
                state: r.get(4)?,
                revoked: r.get(5)?,
                approved: r.get(6)?,
                removed: r.get(7)?,
                card_state: r.get(8)?,
                card_attempt: r.get(9)?,
                refusal: r.get(10)?,
            },
        ))
    })? {
        let (id, local) = row?;
        flows.entry(id).or_default().push(local);
    }
    Ok(flows)
}

struct PendingFlow {
    version: u32,
    hash: [u8; 32],
    install_id: String,
    had_identity: bool,
    attempt: Option<u32>,
    approval: Option<ApprovalProof>,
    card_was_pending: bool,
    eligible: bool,
    needs_card: bool,
}

impl Import<'_, '_> {
    fn finding(&mut self, kind: &str, id: &str, version: u32, code: &str) {
        self.findings.push(Finding {
            kind: kind.into(),
            id: id.into(),
            version,
            code: code.into(),
        });
    }

    fn requires_card(&self, id: &str, version: u32) -> Result<bool> {
        let text: String = self.tx.query_row(
            "SELECT manifest FROM installs WHERE flow_id=?1 AND version=?2",
            params![id, version],
            |r| r.get(0),
        )?;
        let manifest =
            Manifest::parse_stored(&text).map_err(|e| CoreError::Corrupt(e.to_string()))?;
        Ok(manifest.secrets.as_ref().is_some_and(|s| !s.is_empty())
            || matches!(manifest.audience, Some(Audience::Global {}))
            || install::fixed_recipients(&manifest))
    }

    fn flow_version(
        &mut self,
        id: &str,
        local: LocalFlow,
        exported: Option<&Version>,
    ) -> Result<Option<PendingFlow>> {
        let v = local.version;
        let identity = match exported {
            Some(e) if e.code_hash == local.hash.as_slice() => {
                compare(self, local.install_id.as_deref(), e.install_id.as_deref())?
            }
            Some(_) => Match::Different,
            None => Match::Same,
        };
        let state = exported.map(|e| e.state);
        let approved_there = state.is_some_and(State::approved);
        let card_proof = exported.is_some_and(|e| matches!(e.approval, Some(Approval::Card)));
        let adoption = exported
            .filter(|_| identity == Match::Same)
            .and_then(|e| e.install_id.clone());
        let stored_id = local.install_id.or(adoption);
        let had_identity = stored_id.is_some();
        let install_id = match stored_id {
            Some(id) => id,
            None => cards::mint_install_id()?,
        };
        self.tx.execute("UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2 AND install_id IS NULL",
            params![id,v,install_id])?;
        let attempt = local.card_attempt.max(exported.and_then(|e| e.attempt));
        let declined =
            state == Some(State::Declined) && local.state == "validated" && !local.revoked;
        let card_was_pending = local.card_state.as_deref() == Some("pending");
        if card_was_pending || declined {
            self.tx.execute("UPDATE install_cards SET state=?3,decided_at=?4,decided_by='basal',attempt=?5,
                retry_at=NULL,retry_failures=NULL,sending=0,request=NULL,statements=NULL,statements_expires_at_ms=NULL
                WHERE flow_id=?1 AND version=?2", params![id,v,if declined {"declined"} else {"withdrawn"},self.now,attempt])?;
        } else if local.card_state.is_some() && attempt != local.card_attempt {
            self.tx.execute(
                "UPDATE install_cards SET attempt=?3 WHERE flow_id=?1 AND version=?2",
                params![id, v, attempt],
            )?;
        }
        if local.card_state.is_none()
            && (declined || (attempt.is_some() && local.state == "validated" && !local.revoked))
        {
            // Some old attempts existed only in prefrontal. Retain their number
            // so reinstalling the same bytes cannot reuse a withdrawn attempt.
            let hash = crate::model::digest(local.hash.clone())?;
            self.tx.execute(
                "INSERT INTO install_cards(flow_id,version,card_id,code_hash,author,card,state,
                created_at,decided_at,decided_by,attempt)
                SELECT flow_id,version,?3,code_hash,author,'{}',?4,installed_at,?5,'basal',?6
                FROM installs WHERE flow_id=?1 AND version=?2",
                params![
                    id,
                    v,
                    cards::card_id(id, v, &hash),
                    if declined { "declined" } else { "withdrawn" },
                    self.now,
                    attempt
                ],
            )?;
        }
        if state == Some(State::Revoked) {
            install::revoke_imported(self.tx, id, v, REASON, self.now)?;
            return Ok(None);
        }
        if local.revoked {
            if approved_there {
                self.finding("flow", id, v, "already_revoked");
            }
            return Ok(None);
        }
        if local.state == "approved" {
            let reason = if !approved_there {
                Some("local_approval_not_exported")
            } else if identity != Match::Same {
                Some("identity_mismatch")
            } else if !card_proof && self.requires_card(id, v)? {
                Some("card_proof_required")
            } else {
                None
            };
            if let Some(reason) = reason {
                self.finding("flow", id, v, reason);
                install::revoke_imported(self.tx, id, v, REASON, self.now)?;
            } else if let Some(approval) = exported.and_then(|e| e.approval.as_ref()) {
                let (kind, rule) = match approval {
                    Approval::Card => ("card", None),
                    Approval::Policy { rule } => ("policy", rule.as_deref()),
                };
                self.tx.execute("UPDATE installs SET approval_kind=?3,approval_rule=?4 WHERE flow_id=?1 AND version=?2
                    AND (approval_kind IS NULL OR approval_kind='unknown')", params![id,v,kind,rule])?;
            }
            return Ok(None);
        }
        if declined {
            return Ok(None);
        }
        let above_approved = local.approved.is_none_or(|approved| approved < v);
        if local.state != "validated" {
            if approved_there && (identity != Match::Same || !above_approved) {
                self.finding(
                    "flow",
                    id,
                    v,
                    if above_approved {
                        "identity_mismatch"
                    } else {
                        "older_approval"
                    },
                );
            }
            return Ok(None);
        }
        let mut approval = None;
        let mut needs_card = false;
        let mut eligible = !local.removed
            && !matches!(local.card_state.as_deref(), Some("declined"))
            && !(local.card_state.as_deref() == Some("rejected") && local.refusal.is_none());
        if identity != Match::Same {
            self.finding(
                "flow",
                id,
                v,
                if identity == Match::Collision {
                    "install_id_collision"
                } else {
                    "identity_mismatch"
                },
            );
            needs_card = approved_there && identity == Match::Collision;
            eligible &= needs_card;
        } else if approved_there {
            if !above_approved {
                self.finding("flow", id, v, "older_approval");
            } else if !card_proof && self.requires_card(id, v)? {
                self.finding("flow", id, v, "card_proof_required");
                needs_card = true;
            } else {
                approval = Some(if card_proof {
                    ApprovalProof::Card
                } else {
                    ApprovalProof::Other
                });
            }
        }
        Ok(Some(PendingFlow {
            version: v,
            hash: crate::model::digest(local.hash)?,
            install_id,
            had_identity,
            attempt,
            approval,
            card_was_pending,
            eligible,
            needs_card,
        }))
    }

    fn finish_flow(
        &mut self,
        rt: &Runtime,
        id: &str,
        approved: Option<u32>,
        pending: Vec<PendingFlow>,
    ) -> Result<()> {
        let selected = pending
            .iter()
            .rev()
            .find_map(|p| p.approval.map(|proof| (p.version, p.hash, proof)));
        if let Some((version, hash, proof)) = selected {
            install::approve(
                self.tx,
                id,
                version,
                &hash,
                (REF, ApprovalProvenance::Import),
                proof,
                self.now,
                &rt.config().schedule,
            )
            .map_err(|e| match e {
                install::InstallError::Store(e) => e,
                _ => CoreError::Invalid(e.to_string()),
            })?;
        }
        let newest_pending = pending.last().map(|p| p.version);
        let approved_after: Option<u32> = self.tx.query_row(
            "SELECT approved_version FROM flows WHERE flow_id=?1",
            [id],
            |r| r.get(0),
        )?;
        for p in pending {
            if let Some((new, _, _)) = selected {
                if p.version == new {
                    continue;
                }
                if p.version < new {
                    if p.approval.is_some() {
                        self.finding("flow", id, p.version, "newer_export_approval");
                    }
                    if p.card_was_pending && approved.is_none_or(|v| v < p.version) && !p.needs_card
                    {
                        self.tx.execute("UPDATE install_cards SET state='stale' WHERE flow_id=?1 AND version=?2 AND state='withdrawn'",
                            params![id,p.version])?;
                        crate::secret_revocation::enqueue(
                            self.tx,
                            id,
                            Some(p.version),
                            false,
                            self.now,
                        )?;
                    }
                }
            }
            let reason = if p.needs_card {
                Some("missing_proof")
            } else if Some(p.version) == newest_pending
                && approved.max(approved_after).is_none_or(|v| v < p.version)
            {
                Some("newest")
            } else {
                None
            };
            if p.eligible
                && let Some(reason) = reason
            {
                let install_id = if p.had_identity {
                    // The old id still names this attempt in the snapshot. A
                    // later record must not adopt it just because we rotated it.
                    crate::secret_revocation::end_attempt(
                        self.tx,
                        id,
                        p.version,
                        &p.install_id,
                        self.now,
                    )?;
                    self.released_ids.insert(p.install_id);
                    self.tx.query_row(
                        "SELECT install_id FROM installs WHERE flow_id=?1 AND version=?2",
                        params![id, p.version],
                        |r| r.get(0),
                    )?
                } else {
                    p.install_id
                };
                self.owe("flow", id, p.version, p.attempt, &install_id, reason)?;
            }
        }
        Ok(())
    }

    fn owe(
        &self,
        kind: &str,
        id: &str,
        version: u32,
        previous: Option<u32>,
        install_id: &str,
        reason: &str,
    ) -> Result<()> {
        let attempt = previous
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| CoreError::Corrupt("install attempt overflow".into()))?;
        self.tx.execute(
            "INSERT INTO owed_card_refiles(kind,id,version,attempt,install_id,enrolled_at_ms,reason)
            VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![kind, id, version, attempt, install_id, self.now, reason],
        )?;
        Ok(())
    }
}

struct LocalPackage {
    id: String,
    version: u32,
    hash: Vec<u8>,
    state: String,
    install_id: Option<String>,
    attempt: Option<u32>,
    card_state: Option<String>,
    refusal: Option<String>,
    materialized: bool,
}

fn local_packages(tx: &Transaction<'_>) -> Result<Vec<LocalPackage>> {
    let instance_runs = crate::switch_refile::INSTANCE_RUNS;
    let mut stmt = tx.prepare(&format!("SELECT p.package,p.version,p.code_hash,p.state,p.install_id,
        NULLIF(MAX(COALESCE(p.attempt,0),COALESCE(c.attempt,0)),0),c.state,c.rejected_reason,
        {instance_runs}
        FROM package_approvals p LEFT JOIN package_cards c USING(package,version) ORDER BY p.package,p.version"))?;
    Ok(stmt
        .query_map([], |r| {
            Ok(LocalPackage {
                id: r.get(0)?,
                version: r.get(1)?,
                hash: r.get(2)?,
                state: r.get(3)?,
                install_id: r.get(4)?,
                attempt: r.get(5)?,
                card_state: r.get(6)?,
                refusal: r.get(7)?,
                materialized: r.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

struct PendingPackage {
    version: u32,
    attempt: Option<u32>,
    install_id: String,
    eligible: bool,
    needs_card: bool,
    materialized: bool,
}

impl Import<'_, '_> {
    fn package_identity(&self, p: &LocalPackage, exported_id: Option<&str>) -> Result<Match> {
        let local_id = p.install_id.as_deref();
        let identity = compare(self, local_id, exported_id)?;
        if identity != Match::Different || p.state != "pending" {
            return Ok(identity);
        }
        // Registration and filing are held during import, so a pending ID
        // with no card naming it is only provisional. Do not replace an ID
        // that already binds a card, even one closed before the import.
        let card_uses_id: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM package_cards WHERE install_id=?1)
                OR EXISTS(SELECT 1 FROM install_cards WHERE install_id=?1)",
            [local_id],
            |r| r.get(0),
        )?;
        Ok(if card_uses_id {
            Match::Different
        } else {
            Match::Same
        })
    }

    fn packages(&mut self, exports: &mut BTreeMap<(String, u32), Package>) -> Result<()> {
        let mut packages = BTreeMap::<String, (Option<u32>, Vec<PendingPackage>)>::new();
        for p in local_packages(self.tx)? {
            let entry = packages.entry(p.id.clone()).or_default();
            let exported = exports.remove(&(p.id.clone(), p.version));
            match self.package_version(&p, exported.as_ref())? {
                PackageOutcome::Approved => entry.0 = Some(p.version),
                PackageOutcome::Pending(p) => entry.1.push(p),
                PackageOutcome::Closed => {}
            }
        }
        for (id, (approved, pending)) in packages {
            let newest = pending.last().map(|p| p.version);
            for p in pending {
                // A newer approval does not replace the version an instance
                // already runs or supply proof for a separate exported approval.
                let reason = if p.needs_card {
                    Some("missing_proof")
                } else if p.materialized {
                    Some("instance")
                } else if newest == Some(p.version) && approved.is_none_or(|v| v < p.version) {
                    Some("newest")
                } else {
                    None
                };
                if p.eligible
                    && let Some(reason) = reason
                {
                    self.owe("package", &id, p.version, p.attempt, &p.install_id, reason)?;
                }
            }
        }
        Ok(())
    }

    fn package_version(
        &mut self,
        p: &LocalPackage,
        exported: Option<&Package>,
    ) -> Result<PackageOutcome> {
        let (id, v) = (&p.id, p.version);
        let matching = exported.filter(|e| e.version.code_hash == p.hash.as_slice());
        let mismatch = exported.is_some() && matching.is_none();
        if mismatch {
            self.finding("package", id, v, "identity_mismatch");
        }
        let exported_id = matching.and_then(|e| e.version.install_id.as_deref());
        let identity = self.package_identity(p, exported_id)?;
        let id_mismatch = identity != Match::Same;
        if id_mismatch {
            self.finding("package", id, v, "install_id_mismatch");
        }
        let install_id = match exported_id
            .filter(|_| !id_mismatch)
            .or(p.install_id.as_deref())
        {
            Some(id) => id.to_owned(),
            None => cards::mint_install_id()?,
        };
        let attempt = p.attempt.max(matching.and_then(|e| e.version.attempt));
        self.tx.execute(
            "UPDATE package_approvals SET install_id=?3,attempt=?4 WHERE package=?1 AND version=?2",
            params![id, v, install_id, attempt],
        )?;
        if let Some(e) = matching {
            if e.catalog_values.is_none() {
                self.finding("package", id, v, "catalog_values_missing");
            }
            self.tx.execute(
                "UPDATE package_approvals SET catalog_values=?3,catalog_held=?4,catalog=?5,
                catalog_observed_at_ms=?6 WHERE package=?1 AND version=?2",
                params![
                    id,
                    v,
                    e.catalog_values.as_ref().map(|values| values.stored()),
                    e.hold.unwrap_or(false),
                    e.catalog
                        .clone()
                        .map(|catalog| serde_json::Value::Object(catalog).to_string()),
                    e.catalog_observed_at_ms
                ],
            )?;
        }
        let pending = p.state == "pending";
        let state = matching.map(|e| e.version.state);
        let declined = pending && state == Some(State::Declined);
        if p.card_state.as_deref() == Some("pending") || declined {
            self.tx.execute("UPDATE package_cards SET state=?3,decided_at=?4,decided_by='basal',attempt=?5,
                sending=0,request=NULL,statements=NULL,statements_expires_at_ms=NULL WHERE package=?1 AND version=?2",
                params![id,v,if declined {"declined"} else {"withdrawn"},self.now,attempt])?;
        } else if attempt != p.attempt {
            self.tx.execute(
                "UPDATE package_cards SET attempt=?3 WHERE package=?1 AND version=?2",
                params![id, v, attempt],
            )?;
        }
        if state == Some(State::Revoked) {
            install::revoke_imported(self.tx, id, v, REASON, self.now)?;
            return Ok(PackageOutcome::Closed);
        }
        if declined {
            self.tx.execute(
                "UPDATE package_approvals SET state='declined' WHERE package=?1 AND version=?2",
                params![id, v],
            )?;
            return Ok(PackageOutcome::Closed);
        }
        if !pending {
            return Ok(if p.state == "approved" {
                PackageOutcome::Approved
            } else {
                PackageOutcome::Closed
            });
        }
        let approved_there = state.is_some_and(State::approved);
        let card_proof =
            matching.is_some_and(|e| matches!(e.version.approval, Some(Approval::Card)));
        if approved_there && card_proof && !id_mismatch {
            cards::approve_package(
                self.tx,
                id,
                v,
                &crate::model::digest(p.hash.clone())?,
                (REF, ApprovalProvenance::Import),
                ApprovalProof::Card,
                self.now,
            )?;
            return Ok(PackageOutcome::Approved);
        }
        Ok(PackageOutcome::Pending(PendingPackage {
            version: v,
            attempt,
            install_id,
            eligible: !mismatch
                && (!id_mismatch || (identity == Match::Collision && approved_there))
                && p.card_state.as_deref() != Some("declined")
                && !(p.card_state.as_deref() == Some("rejected") && p.refusal.is_none()),
            needs_card: approved_there,
            materialized: p.materialized,
        }))
    }
}

enum PackageOutcome {
    Approved,
    Pending(PendingPackage),
    Closed,
}
