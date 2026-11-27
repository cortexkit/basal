//! Durable filing work left by the one-time approvals import.

use basal_host::consent::InstallKind;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::approvals_import::Finding;
use crate::cards::{self, CardRecord, FilingAttempt};
use crate::{CoreError, Result, Runtime};

const FINDINGS_KEY: &str = "switch_refile_findings";

#[derive(Debug)]
pub struct Refile {
    pub kind: InstallKind,
    pub id: String,
    pub version: u32,
}

impl Refile {
    pub(crate) fn new(kind: InstallKind, id: &str, version: u32) -> Self {
        Self {
            kind,
            id: id.into(),
            version,
        }
    }

    fn kind(&self) -> &'static str {
        match self.kind {
            InstallKind::Flow => "flow",
            InstallKind::Package => "package",
        }
    }
}

pub struct Subject {
    pub author: String,
    pub code_hash: [u8; 32],
    pub wire_author: Option<Value>,
}

pub(crate) struct Reservation {
    pub attempt: u32,
    pub install_id: String,
    reason: String,
}

pub(crate) fn reservation(conn: &Connection, refile: &Refile) -> Result<Option<Reservation>> {
    Ok(conn.query_row(
        "SELECT attempt,install_id,reason FROM owed_card_refiles WHERE kind=?1 AND id=?2 AND version=?3",
        params![refile.kind(), refile.id, refile.version],
        |row| Ok(Reservation { attempt: row.get(0)?, install_id: row.get(1)?, reason: row.get(2)? }),
    ).optional()?)
}

pub(crate) const INSTANCE_RUNS: &str = "EXISTS(SELECT 1 FROM instance_install_ids i JOIN flows f USING(flow_id)
    WHERE f.package=p.package AND i.version=p.version AND f.removed=0
      AND (f.approved_version=i.version
        OR EXISTS(SELECT 1 FROM live_runs r WHERE r.flow_id=i.flow_id AND r.flow_version=i.version)
        OR EXISTS(SELECT 1 FROM run_history h JOIN obligations o USING(run_id)
            WHERE h.flow_id=i.flow_id AND h.flow_version=i.version AND o.state<>'settled'))
      AND NOT EXISTS(SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version))";

fn subject(conn: &Connection, refile: &Refile, owed: &Reservation) -> Result<Option<Subject>> {
    let sql = match refile.kind {
        InstallKind::Flow => "SELECT p.author,p.code_hash,c.card FROM installs p JOIN flows f USING(flow_id)
            LEFT JOIN install_cards c USING(flow_id,version)
            WHERE p.flow_id=?1 AND p.version=?2 AND p.install_id=?3 AND p.state='validated'
            AND p.revoked_at IS NULL AND f.removed=0 AND f.package IS NULL
            AND COALESCE(c.state NOT IN ('declined','rejected') OR (c.state='rejected' AND c.rejected_reason IS NOT NULL),1)
            AND (?4='missing_proof' OR (COALESCE(f.approved_version,0)<p.version AND NOT EXISTS(
                SELECT 1 FROM installs n LEFT JOIN install_cards nc USING(flow_id,version)
                WHERE n.flow_id=p.flow_id AND n.version>p.version AND n.state='validated' AND n.revoked_at IS NULL
                    AND COALESCE(nc.state<>'declined',1))))".to_owned(),
        InstallKind::Package => format!("SELECT 'operator',p.code_hash,NULL FROM package_approvals p
            LEFT JOIN package_cards c USING(package,version)
            WHERE p.package=?1 AND p.version=?2 AND p.install_id=?3 AND p.state='pending'
            AND COALESCE(c.state NOT IN ('declined','rejected') OR (c.state='rejected' AND c.rejected_reason IS NOT NULL),1)
            AND CASE ?4 WHEN 'missing_proof' THEN 1 WHEN 'instance' THEN {INSTANCE_RUNS}
              ELSE NOT EXISTS(SELECT 1 FROM package_approvals n WHERE n.package=p.package
                   AND n.state IN ('pending','approved') AND n.version>p.version) END"),
    };
    let stored = conn
        .query_row(
            &sql,
            params![refile.id, refile.version, owed.install_id, owed.reason],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    stored
        .map(|(author, hash, card)| {
            let wire_author = card
                .as_deref()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .and_then(|fields| fields.get("wire_author").cloned());
            Ok(Subject {
                author,
                code_hash: crate::model::digest(hash)?,
                wire_author,
            })
        })
        .transpose()
}

pub(crate) fn still_eligible(
    tx: &Transaction<'_>,
    refile: &Refile,
    owed: Option<&Reservation>,
) -> Result<bool> {
    let Some(owed) = owed else {
        return Ok(false);
    };
    if subject(tx, refile, owed)?.is_none() {
        remove(tx, refile, Some("refile_ineligible"))?;
        return Ok(false);
    }
    Ok(true)
}

pub(crate) fn keeps_missing_proof(conn: &Connection, refile: &Refile) -> Result<bool> {
    Ok(reservation(conn, refile)?.is_some_and(|owed| owed.reason == "missing_proof"))
}

pub(crate) fn findings(conn: &Connection) -> Result<Vec<Finding>> {
    let encoded: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key=?1",
            [FINDINGS_KEY],
            |row| row.get(0),
        )
        .optional()?;
    encoded
        .map(|s| serde_json::from_str(&s))
        .transpose()
        .map(|list| list.unwrap_or_default())
        .map_err(|e| CoreError::Corrupt(e.to_string()))
}

fn note(tx: &Transaction<'_>, refile: &Refile, code: &str) -> Result<()> {
    let mut rows = findings(tx)?;
    if !rows.iter().any(|row| {
        row.kind == refile.kind()
            && row.id == refile.id
            && row.version == refile.version
            && row.code == code
    }) {
        rows.push(Finding {
            kind: refile.kind().into(),
            id: refile.id.clone(),
            version: refile.version,
            code: code.into(),
        });
        let encoded =
            serde_json::to_string(&rows).map_err(|e| CoreError::Invalid(e.to_string()))?;
        tx.execute("INSERT INTO meta(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value", params![FINDINGS_KEY,encoded])?;
    }
    Ok(())
}

fn remove(tx: &Transaction<'_>, refile: &Refile, code: Option<&str>) -> Result<()> {
    if tx.execute(
        "DELETE FROM owed_card_refiles WHERE kind=?1 AND id=?2 AND version=?3",
        params![refile.kind(), refile.id, refile.version],
    )? != 0
        && let Some(code) = code
    {
        note(tx, refile, code)?;
    }
    Ok(())
}

/// The debt follows a new attempt only after the existing filing transaction
/// has proved the old attempt could not have reached Cingulate.
pub(crate) fn advance(tx: &Transaction<'_>, kind: InstallKind, card: &CardRecord) -> Result<()> {
    let refile = Refile::new(kind, &card.flow_id, card.version);
    let Some(owed) = matching(tx, &refile, card)? else {
        return Ok(());
    };
    let attempt = owed
        .attempt
        .checked_add(1)
        .ok_or_else(|| CoreError::Corrupt("install attempt overflow".into()))?;
    let install_id = match kind {
        InstallKind::Flow => tx.query_row(
            "SELECT install_id FROM installs WHERE flow_id=?1 AND version=?2",
            params![refile.id, refile.version],
            |row| row.get::<_, String>(0),
        )?,
        InstallKind::Package => owed.install_id,
    };
    tx.execute("UPDATE owed_card_refiles SET attempt=?4,install_id=?5 WHERE kind=?1 AND id=?2 AND version=?3",
        params![refile.kind(),refile.id,refile.version,attempt,install_id])?;
    Ok(())
}

fn matching(conn: &Connection, refile: &Refile, card: &CardRecord) -> Result<Option<Reservation>> {
    Ok(reservation(conn, refile)?.filter(|owed| {
        card.attempt == Some(i64::from(owed.attempt))
            && card.install_id.as_deref() == Some(&owed.install_id)
    }))
}

pub(crate) fn complete(
    tx: &Transaction<'_>,
    kind: InstallKind,
    card: &CardRecord,
    refusal: Option<&str>,
) -> Result<()> {
    let refile = Refile::new(kind, &card.flow_id, card.version);
    if matching(tx, &refile, card)?.is_some() {
        remove(tx, &refile, refusal)?;
    }
    Ok(())
}

fn retry_delay_ms(tries: u32) -> i64 {
    (30_000_i64 << tries.min(5)).min(15 * 60 * 1000)
}

impl Runtime {
    /// Recheck debt and commit the next retry deadline before any remote call.
    /// If the process exits mid-try, the same reserved attempt is still owed.
    pub fn claim_switch_refile(&self, refile: &Refile) -> Result<Option<Subject>> {
        self.store().write(|tx| {
            let Some(owed) = reservation(tx, refile)? else { return Ok(None); };
            let Some(subject) = subject(tx, refile, &owed)? else {
                remove(tx, refile, Some("refile_ineligible"))?;
                return Ok(None);
            };
            let (retry_at, tries): (Option<i64>, u32) = tx.query_row(
                "SELECT retry_at,tries FROM owed_card_refiles WHERE kind=?1 AND id=?2 AND version=?3",
                params![refile.kind(),refile.id,refile.version], |row| Ok((row.get(0)?,row.get(1)?)))?;
            let now = self.config().clock.now_ms();
            if retry_at.is_some_and(|at| at > now) {
                return Ok(None);
            }
            tx.execute("UPDATE owed_card_refiles SET tries=?4,retry_at=?5 WHERE kind=?1 AND id=?2 AND version=?3",
                params![refile.kind(),refile.id,refile.version,tries.saturating_add(1),now.saturating_add(retry_delay_ms(tries))])?;
            Ok(Some(subject))
        })
    }

    pub fn drop_switch_refile(&self, refile: &Refile, code: &str) -> Result<()> {
        self.store().write(|tx| remove(tx, refile, Some(code)))
    }

    pub fn finish_refile_preparation(
        &self,
        attempt: &FilingAttempt,
        refusal: Option<&str>,
    ) -> Result<bool> {
        let now = self.config().clock.now_ms();
        let finished = self.store().write(|tx| {
            let refile = Refile::new(attempt.kind, &attempt.card.flow_id, attempt.card.version);
            if matching(tx, &refile, &attempt.card)?.is_none()
                || !cards::current_attempt(tx, attempt)?
            {
                return Ok(false);
            }
            if cards::has_stored_request(tx, attempt)? {
                return Ok(false);
            }
            let state = if refusal.is_some() {
                "refused"
            } else {
                "withdrawn"
            };
            cards::finish_attempt(tx, attempt.kind, &attempt.card, state, None, now)?;
            match refusal {
                Some(code) => remove(tx, &refile, Some(code)),
                None => advance(tx, attempt.kind, &attempt.card),
            }?;
            Ok(true)
        })?;
        if finished {
            self.shared.signal.bump();
        }
        Ok(finished)
    }
}
