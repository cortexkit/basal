//! Durable vault cleanup. A failed remote revoke never discards its obligation.
use crate::restore_at_rest::{
    self,
    undo::{
        RemovalScope, ended_attempts,
        tracking::{
            self, CopiedSource, Removal,
            transfer::{self, QueuedBody, TransferCheck},
        },
    },
};
use crate::{CoreError, Result, Runtime};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;
use std::time::Duration;

pub(crate) const KIND: &str = "secret.revoke_flow_grants";

pub(crate) fn enqueue(
    tx: &Transaction<'_>,
    flow: &str,
    version: Option<u32>,
    retirement: bool,
    now: i64,
) -> Result<()> {
    enqueue_ordinary(tx, flow, version, retirement, false, now)
}

pub(crate) fn uninstall(tx: &Transaction<'_>, flow: &str, now: i64) -> Result<()> {
    let binding = tracking::binding(tx)?;
    if let Some(binding) = &binding {
        tracking::record_copied_removals(tx, binding, flow, None)?;
    }
    enqueue_ordinary(tx, flow, None, false, binding.is_some(), now)?;
    ended_attempts::withdraw_uninstalled(tx, flow, now)
}

pub(crate) fn revoke_version(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    if let Some(binding) = tracking::binding(tx)? {
        tracking::record_copied_removals(
            tx,
            &binding,
            flow,
            Some((version, CopiedSource::Ordinary)),
        )?;
        ended_attempts::retain_flow(tx, flow, Some(version))?;
        enqueue_ordinary(tx, flow, Some(version), false, true, now)?;
    }
    Ok(())
}

fn enqueue_ordinary(
    tx: &Transaction<'_>,
    flow: &str,
    version: Option<u32>,
    retirement: bool,
    removal_intent: bool,
    now: i64,
) -> Result<()> {
    // Closing a local Resume attempt queues revocation for that installation.
    // Uninstall skips the restored version in its general sweep so it does
    // not queue the same cleanup again. Inspect any id not recorded locally:
    // removing it blocks Undo if it has secrets but no saved copied provenance.
    let mut statement = tx.prepare("SELECT c.install_id,i.version,i.manifest FROM install_cards c JOIN installs i USING(flow_id,version)
        WHERE c.flow_id=?1 AND (?2 IS NULL OR c.version=?2) AND c.install_id IS NOT NULL
          AND (instr(i.manifest,'secrets')>0 OR instr(i.manifest,char(92))>0)
          AND (?2 IS NOT NULL OR NOT EXISTS (SELECT 1 FROM restored_customs w WHERE w.flow_id=c.flow_id AND w.version=c.version)
               OR (?3 AND NOT EXISTS (SELECT 1 FROM local_install_ids l WHERE l.install_id=c.install_id)))
        UNION SELECT i.install_id,i.version,i.manifest FROM installs i
         WHERE ?3 AND i.flow_id=?1 AND (?2 IS NULL OR i.version=?2) AND i.state='approved'
           AND i.install_id IS NOT NULL AND (instr(i.manifest,'secrets')>0 OR instr(i.manifest,char(92))>0)
        ORDER BY version,install_id")?;
    let rows = statement
        .query_map(params![flow, version, removal_intent], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u32>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, installed_version, manifest) in rows {
        if !crate::stored_secret::has_secrets(&manifest, flow, installed_version) {
            continue;
        }
        let version_number = tracking::version(installed_version)?;
        let removal = Removal {
            flow,
            install_id: &id,
            version: version_number,
            catalog: false,
            retirement,
            scope: if version.is_some() {
                RemovalScope::OneVersion {
                    version: version_number,
                }
            } else {
                RemovalScope::AllVersions {}
            },
        };
        enqueue_install(
            tx,
            &removal,
            removal_intent.then_some(CopiedSource::Ordinary),
            false,
            now,
        )?;
    }
    Ok(())
}

pub(crate) fn revoke_instance(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    let binding = tracking::binding(tx)?;
    if let Some(binding) = &binding {
        tracking::record_copied_removals(
            tx,
            binding,
            flow,
            Some((version, CopiedSource::CatalogInstance)),
        )?;
    }
    let row = tx.query_row(
        "SELECT i.install_id, p.manifest FROM instance_install_ids i JOIN flows f USING(flow_id)
         JOIN package_versions p ON p.package=f.package AND p.version=i.version
         WHERE i.flow_id=?1 AND i.version=?2
         UNION ALL SELECT i.install_id, p.manifest FROM instance_install_ids i JOIN flows f USING(flow_id)
         JOIN catalog_installs p ON p.package=f.package AND p.version=i.version AND json_type(p.manifest,'$.params')='object'
         WHERE i.flow_id=?1 AND i.version=?2 AND ?3",
        params![flow, version, binding.is_some()],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    ).optional()?;
    if let Some((id, manifest)) = row
        && tracking::has_provider_secrets(&manifest)
    {
        let version = tracking::version(version)?;
        let removal = Removal {
            flow,
            install_id: &id,
            version,
            scope: RemovalScope::OneVersion { version },
            catalog: false,
            retirement: false,
        };
        enqueue_install(
            tx,
            &removal,
            Some(CopiedSource::CatalogInstance),
            false,
            now,
        )?;
    }
    Ok(())
}

fn enqueue_install(
    tx: &Transaction<'_>,
    removal: &Removal<'_>,
    intent: Option<CopiedSource>,
    separate: bool,
    now: i64,
) -> Result<()> {
    let binding = tracking::binding(tx)?;
    if let Some(binding) = &binding {
        if !crate::cards::has_local_install_id(tx, removal.install_id)? {
            if let Some(source) = intent {
                tracking::record_unproven_removal(tx, binding, removal, source)?;
            }
            return Ok(());
        }
    } else if crate::cards::lacks_install_id_proof(tx, removal.install_id)? {
        return Ok(());
    }
    enqueue_body(tx, binding.as_ref(), removal, separate, now)
}

pub(crate) fn enqueue_catalog_attempt(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    now: i64,
    late_approval: bool,
) -> Result<()> {
    let removal = catalog_removal(flow, id, version, false)?;
    enqueue_install(tx, &removal, None, late_approval, now)
}

pub(crate) fn enqueue_late_attempt(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    catalog: bool,
    now: i64,
) -> Result<()> {
    if catalog {
        return enqueue_catalog_attempt(tx, flow, id, version, now, true);
    }
    let version = tracking::version(version)?;
    let removal = Removal {
        flow,
        install_id: id,
        version,
        scope: RemovalScope::OneVersion { version },
        catalog: false,
        retirement: false,
    };
    enqueue_install(tx, &removal, None, true, now)
}

pub(crate) fn retire_catalog_install(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    retire_catalog(tx, flow, id, version, None, now)
}

pub(crate) fn remove_catalog_install(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    retire_catalog(tx, flow, id, version, Some(CopiedSource::CatalogCopy), now)
}

fn retire_catalog(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    intent: Option<CopiedSource>,
    now: i64,
) -> Result<()> {
    let removal = catalog_removal(flow, id, version, true)?;
    enqueue_install(tx, &removal, intent, false, now)
}

fn catalog_removal<'a>(
    flow: &'a str,
    id: &'a str,
    version: u32,
    retirement: bool,
) -> Result<Removal<'a>> {
    Ok(Removal {
        flow,
        install_id: id,
        version: tracking::version(version)?,
        scope: RemovalScope::AllVersions {},
        catalog: true,
        retirement,
    })
}

fn enqueue_body(
    tx: &Transaction<'_>,
    binding: Option<&tracking::Binding>,
    removal: &Removal<'_>,
    separate: bool,
    now: i64,
) -> Result<()> {
    // A pending card can be approved after uninstall and mint fresh grants
    // under its retained install id. Deduplicate outstanding work only.
    let seq = tx.prepare_cached(
        "INSERT INTO outbox(at,kind,flow_id,body,retry_at) SELECT ?1,?2,?3,?4,?1
         WHERE ?5 OR NOT EXISTS (SELECT 1 FROM outbox WHERE kind=?2 AND flow_id=?3 AND body=?4 AND delivered_at IS NULL AND failed_at IS NULL)
         RETURNING seq",
    )?.query_row(params![now, KIND, removal.flow, removal.body().to_string(), separate], |row| row.get::<_, i64>(0)).optional()?;
    if let (Some(binding), Some(seq)) = (binding, seq) {
        tracking::record_job(tx, binding, seq, removal)?;
    }
    Ok(())
}

pub(crate) fn retire_approved(tx: &Transaction<'_>, flow: &str, now: i64) -> Result<()> {
    let versions = tx
        .prepare("SELECT version FROM installs WHERE flow_id=?1 AND state='approved'")?
        .query_map([flow], |row| row.get::<_, u32>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for version in versions {
        enqueue(tx, flow, Some(version), true, now)?;
    }
    Ok(())
}

fn body_version(body: &Value) -> Option<u64> {
    let version = body["version"].as_u64()?;
    if body["retirement"] == true && body["catalog"] == true {
        body["install_id"].as_str()?;
    }
    Some(version)
}

#[derive(PartialEq, Eq)]
struct Job {
    body: Value,
    version: u64,
    record: Option<(tracking::Binding, [u8; 32])>,
    authority: Option<transfer::Authority>,
}

fn checked_job(conn: &Connection, seq: i64, flow: &str) -> Result<Option<Job>> {
    use rusqlite::Error;
    let job = match read_job(conn, seq, flow) {
        Err(
            Error::FromSqlConversionFailure(..)
            | Error::IntegralValueOutOfRange(..)
            | Error::InvalidColumnType(..)
            | Error::Utf8Error(..),
        ) => return Ok(None),
        other => other?,
    };
    if job.as_ref().is_some_and(|job| job.record.is_none()) {
        match restore_at_rest::is_restored(conn) {
            Ok(true) | Err(CoreError::Corrupt(_)) => return Ok(None),
            Ok(false) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(job)
}

fn read_job(conn: &Connection, seq: i64, flow: &str) -> rusqlite::Result<Option<Job>> {
    let text = conn
        .prepare_cached(
            "SELECT body FROM outbox WHERE seq=?1 AND flow_id=?2 AND kind=?3
         AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL
         AND failure_code IS NOT 'restore_source_only'",
        )?
        .query_row(params![seq, flow, KIND], |row| row.get::<_, String>(0))
        .optional()?;
    let Some(text) = text else {
        return Ok(None);
    };
    let queued = transfer::decode(&text);
    let binding = tracking::binding(conn)?;
    match transfer::check(conn, seq, flow, &queued, binding.as_ref())? {
        TransferCheck::Damaged => return Ok(None),
        TransferCheck::Verified(job) => {
            return Ok(body_version(&job.body).map(|version| Job {
                body: job.body,
                version,
                record: binding.zip(job.record_digest),
                authority: Some(job.authority),
            }));
        }
        TransferCheck::Ordinary => {}
    }
    let QueuedBody::Decoded(body) = queued else {
        return Ok(None);
    };
    let Some(version) = body_version(&body) else {
        return Ok(None);
    };
    if let Some(binding) = binding {
        return Ok(
            tracking::check_job(conn, &binding, seq, flow, &body)?.map(|job| Job {
                body: job.body,
                version,
                record: Some((binding, job.digest)),
                authority: None,
            }),
        );
    }
    // Only a local job on a never-restored store can use its body alone.
    // Missing tracking evidence must not authorize any other vault call.
    if conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM undo_removals) OR EXISTS(SELECT 1 FROM undo_copied_installs)",
        )?
        .query_row([], |row| row.get::<_, bool>(0))?
    {
        return Ok(None);
    }
    Ok(Some(Job {
        body,
        version,
        record: None,
        authority: None,
    }))
}

fn retirement_busy(conn: &Connection, flow: &str, job: &Job) -> Result<bool> {
    use crate::run_readers;

    if job.body["retirement"] != true {
        return Ok(false);
    }
    if let Some(authority) = &job.authority {
        // The denial records the old installation's runs at apply. Looking
        // at the current flow/version could block on a successor.
        return run_readers::undo_retirement_busy(conn, &authority.exchange_id, authority.position);
    }
    // Closing a run drains all dispatch entrants before removing its live row.
    if job.body["catalog"] == true {
        let install = job.body["install_id"]
            .as_str()
            .ok_or_else(|| CoreError::Corrupt("catalog secret revoke install id missing".into()))?;
        run_readers::catalog_retirement_busy(conn, install)
    } else {
        run_readers::retirement_busy(conn, flow, job.version)
    }
}

enum Settlement {
    Unreadable,
    PermanentlyRefused,
    Other,
}

/// The longest wait before the vault is asked again.
pub(crate) const RETRY_MAX: Duration = Duration::from_secs(256);

fn postpone(tx: &Transaction<'_>, seq: i64, attempts: u32, now: i64) -> Result<()> {
    let delay = 1000_i64 * (1_i64 << attempts.min(8));
    tx.execute(
        "UPDATE outbox SET attempts=attempts+1,retry_at=?2 WHERE seq=?1
         AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL",
        params![seq, now.saturating_add(delay)],
    )?;
    Ok(())
}

impl Runtime {
    /// End an attempt only when local evidence shows it never filed. A send
    /// in flight or one with an unknown outcome can still grant this identity.
    pub fn abandon_prepared_secret_install(
        &self,
        flow: &str,
        version: u32,
        install_id: &str,
    ) -> Result<bool> {
        let changed = self.store().write(|tx| {
            let now = self.config().clock.now_ms();
            let changed = tx.execute("UPDATE install_cards SET state='withdrawn',decided_by='basal',decided_at=?4,request=NULL,statements=NULL,statements_expires_at_ms=NULL,send_result='never_sent' WHERE flow_id=?1 AND version=?2 AND state='pending' AND install_id=?3 AND sending=0 AND (request IS NULL OR send_result='never_sent')", params![flow,version,install_id,now])?;
            if changed != 1 {
                // Supersession can close a card while a vault call is in
                // flight. Repeat the old-id cleanup if it already ran.
                let closed_before_send: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM install_cards WHERE flow_id=?1 AND version=?2 AND install_id=?3 AND state='stale' AND request IS NULL)", params![flow,version,install_id], |row| row.get(0))?;
                if !closed_before_send { return Ok(false); }
            } else {
                crate::restore_at_rest::customs::end_link(tx, flow, version, install_id)?;
            }
            end_attempt(tx, flow, version, install_id, now)?;
            Ok(true)
        })?;
        if changed {
            self.shared.signal.bump();
        }
        Ok(changed)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn enqueue_secret_install_cleanup(&self, flow: &str, version: u32) -> Result<()> {
        self.store()
            .write(|tx| enqueue(tx, flow, Some(version), false, self.config().clock.now_ms()))?;
        self.shared.signal.bump();
        Ok(())
    }
    /// Send due revokes without a SQLite lock. Retired grants wait for live
    /// runs to end, pending model-cost charges to post, and committed refusal
    /// receipts to clear from the outbox.
    pub fn drain_secret_revocations(&self) -> Result<()> {
        let now = self.config().clock.now_ms();
        let rows = self.store().read(|connection| {
            Ok(connection.prepare("SELECT seq,flow_id,attempts FROM outbox WHERE kind=?1 AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL AND (retry_at<=?2 OR retry_at>?3) ORDER BY seq LIMIT 64")?
                .query_map(params![KIND, now, crate::clock::set_before_put_back(now, RETRY_MAX)], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, u32>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (seq, flow, attempts) in rows {
            // The job stays queued, so `diagnostics.findings` reports it as
            // waiting. It must not hold up the other revocations.
            let warn_unreadable = || {
                tracing::warn!(target: "consent", seq, flow_id = %flow, "a queued secret revocation cannot be read; trying again later");
            };
            let checked = self.store().read(|connection| {
                let tx = connection.unchecked_transaction()?;
                let job = checked_job(&tx, seq, &flow)?
                    .map(|job| Ok::<_, CoreError>((retirement_busy(&tx, &flow, &job)?, job)))
                    .transpose()?;
                tx.commit()?;
                Ok(job)
            })?;
            let Some((busy, job)) = checked else {
                warn_unreadable();
                self.store().write(|tx| postpone(tx, seq, attempts, now))?;
                continue;
            };
            let body = &job.body;
            if !busy
                && job.authority.is_none()
                && body["retirement"] == true
                && body["catalog"] == true
            {
                self.release_unused_flow_routes_for(&flow)?;
            }
            let result = (!busy).then(|| self.shared.host.secret_revoke(body["request"].clone()));
            let success = result.as_ref().is_some_and(|result| {
                result.as_ref().is_ok_and(|reply| {
                    reply["status"] == "revoked" && reply["grants"].as_u64().is_some()
                })
            });
            let permanent = match &result {
                Some(Err(
                    basal_host::transport::WireError::Refused { code, .. }
                    | basal_host::transport::WireError::RefusedDetails { code, .. },
                )) if code != "store_error" => Some(code.clone()),
                Some(Err(basal_host::transport::WireError::Typed(refusal)))
                    if refusal.readiness()
                        || matches!(
                            refusal.reason,
                            basal_host::flow_refusal::RefusalReason::ResourceBusy
                                | basal_host::flow_refusal::RefusalReason::SecretVaultUnavailable
                        )
                        || refusal.reason.as_str().starts_with("scope_") =>
                {
                    None
                }
                Some(Err(basal_host::transport::WireError::Typed(refusal))) => {
                    Some(refusal.reason.as_str().to_owned())
                }
                _ => None,
            };
            let settlement = self.store().write(|tx| {
                if success || permanent.is_some() {
                    // The lock was released for the vault call. Settle only if
                    // the still-pending body and its authority are unchanged.
                    if checked_job(tx, seq, &flow)?.as_ref() != Some(&job) {
                        postpone(tx, seq, attempts, now)?;
                        return Ok(Settlement::Unreadable);
                    }
                    if let Some((binding, digest)) = &job.record
                        && !tracking::settle_job(tx, binding, seq, digest, success)?
                    {
                        postpone(tx, seq, attempts, now)?;
                        return Ok(Settlement::Unreadable);
                    }
                }
                if let Some(code) = &permanent {
                    let changed = tx.execute("UPDATE outbox SET failed_at=?2,failure_code=?3 WHERE seq=?1 AND delivered_at IS NULL AND failed_at IS NULL", params![seq, now, code])?;
                    return Ok(if changed != 0 { Settlement::PermanentlyRefused } else { Settlement::Other });
                }
                if success {
                    tx.execute(
                        "UPDATE outbox SET delivered_at=?2 WHERE seq=?1",
                        params![seq, now],
                    )?;
                } else {
                    // A busy retirement backs off like a failed revoke. A
                    // version can stay busy for days (a run waiting on the
                    // operator), and every retry is a store write.
                    postpone(tx, seq, attempts, now)?;
                }
                Ok(Settlement::Other)
            })?;
            match settlement {
                Settlement::Unreadable => warn_unreadable(),
                Settlement::PermanentlyRefused => {
                    tracing::warn!(target:"consent", seq, "vault permanently refused secret cleanup; obligation marked failed");
                }
                Settlement::Other => {}
            }
            // The vault did not answer, which can take as long as a call may
            // take. The other rows are tried after the caller's other work.
            if !busy && !success && permanent.is_none() {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn secret_revocation_next_wake(&self) -> Result<Option<i64>> {
        self.store().read(|connection| {
            Ok(connection.query_row(
                "SELECT MIN(retry_at) FROM outbox WHERE kind=?1 AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL",
                [KIND],
                |row| row.get(0),
            )?)
        })
    }
}

/// Keep cleanup pinned to the ended identity, even after a new card or grant
/// exists. `installs` points at the identity reserved for the next attempt.
pub(crate) fn end_attempt(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    install_id: &str,
    now: i64,
) -> Result<()> {
    let (manifest, rotate): (String, bool) = tx.query_row(
        "SELECT manifest, install_id IS ?3 AND state='validated' AND revoked_at IS NULL
         FROM installs WHERE flow_id=?1 AND version=?2",
        params![flow, version, install_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if crate::stored_secret::has_secrets(&manifest, flow, version)
        && !crate::restore_at_rest::undo::denial::is_denied(tx, install_id, version)?
    {
        let version = tracking::version(version)?;
        let removal = Removal {
            flow,
            install_id,
            version,
            scope: RemovalScope::OneVersion { version },
            catalog: false,
            retirement: false,
        };
        enqueue_install(tx, &removal, None, false, now)?;
    }
    if rotate {
        let fresh = crate::cards::mint_proven_install_id(tx)?;
        tx.execute(
            "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2",
            params![flow, version, fresh],
        )?;
        crate::restore_at_rest::undo::regrant::rotate_attempt(
            tx, flow, version, install_id, &fresh,
        )?;
    }
    Ok(())
}
