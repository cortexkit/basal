//! Durable vault cleanup. A failed remote revoke never discards its obligation.
use crate::{CoreError, Result, Runtime};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use std::time::Duration;

const KIND: &str = "secret.revoke_flow_grants";

pub(crate) fn enqueue(
    tx: &Transaction<'_>,
    flow: &str,
    version: Option<u32>,
    retirement: bool,
    now: i64,
) -> Result<()> {
    // Closing a local Resume attempt queues revocation for that installation.
    // Uninstall skips the restored version in its general sweep so it does
    // not queue the same cleanup again.
    let mut statement = tx.prepare("SELECT c.install_id,i.version,i.manifest FROM install_cards c JOIN installs i USING(flow_id,version)
        WHERE c.flow_id=?1 AND (?2 IS NULL OR c.version=?2) AND c.install_id IS NOT NULL
          AND (instr(i.manifest,'secrets')>0 OR instr(i.manifest,char(92))>0)
          AND (?2 IS NOT NULL OR NOT EXISTS (SELECT 1 FROM restored_customs w WHERE w.flow_id=c.flow_id AND w.version=c.version))")?;
    let rows = statement
        .query_map(params![flow, version], |row| {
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
        enqueue_install(
            tx,
            flow,
            &id,
            installed_version,
            version.is_some(),
            retirement,
            now,
        )?;
    }
    Ok(())
}

fn has_provider_secrets(text: &str) -> bool {
    (text.contains("secrets") || text.contains('\\'))
        && crate::manifest::Manifest::parse_stored(text)
            .is_ok_and(|manifest| manifest.has_provider_secrets())
}

pub(crate) fn enqueue_catalog_instance(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    let row = tx.query_row(
        "SELECT i.install_id, p.manifest FROM instance_install_ids i JOIN flows f USING(flow_id)
         JOIN package_versions p ON p.package=f.package AND p.version=i.version
         WHERE i.flow_id=?1 AND i.version=?2",
        params![flow, version],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    ).optional()?;
    if let Some((id, manifest)) = row
        && has_provider_secrets(&manifest)
    {
        enqueue_install(tx, flow, &id, version, true, false, now)?;
    }
    Ok(())
}

fn enqueue_install(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    version_specific: bool,
    retirement: bool,
    now: i64,
) -> Result<()> {
    if crate::cards::lacks_install_id_proof(tx, id)? {
        return Ok(());
    }
    let mut request = json!({"flow_install_id":id});
    if version_specific {
        request["flow_version"] = json!(version);
    }
    enqueue_body(
        tx,
        flow,
        &json!({"request":request,"retirement":retirement,"version":version}),
        now,
    )
}

pub(crate) fn enqueue_catalog_attempt(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    now: i64,
    late_approval: bool,
) -> Result<()> {
    if crate::cards::lacks_install_id_proof(tx, id)? {
        return Ok(());
    }
    let body = catalog_body(id, version, false);
    if late_approval {
        tx.execute(
            "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES (?1,?2,?3,?4,?1)",
            params![now, KIND, flow, body.to_string()],
        )?;
        return Ok(());
    }
    enqueue_body(tx, flow, &body, now)
}

pub(crate) fn retire_catalog_install(
    tx: &Transaction<'_>,
    flow: &str,
    id: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    if crate::cards::lacks_install_id_proof(tx, id)? {
        return Ok(());
    }
    enqueue_body(tx, flow, &catalog_body(id, version, true), now)
}

fn catalog_body(id: &str, version: u32, retirement: bool) -> Value {
    json!({"catalog":true,"install_id":id,"request":{"flow_install_id":id},"retirement":retirement,"version":version})
}

fn enqueue_body(tx: &Transaction<'_>, flow: &str, body: &Value, now: i64) -> Result<()> {
    // A pending card can be approved after uninstall and mint fresh grants
    // under its retained install id. Deduplicate outstanding work only.
    tx.execute("INSERT INTO outbox(at,kind,flow_id,body,retry_at) SELECT ?1,?2,?3,?4,?1 WHERE NOT EXISTS (SELECT 1 FROM outbox WHERE kind=?2 AND flow_id=?3 AND body=?4 AND delivered_at IS NULL AND failed_at IS NULL)", params![now, KIND, flow, body.to_string()])?;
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

/// The queued request and the flow version it belongs to, or `None` when the
/// stored body lacks what sending it needs.
fn decode_body(text: &str) -> Option<(Value, u64)> {
    let body: Value = serde_json::from_str(text).ok()?;
    let version = body["version"].as_u64()?;
    if body["retirement"] == true && body["catalog"] == true {
        body["install_id"].as_str()?;
    }
    Some((body, version))
}

/// The longest wait before the vault is asked again.
pub(crate) const RETRY_MAX: Duration = Duration::from_secs(256);

fn postpone(tx: &Transaction<'_>, seq: i64, attempts: u32, now: i64) -> Result<()> {
    let delay = 1000_i64 * (1_i64 << attempts.min(8));
    tx.execute(
        "UPDATE outbox SET attempts=attempts+1,retry_at=?2 WHERE seq=?1",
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
            Ok(connection.prepare("SELECT seq,flow_id,body,attempts FROM outbox WHERE kind=?1 AND delivered_at IS NULL AND bus_published_at IS NULL AND failed_at IS NULL AND (retry_at<=?2 OR retry_at>?3) ORDER BY seq LIMIT 64")?
                .query_map(params![KIND, now, crate::clock::set_before_put_back(now, RETRY_MAX)], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, u32>(3)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (seq, flow, body, attempts) in rows {
            let Some((body, version)) = decode_body(&body) else {
                // The job stays queued, so the op `diagnostics.findings` reports
                // it as waiting. It must not hold up the other revocations.
                tracing::warn!(target: "consent", seq, flow_id = %flow, "a queued secret revocation cannot be read; trying again later");
                self.store().write(|tx| postpone(tx, seq, attempts, now))?;
                continue;
            };
            let mut busy = false;
            if body["retirement"] == true {
                // RunStore::close_until drains all dispatch entrants before its
                // terminal transaction removes live_runs. No entrant outlives
                // its live row, and only a live dispatch can use a vault
                // secret, so a closed run's obligations and decision cards do
                // not keep the version busy.
                busy = self.store().read(|connection| {
                    if body["catalog"] == true {
                        let install = body["install_id"].as_str().ok_or_else(|| {
                            CoreError::Corrupt("catalog secret revoke install id missing".into())
                        })?;
                        crate::run_readers::catalog_retirement_busy(connection, install)
                    } else {
                        crate::run_readers::retirement_busy(connection, &flow, version)
                    }
                })?;
                if !busy && body["catalog"] == true {
                    self.release_unused_flow_routes_for(&flow)?;
                }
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
            let warned = self.store().write(|tx| {
                if let Some(code) = &permanent {
                    let changed = tx.execute("UPDATE outbox SET failed_at=?2,failure_code=?3 WHERE seq=?1 AND delivered_at IS NULL AND failed_at IS NULL", params![seq, now, code])?;
                    return Ok(changed != 0);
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
                Ok(false)
            })?;
            if warned {
                tracing::warn!(target:"consent", seq, "vault permanently refused secret cleanup; obligation marked failed");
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
    if crate::stored_secret::has_secrets(&manifest, flow, version) {
        enqueue_install(tx, flow, install_id, version, true, false, now)?;
    }
    if rotate {
        tx.execute(
            "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2",
            params![flow, version, crate::cards::mint_install_id(tx)?],
        )?;
    }
    Ok(())
}
