//! Only a locally sent, exactly matched card can authorize late vault cleanup.

use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use rusqlite::{Connection, Transaction, params};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{denial, tracking};
use crate::{
    CoreError, Result,
    cards::{self, FilingAttempt},
    secret_install_wait::AnswerPhase,
    secret_revocation,
};

struct Identity {
    provider: String,
    dedup_key: String,
    attempt: u32,
    flow: String,
    version: u32,
    install_id: String,
    catalog: bool,
}

impl Identity {
    fn digest(
        &self,
        binding: &Value,
        code_hash: &str,
        request_id: Option<&str>,
        requires_presence: bool,
    ) -> [u8; 32] {
        let fields = serde_json::to_vec(&(
            &self.provider,
            &self.dedup_key,
            self.attempt,
            &self.flow,
            self.version,
            &self.install_id,
            self.catalog,
            code_hash,
            binding,
            requires_presence,
        ))
        .expect("an install binding can be serialized");
        let digest: [u8; 32] = Sha256::digest(fields).into();
        request_id.map_or(digest, |id| confirmed_digest(&digest, id))
    }
}

// The provider can return the request id after replacement discarded the binding.
fn confirmed_digest(binding_digest: &[u8], request_id: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(binding_digest);
    digest.update(request_id);
    digest.finalize().into()
}

pub(crate) fn retain_flow(tx: &Transaction<'_>, flow: &str, version: Option<u32>) -> Result<()> {
    retain_ordinary(tx, flow, version, false).map(|_| ())
}

fn retain_ordinary(
    tx: &Transaction<'_>,
    flow: &str,
    version: Option<u32>,
    uninstall: bool,
) -> Result<Vec<String>> {
    let tracking = tracking::binding(tx)?.is_some();
    if uninstall && !tracking {
        return Ok(Vec::new());
    }
    retain(
        tx,
        concat!(
            "SELECT c.provider,c.request_id,c.dedup_key,c.attempt,c.flow_id,c.version,c.install_id,
                c.code_hash,c.binding,i.manifest,c.card_id,c.disposition,
                json_type(c.request,'$.require_presence') IS 'true'
         FROM install_cards c JOIN installs i USING(flow_id,version)
         JOIN local_install_ids l ON l.install_id=c.install_id
         WHERE c.flow_id=?1 AND (?2 IS NULL OR c.version=?2)
           AND c.state='pending' AND c.provider IS NOT NULL
           AND c.dedup_key IS NOT NULL AND c.binding IS NOT NULL AND c.attempt IS NOT NULL
           AND (c.sending=1 OR c.send_result IN ('filed','unknown'))
           AND (?4 OR ",
            denial::denied!("c.install_id", "c.version"),
            ")
           AND (NOT ?3 OR NOT EXISTS(SELECT 1 FROM restored_customs w
                                     WHERE w.flow_id=c.flow_id AND w.version=c.version))"
        ),
        params![flow, version, uninstall, tracking],
        false,
    )
}

pub(crate) fn retain_catalog(tx: &Transaction<'_>, card_id: &str) -> Result<()> {
    if tracking::binding(tx)?.is_none() {
        return Ok(());
    }
    retain(
        tx,
        "SELECT c.provider,c.request_id,c.dedup_key,c.attempt,c.flow_id,c.version,c.install_id,
                c.code_hash,c.binding,NULL,c.card_id,c.disposition,
                json_type(c.request,'$.require_presence') IS 'true'
         FROM catalog_copy_cards c JOIN local_install_ids l ON l.install_id=c.install_id
         WHERE c.card_id=?1 AND c.state='pending' AND c.had_statements=1
           AND c.provider IS NOT NULL AND c.dedup_key IS NOT NULL AND c.binding IS NOT NULL
           AND (c.sending=1 OR c.send_result IN ('filed','unknown'))",
        [card_id],
        true,
    )
    .map(|_| ())
}

fn retain(
    tx: &Transaction<'_>,
    sql: &str,
    args: impl rusqlite::Params,
    catalog: bool,
) -> Result<Vec<String>> {
    let mut retained = Vec::new();
    let mut statement = tx.prepare_cached(sql)?;
    let mut rows = statement.query(args)?;
    while let Some(row) = rows.next()? {
        let identity = Identity {
            provider: row.get(0)?,
            dedup_key: row.get(2)?,
            attempt: row.get(3)?,
            flow: row.get(4)?,
            version: row.get(5)?,
            install_id: row.get(6)?,
            catalog,
        };
        if let Some(manifest) = row.get::<_, Option<String>>(9)?
            && !crate::stored_secret::has_secrets(&manifest, &identity.flow, identity.version)
        {
            continue;
        }
        let request_id: Option<String> = row.get(1)?;
        let code_hash: Vec<u8> = row.get(7)?;
        let binding = serde_json::from_str(&row.get::<_, String>(8)?)
            .map_err(|error| CoreError::Corrupt(error.to_string()))?;
        let digest = identity.digest(
            &binding,
            &crate::ids::hex(&code_hash),
            request_id.as_deref(),
            row.get(12)?,
        );
        // A keys wait already holds the person's approval. Its later poll or
        // replay does not establish a grant after this attempt ends.
        let consumed = row.get::<_, Option<String>>(11)?.as_deref() == Some(cards::WAITING_ON_KEYS);
        tx.execute(
            "INSERT INTO undo_ended_attempts(provider,request_id,dedup_key,attempt,binding_digest,
                                             flow_id,version,install_id,catalog,consumed)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT DO NOTHING",
            params![
                identity.provider,
                request_id,
                identity.dedup_key,
                identity.attempt,
                digest,
                identity.flow,
                identity.version,
                identity.install_id,
                catalog,
                consumed
            ],
        )?;
        retained.push(row.get(10)?);
    }
    Ok(retained)
}

pub(crate) fn withdraw_uninstalled(tx: &Transaction<'_>, flow: &str, now: i64) -> Result<()> {
    for id in retain_ordinary(tx, flow, None, true)? {
        cards::enqueue_withdrawals(tx, InstallKind::Flow, "card_id=?1", [&id])?;
        // The uninstall sweep already queues the vault cleanup. Withdraw the old
        // card without another revoke, and reserve a fresh id for the next request.
        tx.execute(
            "UPDATE install_cards SET state='withdrawn',decided_by='basal',decided_at=?2,
                 sending=0,request=NULL,statements=NULL,statements_expires_at_ms=NULL
             WHERE card_id=?1",
            params![id, now],
        )?;
        let rotate = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM installs i JOIN install_cards c USING(flow_id,version)
             WHERE c.card_id=?1 AND i.install_id=c.install_id AND i.state='validated' AND i.revoked_at IS NULL)",
            [&id], |r| r.get::<_, bool>(0),
        )?;
        if rotate {
            tx.execute(
                "UPDATE installs SET install_id=?2 WHERE (flow_id,version)=
                 (SELECT flow_id,version FROM install_cards WHERE card_id=?1)",
                params![id, cards::mint_install_id(tx)?],
            )?;
        }
    }
    Ok(())
}

struct Ended {
    identity: Identity,
    digest: [u8; 32],
    consumed: bool,
}

fn matched(conn: &Connection, provider: &str, answer: &InstallAnswer) -> Result<Option<Ended>> {
    if answer.kind == InstallKind::Package {
        return Ok(None);
    }
    let tracking = tracking::binding(conn)?.is_some();
    const FIELDS: &str = "dedup_key,install_id,catalog,binding_digest,request_id,consumed";
    let mut statement = conn.prepare_cached(&format!(
        "SELECT {FIELDS} FROM undo_ended_attempts WHERE provider=?1 AND request_id=?2
           AND attempt=?4 AND flow_id=?5 AND version=?6
         UNION ALL SELECT {FIELDS} FROM undo_ended_attempts WHERE provider=?1 AND request_id IS NULL
           AND dedup_key=?3 AND attempt=?4 AND flow_id=?5 AND version=?6"
    ))?;
    let mut rows = statement.query(params![
        provider,
        answer.elicitation_id,
        answer.dedup_key,
        answer.attempt,
        answer.subject,
        answer.version
    ])?;
    let mut found = None;
    while let Some(row) = rows.next()? {
        let identity = Identity {
            provider: provider.into(),
            dedup_key: row.get(0)?,
            attempt: answer.attempt,
            flow: answer.subject.clone(),
            version: answer.version,
            install_id: row.get(1)?,
            catalog: row.get(2)?,
        };
        if answer.kind == InstallKind::CatalogCopy && !identity.catalog {
            continue;
        }
        if !tracking
            && (identity.catalog
                || !denial::is_denied(conn, &identity.install_id, identity.version)?)
        {
            continue;
        }
        let digest: [u8; 32] = row.get(3)?;
        let request_id: Option<String> = row.get(4)?;
        let binding_matches = |requires_presence| {
            digest
                == identity.digest(
                    &answer.binding,
                    &answer.code_hash,
                    request_id.as_deref(),
                    requires_presence,
                )
        };
        if !(binding_matches(false) || (answer.presence_verified && binding_matches(true))) {
            continue;
        }
        if found.is_some() {
            // A deduplication key without a confirmed request id cannot
            // distinguish otherwise identical attempts.
            return Ok(None);
        }
        found = Some(Ended {
            identity,
            digest,
            consumed: row.get(5)?,
        });
    }
    Ok(found)
}

pub(crate) fn matches(conn: &Connection, provider: &str, answer: &InstallAnswer) -> Result<bool> {
    Ok(matched(conn, provider, answer)?.is_some())
}

pub(crate) fn may_need_cleanup(conn: &Connection, provider: &str, id: &str) -> Result<bool> {
    let tracking = tracking::binding(conn)?.is_some();
    // Settled notices contain only a request id. An unconfirmed send may have
    // received any id, so wake the provider and check the fetched answer instead.
    Ok(conn.prepare_cached(concat!(
        "SELECT EXISTS(SELECT 1 FROM undo_ended_attempts e JOIN local_install_ids l USING(install_id)
                       WHERE e.provider=?1 AND e.request_id=?2 AND e.consumed=0 AND
                        (?3 OR (e.catalog=0 AND ", denial::denied!("e.install_id", "e.version"), ")))
             OR EXISTS(SELECT 1 FROM undo_ended_attempts e JOIN local_install_ids l USING(install_id)
                        WHERE e.provider=?1 AND e.request_id IS NULL AND e.consumed=0 AND
                         (?3 OR (e.catalog=0 AND ", denial::denied!("e.install_id", "e.version"), ")))"
    ))?.query_row(params![provider, id, tracking], |r| r.get(0))?)
}

/// A matched answer is handled here even on a repeat, so it cannot fall
/// through to an ordinary or Catalog successor.
pub(crate) fn answer(
    tx: &Transaction<'_>,
    provider: &str,
    answer: &InstallAnswer,
    phase: AnswerPhase<'_>,
    now: i64,
) -> Result<(bool, bool)> {
    let Some(Ended {
        identity,
        digest,
        consumed,
    }) = matched(tx, provider, answer)?
    else {
        return Ok((false, false));
    };
    if consumed
        || !matches!(phase, AnswerPhase::Person)
        || answer.choice != InstallChoice::Approved
        || !crate::cards::has_local_install_id(tx, &identity.install_id)?
    {
        return Ok((true, false));
    }
    secret_revocation::enqueue_late_attempt(
        tx,
        &identity.flow,
        &identity.install_id,
        identity.version,
        identity.catalog,
        now,
    )?;
    if identity.catalog {
        // The retained attempt handles the reply before normal Catalog settlement.
        // Record its outcome on the old card, never on a replacement request.
        tx.execute(
            "UPDATE catalog_copy_cards SET state=CASE WHEN state='superseded' THEN 'stale' ELSE state END,
                 disposition='late_approval'
             WHERE install_id=?1 AND flow_id=?2 AND version=?3 AND attempt=?4
               AND state NOT IN ('pending','approved')",
            params![identity.install_id, identity.flow, identity.version, identity.attempt],
        )?;
    }
    tx.execute(
        "UPDATE undo_ended_attempts SET consumed=1
         WHERE provider=?1 AND dedup_key=?2 AND attempt=?3 AND binding_digest=?4",
        params![
            identity.provider,
            identity.dedup_key,
            identity.attempt,
            digest
        ],
    )?;
    Ok((true, true))
}

pub(crate) fn note_receipt(tx: &Transaction<'_>, attempt: &FilingAttempt, id: &str) -> Result<()> {
    if attempt.kind == InstallKind::Package
        || (tracking::binding(tx)?.is_none()
            && (attempt.kind != InstallKind::Flow
                || !denial::is_denied(tx, &attempt.install_id, attempt.card.version)?))
    {
        return Ok(());
    }
    let mut statement = tx.prepare_cached(
        "SELECT dedup_key,binding_digest FROM undo_ended_attempts WHERE provider=?1
         AND flow_id=?2 AND version=?3 AND attempt=?4 AND install_id=?5 AND catalog=?6
         AND request_id IS NULL",
    )?;
    let receipts = statement
        .query_map(
            params![
                attempt.provider,
                attempt.card.flow_id,
                attempt.card.version,
                attempt.attempt,
                attempt.install_id,
                attempt.kind == InstallKind::CatalogCopy
            ],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, [u8; 32]>(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (dedup, digest) in receipts {
        tx.execute(
            "UPDATE undo_ended_attempts SET request_id=?5,binding_digest=?6
             WHERE provider=?1 AND dedup_key=?2 AND attempt=?3 AND binding_digest=?4",
            params![
                attempt.provider,
                dedup,
                attempt.attempt,
                digest,
                id,
                confirmed_digest(&digest, id)
            ],
        )?;
    }
    Ok(())
}
