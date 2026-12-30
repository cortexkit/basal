//! Durable attempt transitions for per-agent catalog consent.

use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::bus_outbox::{CopyState, enqueue_copy_changed};
use crate::cards::{self, CardRecord, CardState, Filing, FilingAttempt};
use crate::catalog_consumer::StoredGrants;
use crate::grant_growth::Growth;
use crate::grant_loss::CopyReconciliation;
use crate::restore_at_rest::home_wait;
use crate::restore_at_rest::undo::{denial, ended_attempts, tracking};
use crate::{CoreError, Result, Runtime, agent_retirement as identity, catalog_use};

pub(crate) struct Reservation<'a> {
    pub flow_id: &'a str,
    pub agent: &'a str,
    pub version: u32,
    pub hash: &'a [u8; 32],
    pub intent_seq: i64,
    pub origin: &'a str,
    pub ensure_generation: Option<i64>,
    pub now: i64,
}

fn card_id(flow: &str, version: u32, hash: &[u8; 32], attempt: u32) -> String {
    format!("{}:a{attempt}", cards::card_id(flow, version, hash))
}

pub(crate) fn reserve(tx: &Transaction<'_>, r: Reservation<'_>) -> Result<String> {
    let attempt: u32 = tx.query_row(
        "SELECT COALESCE(MAX(attempt),0)+1 FROM catalog_copy_cards WHERE flow_id=?1 AND version=?2",
        params![r.flow_id, r.version],
        |row| row.get(0),
    )?;
    let card = card_id(r.flow_id, r.version, r.hash, attempt);
    tx.execute(
        "INSERT INTO catalog_copy_cards (flow_id,version,attempt,card_id,origin,code_hash,install_id,intent_seq,state,author,created_at,ensure_generation)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'pending',?9,?10,?11)",
         params![r.flow_id,r.version,attempt,card,r.origin,r.hash.as_slice(),cards::mint_proven_install_id(tx)?,r.intent_seq,r.agent,r.now,r.ensure_generation],
    )?;
    if r.origin != "update" {
        enqueue_copy_changed(tx, r.flow_id, CopyState::Pending(&card), r.now)?;
    }
    Ok(card)
}

// Match the exact target and the latest attempt, not the latest ensure. An
// update stays current when a newer ensure reports the serving version.
const CURRENT: &str = "FROM catalog_copy_cards a JOIN catalog_copies c USING(flow_id)
    JOIN checked_catalog_installs i ON i.package=c.package AND i.version=a.version AND i.code_hash=a.code_hash
    WHERE a.state='pending' AND a.author=c.agent_id AND c.intent='on' AND c.intent_seq=a.intent_seq AND c.detach_generation IS NULL
      AND c.detach_deferred IS NULL AND c.removed_by IS NULL
      AND i.revoked_at IS NULL AND i.installed=1
      AND (a.origin<>'update' OR c.update_version=a.version)
      AND NOT EXISTS (SELECT 1 FROM catalog_copy_cards n WHERE n.flow_id=a.flow_id AND n.version=a.version AND n.attempt>a.attempt)";
const AVAILABLE: &str = "AND NOT EXISTS (SELECT 1 FROM agent_move_holds h WHERE h.agent_id=c.agent_id AND h.kind IN ('frozen','moved','archived'))";
const FROZEN: &str =
    "AND EXISTS (SELECT 1 FROM agent_move_holds h WHERE h.agent_id=c.agent_id AND h.kind='frozen')";
// Only an explicit ensure reserves an update with an ensure generation. A
// pending automatic update does not carry consent across a serving denial.
const SERVING_ALLOWED: &str = concat!(
    "AND (NOT ",
    denial::denied!("c.serving_install_id", "c.version"),
    " OR (a.origin='update' AND a.ensure_generation IS NOT NULL))"
);
const ATTEMPT_DENIED: &str = denial::denied!("a.install_id", "a.version");

pub(crate) fn current(conn: &Connection, card: &str) -> Result<bool> {
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 {CURRENT} {AVAILABLE} {SERVING_ALLOWED}
                   AND NOT {ATTEMPT_DENIED} AND a.card_id=?1)"
        ),
        [card],
        |r| r.get(0),
    )?)
}

pub(crate) fn may_file(conn: &Connection, card: &str) -> Result<bool> {
    let waiting = home_wait::contains_sql("c.agent_id");
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 {CURRENT} {AVAILABLE} {SERVING_ALLOWED}
                  AND NOT {ATTEMPT_DENIED} AND a.card_id=?1 AND NOT {waiting})"
        ),
        [card],
        |r| r.get(0),
    )?)
}

pub(crate) fn current_update(conn: &Connection, flow: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            &format!(
                "SELECT a.card_id {CURRENT} {AVAILABLE} {SERVING_ALLOWED}
                  AND NOT {ATTEMPT_DENIED} AND a.flow_id=?1 AND a.origin='update'"
            ),
            [flow],
            |r| r.get(0),
        )
        .optional()?)
}

impl Runtime {
    /// The card shows the same stored grants that were used to classify its update.
    pub fn catalog_copy_update_growth(&self, card_id: &str) -> Result<Option<Vec<Growth>>> {
        self.store().read(|conn| {
            let versions = conn
                .query_row(
                    &format!("SELECT c.package,c.version,a.version {CURRENT} {AVAILABLE} {SERVING_ALLOWED}
                       AND NOT {ATTEMPT_DENIED} AND a.card_id=?1 AND a.origin='update'"),
                    [card_id],
                    |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let Some((package, from, to)) = versions else {
                return Ok(None);
            };
            let next = StoredGrants::load(conn, &package, to)?;
            let previous = StoredGrants::checked_previous(conn, &package, from)?;
            Ok(previous.map(|previous| next.growth_from(&previous)))
        })
    }

    /// Only the module's filing worker consumes these rows. An attempt whose
    /// send was cut off is listed again: its stored request carries the same
    /// key, so a card that did arrive is not raised twice.
    pub fn catalog_cards_to_file(&self) -> Result<Vec<(String, u32, String)>> {
        self.store().read(|conn| {
            let waiting = home_wait::contains_sql("c.agent_id");
            Ok(conn.prepare(&format!("SELECT a.flow_id,a.version,a.card_id {CURRENT} {AVAILABLE} {SERVING_ALLOWED}
                AND NOT {ATTEMPT_DENIED}
                AND (a.request IS NOT NULL OR a.statements_requested=0)
                AND a.send_result IS NOT 'filed' AND NOT {waiting}
                AND NOT EXISTS (SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=c.agent_id)
                ORDER BY a.created_at,a.card_id"))?
                .query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// The vault honours a prepared statement only until its expiry, so a
    /// request that has not reached Approvals by then can no longer be
    /// approved. End such attempts and reserve new ones in their place. If the
    /// request may have arrived, the person can have answered it in time, so it
    /// is replaced only once `answers_read` says that the answers of its provider
    /// have been read.
    pub fn replace_expired_catalog_attempts(
        &self,
        answers_read: impl Fn(&str) -> bool,
    ) -> Result<()> {
        const EXPIRED: &str = "FROM catalog_copy_cards
             WHERE state='pending' AND request IS NOT NULL AND send_result IS NOT 'filed'
               AND statements_expires_at_ms<=?1";
        let now = self.config().clock.now_ms();
        let mut expired = self.store().read(|conn| {
            Ok(conn
                .prepare(&format!(
                    "SELECT card_id,CASE WHEN {} THEN provider END {EXPIRED}",
                    cards::ARRIVAL_UNKNOWN
                ))?
                .query_map([now], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        expired.retain(|(_, provider)| provider.as_deref().is_none_or(&answers_read));
        if expired.is_empty() {
            return Ok(());
        }
        self.store().write(|tx| {
            for (id, _) in &expired {
                // An answer can have settled it since.
                let open: bool = tx.query_row(
                    &format!("SELECT EXISTS(SELECT 1 {EXPIRED} AND card_id=?2)"),
                    params![now, id],
                    |r| r.get(0),
                )?;
                if open {
                    replace_attempt(tx, id, now)?;
                }
            }
            Ok(())
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    /// Claim vault preparation in a committed write before the first request.
    pub fn mark_catalog_statements_requested(&self, attempt: &FilingAttempt) -> Result<bool> {
        self.store().write(|tx| {
            if rotate_denied_attempt(tx, &attempt.card, self.config().clock.now_ms())?
                || !may_file(tx, &attempt.card.card_id)?
            {
                return Ok(false);
            }
            Ok(tx.execute(
                "UPDATE catalog_copy_cards SET statements_requested=1
                WHERE card_id=?1 AND request IS NULL AND statements_requested=0",
                [&attempt.card.card_id],
            )? == 1)
        })
    }

    pub fn fail_catalog_preparation(
        &self,
        attempt: &FilingAttempt,
        code: &str,
        sticky: bool,
        retry: bool,
        had_statements: bool,
    ) -> Result<()> {
        let now = self.config().clock.now_ms();
        self.store().write(|tx| {
            if had_statements {
                tx.execute("UPDATE catalog_copy_cards SET had_statements=1 WHERE card_id=?1", [&attempt.card.card_id])?;
            }
            if !current(tx, &attempt.card.card_id)? {
                cleanup(tx, &attempt.card, now, had_statements)?;
            } else if retry && !had_statements {
                // The vault holds nothing for this attempt, so the filer may
                // send the same request again.
                tx.execute("UPDATE catalog_copy_cards SET statements_requested=0
                    WHERE card_id=?1 AND request IS NULL", [&attempt.card.card_id])?;
            } else if retry {
                // The statements already obtained must be revoked, and with
                // them everything else under this attempt's install id.
                replace_attempt(tx, &attempt.card.card_id, now)?;
            } else {
                if sticky {
                    tx.execute("UPDATE catalog_copies SET
                    first_use_code=CASE WHEN (SELECT origin FROM catalog_copy_cards WHERE card_id=?1)<>'update' THEN ?2 ELSE first_use_code END,
                    update_code=CASE WHEN (SELECT origin FROM catalog_copy_cards WHERE card_id=?1)='update' THEN ?2 ELSE update_code END
                    WHERE flow_id=?3", params![attempt.card.card_id,code,attempt.card.flow_id])?;
                }
                finish(tx, &attempt.card, "refused", Some(code), now)?;
            }
            Ok(())
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    /// Preparation can finish after a concurrent supersession or revocation.
    pub fn discard_catalog_statements(&self, attempt: &FilingAttempt) -> Result<()> {
        self.store().write(|tx| {
            tx.execute(
                "UPDATE catalog_copy_cards SET had_statements=1 WHERE card_id=?1",
                [&attempt.card.card_id],
            )?;
            cleanup(tx, &attempt.card, self.config().clock.now_ms(), true)
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    /// Nobody knows whether the vault prepared something for this attempt.
    /// Asking again under the same install id could leave a second request
    /// there, so revoke that id and go on with a new attempt.
    pub fn note_uncertain_catalog_preparation(&self, attempt: &FilingAttempt) -> Result<()> {
        let now = self.config().clock.now_ms();
        self.store().write(|tx| {
            if current(tx, &attempt.card.card_id)? {
                return replace_attempt(tx, &attempt.card.card_id, now);
            }
            tx.execute(
                "UPDATE catalog_copy_cards SET had_statements=1 WHERE card_id=?1",
                [&attempt.card.card_id],
            )?;
            cleanup(tx, &attempt.card, now, true)
        })?;
        self.shared.signal.bump();
        Ok(())
    }
}

pub(crate) fn filing(conn: &Connection, card: CardRecord) -> Result<Filing> {
    let (provider, request, started, sent): (Option<String>, Option<String>, bool, Option<String>) = conn.query_row(
        "SELECT provider,request,statements_requested,send_result FROM catalog_copy_cards WHERE card_id=?1", [&card.card_id],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    )?;
    if (started && request.is_none()) || !may_file(conn, &card.card_id)? {
        return Ok(Filing::Idle);
    }
    let attempt = FilingAttempt {
        kind: InstallKind::CatalogCopy,
        attempt: card
            .attempt
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| CoreError::Corrupt("catalog attempt out of range".into()))?,
        install_id: card
            .install_id
            .clone()
            .ok_or_else(|| CoreError::Corrupt("catalog install id missing".into()))?,
        provider: provider.unwrap_or_default(),
        request: request
            .map(|raw| serde_json::from_str(&raw).map_err(|e| CoreError::Corrupt(e.to_string())))
            .transpose()?,
        card,
    };
    Ok(if sent.as_deref() == Some("filed") {
        Filing::Filed(attempt)
    } else {
        Filing::Send(attempt)
    })
}

fn cleanup(tx: &Transaction<'_>, card: &CardRecord, now: i64, late_approval: bool) -> Result<()> {
    let (id, had_statements): (String, bool) = tx.query_row(
        "SELECT install_id,had_statements FROM catalog_copy_cards WHERE card_id=?1",
        [&card.card_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if had_statements && !denial::is_denied(tx, &id, card.version)? {
        crate::secret_revocation::enqueue_catalog_attempt(
            tx,
            &card.flow_id,
            &id,
            card.version,
            now,
            late_approval,
        )?;
    }
    Ok(())
}

pub(crate) fn finish(
    tx: &Transaction<'_>,
    card: &CardRecord,
    state: &str,
    error: Option<&str>,
    now: i64,
) -> Result<()> {
    if retire_denied_card(tx, card, now)? {
        return Ok(());
    }
    close(tx, card, state, error, now)?;
    cleanup(tx, card, now, false)
}

fn close(
    tx: &Transaction<'_>,
    card: &CardRecord,
    state: &str,
    error: Option<&str>,
    now: i64,
) -> Result<()> {
    ended_attempts::retain_catalog(tx, &card.card_id)?;
    // A stale catalog attempt is discovered while applying a provider answer.
    if matches!(state, "superseded" | "withdrawn") {
        cards::enqueue_withdrawals(
            tx,
            InstallKind::CatalogCopy,
            "card_id=?1 AND state='pending'",
            [&card.card_id],
        )?;
    }
    // Keep binding, install id and statements on the historical row so a
    // late approved answer can clean up exactly the grant it could mint.
    tx.execute(
        "UPDATE catalog_copy_cards SET state=?2,decided_at=?3,decided_by='basal',
        send_result=CASE WHEN sending=1 THEN 'unknown' ELSE send_result END,sending=0,
        answer_error=?4,answer_error_at=CASE WHEN ?4 IS NOT NULL THEN ?3 END WHERE card_id=?1",
        params![card.card_id, state, now, error],
    )?;
    Ok(())
}

pub(crate) fn retire_denied_attempt(tx: &Transaction<'_>, id: &str, now: i64) -> Result<bool> {
    match cards::catalog_card(tx, id)? {
        Some(card) => retire_denied_card(tx, &card, now),
        None => Ok(false),
    }
}

fn denied_card(conn: &Connection, card: &CardRecord) -> Result<bool> {
    match &card.install_id {
        Some(id) => Ok(denial::is_denied(conn, id, card.version)?),
        None => Ok(false),
    }
}

fn retire_denied_card(tx: &Transaction<'_>, card: &CardRecord, now: i64) -> Result<bool> {
    if !denied_card(tx, card)? {
        return Ok(false);
    }
    if crate::agent_move::hold(tx, &card.author)?.is_some()
        || !tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM catalog_copy_cards WHERE card_id=?1 AND install_id=?2
             AND state='pending')",
            )?
            .query_row(params![card.card_id, card.install_id], |r| {
                r.get::<_, bool>(0)
            })?
    {
        return Ok(true);
    }
    // Keep the exact binding for a late answer. Withdrawing the denied card
    // does not prove that the vault issued a grant for its installation.
    close(tx, card, "withdrawn", None, now)?;
    Ok(true)
}

pub(crate) fn rotate_denied_attempt(
    tx: &Transaction<'_>,
    card: &CardRecord,
    now: i64,
) -> Result<bool> {
    if !denied_card(tx, card)? {
        return Ok(false);
    }
    if let Some(current) = cards::catalog_card(tx, &card.card_id)?
        && current.state == CardState::Pending
        && current.install_id == card.install_id
        && crate::agent_move::hold(tx, &card.author)?.is_none()
    {
        finish_and_renew(tx, &current, "withdrawn", now)?;
    }
    Ok(true)
}

/// End a pending catalog attempt in the same commit that changes its target
/// or use intent. A late answer can still find the retained attempt by id.
pub fn supersede_catalog_attempt(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    if let Some(card) = cards::catalog_card(tx, id)?
        && card.state == CardState::Pending
    {
        if retire_denied_card(tx, &card, now)? {
            return Ok(());
        }
        // A vault request in flight can already have issued statements even
        // when the filer has not had a chance to persist the response.
        tx.execute(
            "UPDATE catalog_copy_cards SET had_statements=1 WHERE card_id=?1
            AND statements_requested=1 AND request IS NULL",
            [id],
        )?;
        finish(tx, &card, "superseded", None, now)?;
    }
    Ok(())
}

pub(crate) const SUPERSEDED_FOR_CHECK: &str = "catalog_check_pending";

pub(crate) fn supersede_package_attempts_for_check(
    tx: &Transaction<'_>,
    package: &str,
    now: i64,
) -> Result<()> {
    let pending = tx
        .prepare(
            "SELECT a.card_id FROM catalog_copies c JOIN catalog_copy_cards a ON a.flow_id=c.flow_id
             WHERE c.package=?1 AND a.state='pending' ORDER BY c.flow_id,a.version,a.attempt",
        )?
        .query_map([package], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in pending {
        supersede_catalog_attempt(tx, &id, now)?;
        tx.execute(
            "UPDATE catalog_copy_cards SET rejected_reason=?2 WHERE card_id=?1 AND state='superseded'",
            params![id, SUPERSEDED_FOR_CHECK],
        )?;
    }
    Ok(())
}

pub(crate) fn expire_retained(
    tx: &Transaction<'_>,
    provider: &str,
    elicitation_id: &str,
    now: i64,
) -> Result<bool> {
    let id: Option<String> = tx
        .query_row(
            "SELECT card_id FROM catalog_copy_cards WHERE provider=?1 AND request_id=?2",
            params![provider, elicitation_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = id else {
        return Ok(false);
    };
    let Some(card) = cards::catalog_card(tx, &id)? else {
        return Ok(false);
    };
    if rotate_denied_attempt(tx, &card, now)? {
        return Ok(true);
    }
    match card.state {
        CardState::Pending if card.waiting_on_keys() => {}
        CardState::Pending => lapse(tx, &card, now)?,
        CardState::Superseded => {
            tx.execute(
                "UPDATE catalog_copy_cards SET state='stale' WHERE card_id=?1",
                [&id],
            )?;
        }
        _ => {}
    }
    Ok(true)
}

/// Replace the attempts whose preparation at the vault was interrupted: by a stop
/// of basal, or by a hold on their agent. The start looks at every agent, the end
/// of a hold only at that one. If the preparation is still running then, its
/// result finds the attempt ended and is revoked.
pub(crate) fn recover(tx: &Transaction<'_>, only_agent: Option<&str>, now: i64) -> Result<()> {
    let ids = tx
        .prepare(&format!(
            "SELECT a.card_id FROM catalog_copy_cards a
         WHERE a.state='pending' AND (?1 IS NULL OR a.author=?1)
           AND ({ATTEMPT_DENIED} OR (a.statements_requested=1 AND a.request IS NULL
             AND NOT EXISTS(SELECT 1 FROM catalog_copies c JOIN catalog_installs i USING(package)
                 WHERE c.flow_id=a.flow_id AND i.installed=1 AND i.revoked_at IS NULL
                   AND i.awaiting_local_check=1)))",
        ))?
        .query_map([only_agent], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        replace_attempt(tx, &id, now)?;
    }
    Ok(())
}

/// End an attempt that can no longer reach an approval, revoke what the vault
/// may have prepared for it, and reserve the next attempt while the copy still
/// wants this version.
fn replace_attempt(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    let card = cards::catalog_card(tx, id)?
        .ok_or_else(|| CoreError::Corrupt("catalog recovery card missing".into()))?;
    if rotate_denied_attempt(tx, &card, now)? {
        return Ok(());
    }
    tx.execute(
        "UPDATE catalog_copy_cards SET had_statements=1 WHERE card_id=?1",
        [id],
    )?;
    finish_and_renew(tx, &card, "withdrawn", now)
}

/// A card waits for its answer without a deadline, except when it carries
/// statements that Claustrum, the vault, prepared for the flow's keys. They
/// expire after a day, and the card ends with them. The person hasn't decided
/// anything by then, so ask again.
fn lapse(tx: &Transaction<'_>, card: &CardRecord, now: i64) -> Result<()> {
    if rotate_denied_attempt(tx, card, now)? {
        return Ok(());
    }
    let had_statements: bool = tx.query_row(
        "SELECT had_statements FROM catalog_copy_cards WHERE card_id=?1",
        [&card.card_id],
        |r| r.get(0),
    )?;
    if had_statements {
        finish_and_renew(tx, card, "expired", now)
    } else {
        finish(tx, card, "expired", None, now)
    }
}

/// End an attempt and, in the same commit, reserve the next one while the copy
/// still wants this version. No ensure files the replacement of a first use:
/// Agent Coordination repeats an ensure only with the same generation, and that
/// is answered with the stored reply. It learns the new card id from the copy
/// event that `reserve` queues, so the filer may send the card by itself.
fn finish_and_renew(tx: &Transaction<'_>, card: &CardRecord, state: &str, now: i64) -> Result<()> {
    let (intent_seq, origin, generation) = tx.query_row(
        "SELECT intent_seq,origin,ensure_generation FROM catalog_copy_cards WHERE card_id=?1",
        [&card.card_id],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
            ))
        },
    )?;
    let serving_denied = denial::denied!("c.serving_install_id", "c.version");
    let may_renew: bool = tx.query_row(
        &format!("SELECT EXISTS(SELECT 1 {CURRENT} {AVAILABLE} AND NOT {serving_denied} AND a.card_id=?1)"),
        [&card.card_id],
        |r| r.get(0),
    )?;
    let renew = may_renew
        && identity::for_agent(tx, &card.author)?.is_none()
        && !home_wait::contains(tx, &card.author)?;
    finish(tx, card, state, None, now)?;
    if renew {
        let origin = if origin == "update" {
            "update"
        } else {
            "replacement"
        };
        reserve(
            tx,
            Reservation {
                flow_id: &card.flow_id,
                agent: &card.author,
                version: card.version,
                hash: &card.code_hash,
                intent_seq,
                origin,
                ensure_generation: generation,
                now,
            },
        )?;
    }
    Ok(())
}

/// The card an answer names, by the same rule as `cards::matched_card`: once
/// Approvals has confirmed the card, only an answer with its id there counts.
fn matched(
    conn: &Connection,
    provider: &str,
    id: &str,
    answer: &InstallAnswer,
) -> Result<Option<CardRecord>> {
    let binding: Option<String> = conn
        .query_row(
            &format!(
                "SELECT binding FROM catalog_copy_cards a
        WHERE card_id=?1 AND provider=?2 AND binding IS NOT NULL AND
            (sending=1 OR send_result IN ('filed','unknown')) AND
             (request_id=?3 OR CASE WHEN {ATTEMPT_DENIED} THEN request_id IS NULL AND dedup_key=?4
                 ELSE send_result IS NOT 'filed' AND (?4 IS NULL OR dedup_key=?4) END)"
            ),
            params![id, provider, answer.elicitation_id, answer.dedup_key],
            |r| r.get(0),
        )
        .optional()?;
    let Some(binding) = binding else {
        return Ok(None);
    };
    let Some(card) = cards::catalog_card(conn, id)? else {
        return Ok(None);
    };
    let decoded: Value =
        serde_json::from_str(&binding).map_err(|error| CoreError::Corrupt(error.to_string()))?;
    Ok(
        (decoded == answer.binding && crate::ids::hex(&card.code_hash) == answer.code_hash)
            .then_some(card),
    )
}

impl Runtime {
    pub fn catalog_answer_may_need_cleanup(
        &self,
        provider: &str,
        elicitation_id: &str,
    ) -> Result<bool> {
        self.store().read(|c| {
            if ended_attempts::may_need_cleanup(c, provider, elicitation_id)? {
                return Ok(true);
            }
            let pending = c.query_row(&format!("SELECT EXISTS(SELECT 1 FROM catalog_copy_cards a
             JOIN local_install_ids l USING(install_id) WHERE a.provider=?1 AND a.had_statements=1
               AND (a.request_id=?2 OR (a.request_id IS NULL AND a.send_result IS 'unknown')
                    OR (a.request_id IS NULL AND a.sending=1))
               AND a.state='pending' AND {ATTEMPT_DENIED})"),
                params![provider, elicitation_id], |r| r.get::<_, bool>(0))?;
            if tracking::binding(c)?.is_some() {
                return Ok(pending);
            }
            Ok(pending || c.query_row(&format!("SELECT EXISTS(SELECT 1 FROM catalog_copy_cards a
            WHERE provider=?1 AND request_id=?2 AND had_statements=1 AND state NOT IN ('pending','approved')
             AND disposition IS NOT 'late_approval' AND NOT {ATTEMPT_DENIED})"),
                params![provider, elicitation_id], |r| r.get::<_, bool>(0))?)
        })
    }

    pub(crate) fn answer_catalog_copy(
        &self,
        provider: &str,
        answer: &InstallAnswer,
        phase: crate::secret_install_wait::AnswerPhase<'_>,
    ) -> Result<bool> {
        let Some(hash) = answer.code_hash.get(..16) else {
            return Ok(false);
        };
        let id = format!(
            "card:{}:v{}:{hash}:a{}",
            answer.subject, answer.version, answer.attempt
        );
        let Some((card, denied)) = self.store().read(|conn| {
            matched(conn, provider, &id, answer)?
                .map(|card| {
                    let denied = denied_card(conn, &card)?;
                    Ok((card, denied))
                })
                .transpose()
        })?
        else {
            if answer.kind == InstallKind::CatalogCopy {
                return self.handle_ended_install_answer(
                    provider,
                    answer,
                    phase,
                    self.config().clock.now_ms(),
                );
            }
            return Ok(false);
        };
        if card.state == CardState::Approved {
            return Ok(true);
        }
        if !denied && !phase.applies_to(&card) {
            return Ok(true);
        }
        let approval = answer.choice == InstallChoice::Approved && phase.decline_reason().is_none();
        // A waiting copy cannot have a new approval card. Do not query another
        // module about an inconsistent answer and hold up the provider's page.
        if approval
            && !denied
            && card.state == CardState::Pending
            && self
                .store()
                .read(|conn| home_wait::contains(conn, &card.author))?
        {
            return Ok(true);
        }
        let gate_keys =
            !denied && self.gate_fleet_keys(phase, InstallKind::CatalogCopy, &card, answer)?;
        let now = self.config().clock.now_ms();
        let apply = |tx: &Transaction<'_>, refusal: Option<&str>| {
            if ended_attempts::answer(tx, provider, answer, phase, now)?.0 {
                return Ok(());
            }
            let Some(card) = matched(tx, provider, &id, answer)? else {
                return Ok(());
            };
            if card.state == CardState::Approved {
                return Ok(());
            }
            if rotate_denied_attempt(tx, &card, now)? {
                ended_attempts::answer(tx, provider, answer, phase, now)?;
                return Ok(());
            }
            if !phase.applies_to(&card) {
                return Ok(());
            }
            if card.state != CardState::Pending {
                if card.state == CardState::Superseded {
                    tx.execute(
                        "UPDATE catalog_copy_cards SET state='stale' WHERE card_id=?1",
                        [&id],
                    )?;
                }
                if answer.choice == InstallChoice::Approved
                    && tracking::binding(tx)?.is_none()
                    && card.rejected_reason.as_deref().is_none_or(|reason| {
                        !matches!(
                            reason,
                            crate::secret_install_wait::ENDED
                                | crate::secret_install_wait::DEADLINE
                        )
                    })
                    && tx.execute(
                        "UPDATE catalog_copy_cards SET disposition='late_approval'
                        WHERE card_id=?1 AND disposition IS NOT 'late_approval'",
                        [&id],
                    )? == 1
                {
                    // The prior revoke may already have reached the vault
                    // even though its acknowledgement is not stored yet.
                    cleanup(tx, &card, now, true)?;
                }
                return Ok(());
            }
            if refusal == Some("agent_retired") {
                return finish(tx, &card, "refused", refusal, now);
            }
            if approval && home_wait::contains(tx, &card.author)? {
                return Ok(());
            }
            let choice = match phase.decline_reason() {
                Some(reason) => {
                    crate::secret_install_wait::set_reason(
                        tx,
                        InstallKind::CatalogCopy,
                        &card,
                        reason,
                    )?;
                    InstallChoice::Declined
                }
                None => answer.choice,
            };
            let person_answer = matches!(phase, crate::secret_install_wait::AnswerPhase::Person);
            let Some(copy) = target(tx, &card, AVAILABLE)? else {
                // The rows of a copy stay as they are while its agent is
                // archived or moving, so an approval has no effect then. When
                // that ends, `ask_again` files a new card unless the person has
                // declined this one, and `announce_missed_declines` tells
                // Agent Coordination about the decline.
                let state = match choice {
                    InstallChoice::Approved => "stale",
                    InstallChoice::Declined => "declined",
                    InstallChoice::Expired => "expired",
                };
                // A decline of a current copy still stands if the freeze is lifted.
                let held_decline = refusal.is_none()
                    && person_answer
                    && choice == InstallChoice::Declined
                    && target(tx, &card, FROZEN)?.is_some();
                finish(tx, &card, state, None, now)?;
                if approval {
                    ended_attempts::answer(tx, provider, answer, phase, now)?;
                }
                if held_decline {
                    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                    crate::agent_move::restored_use::mark_used_in_tx(tx, &card.author)?;
                }
                return Ok(());
            };
            if refusal.is_some() {
                return finish(tx, &card, "refused", refusal, now);
            }
            match choice {
                InstallChoice::Approved => {
                    // A card filed with require_presence is approved only by an
                    // answer carrying the person's verified check, as for
                    // standalone flow cards.
                    let require_presence: bool = tx.query_row(
                        "SELECT json_type(request, '$.require_presence') IS 'true' FROM catalog_copy_cards WHERE card_id=?1",
                        [&id],
                        |r| r.get(0),
                    )?;
                    if require_presence && !answer.presence_verified {
                        tracing::warn!(target: "consent", elicitation = %answer.elicitation_id, "catalog copy answer refused: approval lacks verified presence");
                        return Ok(());
                    }
                    if gate_keys
                        && crate::secret_install_wait::enqueue(
                            tx,
                            InstallKind::CatalogCopy,
                            &card,
                            provider,
                            answer,
                            now,
                        )?
                    {
                        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                        crate::agent_move::restored_use::mark_used_in_tx(tx, &card.author)?;
                        return Ok(());
                    }
                    materialize(
                        tx,
                        &card,
                        &copy,
                        answer,
                        now,
                        &self.config().schedule,
                        person_answer,
                    )
                }
                InstallChoice::Declined => {
                    if copy.origin == "update" {
                        tx.execute("UPDATE catalog_copies SET update_version=NULL,update_code=NULL WHERE flow_id=?1", [&card.flow_id])?;
                    }
                    if copy.origin != "update" || update_answers_ensure(tx, &card.card_id)? {
                        announce_first_use_decline(tx, &card.card_id, now)?;
                    }
                    finish(tx, &card, "declined", None, now)?;
                    if person_answer {
                        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                        crate::agent_move::restored_use::mark_used_in_tx(tx, &card.author)?;
                    }
                    Ok(())
                }
                InstallChoice::Expired => lapse(tx, &card, now),
            }
        };
        if approval && !denied && card.state == CardState::Pending {
            let seen = identity::before_read(self, &card.author)?;
            if self
                .store()
                .read(|conn| identity::for_agent(conn, &card.author))?
                .is_none()
            {
                use basal_host::identity_watch::AgentIdentity;
                match self.catalog().resolve_agent_identity(&card.author) {
                    Ok(AgentIdentity::Live) => {}
                    Ok(AgentIdentity::Merged(target)) if target.is_empty() => {
                        return Err(CoreError::Unavailable(
                            "catalog card agent merge has no target".into(),
                        ));
                    }
                    Ok(verdict @ (AgentIdentity::Retired | AgentIdentity::Merged(_))) => {
                        self.observe_agent_identity(&card.author, verdict)?;
                    }
                    Ok(AgentIdentity::Unknown) => {
                        self.store().write(|tx| apply(tx, Some("agent_unknown")))?;
                        self.shared.signal.bump();
                        return Ok(true);
                    }
                    Err(error) => {
                        return Err(CoreError::Unavailable(format!(
                            "confirming catalog card agent: {error:?}"
                        )));
                    }
                }
            }
            match identity::write(self, &card.author, seen, ApplyError::Identity, |tx, _| {
                apply(tx, None)
            }) {
                Ok(()) => {}
                Err(ApplyError::Store(error)) => return Err(error),
                Err(ApplyError::Identity(identity::Refusal::Retired(_))) => {
                    self.store().write(|tx| apply(tx, Some("agent_retired")))?
                }
                Err(ApplyError::Identity(error)) => {
                    return Err(CoreError::Unavailable(error.code().into()));
                }
            }
        } else {
            self.store().write(|tx| {
                apply(
                    tx,
                    identity::for_agent(tx, &card.author)?.map(|_| "agent_retired"),
                )
            })?;
        }
        self.shared.signal.bump();
        Ok(true)
    }
}

// An ensure may be waiting on an update that was replaced after it replied.
// Follow successors of that attempt within the same intent, not ordinary
// updates of a copy whose ensure already served it.
fn update_answers_ensure(conn: &Connection, card_id: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_copy_cards a JOIN catalog_copies c USING(flow_id)
         JOIN catalog_ensure_generations g ON g.package=c.package AND g.agent_id=c.agent_id
         JOIN catalog_copy_cards initial ON initial.card_id=json_extract(g.reply,'$.card_id')
         WHERE a.card_id=?1 AND g.operation='ensure' AND json_extract(g.reply,'$.state')='pending'
           AND c.declined_generation IS NOT g.generation
           AND initial.origin='update' AND initial.flow_id=a.flow_id
           AND initial.intent_seq=a.intent_seq AND initial.rowid<=a.rowid
           AND NOT EXISTS(SELECT 1 FROM catalog_copy_cards served WHERE served.flow_id=a.flow_id
               AND served.intent_seq=a.intent_seq AND served.rowid BETWEEN initial.rowid AND a.rowid
               AND served.state='approved'))",
        [card_id],
        |r| r.get(0),
    )?)
}

/// Tell Agent Coordination that the person has declined the first use that this
/// card asks for. From now on, a repeat of the ensure that reserved the card is
/// answered with `declined`. While the agent is archived or moving, the rows of
/// its copies must not change, so this waits until that ends.
pub(crate) fn announce_first_use_decline(
    tx: &Transaction<'_>,
    card_id: &str,
    now: i64,
) -> Result<()> {
    let (flow, package, agent): (String, String, String) = tx.query_row(
        "UPDATE catalog_copies SET declined_card_id=?1,declined_generation=COALESCE(
             (SELECT ensure_generation FROM catalog_copy_cards WHERE card_id=?1),
             (SELECT g.generation FROM catalog_ensure_generations g
              WHERE g.package=catalog_copies.package AND g.agent_id=catalog_copies.agent_id))
         WHERE flow_id=(SELECT flow_id FROM catalog_copy_cards WHERE card_id=?1)
         RETURNING flow_id,package,agent_id",
        [card_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    enqueue_copy_changed(tx, &flow, CopyState::Declined(card_id), now)?;
    crate::packages::catalog_copies::cache_decline_seq(tx, &package, &agent, &flow)?;
    Ok(())
}

enum ApplyError {
    Store(CoreError),
    Identity(identity::Refusal),
}

impl From<CoreError> for ApplyError {
    fn from(error: CoreError) -> Self {
        Self::Store(error)
    }
}

struct Target {
    package: String,
    origin: String,
    previous: Option<u32>,
    manifest: String,
    requested_at: i64,
    install_id: String,
    had_statements: bool,
}

fn target(tx: &Transaction<'_>, card: &CardRecord, residence: &str) -> Result<Option<Target>> {
    let copy = tx
        .query_row(
            &format!(
                "SELECT c.package,a.origin,c.version,i.manifest,a.created_at,
             a.install_id,a.had_statements
              {CURRENT} {residence} {SERVING_ALLOWED} AND NOT {ATTEMPT_DENIED} AND a.card_id=?1"
            ),
            [&card.card_id],
            |r| {
                Ok(Target {
                    package: r.get(0)?,
                    origin: r.get(1)?,
                    previous: r.get(2)?,
                    manifest: r.get(3)?,
                    requested_at: r.get(4)?,
                    install_id: r.get(5)?,
                    had_statements: r.get(6)?,
                })
            },
        )
        .optional()?;
    let Some(copy) = copy else {
        return Ok(None);
    };
    let owned = owns_flow_id(tx, &card.flow_id, &copy.package, &card.author)?;
    Ok(owned.then_some(copy))
}

/// Whether the copy's flow id is free or already belongs to it.
pub(crate) fn owns_flow_id(
    tx: &Transaction<'_>,
    flow: &str,
    package: &str,
    agent: &str,
) -> Result<bool> {
    match crate::packages::check_instance_id(tx, flow, package, agent) {
        Ok(_) => Ok(true),
        Err(crate::packages::PackageError::Refused { .. }) => Ok(false),
        Err(crate::packages::PackageError::Store(error)) => Err(error),
        Err(error) => Err(CoreError::Corrupt(format!("{error:?}"))),
    }
}

fn materialize(
    tx: &Transaction<'_>,
    card: &CardRecord,
    copy: &Target,
    answer: &InstallAnswer,
    now: i64,
    config: &crate::schedule::SchedulerConfig,
    person_answer: bool,
) -> Result<()> {
    let manifest = crate::manifest::Manifest::parse_stored(&copy.manifest)
        .map_err(|error| CoreError::Corrupt(error.to_string()))?;
    let prepared = match prepare_params(tx, &card.flow_id, manifest, now) {
        Ok(prepared) => prepared,
        Err(crate::packages::PackageError::Refused { code, .. }) => {
            return finish(tx, card, "refused", Some(code), now);
        }
        Err(crate::packages::PackageError::Store(error)) => return Err(error),
        Err(error) => {
            return Err(CoreError::Invalid(format!(
                "cannot bind catalog copy settings: {error:?}"
            )));
        }
    };
    serve(
        tx,
        ServingCopy {
            flow: &card.flow_id,
            agent: &card.author,
            package: &copy.package,
            install_id: &copy.install_id,
            approval: CopyApproval::Card(&card.card_id, copy.had_statements),
        },
        prepared,
        now,
        config,
        CopyReconciliation::Ordinary,
    )?;
    tx.execute("INSERT INTO catalog_copy_history (flow_id,seq,version,code_hash,via,card_id,install_id,from_version,
         requested_by,requested_at,decided_at,state) VALUES (?1,(SELECT COALESCE(MAX(seq),0)+1 FROM catalog_copy_history WHERE flow_id=?1),
         ?2,?3,'card',?4,?5,?6,?7,?8,?9,'approved')", params![card.flow_id,card.version,card.code_hash.as_slice(),card.card_id,
         copy.install_id,copy.previous,card.author,copy.requested_at,now])?;
    tx.execute(
        "UPDATE catalog_copy_cards SET state='approved',decided_by='basal',decided_at=?2,
        sending=0,send_result='filed',request_id=?3 WHERE card_id=?1",
        params![card.card_id, now, answer.elicitation_id],
    )?;
    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    if person_answer {
        crate::agent_move::restored_use::mark_used_in_tx(tx, &card.author)?;
    }
    Ok(())
}

pub(crate) enum CopyApproval<'a> {
    Card(&'a str, bool),
    CatalogInstall,
}

pub(crate) struct ServingCopy<'a> {
    pub flow: &'a str,
    pub agent: &'a str,
    pub package: &'a str,
    pub install_id: &'a str,
    pub approval: CopyApproval<'a>,
}

pub(crate) struct PreparedCopy {
    pub(crate) manifest: crate::Manifest,
    pub(crate) params: Option<String>,
}

pub(crate) fn prepare_params(
    conn: &Connection,
    flow: &str,
    mut manifest: crate::Manifest,
    now: i64,
) -> std::result::Result<PreparedCopy, crate::packages::PackageError> {
    let (version, stored): (Option<u32>, Option<String>) = conn
        .query_row(
            "SELECT version,params FROM catalog_copies WHERE flow_id=?1",
            [flow],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .unwrap_or_default();
    let values = crate::templates::ensured_values(
        flow,
        &manifest,
        stored.as_deref(),
        version == Some(manifest.version),
        now,
    )?;
    if let Some(values) = &values {
        crate::templates::effective(&mut manifest, values);
    }
    Ok(PreparedCopy {
        manifest,
        params: values.as_ref().map(crate::templates::canonical_params),
    })
}

pub(crate) fn serve(
    tx: &Transaction<'_>,
    copy: ServingCopy<'_>,
    prepared: PreparedCopy,
    now: i64,
    config: &crate::schedule::SchedulerConfig,
    reconciliation: CopyReconciliation,
) -> Result<()> {
    let PreparedCopy {
        manifest,
        params: values,
    } = prepared;
    let version = manifest.version;
    if denial::is_denied(tx, copy.install_id, version)? {
        return Err(CoreError::Invalid(
            "cannot serve a denied Catalog installation".into(),
        ));
    }
    let prior_grant = tx.query_row(
        "SELECT version,serving_install_id FROM catalog_copies WHERE flow_id=?1 AND serving_had_statements=1",
        [copy.flow],
        |r| Ok((r.get(0)?, r.get::<_, String>(1)?)),
    ).optional()?;
    let (was_live, replaced) = tx
        .query_row(
            "SELECT removed=0,removed_by IS ?2 FROM flows WHERE flow_id=?1",
            [copy.flow, crate::agent_move::REPLACED],
            |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()?
        .unwrap_or_default();
    let made_by = crate::packages::InstanceMaker::Module {
        module: basal_host::core_identity::CORE_MODULE,
    }
    .stored();
    // A copy awaiting its first approval can already be stopped even though
    // it has no flow row. Materialize it stopped, before arming the schedule.
    let stop = crate::replacement_stop::read(tx, copy.flow)?;
    let (state, by, reason, at) = match stop {
        Some(stop) => {
            let (by, reason) = stop.labels();
            ("disabled", Some(by), Some(reason), Some(stop.at_ms))
        }
        None => ("enabled", None, None, None),
    };
    crate::agent_move::residence::changes::before(tx, copy.agent, now)?;
    tx.execute("INSERT INTO flows (flow_id,owner,approved_version,created_at,package,first_approved_at,made_by,
                                    state,disabled_by,disabled_reason,disabled_at)
        VALUES (?1,?2,?3,?4,?5,?4,?6,?7,?8,?9,?10) ON CONFLICT(flow_id) DO UPDATE SET
        approved_version=excluded.approved_version,removed=0,removed_by=NULL,removed_at=NULL,
        state=CASE WHEN flows.state='enabled' THEN excluded.state ELSE flows.state END,
        disabled_by=CASE WHEN flows.state='enabled' AND excluded.state='disabled' THEN excluded.disabled_by ELSE flows.disabled_by END,
        disabled_reason=CASE WHEN flows.state='enabled' AND excluded.state='disabled' THEN excluded.disabled_reason ELSE flows.disabled_reason END,
        disabled_at=CASE WHEN flows.state='enabled' AND excluded.state='disabled' THEN excluded.disabled_at ELSE flows.disabled_at END,
        first_approved_at=COALESCE(flows.first_approved_at,excluded.first_approved_at)",
         params![copy.flow,copy.agent,version,now,copy.package,made_by,state,by,reason,at])?;
    if !was_live {
        crate::events::refuse_waiting(tx, copy.flow)?;
    }
    if replaced && matches!(reconciliation, CopyReconciliation::Ordinary) {
        // A move back can bring no copy of a package that ran here before. The
        // stop that the move gave the flow ends now that the copy is approved.
        crate::agent_move::lift_replaced(tx, copy.flow, now)?;
    }
    let (card, approved_via, had_statements) = match copy.approval {
        CopyApproval::Card(id, had_statements) => (Some(id), None, had_statements),
        CopyApproval::CatalogInstall => (None, Some("catalog_install"), false),
    };
    tx.execute("UPDATE catalog_copies SET version=?2,approved_card_id=?3,serving_install_id=?4,
         serving_had_statements=?5,declined_card_id=NULL,declined_generation=NULL,update_version=NULL,
          update_code=NULL,first_use_code=NULL,approved_via=?6,params=?7 WHERE flow_id=?1",
           params![copy.flow,version,card,copy.install_id,had_statements,approved_via,values])?;
    enqueue_copy_changed(tx, copy.flow, CopyState::Ensured(version), now)?;
    if let Some((version, id)) = prior_grant
        && id != copy.install_id
        && !denial::is_denied(tx, &id, version)?
    {
        crate::secret_revocation::retire_catalog_install(tx, copy.flow, &id, version, now)?;
    }
    crate::attribution::flow_approved(tx, copy.flow, false, now)?;
    arm_copy_schedule(tx, copy.flow, manifest, now, config)?;
    crate::grant_loss::copy_reconciled(tx, copy.flow, now, reconciliation)?;
    if !was_live {
        catalog_use::append(
            tx,
            catalog_use::Change::Set,
            copy.flow,
            copy.package,
            copy.agent,
        )?;
    }
    Ok(())
}

pub(crate) fn arm_copy_schedule(
    tx: &Transaction<'_>,
    flow: &str,
    manifest: crate::Manifest,
    now: i64,
    config: &crate::schedule::SchedulerConfig,
) -> Result<()> {
    use crate::schedule::{self, ScheduledFlow};
    if let Some(spec) = manifest.trigger.schedule {
        let time = jiff::Timestamp::from_millisecond(now)
            .map_err(|error| CoreError::Invalid(error.to_string()))?;
        schedule::table::approve_instance(
            tx,
            &ScheduledFlow {
                flow_id: flow.into(),
                version: u64::from(manifest.version),
                spec,
            },
            time,
            config,
        )?;
        if crate::install::is_disabled(tx, flow)? {
            schedule::table::disable(tx, flow, time)?;
        } else {
            crate::packages::catalog_copies::resume_copy_schedules(tx, Some(flow), time)?;
        }
    } else {
        schedule::table::remove(tx, flow)?;
    }
    Ok(())
}
