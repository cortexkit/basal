//! Asks again, without another install, for an automation that a Fonso, the
//! operator or a local caller installed and whose approval card ended although
//! nobody had decided.
//!
//! The card of an automation that uses saved keys carries statements that
//! Claustrum, the vault, prepared for these keys. They are valid for a day, and
//! the card ends with them. A Catalog copy gets its next card in
//! `catalog_copy_cards`, under the same conditions.
//!
//! `install_cards` has one row for each version, so a renewal is that row under
//! a new attempt number and a new `install_id`. It keeps the texts that the
//! installing call stored: the author, the warnings and the trial run. The row is
//! reserved in the commit that ends the old attempt, and the filing worker of the
//! module asks the vault and sends the card afterwards.
//!
//! Two columns mark such a row. Earlier builds kept other times in them, but
//! never in a row with a provider:
//! - `retry_at` is set while Basal asks again by itself. On an ended row it means
//!   that the next card waits until the agent is no longer archived or moving.
//! - `checked_at` is set once the vault may have been asked for this attempt.

use basal_host::consent::InstallKind;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::cards::{self, CardRecord, FilingAttempt};
use crate::owner_cards::CardOutcome;
use crate::restore_at_rest::home_wait;
use crate::{Result, Runtime, agent_move};

/// How far back the start looks for cards that ended before this build.
const LOOK_BACK_MS: i64 = 7 * 24 * 60 * 60 * 1000;

const CARDS: &str =
    "install_cards c JOIN installs i USING(flow_id,version) JOIN flows f USING(flow_id)";

const RENEWAL: &str = "(c.state='pending' AND c.retry_at IS NOT NULL AND c.provider IS NOT NULL)";

/// A renewal `c` that the person can't have seen: it was never sent, or it
/// surely didn't reach Approvals.
pub(crate) const NOT_OUT: &str =
    "(c.state='pending' AND c.retry_at IS NOT NULL AND c.provider IS NOT NULL
     AND c.sending=0 AND (c.send_result IS NULL OR c.send_result='never_sent'))";

/// The version can still be asked for: nobody approved or revoked it, no newer
/// version was installed, its author isn't retired, and the automation wasn't
/// uninstalled after this attempt began. An attempt that began later asks for an
/// automation that was removed before. The version that ran before a move is
/// wanted although a newer one is stored, because the move brings along every
/// version, also those that the person had declined.
const WANTED: &str = "(i.state='validated' AND i.revoked_at IS NULL AND i.code_hash=c.code_hash
     AND f.package IS NULL AND (f.removed=0 OR f.removed_at<c.created_at)
     AND (NOT EXISTS (SELECT 1 FROM installs n WHERE n.flow_id=c.flow_id AND n.version>c.version)
          OR EXISTS (SELECT 1 FROM agent_move_pending p WHERE p.flow_id=c.flow_id AND p.version=c.version))
     AND NOT EXISTS (SELECT 1 FROM restored_customs w WHERE w.flow_id=c.flow_id AND w.version=c.version)
     AND NOT EXISTS (SELECT 1 FROM undo_regrant_guards g WHERE g.flow_id=c.flow_id AND g.version=c.version)
     AND NOT EXISTS (SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=i.author))";

fn exists(conn: &Connection, condition: &str, flow: &str, version: u32) -> Result<bool> {
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM {CARDS} WHERE c.flow_id=?1 AND c.version=?2 AND {condition})"
        ),
        params![flow, version],
        |r| r.get(0),
    )?)
}

/// Whether Basal asks for this version by itself, so that its worker files the
/// open card.
pub(crate) fn is_renewal(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    exists(conn, RENEWAL, flow, version)
}

/// All filings wait for confirmation of a restored owner's location. Automatic
/// renewals also need a version that is still wanted and not held for a move.
pub(crate) fn may_go_out(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    Ok(!home_wait::blocks_approval(conn, flow, version)?
        && (!is_renewal(conn, flow, version)?
            || (exists(conn, WANTED, flow, version)? && !agent_move::flow_held(conn, flow)?)))
}

/// Whether the vault prepares statements for the card of this version. A
/// manifest that can't be read any more could never get its card.
fn needs_statements(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    let manifest: String = conn.query_row(
        "SELECT manifest FROM installs WHERE flow_id=?1 AND version=?2",
        params![flow, version],
        |r| r.get(0),
    )?;
    Ok((manifest.contains("secrets") || manifest.contains('\\'))
        && crate::manifest::Manifest::parse_stored(&manifest)
            .is_ok_and(|manifest| manifest.secrets.is_some_and(|secrets| !secrets.is_empty())))
}

/// The card expired without a decision. It gets a successor in the same commit
/// if it carried statements of the vault and was not a request to resume a
/// restored automation. Returns true if the version still has no decision and
/// is still wanted, but Basal files no other card for it.
pub(crate) fn lapse(tx: &Transaction<'_>, card: &CardRecord, now: i64) -> Result<bool> {
    if cards::retire_denied_card(tx, card, now)? {
        return Ok(false);
    }
    let resume = is_restored_resume(tx, card)?;
    cards::finish_attempt(tx, InstallKind::Flow, card, "expired", None, now)?;
    if resume {
        return Ok(false);
    }
    if needs_statements(tx, &card.flow_id, card.version)? {
        renew(tx, &card.flow_id, card.version, now)?;
        return Ok(false);
    }
    exists(tx, WANTED, &card.flow_id, card.version)
}

/// Approvals no longer keeps what became of this card. It sends the same short
/// record for a card that expired and for one that was answered more than a day
/// ago. An approval couldn't be checked without its content, so ask again in both
/// cases. Returns whether the id names the open card of an automation with keys.
pub(crate) fn lapse_forgotten(
    tx: &Transaction<'_>,
    provider: &str,
    elicitation_id: &str,
    now: i64,
) -> Result<bool> {
    let id: Option<String> = tx
        .query_row(
            "SELECT card_id FROM install_cards WHERE provider=?1 AND request_id=?2 AND state='pending'",
            params![provider, elicitation_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = id else {
        return Ok(false);
    };
    let Some(card) = cards::load(tx, &id)? else {
        return Ok(false);
    };
    if cards::retire_denied_card(tx, &card, now)? {
        return Ok(true);
    }
    // The person has approved a card that waits for its keys, and the vault
    // decides how that ends.
    if card.waiting_on_keys()
        || (!is_restored_resume(tx, &card)? && !needs_statements(tx, &card.flow_id, card.version)?)
    {
        return Ok(false);
    }
    lapse(tx, &card, now)?;
    Ok(true)
}

/// End an open attempt that can no longer be approved, revoke what the vault may
/// have prepared for it, and reserve the next one while the version is wanted.
pub(crate) fn replace(tx: &Transaction<'_>, card: &CardRecord, now: i64) -> Result<()> {
    if cards::retire_denied_card(tx, card, now)? {
        return Ok(());
    }
    if is_restored_resume(tx, card)? {
        cards::enqueue_withdrawals(tx, InstallKind::Flow, "card_id=?1", [&card.card_id])?;
        return cards::finish_attempt(tx, InstallKind::Flow, card, "expired", None, now);
    }
    cards::finish_attempt(tx, InstallKind::Flow, card, "withdrawn", None, now)?;
    renew(tx, &card.flow_id, card.version, now)
}

fn is_restored_resume(conn: &Connection, card: &CardRecord) -> Result<bool> {
    let Some(id) = &card.install_id else {
        return Ok(false);
    };
    crate::restore_at_rest::customs::is_linked(conn, &card.flow_id, card.version, id)
}

/// Reserve the next attempt for a version whose last one has ended. While its
/// agent is archived or moving, only note that the version waits for it.
fn renew(tx: &Transaction<'_>, flow: &str, version: u32, now: i64) -> Result<()> {
    if home_wait::blocks_approval(tx, flow, version)? {
        return Ok(());
    }
    let wanted = exists(tx, WANTED, flow, version)?;
    if !wanted || agent_move::flow_held(tx, flow)? {
        tx.execute(
            "UPDATE install_cards SET retry_at=?3,checked_at=NULL WHERE flow_id=?1 AND version=?2",
            params![flow, version, wanted.then_some(now)],
        )?;
        return Ok(());
    }
    let install_id = cards::mint_proven_install_id(tx)?;
    tx.execute(
        "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2",
        params![flow, version, install_id],
    )?;
    tx.execute(
        "UPDATE install_cards SET state='pending',created_at=?3,attempt=COALESCE(attempt,0)+1,
             install_id=?4,retry_at=?3,checked_at=NULL,decided_by=NULL,decided_at=NULL,
             rejected_reason=NULL,disposition=NULL,request_id=NULL,dedup_key=NULL,binding=NULL,
             request=NULL,statements=NULL,statements_expires_at_ms=NULL,sending=0,send_result=NULL,
             answer_error=NULL,answer_error_at=NULL
         WHERE flow_id=?1 AND version=?2",
        params![flow, version, now, install_id],
    )?;
    Ok(())
}

/// The start found an open attempt without a request. Returns false if an install
/// left it, which has to be repeated by its caller. A renewal goes on: with this
/// attempt if the vault wasn't asked yet, otherwise with a new one.
pub(crate) fn recover(tx: &Transaction<'_>, card: &CardRecord, now: i64) -> Result<bool> {
    if !is_renewal(tx, &card.flow_id, card.version)? {
        return Ok(false);
    }
    let asked: bool = tx.query_row(
        "SELECT checked_at IS NOT NULL FROM install_cards WHERE flow_id=?1 AND version=?2",
        params![card.flow_id, card.version],
        |r| r.get(0),
    )?;
    if asked {
        replace(tx, card, now)?;
    }
    Ok(true)
}

/// Ask once more for each version that is still wanted and whose card expired
/// during the last days or while its agent was archived or moving. An earlier
/// build left such versions without a card. The end of a hold does this for its
/// agent, the start for all.
pub(crate) fn ask_again(tx: &Transaction<'_>, only_agent: Option<&str>, now: i64) -> Result<()> {
    // If Approvals had already dropped the content of an ended card, an earlier
    // build only noted that and left the card open here for good.
    let forgotten = tx
        .prepare(
            "SELECT provider,request_id FROM install_cards
             WHERE state='pending' AND provider IS NOT NULL AND request_id IS NOT NULL
               AND answer_error='retained_answer_has_no_binding'
               AND answer_error_at>=created_at AND answer_error_at>=?2
               AND (?1 IS NULL OR flow_id IN
                    (SELECT flow_id FROM agent_move_flow_agents WHERE agent_id=?1))
             ORDER BY flow_id,version",
        )?
        .query_map(params![only_agent, now.saturating_sub(LOOK_BACK_MS)], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (provider, id) in forgotten {
        lapse_forgotten(tx, &provider, &id, now)?;
    }
    let ended = tx
        .prepare(
            "SELECT c.flow_id,c.version FROM install_cards c
             WHERE c.provider IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM restored_customs w WHERE w.flow_id=c.flow_id AND w.version=c.version)
               AND ((c.state='expired' AND c.decided_at>=?2)
                    OR (c.state IN ('expired','withdrawn') AND c.retry_at IS NOT NULL))
               AND (?1 IS NULL OR c.flow_id IN
                    (SELECT flow_id FROM agent_move_flow_agents WHERE agent_id=?1))
             ORDER BY c.flow_id,c.version",
        )?
        .query_map(params![only_agent, now.saturating_sub(LOOK_BACK_MS)], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow, version) in ended {
        if needs_statements(tx, &flow, version)? {
            renew(tx, &flow, version, now)?;
        }
    }
    Ok(())
}

impl Runtime {
    /// Whether Basal asks for the version of `attempt` by itself.
    pub fn flow_card_is_renewal(&self, attempt: &FilingAttempt) -> Result<bool> {
        self.store()
            .read(|conn| is_renewal(conn, &attempt.card.flow_id, attempt.card.version))
    }

    /// The renewals that the filing worker has to prepare or send: the flow, the
    /// version and a name for the attempt. A card that was filed before an older
    /// store was put back is in [`Runtime::restored_cards_to_send`] instead.
    pub fn flow_card_renewals_to_file(&self) -> Result<Vec<(String, u32, String)>> {
        let now = self.config().clock.now_ms();
        self.store().read(|conn| {
            Ok(conn
                .prepare(&format!(
                    "SELECT c.flow_id,c.version,c.card_id || ':a' || c.attempt FROM {CARDS}
                     WHERE {RENEWAL} AND {WANTED} AND c.install_id=i.install_id
                       AND c.send_result IS NOT 'filed'
                       AND (c.request IS NOT NULL OR c.checked_at IS NULL)
                       AND (c.statements_expires_at_ms IS NULL OR c.statements_expires_at_ms>?1)
                       AND NOT (c.send_result IS 'unknown' AND c.request_id IS NOT NULL)
                       AND {} AND NOT {} AND NOT {}
                     ORDER BY c.created_at,c.card_id",
                    agent_move::not_held("c.flow_id"),
                    home_wait::blocks_execution_sql("c.flow_id"),
                    home_wait::contains_sql("i.author")
                ))?
                .query_map([now], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Replace each card that Approvals hasn't confirmed and whose statements
    /// have ended, as `replace_expired_catalog_attempts` does for Catalog copies.
    /// Also end each renewal that isn't wanted any more and never went out.
    /// `answers_read` says whether the answers of a provider have been read. A
    /// card that may be with its provider waits for that, because the person may
    /// have answered it in time.
    pub fn replace_expired_flow_attempts(&self, answers_read: impl Fn(&str) -> bool) -> Result<()> {
        let due = format!(
            "FROM {CARDS} WHERE c.state='pending' AND c.provider IS NOT NULL
               AND c.send_result IS NOT 'filed' AND {}
               AND ((c.request IS NOT NULL AND c.statements_expires_at_ms<=?1)
                    OR ({RENEWAL} AND {WANTED} IS NOT TRUE
                        AND c.sending=0 AND c.send_result IS NOT 'unknown'))",
            agent_move::not_held("c.flow_id")
        );
        let now = self.config().clock.now_ms();
        let mut ended = self.store().read(|conn| {
            Ok(conn
                .prepare(&format!(
                    "SELECT c.card_id,CASE WHEN {} THEN c.provider END {due}",
                    cards::ARRIVAL_UNKNOWN
                ))?
                .query_map([now], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        ended.retain(|(_, provider)| provider.as_deref().is_none_or(&answers_read));
        if ended.is_empty() {
            return Ok(());
        }
        self.store().write(|tx| {
            for (id, _) in &ended {
                // An answer can have settled it since.
                let still_due: bool = tx.query_row(
                    &format!("SELECT EXISTS(SELECT 1 {due} AND c.card_id=?2)"),
                    params![now, id],
                    |r| r.get(0),
                )?;
                if still_due && let Some(card) = cards::load(tx, id)? {
                    replace(tx, &card, now)?;
                }
            }
            Ok(())
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    /// How many milliseconds are left until the statements of the next
    /// unconfirmed card end. Nothing else would wake the filing worker then.
    pub fn next_unconfirmed_flow_card_end_ms(&self) -> Result<Option<i64>> {
        let now = self.config().clock.now_ms();
        let end: Option<i64> = self.store().read(|conn| {
            Ok(conn.query_row(
                "SELECT MIN(statements_expires_at_ms) FROM install_cards
                 WHERE state='pending' AND provider IS NOT NULL AND request IS NOT NULL
                   AND send_result IS NOT 'filed' AND statements_expires_at_ms>?1",
                [now],
                |r| r.get(0),
            )?)
        })?;
        Ok(end.map(|end| end.saturating_sub(now)))
    }

    /// Claim a reserved renewal for `provider` before the vault is asked.
    /// Returns `None` if the attempt has changed or isn't wanted any more.
    pub fn claim_flow_card_renewal(
        &self,
        attempt: &FilingAttempt,
        provider: &str,
    ) -> Result<Option<FilingAttempt>> {
        let now = self.config().clock.now_ms();
        let claimed = self.store().write(|tx| {
            Ok(!cards::retire_denied_send(tx, attempt, now)?
                && cards::current_attempt(tx, attempt)?
                && tx.execute(
                    "UPDATE install_cards SET provider=?3,checked_at=?4
                     WHERE flow_id=?1 AND version=?2 AND retry_at IS NOT NULL
                       AND request IS NULL AND checked_at IS NULL",
                    params![attempt.card.flow_id, attempt.card.version, provider, now],
                )? == 1)
        })?;
        Ok(claimed.then(|| FilingAttempt {
            provider: provider.to_owned(),
            ..attempt.clone()
        }))
    }

    /// The vault prepared no card this time, and the worker tries again. If the
    /// vault may hold something under this `install_id`, that is revoked and the
    /// next try uses a new one.
    pub fn retry_flow_card_renewal(
        &self,
        attempt: &FilingAttempt,
        may_be_prepared: bool,
    ) -> Result<()> {
        let now = self.config().clock.now_ms();
        self.store().write(|tx| {
            if cards::current_attempt(tx, attempt)? {
                if may_be_prepared {
                    return replace(tx, &attempt.card, now);
                }
                tx.execute(
                    "UPDATE install_cards SET checked_at=NULL WHERE flow_id=?1 AND version=?2",
                    params![attempt.card.flow_id, attempt.card.version],
                )?;
                return Ok(());
            }
            give_up(tx, attempt, now)
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    /// Asking again can't succeed, because the vault said so, for example that it
    /// no longer has the key. The version stays without a card until somebody
    /// installs it again.
    pub fn end_flow_card_renewal(&self, attempt: &FilingAttempt, code: &str) -> Result<()> {
        let now = self.config().clock.now_ms();
        let card = &attempt.card;
        let teller = self.card_teller(card);
        self.store().write(|tx| {
            if cards::current_attempt(tx, attempt)? {
                cards::finish_attempt(tx, InstallKind::Flow, card, "refused", Some(code), now)?;
                // Nobody told the Fonso when the last card expired, because this
                // one was to follow. A version that came with a move is submitted
                // again by the worker for moved flows.
                if let Some(teller) = &teller
                    && !agent_move::waiting::came_along(tx, &card.flow_id, card.version)?
                {
                    teller.tell(tx, card, CardOutcome::Ended, now)?;
                }
                return Ok(());
            }
            give_up(tx, attempt, now)
        })?;
        self.shared.signal.bump();
        Ok(())
    }
}

/// The attempt can't go on after the vault was asked for it. If it is still open,
/// its agent was archived or began to move meanwhile, or nobody wants the version
/// any more. Then `replace` ends it, and the end of the hold asks again.
/// Otherwise something else ended it, maybe before the vault had prepared the
/// statements, so revoke them now.
fn give_up(tx: &Transaction<'_>, attempt: &FilingAttempt, now: i64) -> Result<()> {
    if cards::retire_denied_send(tx, attempt, now)? {
        return Ok(());
    }
    if cards::current_card_attempt(tx, attempt)? {
        return replace(tx, &attempt.card, now);
    }
    crate::secret_revocation::end_attempt(
        tx,
        &attempt.card.flow_id,
        attempt.card.version,
        &attempt.install_id,
        now,
    )
}
