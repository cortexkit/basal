use super::{CardRecord, CardState, FilingAttempt, InstallKind, card_for, from_row};
use crate::Result;
use crate::restore_at_rest::{
    customs,
    undo::{denial, ended_attempts},
};
use rusqlite::{Connection, Transaction, params};

pub(super) fn denied_card(conn: &Connection, card: &CardRecord) -> Result<bool> {
    Ok(match &card.install_id {
        Some(id) => denial::is_denied(conn, id, card.version)?,
        None => false,
    })
}

pub(super) fn pending_denied(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    let Some(card) = card_for(conn, InstallKind::Flow, flow, version)? else {
        return Ok(false);
    };
    Ok(card.state == CardState::Pending && denied_card(conn, &card)?)
}

pub(crate) fn retire_denied_flow_card(
    tx: &Transaction<'_>,
    flow: &str,
    version: u32,
    now: i64,
) -> Result<()> {
    if let Some(card) = card_for(tx, InstallKind::Flow, flow, version)? {
        retire_denied_card(tx, &card, now)?;
    }
    Ok(())
}
pub(crate) fn retire_denied_send(
    tx: &Transaction<'_>,
    attempt: &FilingAttempt,
    now: i64,
) -> Result<bool> {
    match attempt.kind {
        InstallKind::Flow => retire_denied_card(tx, &attempt.card, now),
        InstallKind::CatalogCopy => {
            crate::catalog_copy_cards::rotate_denied_attempt(tx, &attempt.card, now)
        }
        InstallKind::Package => Ok(false),
    }
}

/// A denial alone never authorizes a vault call. Preserve a potentially sent
/// card's identity before withdrawing it, so only its exact answer can prove a grant.
/// A denied identity remains blocked even if the card is held or already closed.
pub(crate) fn retire_denied_card(
    tx: &Transaction<'_>,
    card: &CardRecord,
    now: i64,
) -> Result<bool> {
    let Some(id) = &card.install_id else {
        return Ok(false);
    };
    if !denial::is_denied(tx, id, card.version)? {
        return Ok(false);
    }
    if !tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM install_cards WHERE card_id=?1 AND install_id=?2
           AND attempt IS ?3 AND state='pending')",
        )?
        .query_row(params![card.card_id, id, card.attempt], |r| {
            r.get::<_, bool>(0)
        })?
        || crate::agent_move::flow_held(tx, &card.flow_id)?
    {
        return Ok(true);
    }
    ended_attempts::retain_flow(tx, &card.flow_id, Some(card.version))?;
    super::enqueue_withdrawals(tx, InstallKind::Flow, "card_id=?1", [&card.card_id])?;
    tx.execute(
        "UPDATE install_cards SET state='withdrawn',decided_by='basal',decided_at=?2,
             sending=0,request=NULL,statements=NULL,statements_expires_at_ms=NULL,retry_at=NULL
         WHERE card_id=?1",
        params![card.card_id, now],
    )?;
    crate::secret_revocation::end_attempt(tx, &card.flow_id, card.version, id, now)?;
    customs::end_link(tx, &card.flow_id, card.version, id)?;
    Ok(true)
}

pub(super) fn recover(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let sql = format!(
        "SELECT {} FROM install_cards WHERE state='pending' AND {}",
        super::COLUMNS,
        denial::denied!("install_cards.install_id", "install_cards.version")
    );
    let cards = tx
        .prepare_cached(&sql)?
        .query_map([], from_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for card in cards {
        retire_denied_card(tx, &card?, now)?;
    }
    Ok(())
}
