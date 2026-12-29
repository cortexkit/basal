use rusqlite::{Connection, OptionalExtension, Row};

use basal_core::cards::{WAITING_ON_KEYS, key_decline_reason};

// Match the single card by its saved version, and never describe a copied card
// as a local attempt, even if its old receipt survives in the restored store.
pub(in crate::ops) const CARD_JOIN: &str = "LEFT JOIN install_cards resume_card
    ON resume_card.flow_id=w.flow_id AND resume_card.version=w.version
    AND resume_card.code_hash=w.code_hash AND EXISTS (
        SELECT 1 FROM local_install_ids l WHERE l.install_id=resume_card.install_id)";

pub(in crate::ops) const CARD_COLUMNS: &str = "resume_card.card_id AS resume_card_id,
    resume_card.install_id AS resume_install_id, resume_card.state AS resume_state,
    resume_card.disposition AS resume_disposition, resume_card.request_id AS resume_request_id,
    resume_card.rejected_reason AS resume_reason, COALESCE(resume_card.sending,0) AS resume_sending,
    resume_card.send_result AS resume_send_result,
    COALESCE(resume_card.install_id=w.install_id,0) AS resume_linked";

#[derive(Default)]
pub(in crate::ops) struct Card {
    pub(in crate::ops) card_id: Option<String>,
    pub(in crate::ops) install_id: Option<String>,
    state: Option<String>,
    disposition: Option<String>,
    request_id: Option<String>,
    reason: Option<String>,
    sending: bool,
    send_result: Option<String>,
    linked: bool,
}

pub(in crate::ops) enum Phase<'a> {
    Paused,
    Unconfirmed,
    Confirmed(&'a str),
    Keys,
    Declined(Option<&'a str>),
    Expired,
}

impl Card {
    pub(in crate::ops) fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            card_id: row.get("resume_card_id")?,
            install_id: row.get("resume_install_id")?,
            state: row.get("resume_state")?,
            disposition: row.get("resume_disposition")?,
            request_id: row.get("resume_request_id")?,
            reason: row.get("resume_reason")?,
            sending: row.get("resume_sending")?,
            send_result: row.get("resume_send_result")?,
            linked: row.get("resume_linked")?,
        })
    }

    pub(in crate::ops) fn phase(&self) -> Phase<'_> {
        match self.state.as_deref() {
            Some("pending") if self.linked => {
                if self.disposition.as_deref() == Some(WAITING_ON_KEYS) {
                    Phase::Keys
                } else if self.send_result.as_deref() == Some("filed")
                    && let Some(id) = self.request_id.as_deref()
                {
                    Phase::Confirmed(id)
                } else if self.sending
                    || matches!(self.send_result.as_deref(), Some("unknown" | "filed"))
                {
                    Phase::Unconfirmed
                } else {
                    Phase::Paused
                }
            }
            Some("declined") => {
                Phase::Declined(self.reason.as_deref().and_then(key_decline_reason))
            }
            Some("expired") => Phase::Expired,
            _ => Phase::Paused,
        }
    }

    pub(super) fn failed_send(&self, install_id: &str) -> bool {
        self.install_id.as_deref() == Some(install_id)
            && matches!(
                (self.state.as_deref(), self.send_result.as_deref()),
                (Some("refused"), Some("refused")) | (Some("withdrawn"), Some("never_sent"))
            )
    }
}

pub(super) fn outcome(c: &Connection, flow: &str) -> basal_core::Result<(bool, Card)> {
    Ok(c.prepare_cached(&format!(
        "SELECT f.state='enabled' AND f.removed=0 AND f.approved_version IS NOT NULL,
                {CARD_COLUMNS}
         FROM flows f LEFT JOIN restored_customs w USING(flow_id) {CARD_JOIN}
         WHERE f.flow_id=?1"
    ))?
    .query_row([flow], |row| Ok((row.get(0)?, Card::read(row)?)))
    .optional()?
    .unwrap_or_default())
}
