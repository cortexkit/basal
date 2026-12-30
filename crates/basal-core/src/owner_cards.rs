//! Messages to a Fonso about the approvals of its own automations. They go
//! through the bus outbox, as owner notices do. Only codes, ids and names leave
//! Basal, never the detail of a reason.
//!
//! One kind says what still waits after the Fonso moved to this computer. The
//! others say what became of the card of an automation that the Fonso wrote and
//! installed itself: see [`CardTeller`]. Another kind needs its name, a
//! [`Message`] and a call of [`queue`] in the transaction that decides about it.

use rusqlite::{Transaction, params};
use serde::Serialize;
use serde_json::Value;

use crate::{
    CoreError, Result, Runtime,
    agent_move::{
        LONG_WAIT_MS, waited_long,
        waiting::{self, Arrival, KEY_MISSING, OTHER_CODE, PACKAGE_MISSING},
    },
    cards::CardRecord,
    catalog_templates,
};

/// The kind of the outbox rows, and the operation that prefrontal knows them by.
pub(crate) const KIND: &str = "flow.owner_cards";
/// The name of the bus event.
pub const OWNER_CARDS: &str = "flow_owner_cards";
/// What prefrontal provides once it reads these messages. It then also reads
/// `repeats` in an owner notice; an older one refuses a member it doesn't know.
pub(crate) const OWNER_CARDS_V1: &str = "flow-owner-cards/v1";

/// A condition on `outbox`: the messages that the bus doesn't have yet. The
/// index of the pending bus events doesn't cover this kind, and another version
/// of that index would keep the released build from opening the store. This
/// condition matches the index `outbox_waiting` instead.
const UNSENT: &str =
    "kind='flow.owner_cards' AND delivered_at IS NULL AND bus_published_at IS NULL";

/// A condition on `outbox`: the messages that may go to the bus. While a move is
/// being prepared, or residence is elsewhere, those to its agent wait. If a
/// move goes ahead, the messages no longer apply and [`drop_unsent`] ends them.
pub(crate) fn sendable() -> String {
    let residence_held = crate::agent_move::residence::hold_sql("hold");
    format!(
        "{UNSENT} AND NOT EXISTS (SELECT 1 FROM agent_move_holds hold WHERE (hold.kind='frozen' OR ({residence_held}))
           AND hold.agent_id=CASE WHEN json_valid(body) THEN json_extract(body,'$.agent_id') END)"
    )
}

const WAITING_AFTER_MOVE: &str = "waiting_after_move";
const APPROVED: &str = "approved";
const DECLINED: &str = "declined";
const CARD_ENDED: &str = "card_ended";
/// The reason in an `approved` message about an automation that is switched off.
const PAUSED: &str = "paused";
/// The most automations that one message names. It counts the rest.
const MOST_FLOWS: usize = 20;
/// The largest event body that prefrontal reads from the bus.
const MOST_BYTES: usize = 4096;
/// How much of a title prefrontal shows.
const MOST_TITLE_CHARS: usize = 80;

/// One automation in a message.
#[derive(Serialize)]
struct Flow<'a> {
    flow_id: &'a str,
    /// The name that the apps show.
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
    /// The name in the Catalog of the package that has to be installed or
    /// updated here, if it is from there.
    #[serde(skip_serializing_if = "Option::is_none")]
    package: Option<String>,
}

/// The body on the bus.
#[derive(Serialize)]
struct Message<'a> {
    /// Agent Coordination drops an id that it has seen, so it must name the
    /// occasion and come out the same if the occasion is found again.
    notice_id: String,
    agent_id: &'a str,
    kind: &'static str,
    at_ms: i64,
    flows: Vec<Flow<'a>>,
    more: usize,
}

impl Message<'_> {
    /// The canonical JSON, with sorted members, which is all that prefrontal
    /// takes. A message that is too large names fewer automations and counts more.
    fn body(&mut self) -> Result<String> {
        loop {
            let body = serde_json::to_value(&*self)
                .map_err(|e| CoreError::Invalid(e.to_string()))?
                .to_string();
            if body.len() <= MOST_BYTES || self.flows.pop().is_none() {
                return Ok(body);
            }
            self.more += 1;
        }
    }
}

fn queue(tx: &Transaction<'_>, message: &mut Message<'_>) -> Result<()> {
    let body = message.body()?;
    tx.execute(
        "INSERT INTO outbox(at,kind,flow_id,body,bus_retry_at) VALUES (?1,?2,'',?3,?1)",
        params![message.at_ms, KIND, body],
    )?;
    Ok(())
}

/// `agent` leaves this computer, so what its unsent messages say isn't so any
/// more. The rows stay and count as sent: the publisher may just be sending one of
/// them, and it settles the row by its number afterwards.
pub(crate) fn drop_unsent(tx: &Transaction<'_>, agent: &str, now: i64) -> Result<()> {
    tx.execute(
        &format!(
            "UPDATE outbox SET bus_published_at=?2,delivered_at=?2
             WHERE {UNSENT} AND json_extract(body,'$.agent_id')=?1"
        ),
        params![agent, now],
    )?;
    Ok(())
}

/// The name that the apps show for an automation. `agent_name` is what that name
/// calls the agent.
fn title(
    tx: &Transaction<'_>,
    flow_id: &str,
    agent_name: Option<&str>,
    recipient: &str,
) -> Result<String> {
    let name = crate::display::stored_name_for_owner(tx, flow_id, agent_name, recipient)?;
    let title = name.as_deref().unwrap_or(flow_id);
    Ok(title.chars().take(MOST_TITLE_CHARS).collect())
}

/// What became of the approval card of an automation.
#[derive(Clone, Copy)]
pub(crate) enum CardOutcome {
    /// The person approved it, and its version serves from this transaction on.
    Approved,
    /// The person said no.
    Declined,
    /// The person approved it, but the vault didn't grant one of its keys.
    KeyMissing,
    /// It ended without an answer, and Basal doesn't ask again by itself.
    Ended,
}

/// Tells a Fonso what became of the card of an automation that it wrote and
/// installed itself.
pub(crate) struct CardTeller {
    /// What the name of the automation calls the agent.
    agent_name: Option<String>,
}

impl CardTeller {
    /// Call this in the transaction that ends the card, so that the message goes
    /// out if and only if the card ended, and once.
    pub(crate) fn tell(
        &self,
        tx: &Transaction<'_>,
        card: &CardRecord,
        outcome: CardOutcome,
        now: i64,
    ) -> Result<()> {
        // A version that is asked about again keeps its `card_id`, but every card
        // has an `install_id` of its own.
        let Some(install_id) = card.install_id.as_deref() else {
            return Ok(());
        };
        let (kind, reason) = match outcome {
            CardOutcome::Approved if crate::install::is_disabled(tx, &card.flow_id)? => {
                (APPROVED, Some(PAUSED))
            }
            CardOutcome::Approved => (APPROVED, None),
            CardOutcome::Declined => (DECLINED, None),
            CardOutcome::KeyMissing => (DECLINED, Some(KEY_MISSING)),
            CardOutcome::Ended => (CARD_ENDED, None),
        };
        queue(
            tx,
            &mut Message {
                notice_id: format!("{}:{install_id}:{kind}", card.author),
                agent_id: &card.author,
                kind,
                at_ms: now,
                flows: vec![Flow {
                    flow_id: &card.flow_id,
                    title: title(tx, &card.flow_id, self.agent_name.as_deref(), &card.author)?,
                    reason,
                    package: None,
                }],
                more: 0,
            },
        )
    }
}

fn waiting_after_move<'a>(
    tx: &Transaction<'_>,
    arrival: &'a Arrival,
    agent_name: Option<&str>,
    now: i64,
) -> Result<Message<'a>> {
    let mut flows = Vec::new();
    for flow in arrival.waiting.iter().take(MOST_FLOWS) {
        flows.push(Flow {
            flow_id: &flow.flow_id,
            title: title(tx, &flow.flow_id, agent_name, &arrival.agent)?,
            reason: Some(&flow.reason.code),
            package: flow
                .package
                .as_deref()
                .filter(|_| matches!(flow.reason.code.as_str(), PACKAGE_MISSING | OTHER_CODE))
                .and_then(catalog_templates::catalog_name),
        });
    }
    Ok(Message {
        notice_id: format!("{}:{}:{WAITING_AFTER_MOVE}", arrival.agent, arrival.id),
        agent_id: &arrival.agent,
        kind: WAITING_AFTER_MOVE,
        at_ms: now,
        more: arrival.waiting.len() - flows.len(),
        flows,
    })
}

impl Runtime {
    /// Whether prefrontal reads these messages. This can cost a request to the
    /// daemon, so don't ask under the store's writer lock.
    pub fn reads_owner_cards(&self) -> bool {
        self.shared.host.supports_core_capability(OWNER_CARDS_V1)
    }

    /// For the card of an automation that a Fonso installed itself, or that Basal
    /// asked about anew after the Fonso moved here, if prefrontal reads these
    /// messages. The operator can install in a Fonso's name, so the author of the
    /// version isn't enough. This can ask other modules, so don't call it under
    /// the store's writer lock.
    pub(crate) fn card_teller(&self, card: &CardRecord) -> Option<CardTeller> {
        let fields: Value = serde_json::from_str(&card.card).ok()?;
        let author = &fields["wire_author"];
        let by_agent = author["scope"].is_string() || author["agent_id"].is_string();
        (by_agent && self.reads_owner_cards()).then(|| CardTeller {
            agent_name: self.shown_agent_name(&card.author),
        })
    }

    /// Tells the agent of `arrival` which of its automations still wait, and
    /// remembers in the same transaction that it was told. Does nothing if
    /// meanwhile nothing waits any more, or an automation has to be looked at
    /// again.
    ///
    /// If prefrontal can't read the message (`readable`), the arrival stays
    /// untold, because the person may update prefrontal a little later. Returns
    /// how many milliseconds are left for that. After them the agent is never told
    /// about this arrival.
    pub fn tell_of_arrival(&self, arrival: &Arrival, readable: bool) -> Result<Option<u64>> {
        let now = self.config().clock.now_ms();
        if !readable && !waited_long(arrival.since_ms(), now) {
            // One more, because the time has to be over, not just reached. The
            // clock can have been put back since the arrival.
            let until = arrival.since_ms().saturating_add(LONG_WAIT_MS + 1);
            let left = until.saturating_sub(now).min(LONG_WAIT_MS);
            return Ok(Some(left.unsigned_abs()));
        }
        // Another module knows the name, so it is read before the transaction.
        let agent_name = readable
            .then(|| self.shown_agent_name(&arrival.agent))
            .flatten();
        let closed = self.store().write(|tx| {
            let Some(current) = waiting::untold(tx, now)?
                .into_iter()
                .find(|other| other.agent == arrival.agent && other.id == arrival.id)
            else {
                return Ok(false);
            };
            if readable {
                queue(
                    tx,
                    &mut waiting_after_move(tx, &current, agent_name.as_deref(), now)?,
                )?;
            }
            waiting::mark_told(tx, &current)?;
            Ok(true)
        })?;
        if closed && !readable {
            tracing::info!(
                target: "agent_move",
                agent = arrival.agent.as_str(),
                cut_id = arrival.id.as_str(),
                "automations still wait after a move; their agent isn't told, because prefrontal doesn't provide {OWNER_CARDS_V1}"
            );
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_that_is_too_large_names_fewer_automations() {
        let ids: Vec<_> = (0..MOST_FLOWS)
            .map(|n| format!("cortexkit--flow-github-repo-events_{n:016x}"))
            .collect();
        let mut message = Message {
            notice_id: "agent:move:waiting_after_move".into(),
            agent_id: "agent",
            kind: WAITING_AFTER_MOVE,
            at_ms: 1,
            flows: ids
                .iter()
                .map(|id| Flow {
                    flow_id: id,
                    title: "é".repeat(MOST_TITLE_CHARS),
                    reason: Some(PACKAGE_MISSING),
                    package: Some("@cortexkit/flow-github-repo-events".into()),
                })
                .collect(),
            more: 3,
        };
        let body = message.body().unwrap();
        assert!(body.len() <= MOST_BYTES, "{}", body.len());
        assert!(body.starts_with(r#"{"agent_id":"#), "sorted: {body}");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        let named = body["flows"].as_array().unwrap().len();
        assert!(named > 5 && named < MOST_FLOWS, "{named}");
        assert_eq!(body["more"], MOST_FLOWS - named + 3);
    }
}

#[cfg(test)]
pub(crate) mod samples {
    use sha2::{Digest, Sha256};

    /// Compares `body` with a file of the samples that Agent Coordination reads.
    /// With `BASAL_WRITE_VECTORS` set, it writes the file first.
    pub(crate) fn check(name: &str, body: &str) {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/flow-owner-cards-v1-pretag");
        if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
            std::fs::write(dir.join(name), body).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(dir.join(name)).unwrap(),
            body,
            "{name}"
        );
    }

    #[test]
    fn the_checksums_name_every_sample() {
        let mut sums = String::new();
        for (name, bytes) in [
            (
                "approved.json",
                &include_bytes!("../../../test-vectors/flow-owner-cards-v1-pretag/approved.json")[..],
            ),
            (
                "card-ended.json",
                &include_bytes!("../../../test-vectors/flow-owner-cards-v1-pretag/card-ended.json")
                    [..],
            ),
            (
                "declined.json",
                &include_bytes!("../../../test-vectors/flow-owner-cards-v1-pretag/declined.json")[..],
            ),
            (
                "failing-refused-call.json",
                &include_bytes!(
                    "../../../test-vectors/flow-owner-cards-v1-pretag/failing-refused-call.json"
                )[..],
            ),
            (
                "failing-repeats.json",
                &include_bytes!(
                    "../../../test-vectors/flow-owner-cards-v1-pretag/failing-repeats.json"
                )[..],
            ),
            (
                "failing-used-up.json",
                &include_bytes!(
                    "../../../test-vectors/flow-owner-cards-v1-pretag/failing-used-up.json"
                )[..],
            ),
            (
                "waiting-after-move-more.json",
                &include_bytes!(
                    "../../../test-vectors/flow-owner-cards-v1-pretag/waiting-after-move-more.json"
                )[..],
            ),
            (
                "waiting-after-move.json",
                &include_bytes!(
                    "../../../test-vectors/flow-owner-cards-v1-pretag/waiting-after-move.json"
                )[..],
            ),
        ] {
            sums += &format!("{:x}  {name}\n", Sha256::digest(bytes));
        }
        assert_eq!(
            include_str!("../../../test-vectors/flow-owner-cards-v1-pretag/SHA256SUMS"),
            sums
        );
    }
}
