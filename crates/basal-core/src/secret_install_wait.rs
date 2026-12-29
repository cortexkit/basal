//! Durable vault confirmation for a fleet install that the person approved.

use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind, PreparedStatement};
use basal_host::core_consent::{FleetConnection, stored_fleet_connection};
use basal_host::flow_install_keys::{Identity, Key, Kind, State, Status};
use basal_host::transport::WireError;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::cards::{CardRecord, CardState, table};
use crate::restore_at_rest::{RestoredResumeTarget, customs::resume};
use crate::{CoreError, Manifest, Result, Runtime};

const JOB: &str = "secret.flow_install_status";
pub const WAITING: &str = "waiting_on_keys";
pub const ENDED: &str = "keys_ended";
pub const DEADLINE: &str = "keys_deadline_elapsed";
pub(crate) const UNSUPPORTED: &str = basal_host::flow_install_keys::UNSUPPORTED;

/// The retry delays stay below this, so a longer time between two answers
/// means that the computer slept or that the vault couldn't be asked.
const LONG_GAP_MS: i64 = 10 * 60 * 1000;
/// How long a key given on another computer may still need to arrive here
/// after such a gap.
const CATCH_UP_MS: i64 = 5 * 60 * 1000;

pub(crate) struct KeyLook {
    answered_at: i64,
    /// Until then, a pending key can't end the install.
    catch_up_until: Option<i64>,
}

#[derive(Clone, Copy)]
pub(crate) struct RestoredKeyPoll<'a> {
    pub target: &'a RestoredResumeTarget,
    pub expected: Option<&'a RestoredKeys>,
}

#[derive(Clone, Copy)]
pub(crate) enum AnswerPhase<'a> {
    Person,
    Keys {
        install_id: &'a str,
        reason: Option<&'static str>,
        restored: Option<RestoredKeyPoll<'a>>,
    },
}

impl AnswerPhase<'_> {
    pub(crate) fn applies_to(self, card: &CardRecord) -> bool {
        match self {
            Self::Person => !card.waiting_on_keys(),
            Self::Keys { install_id, .. } => {
                card.waiting_on_keys() && card.install_id.as_deref() == Some(install_id)
            }
        }
    }

    pub(crate) fn decline_reason(self) -> Option<&'static str> {
        match self {
            Self::Person => None,
            Self::Keys { reason, .. } => reason,
        }
    }
}

impl CardRecord {
    pub fn waiting_on_keys(&self) -> bool {
        self.state == CardState::Pending && self.disposition.as_deref() == Some(WAITING)
    }
}

#[derive(Serialize)]
struct StoredStatement<'a> {
    #[serde(flatten)]
    statement: &'a PreparedStatement,
    #[serde(skip_serializing_if = "Option::is_none")]
    fleet_key: Option<&'a Key>,
}

pub(crate) fn store_statements(statements: &[PreparedStatement]) -> Result<String> {
    let rows: Vec<_> = statements
        .iter()
        .map(|statement| StoredStatement {
            statement,
            fleet_key: statement.fleet_key.as_ref(),
        })
        .collect();
    serde_json::to_string(&rows).map_err(|error| CoreError::Invalid(error.to_string()))
}

fn expected(conn: &Connection, kind: InstallKind, card: &CardRecord) -> Result<BTreeSet<Key>> {
    // Only filings that record fleet keys take this path. No fleet vault was
    // enabled before that metadata shipped, so older cards should have none.
    let (table, _) = table(kind);
    let mut statement = conn.prepare(&format!(
        "SELECT json_extract(s.value,'$.fleet_key') FROM {table} c, json_each(c.statements) s
         WHERE c.card_id=?1 AND c.install_id=?2 AND json_type(s.value,'$.fleet_key')='object'"
    ))?;
    statement
        .query_map(params![card.card_id, card.install_id], |r| {
            r.get::<_, String>(0)
        })?
        .map(|row| {
            serde_json::from_str(&row?)
                .map_err(|error| CoreError::Corrupt(format!("stored fleet key: {error}")))
        })
        .collect()
}

fn tracked_keys<'a>(
    manifest: &Manifest,
    keys: impl IntoIterator<Item = Option<&'a Key>>,
) -> Option<BTreeSet<Key>> {
    let secrets = manifest.secrets.as_deref().unwrap_or_default();
    let keys: Vec<_> = keys.into_iter().collect::<Option<_>>()?;
    if keys.len() != secrets.len()
        || !secrets.iter().all(|secret| {
            keys.iter()
                .filter(|key| {
                    key.name == secret.key()
                        && match key.kind {
                            Kind::Grant => true,
                            Kind::Connect => secret.provider().is_some(),
                            Kind::Credential => {
                                secret.credential().is_some() || secret.provider().is_some()
                            }
                        }
                })
                .count()
                == 1
        })
    {
        return None;
    }
    Some(keys.into_iter().cloned().collect())
}

/// A restored version cannot serve until status confirms every required key.
/// Check the prepared keys before showing an approval the vault cannot confirm.
pub fn restored_resume_tracks_keys(manifest: &Manifest, statements: &[PreparedStatement]) -> bool {
    tracked_keys(
        manifest,
        statements
            .iter()
            .map(|statement| statement.fleet_key.as_ref()),
    )
    .is_some()
}

#[derive(PartialEq, Eq)]
pub(crate) struct RestoredKeys {
    pub required: BTreeSet<Key>,
    records: BTreeMap<String, String>,
}

impl RestoredKeys {
    fn state(&self, status: &Status, key: &Key) -> State {
        match self.records.get(&key.name) {
            Some(id) if key.kind == Kind::Grant => status.grant_state(key, id),
            _ => status.state(key),
        }
    }
}

/// Recheck persisted preparation, not the contents of the provider answer.
pub(crate) fn restored_expected(
    tx: &Connection,
    target: &RestoredResumeTarget,
    card: &CardRecord,
) -> Result<Option<RestoredKeys>> {
    let Ok(manifest) = Manifest::parse_stored(&target.request().manifest) else {
        return Ok(None);
    };
    let (statements, deadline): (Option<String>, Option<i64>) = tx.query_row(
        "SELECT statements,statements_expires_at_ms FROM install_cards WHERE card_id=?1 AND install_id=?2",
        params![card.card_id, card.install_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let statements = match statements {
        None => Vec::new(),
        Some(rows) => match serde_json::from_str::<Vec<Value>>(&rows) {
            Ok(rows) => rows,
            Err(_) => return Ok(None),
        },
    };
    let mut keys = Vec::new();
    let mut records = BTreeMap::new();
    for row in &statements {
        let Ok(key) = Key::deserialize(&row["fleet_key"]) else {
            return Ok(None);
        };
        if key.kind == Kind::Grant {
            let Some(record) = basal_host::flow_grant::stored_record_id(row) else {
                return Ok(None);
            };
            records.insert(key.name.clone(), record);
        }
        keys.push(key);
    }
    Ok(tracked_keys(&manifest, keys.iter().map(Some))
        .filter(|keys| keys.is_empty() || deadline.is_some())
        .map(|required| RestoredKeys { required, records }))
}

impl Runtime {
    pub fn warn_untracked_fleet_cards(&self) -> Result<()> {
        let rows = self.store().read(|c| {
            let mut query = c.prepare(
                "SELECT card_id,statements FROM install_cards WHERE state='pending' AND statements IS NOT NULL
                 AND (sending=1 OR send_result IN ('filed','unknown'))
                 UNION ALL SELECT card_id,statements FROM catalog_copy_cards WHERE state='pending' AND statements IS NOT NULL
                 AND (sending=1 OR send_result IN ('filed','unknown'))",
            )?;
            Ok(query
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (card, statements) in rows {
            let Ok(entries) = serde_json::from_str::<Vec<serde_json::Value>>(&statements) else {
                continue;
            };
            if entries.iter().any(|entry| {
                entry.get("fleet_key").is_none()
                    && basal_host::core_consent::is_fleet_approval_entry(entry)
            }) {
                tracing::warn!(target: "consent", %card, "pending card has fleet approval entries without install-status tracking");
            }
        }
        Ok(())
    }

    pub(crate) fn gate_fleet_keys(
        &self,
        phase: AnswerPhase<'_>,
        kind: InstallKind,
        card: &CardRecord,
        answer: &InstallAnswer,
    ) -> Result<bool> {
        if !matches!(phase, AnswerPhase::Person)
            || kind == InstallKind::Package
            || card.state != CardState::Pending
            || card.waiting_on_keys()
            || answer.choice != InstallChoice::Approved
            || self.store().read(|c| expected(c, kind, card))?.is_empty()
        {
            return Ok(false);
        }
        self.shared
            .host
            .supports_flow_install_status()
            .map_err(|error| {
                CoreError::Unavailable(format!(
                    "checking the vault's install status capability: {error:?}"
                ))
            })
    }
}

#[derive(Deserialize, Serialize)]
struct Wait {
    provider: String,
    card_id: String,
    kind: InstallKind,
    identity: Identity,
    expected: BTreeSet<Key>,
    deadline: i64,
    answer: InstallAnswer,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    latest: Option<Status>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    connect_needed: Vec<ConnectNeeded>,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct ConnectNeeded {
    name: String,
    #[serde(flatten)]
    connection: FleetConnection,
    install: Identity,
    expires_at_ms: i64,
}

impl Wait {
    fn pending_connections(
        &self,
        conn: &Connection,
        status: &Status,
    ) -> Result<Vec<ConnectNeeded>> {
        if !self.expected.iter().any(|key| status.can_connect(key)) {
            return Ok(Vec::new());
        }
        let (table, _) = table(self.kind);
        let statements: Option<String> = conn
            .query_row(
                &format!("SELECT statements FROM {table} WHERE card_id=?1 AND install_id=?2"),
                params![self.card_id, self.identity.flow_install_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let Some(statements) = statements else {
            return Ok(Vec::new());
        };
        let entries: Vec<Value> = serde_json::from_str(&statements)
            .map_err(|error| CoreError::Corrupt(format!("stored fleet statements: {error}")))?;
        Ok(entries
            .iter()
            .filter_map(|entry| {
                let key = Key::deserialize(entry.get("fleet_key")?).ok()?;
                if !self.expected.contains(&key) || !status.can_connect(&key) {
                    return None;
                }
                Some(ConnectNeeded {
                    name: key.name,
                    connection: stored_fleet_connection(entry)?,
                    install: self.identity.clone(),
                    expires_at_ms: self.deadline,
                })
            })
            .collect())
    }
}

/// Read the cached Add key targets for the waiting attempt selected by the caller.
pub fn connect_needed(
    conn: &Connection,
    flow_id: &str,
    card_id: &str,
    install_id: &str,
    now: i64,
) -> Result<Option<Value>> {
    let cached: Option<String> = conn
        .query_row(
            "SELECT json_extract(body,'$.connect_needed') FROM outbox
             WHERE kind=?1 AND flow_id=?2 AND delivered_at IS NULL
             AND json_extract(body,'$.card_id')=?3 AND json_extract(body,'$.identity.flow_install_id')=?4
             AND json_extract(body,'$.deadline')>?5 ORDER BY seq DESC LIMIT 1",
            params![JOB, flow_id, card_id, install_id, now],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    cached
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(|error| CoreError::Corrupt(format!("cached connection targets: {error}")))
}

pub(crate) fn enqueue(
    tx: &Transaction<'_>,
    kind: InstallKind,
    card: &CardRecord,
    provider: &str,
    answer: &InstallAnswer,
    now: i64,
) -> Result<bool> {
    let keys = expected(tx, kind, card)?;
    if keys.is_empty() {
        return Ok(false);
    }
    let (table, _) = table(kind);
    let deadline: i64 = tx.query_row(
        &format!("SELECT statements_expires_at_ms FROM {table} WHERE card_id=?1"),
        [&card.card_id],
        |r| r.get(0),
    )?;
    let install_id = card
        .install_id
        .clone()
        .ok_or_else(|| CoreError::Corrupt("fleet card has no install id".into()))?;
    let wait = Wait {
        provider: provider.into(),
        card_id: card.card_id.clone(),
        kind,
        identity: Identity {
            flow_install_id: install_id,
            flow_version: card.version,
            flow_code_hash: crate::ids::hex(&card.code_hash),
        },
        expected: keys,
        deadline,
        answer: answer.clone(),
        latest: None,
        connect_needed: Vec::new(),
    };
    let body =
        serde_json::to_string(&wait).map_err(|error| CoreError::Invalid(error.to_string()))?;
    // Keep the card pending, but never resend an already answered request.
    tx.execute(&format!("UPDATE {table} SET disposition=?2,sending=0,send_result='filed',request_id=?3 WHERE card_id=?1"),
        params![card.card_id, WAITING, answer.elicitation_id])?;
    tx.execute(
        "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES (?1,?2,?3,?4,?1)",
        params![now, JOB, card.flow_id, body],
    )?;
    Ok(true)
}

pub(crate) fn set_reason(
    tx: &Transaction<'_>,
    kind: InstallKind,
    card: &CardRecord,
    reason: &str,
) -> Result<()> {
    let (table, _) = table(kind);
    tx.execute(
        &format!("UPDATE {table} SET rejected_reason=?2 WHERE card_id=?1"),
        params![card.card_id, reason],
    )?;
    Ok(())
}

impl Runtime {
    pub(crate) fn secret_install_wait_next_wake(&self) -> Result<Option<i64>> {
        self.store().read(|c| {
            Ok(c.query_row(
                "SELECT MIN(retry_at) FROM outbox WHERE kind=?1 AND delivered_at IS NULL AND bus_published_at IS NULL",
                [JOB],
                |r| r.get(0),
            )?)
        })
    }

    pub fn poll_flow_install_keys(&self) -> Result<()> {
        let now = self.config().clock.now_ms();
        let too_far = crate::clock::set_before_put_back(now, crate::secret_revocation::RETRY_MAX);
        let rows = self.store().read(|c| {
            Ok(c.prepare(
                "SELECT seq,body,attempts,at FROM outbox WHERE kind=?1 AND delivered_at IS NULL
                AND bus_published_at IS NULL AND (retry_at<=?2 OR retry_at>?3) ORDER BY retry_at,seq LIMIT 64",
            )?
            .query_map(params![JOB, now, too_far], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, u32>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for (seq, body, attempts, approved_at) in rows {
            let mut wait: Wait = match serde_json::from_str(&body) {
                Ok(wait) => wait,
                // Only this install is affected. Its row stays queued, so the
                // op `diagnostics.findings` reports it as waiting.
                Err(error) => {
                    tracing::warn!(target: "consent", seq, %error, "a queued wait for fleet keys cannot be read; trying again later");
                    self.retry_key_poll(seq, attempts, self.config().clock.now_ms(), None)?;
                    continue;
                }
            };
            let (table, _) = table(wait.kind);
            let (current, restored) = self.store().read(|c| {
                let current = c
                    .query_row(
                        &format!(
                            "SELECT 1 FROM {table} WHERE card_id=?1 AND install_id=?2
                    AND state='pending' AND disposition=?3"
                        ),
                        params![wait.card_id, wait.identity.flow_install_id, WAITING],
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                let restored = if current
                    && wait.kind == InstallKind::Flow
                    && let Some(card) = crate::cards::load(c, &wait.card_id)?
                    && let Some(target) = resume::linked_target(c, &card)?
                {
                    let expected = restored_expected(c, &target, &card)?.filter(|expected| {
                        expected.required == wait.expected
                            && wait.identity.flow_version == card.version
                            && wait.identity.flow_code_hash == crate::ids::hex(&card.code_hash)
                    });
                    Some((target, expected))
                } else {
                    None
                };
                Ok((current, restored))
            })?;
            if !current {
                self.finish_key_poll(seq)?;
                continue;
            }
            let poll = restored.as_ref().map(|(target, keys)| RestoredKeyPoll {
                target,
                expected: keys.as_ref(),
            });
            let invalid = poll.is_some_and(|p| p.expected.is_none());
            let answer =
                (!invalid).then(|| self.shared.host.flow_install_key_status(&wait.identity));
            let unsupported = matches!(&answer, Some(Err(WireError::Refused { code, .. }))
                if code == UNSUPPORTED);
            let restored_unsupported = poll.is_some()
                && matches!(&answer, Some(Err(error)) if error.refusal_code() == Some(UNSUPPORTED));
            let status = answer.and_then(|reply| reply.ok());
            let now = self.config().clock.now_ms();
            let answered = status.is_some();
            let state = |status: &Status, key: &Key| match poll.and_then(|p| p.expected) {
                Some(saved) => saved.state(status, key),
                None => status.state(key),
            };
            // Only an answer of the vault may decide. A key can have been given
            // in time although this computer can't read that yet. A vault that
            // can't answer at all ends the wait at its deadline.
            let (result, retry_by) = match status.as_ref() {
                None if restored_unsupported || invalid => (Some(Some(UNSUPPORTED)), None),
                None if poll.is_some() => {
                    if now >= wait.deadline {
                        (Some(Some(DEADLINE)), None)
                    } else {
                        (None, Some(wait.deadline))
                    }
                }
                Some(status)
                    if wait
                        .expected
                        .iter()
                        .any(|key| state(status, key) == State::Ended) =>
                {
                    (Some(Some(ENDED)), None)
                }
                Some(status)
                    if wait
                        .expected
                        .iter()
                        .all(|key| state(status, key) == State::Granted) =>
                {
                    (Some(None), None)
                }
                Some(_) => {
                    let catch_up = self.note_pending_keys(seq, attempts, approved_at, now);
                    let until = wait.deadline.max(catch_up.unwrap_or(wait.deadline));
                    if now >= until {
                        (Some(Some(DEADLINE)), None)
                    } else {
                        (None, Some(until))
                    }
                }
                None if unsupported && now >= wait.deadline => (Some(Some(DEADLINE)), None),
                None => (None, None),
            };
            if status.is_some() {
                self.cache_key_poll(seq, &mut wait, status, result.is_some())?;
            }
            if let Some(reason) = result {
                wait.answer.kind = wait.kind;
                let path = basal_host::DecisionPath::Consent(wait.provider);
                let phase = AnswerPhase::Keys {
                    install_id: &wait.identity.flow_install_id,
                    reason,
                    restored: poll,
                };
                match self.apply_install_answer(&path, &wait.answer, phase) {
                    Ok(_) => self.finish_key_poll(seq)?,
                    // Catalog materialization can require an agent-identity
                    // read. Losing that service is not a storage failure.
                    Err(CoreError::Unavailable(_)) => {
                        self.retry_key_poll(seq, attempts, now, None)?
                    }
                    Err(error) => return Err(error),
                }
            } else {
                self.retry_key_poll(seq, attempts, now, retry_by)?;
            }
            // As for revocations: a vault that does not answer must not keep
            // the caller here for every waiting install.
            if !answered {
                break;
            }
        }
        Ok(())
    }

    /// Records that the vault answered "pending" just now. Returns until when
    /// a grant from another computer may still be on its way, which is so for
    /// some minutes after basal's start or a long time without an answer.
    fn note_pending_keys(
        &self,
        seq: i64,
        attempts: u32,
        approved_at: i64,
        now: i64,
    ) -> Option<i64> {
        let mut looks = basal_proto::util::lock(&self.shared.key_looks);
        let last = match looks.get(&seq) {
            Some(look) => Some((look.answered_at, look.catch_up_until)),
            // The first look follows the approval at once if basal keeps running.
            None if attempts == 0 => Some((approved_at, None)),
            None => None,
        };
        let catch_up_until = match last {
            Some((at, until)) if now.saturating_sub(at) <= LONG_GAP_MS => until,
            _ => Some(now.saturating_add(CATCH_UP_MS)),
        };
        looks.insert(
            seq,
            KeyLook {
                answered_at: now,
                catch_up_until,
            },
        );
        catch_up_until
    }

    fn cache_key_poll(
        &self,
        seq: i64,
        wait: &mut Wait,
        status: Option<Status>,
        settling: bool,
    ) -> Result<()> {
        let changed = self.store().write(|tx| {
            let needed = match status.as_ref() {
                Some(status) if !settling => wait.pending_connections(tx, status)?,
                _ => Vec::new(),
            };
            let changed = wait.connect_needed != needed;
            wait.connect_needed = needed;
            if status.is_some() {
                wait.latest = status;
            }
            let body = serde_json::to_string(wait)
                .map_err(|error| CoreError::Invalid(error.to_string()))?;
            let (table, _) = table(wait.kind);
            let updated = tx.execute(
                &format!(
                    "UPDATE outbox SET body=?2 WHERE seq=?1 AND delivered_at IS NULL
                          AND EXISTS (SELECT 1 FROM {table} WHERE card_id=?3 AND install_id=?4
                                      AND state='pending' AND disposition=?5)"
                ),
                params![
                    seq,
                    body,
                    wait.card_id,
                    wait.identity.flow_install_id,
                    WAITING
                ],
            )?;
            Ok(updated != 0 && changed)
        })?;
        // The outbox isn't itself a watched table. Wake overview readers only
        // after the changed connection targets are committed.
        if changed {
            self.store().overview_changes().publish();
        }
        Ok(())
    }

    fn finish_key_poll(&self, seq: i64) -> Result<()> {
        basal_proto::util::lock(&self.shared.key_looks).remove(&seq);
        self.store().write(|tx| {
            tx.execute(
                "UPDATE outbox SET delivered_at=?2 WHERE seq=?1 AND delivered_at IS NULL",
                params![seq, self.config().clock.now_ms()],
            )?;
            Ok(())
        })
    }

    fn retry_key_poll(
        &self,
        seq: i64,
        attempts: u32,
        now: i64,
        deadline: Option<i64>,
    ) -> Result<()> {
        let retry = now.saturating_add(1000_i64 * (1_i64 << attempts.min(8)));
        self.store().write(|tx| {
            tx.execute("UPDATE outbox SET attempts=attempts+1,retry_at=?2 WHERE seq=?1 AND delivered_at IS NULL",
                params![seq, deadline.map_or(retry, |deadline| retry.min(deadline))])?;
            Ok(())
        })
    }
}
