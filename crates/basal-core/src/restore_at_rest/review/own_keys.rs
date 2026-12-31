//! Read-only evidence about the copied installation's keys. Standing and
//! residence still decide whether the automation may run here.

use std::{
    collections::HashMap,
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

use basal_host::{
    flow_grant::stored_record_id,
    flow_install_keys::{self, Identity, Key, Kind as KeyKind, State, Status},
    secrets::Secret,
    transport::{Transport, WireError},
};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::Value;

use super::{
    Checks, Kind, Permission, Replacement, Snapshot, candidates::Candidate, digest::Framed,
};
use crate::{CoreError, Manifest, Result, Store, ids, secret_install_wait::matches_declared_key};

#[cfg(test)]
mod tests;

const REVIEW_RESERVE: Duration = Duration::from_secs(2);
const CALL_LIMIT: Duration = Duration::from_secs(1);
const CACHE_LIFETIME: Duration = Duration::from_secs(60);
const BATCH_SIZE: usize = 8;
const KEY_KINDS: [KeyKind; 3] = [KeyKind::Grant, KeyKind::Connect, KeyKind::Credential];

struct Pending<'a> {
    index: usize,
    flow: &'a str,
    identity: Identity,
    hash: [u8; 32],
    secrets: Vec<Secret>,
}

/// Short-lived vault answers for one module process. Hits never extend the
/// lifetime, and the saved grant statements are checked again on every read.
#[derive(Default)]
pub struct OwnKeyCache(Mutex<HashMap<(String, [u8; 32]), Cached>>);

struct Cached {
    received_at: Instant,
    status: Option<Status>,
}

impl Snapshot {
    /// Gather one check per held row on the computer that made the backup.
    /// Only ordinary keyed rows with a saved installation can ask the vault.
    pub fn own_computer_checks(
        &self,
        store: &Store,
        transport: &dyn Transport,
        deadline: Instant,
        cache: &OwnKeyCache,
    ) -> Result<Vec<([u8; 32], Checks)>> {
        if self.replacement_checks_pending() {
            return Ok(Vec::new());
        }

        let rows = &self.candidates.rows;
        let mut checks = Vec::with_capacity(rows.len());
        let mut pending = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            let permission = match classify(index, row) {
                Ok(job) => {
                    pending.push(job);
                    Permission::Unavailable
                }
                Err(permission) => permission,
            };
            checks.push((row.digest, local(permission)));
        }

        // Even when the vault is down, leave time to check residence and
        // combine the findings into a review.
        let cutoff = deadline
            .checked_sub(REVIEW_RESERVE)
            .unwrap_or_else(Instant::now);
        if pending.is_empty() {
            return Ok(checks);
        }

        // A second status read must not start another batch on top of a
        // running one. It can retry without waiting for the first caller.
        let mut cached = match cache.0.try_lock() {
            Ok(cached) => cached,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Err(key_checks_pending()),
        };
        let statements = read_statements(store, &pending)?;
        let mut jobs = Vec::new();
        let mut has_answer = false;
        let run = self.run_id();
        let now = Instant::now();
        cached.retain(|(id, _), entry| {
            id == run && now.duration_since(entry.received_at) < CACHE_LIFETIME
        });
        for (job, statements) in pending.into_iter().zip(statements) {
            let key = (run.to_owned(), rows[job.index].digest);
            if let Some(entry) = cached.get(&key) {
                has_answer = true;
                apply(&mut checks, &job, statements, entry);
            } else {
                jobs.push((key, job, statements));
            }
        }
        let mut jobs = jobs.into_iter();
        let mut unanswered = false;
        while jobs.len() != 0 && Instant::now() < cutoff {
            let batch: Vec<_> = jobs.by_ref().take(BATCH_SIZE).collect();
            let responses = thread::scope(|scope| {
                let call = |job: &Pending<'_>| lookup(transport, job, cutoff);
                if let [(_, job, _)] = batch.as_slice() {
                    return vec![call(job)];
                }
                let calls: Vec<_> = batch
                    .iter()
                    .map(|(_, job, _)| scope.spawn(move || call(job)))
                    .collect();
                calls
                    .into_iter()
                    .map(|call| call.join().expect("vault status reader panicked"))
                    .collect()
            });
            for ((key, job, statements), response) in batch.into_iter().zip(responses) {
                if let Some(entry) = response {
                    has_answer = true;
                    apply(&mut checks, &job, statements, &entry);
                    cached.insert(key, entry);
                } else {
                    unanswered = true;
                }
            }
            if !has_answer || (unanswered && Instant::now() >= cutoff) {
                break;
            }
        }
        if has_answer && (unanswered || jobs.len() != 0) {
            return Err(key_checks_pending());
        }
        Ok(checks)
    }
}

fn key_checks_pending() -> CoreError {
    CoreError::Unavailable("restore key checks are still pending".into())
}

fn lookup(transport: &dyn Transport, job: &Pending<'_>, cutoff: Instant) -> Option<Cached> {
    let deadline = cutoff.min(Instant::now() + CALL_LIMIT);
    let status = match flow_install_keys::read_for_review(transport, &job.identity, deadline) {
        Ok(status) => Some(status),
        Err(error) if answered_with_error(&error) => None,
        Err(_) => return None,
    };
    Some(Cached {
        received_at: Instant::now(),
        status,
    })
}

fn apply(
    checks: &mut [([u8; 32], Checks)],
    job: &Pending<'_>,
    statements: Option<String>,
    entry: &Cached,
) {
    if let Some(status) = &entry.status {
        checks[job.index].1 = answered(&job.secrets, statements, status);
    }
}

fn classify(index: usize, row: &Candidate) -> std::result::Result<Pending<'_>, Permission> {
    let version = row.approved_version.ok_or(Permission::Unavailable)?;
    let text = row.manifest.as_deref().ok_or(Permission::Unavailable)?;
    let manifest = Manifest::parse_stored(text).map_err(|_| Permission::Unreadable)?;
    if row.kind == Kind::Ordinary && (manifest.id != row.flow_id || manifest.version != version) {
        return Err(Permission::Refused);
    }
    let secrets = manifest.secrets.unwrap_or_default();
    if secrets.is_empty() {
        return Err(Permission::Cleared);
    }
    if row.kind != Kind::Ordinary {
        return Err(Permission::Unavailable);
    }
    let current = row
        .standing
        .current
        .as_ref()
        .filter(|pin| pin.version == version && pin.source == crate::standing::Source::Own)
        .ok_or(Permission::Unavailable)?;
    let install = current.install.as_ref().ok_or(Permission::Unavailable)?;
    Ok(Pending {
        index,
        flow: &row.flow_id,
        identity: Identity {
            flow_install_id: install.clone(),
            flow_version: version,
            flow_code_hash: ids::hex(&current.hash),
        },
        hash: current.hash,
        secrets,
    })
}

fn read_statements(store: &Store, jobs: &[Pending<'_>]) -> Result<Vec<Option<String>>> {
    store.read(|conn| {
        let mut query = conn.prepare_cached(
            "SELECT statements FROM install_cards
             WHERE flow_id=?1 AND version=?2 AND install_id=?3 AND code_hash=?4 AND state='approved'",
        )?;
        jobs.iter()
            .map(|job| {
                let id = &job.identity;
                Ok(query
                    .query_row(
                        params![job.flow, id.flow_version, id.flow_install_id, job.hash.as_slice()],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()?
                    .flatten())
            })
            .collect()
    })
}

fn answered_with_error(error: &WireError) -> bool {
    // A provider can refuse one lookup without making the next one pointless.
    // Missing capability is a local refusal, not a reply from the provider.
    error.refusal_code() != Some(flow_install_keys::UNSUPPORTED)
        && matches!(
            error,
            WireError::Refused { .. } | WireError::RefusedDetails { .. } | WireError::Unreadable(_)
        )
}

fn local(permission: Permission) -> Checks {
    Checks {
        facts_digest: [0; 32],
        permission,
        replacement: Replacement::NotRequired,
        key_confirmed: false,
    }
}

fn answered(secrets: &[Secret], statements: Option<String>, status: &Status) -> Checks {
    let rows = statements
        .and_then(|text| serde_json::from_str::<Vec<Value>>(&text).ok())
        .unwrap_or_default();
    let stored: Vec<_> = rows
        .iter()
        .filter_map(|row| {
            let key = Key::deserialize(&row["fleet_key"]).ok()?;
            let record = (key.kind == KeyKind::Grant)
                .then(|| stored_record_id(row))
                .flatten();
            Some((key, record))
        })
        .collect();
    let mut secrets: Vec<_> = secrets.iter().collect();
    secrets.sort_unstable_by_key(|secret| secret.key());

    let mut facts = Framed::new(b"basal-restore-own-keys-v1\0");
    let mut confirmed = true;
    for secret in secrets {
        let name = secret.key();
        let mut matches = stored.iter().filter(|(key, _)| key.name == name);
        let expected = matches
            .next()
            .filter(|(key, _)| matches.next().is_none() && matches_declared_key(secret, key));
        let expected_kind = expected.map(|(key, _)| key.kind);
        let expected_record = expected.and_then(|(_, record)| record.as_deref());
        facts.field(Some(name.as_bytes()));
        facts.field(expected_kind.map(kind_tag));
        facts.field(expected_record.map(str::as_bytes));

        // Without stored metadata a report is evidence for staleness, not
        // approval. Include all the reported kinds for that name in order.
        let mut matched = false;
        for kind in KEY_KINDS {
            let report = expected_kind
                .is_none_or(|expected| expected == kind)
                .then(|| status.reported(name, kind))
                .flatten();
            facts.field(report.map(|_| kind_tag(kind)));
            facts.field(report.and_then(|(record, _)| record.map(str::as_bytes)));
            facts.field(report.map(|(_, state)| state_tag(state)));
            matched |= expected_record.is_some_and(|id| {
                report.is_some_and(|(record, state)| record == Some(id) && state == State::Granted)
            });
        }
        confirmed &= matched;
    }
    Checks {
        facts_digest: facts.finish(),
        permission: if confirmed {
            Permission::Cleared
        } else {
            Permission::Refused
        },
        replacement: Replacement::NotRequired,
        key_confirmed: confirmed,
    }
}

fn kind_tag(kind: KeyKind) -> &'static [u8] {
    match kind {
        KeyKind::Grant => b"grant",
        KeyKind::Connect => b"connect",
        KeyKind::Credential => b"credential",
    }
}

fn state_tag(state: State) -> &'static [u8] {
    match state {
        State::Granted => b"granted",
        State::Pending => b"pending",
        State::Ended => b"ended",
    }
}
