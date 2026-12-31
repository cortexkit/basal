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
    transport::Transport,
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
const CHAIN_LIMIT: Duration = Duration::from_secs(120);
const BATCH_SIZE: usize = 8;
const KEY_KINDS: [KeyKind; 3] = [KeyKind::Grant, KeyKind::Connect, KeyKind::Credential];

struct Pending<'a> {
    index: usize,
    flow: &'a str,
    identity: Identity,
    hash: [u8; 32],
    secrets: Vec<Secret>,
}

/// Keeps progress for one set of keyed candidates. Answers don't expire during
/// a bounded chain of reads; once complete, the entire batch has one lifetime.
#[derive(Default)]
pub struct OwnKeyCache(Mutex<Option<Cached>>);

struct Cached {
    run: String,
    candidates: Vec<[u8; 32]>,
    started_at: Instant,
    completed_at: Option<Instant>,
    // A missing entry has never been asked. None means the lookup did not
    // produce usable evidence, so the automation must stay off.
    asked: HashMap<[u8; 32], Option<Status>>,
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

        // A concurrent read waits for the bounded batch rather than asking
        // the same rows again or returning a retry without making progress.
        let mut cache = basal_proto::util::lock(&cache.0);
        let run = self.run_id();
        let candidates: Vec<_> = pending.iter().map(|job| rows[job.index].digest).collect();
        let now = Instant::now();
        if cache.as_ref().is_none_or(|entry| {
            entry.run != run
                || entry.candidates != candidates
                || entry
                    .completed_at
                    .is_some_and(|at| now.duration_since(at) >= CACHE_LIFETIME)
        }) {
            *cache = Some(Cached {
                run: run.to_owned(),
                candidates,
                started_at: now,
                completed_at: None,
                asked: HashMap::new(),
            });
        }
        let entry = cache.as_mut().expect("inserted cache for this review");
        if entry.completed_at.is_none() {
            let chain_deadline = entry.started_at + CHAIN_LIMIT;
            let cutoff = cutoff.min(chain_deadline);
            let before = entry.asked.len();
            let mut jobs = entry
                .candidates
                .iter()
                .copied()
                .zip(&pending)
                .filter(|(digest, _)| !entry.asked.contains_key(digest))
                .collect::<Vec<_>>()
                .into_iter();
            while jobs.len() != 0 && Instant::now() < cutoff {
                let batch: Vec<_> = jobs.by_ref().take(BATCH_SIZE).collect();
                entry.asked.extend(lookup_batch(transport, &batch, cutoff));
            }
            let now = Instant::now();
            if jobs.len() != 0 && entry.asked.len() > before && now < chain_deadline {
                return Err(key_checks_pending());
            }
            entry.completed_at = Some(now);
        }

        // Even when reusing vault answers, match them against today's saved
        // grant statements for exactly these installations.
        let statements = read_statements(store, &pending)?;
        for ((digest, job), statements) in entry.candidates.iter().zip(pending).zip(statements) {
            if let Some(Some(status)) = entry.asked.get(digest) {
                checks[job.index].1 = answered(&job.secrets, statements, status);
            }
        }
        Ok(checks)
    }
}

fn key_checks_pending() -> CoreError {
    CoreError::Unavailable("restore key checks are still pending".into())
}

fn lookup_batch(
    transport: &dyn Transport,
    batch: &[([u8; 32], &Pending<'_>)],
    cutoff: Instant,
) -> Vec<([u8; 32], Option<Status>)> {
    let call = |digest, job: &Pending<'_>| {
        let deadline = cutoff.min(Instant::now() + CALL_LIMIT);
        (
            digest,
            flow_install_keys::read_for_review(transport, &job.identity, deadline).ok(),
        )
    };
    if let [(digest, job)] = batch {
        return vec![call(*digest, job)];
    }
    thread::scope(|scope| {
        let calls: Vec<_> = batch
            .iter()
            .map(|&(digest, job)| scope.spawn(move || call(digest, job)))
            .collect();
        calls
            .into_iter()
            .map(|call| call.join().expect("vault status reader panicked"))
            .collect()
    })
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
