//! Read-only evidence about the copied installation's keys. Standing and
//! residence still decide whether the automation may run here.

use std::time::{Duration, Instant};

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
use crate::{Manifest, Result, Store, ids, secret_install_wait::matches_declared_key};

#[cfg(test)]
mod tests;

const REVIEW_RESERVE: Duration = Duration::from_secs(2);
const CALL_LIMIT: Duration = Duration::from_secs(1);
const KEY_KINDS: [KeyKind; 3] = [KeyKind::Grant, KeyKind::Connect, KeyKind::Credential];

struct Pending<'a> {
    index: usize,
    flow: &'a str,
    identity: Identity,
    hash: [u8; 32],
    secrets: Vec<Secret>,
}

impl Snapshot {
    /// Gather one check per held row on the computer that made the backup.
    /// Only ordinary keyed rows with a saved installation can ask the vault.
    pub fn own_computer_checks(
        &self,
        store: &Store,
        transport: &dyn Transport,
        deadline: Instant,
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
        let Some(cutoff) = deadline.checked_sub(REVIEW_RESERVE) else {
            return Ok(checks);
        };
        if pending.is_empty() || Instant::now() >= cutoff {
            return Ok(checks);
        }

        let statements = read_statements(store, &pending)?;
        for (job, statements) in pending.into_iter().zip(statements) {
            let now = Instant::now();
            if now >= cutoff {
                break;
            }
            let deadline = cutoff.min(now + CALL_LIMIT);
            match flow_install_keys::read_for_review(transport, &job.identity, deadline) {
                Ok(status) => checks[job.index].1 = answered(&job.secrets, statements, &status),
                Err(error) if answered_with_error(&error) => {}
                Err(_) => break,
            }
        }
        Ok(checks)
    }
}

fn classify(index: usize, row: &Candidate) -> std::result::Result<Pending<'_>, Permission> {
    let version = row.approved_version.ok_or(Permission::Unavailable)?;
    let text = row.manifest.as_deref().ok_or(Permission::Unavailable)?;
    let manifest = Manifest::parse_stored(text).map_err(|_| Permission::Refused)?;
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
