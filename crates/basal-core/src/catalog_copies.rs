//! Catalog copy intent, install approval and per-copy consent.

#[cfg(test)]
#[path = "catalog_update_tests.rs"]
mod update_tests;

use std::cell::OnceCell;

use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use super::{
    PackageError, PackageReconciler, check_instance_id, check_instance_owner, instance_id,
    is_registered, refused,
};
use crate::bus_outbox::{CopyState, enqueue_copy_changed};
use crate::catalog_copy_cards::{CopyApproval, ServingCopy};
use crate::grant_loss::CopyReconciliation;
use crate::install::InstallError;
use crate::{
    CoreError, Runtime, agent_move, agent_retirement as identity, catalog_consumer,
    catalog_copy_cards, catalog_templates, catalog_use,
    manifest::Manifest,
    restore_at_rest::{catalog::Marker, home_wait, undo::denial},
    schedule::SchedulerConfig,
};

type EnsureResult<T> = Result<T, PackageError>;

// A decline can still be replayed after a later ensure reserves another card.
// Keep its sequence in the reply cache, but never send this internal field.
const CACHED_DECLINE: &str = "_decline";

#[derive(Default)]
pub struct CatalogEnsureOptions {
    pub has_version: bool,
    pub has_persona: bool,
    pub require_covered: Option<bool>,
}

impl Runtime {
    pub fn catalog_owns_package(&self, package: &str) -> crate::Result<bool> {
        self.store()
            .read(|conn| Ok(catalog_consumer::owns(conn, package)?))
    }

    pub fn ensure_catalog_instance(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
        agent: &str,
        generation: i64,
        options: CatalogEnsureOptions,
    ) -> EnsureResult<Value> {
        self.check_package_instance_owner(caller, package)?;
        if !matches!(caller, PackageReconciler::Core) {
            return Err(refused("package_unregistered"));
        }
        let seen = identity::before_read(self, agent)?;
        let known = self.catalog().agent_id(agent);
        let ensure = |tx: &Transaction<'_>, reconfirmed: bool| {
            check_instance_owner(tx, package, caller)?;
            agent_move::refuse_held(tx, agent)?;
            let target = EnsureTarget::read(tx, package, agent, &options)?;
            if home_wait::contains(tx, agent)? {
                target.check_revocation(package)?;
                return Err(CoreError::RestoreHomePending.into());
            }
            if !reconfirmed {
                match &known {
                    Ok(id) if id.as_deref() == Some(agent) => {}
                    Ok(_) => return Err(refused("agent_unknown")),
                    Err(_) => return Err(refused(basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE)),
                }
            }
            if options.has_version {
                return Err(invalid("version", "catalog ensure must omit version"));
            }
            if is_registered(tx, package)? {
                if options.require_covered.is_some() {
                    return Err(PackageError::CatalogCopyRequired);
                }
                return Err(invalid("version", "non-catalog ensure requires version"));
            }
            if options.has_persona {
                return Err(invalid("persona", "catalog ensure must omit persona"));
            }
            if generation < 0 {
                return Err(invalid("generation", "generation must be nonnegative"));
            }
            ensure_copy(
                tx,
                package,
                agent,
                generation,
                target,
                self.config().clock.now_ms(),
                &self.config().schedule,
            )
        };
        let reply = identity::write(
            self,
            agent,
            seen,
            |r| refused(r.code()),
            |tx, reconfirmed| match ensure(tx, reconfirmed) {
                Err(PackageError::Store(error)) => Err(error),
                outcome => Ok(outcome),
            },
        )??;
        if reply["approval"]["kind"] == "catalog_install" {
            self.shared.signal.bump();
        }
        Ok(reply)
    }
}

fn invalid(field: &'static str, message: &'static str) -> PackageError {
    PackageError::InvalidField { field, message }
}

#[derive(Default)]
struct CopyIntent {
    on: bool,
    seq: i64,
    version: Option<u32>,
    first_use_code: Option<String>,
    update_refusal: Option<(u32, String)>,
    declined: Option<(String, i64)>,
}

impl CopyIntent {
    fn read(conn: &Connection, package: &str, agent: &str) -> rusqlite::Result<Self> {
        Ok(conn.query_row(
            "SELECT intent='on',intent_seq,version,first_use_code,declined_card_id,declined_generation,
                    update_version,update_code
             FROM catalog_copies WHERE package=?1 AND agent_id=?2",
            params![package, agent],
            |r| Ok(Self {
                on: r.get(0)?,
                seq: r.get(1)?,
                version: r.get(2)?,
                first_use_code: r.get(3)?,
                declined: r.get::<_, Option<String>>(4)?.zip(r.get(5)?),
                update_refusal: r.get::<_, Option<u32>>(6)?.zip(r.get(7)?),
            }),
        ).optional()?.unwrap_or_default())
    }
}

fn replay(
    conn: &Connection,
    package: &str,
    agent: &str,
    id: &str,
    incoming: i64,
    requested: &str,
    declined: Option<&(String, i64)>,
) -> EnsureResult<Option<Value>> {
    let Some((current, operation, reply)) = conn.query_row(
        "SELECT generation,operation,reply FROM catalog_ensure_generations WHERE package=?1 AND agent_id=?2",
        params![package, agent],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?)),
    ).optional()? else {
        return Ok(None);
    };
    let stale = || PackageError::Refused {
        code: "generation_stale",
        current: Some(current),
    };
    if incoming <= current && reply.is_none() {
        return Err(stale());
    }
    if incoming == current && operation != requested {
        return Err(refused("generation_conflict"));
    }
    // A decline is the one decision that replaces a reserved ensure's reply.
    if let Some((card, generation)) = declined
        && incoming <= *generation
    {
        let cached = reply.as_deref().map(decode_cached_reply).transpose()?;
        let mut declined =
            json!({"flow_id":id,"generation":incoming,"state":"declined","card_id":card});
        let cached_seq = cached.as_ref().and_then(|reply| {
            let decline = &reply[CACHED_DECLINE];
            (decline["card_id"] == card.as_str())
                .then(|| decline["seq"].as_i64())
                .flatten()
        });
        // A decline from before sequences were cached can only be ordered if
        // it is still the last announced state.
        let seq = match cached_seq {
            Some(seq) => Some(seq),
            None => conn
                .query_row(
                    "SELECT event_seq FROM catalog_copies WHERE flow_id=?1
                     AND json_extract(event_state,'$.state')='declined'
                     AND json_extract(event_state,'$.card_id')=?2",
                    params![id, card],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?,
        };
        if let Some(seq) = seq {
            declined["seq"] = json!(seq);
        }
        return Ok(Some(declined));
    }
    if incoming < current {
        return Err(stale());
    }
    if incoming == current
        && let Some(reply) = reply
    {
        let mut reply = decode_cached_reply(&reply)?;
        if let Some(fields) = reply.as_object_mut() {
            fields.remove(CACHED_DECLINE);
        }
        return Ok(Some(reply));
    }
    Ok(None)
}

fn decode_cached_reply(text: &str) -> EnsureResult<Value> {
    serde_json::from_str(text).map_err(|error| CoreError::Corrupt(error.to_string()).into())
}

pub(crate) fn cache_decline_seq(
    tx: &Transaction<'_>,
    package: &str,
    agent: &str,
    flow: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE catalog_ensure_generations SET reply=json_set(reply,?3,json((
             SELECT json_object('card_id',declined_card_id,'seq',event_seq)
             FROM catalog_copies WHERE flow_id=?4)))
         WHERE package=?1 AND agent_id=?2 AND operation='ensure' AND reply IS NOT NULL",
        params![package, agent, format!("$.{CACHED_DECLINE}"), flow],
    )?;
    Ok(())
}

fn record(
    tx: &Transaction<'_>,
    package: &str,
    agent: &str,
    generation: i64,
    operation: &str,
    reply: &Value,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO catalog_ensure_generations (package,agent_id,generation,operation,reply) VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(package,agent_id) DO UPDATE SET generation=excluded.generation,operation=excluded.operation,
           reply=CASE WHEN excluded.operation='ensure' AND json_extract(reply,?6) IS NOT NULL
             THEN json_set(excluded.reply,?6,json_extract(reply,?6)) ELSE excluded.reply END",
        params![package, agent, generation, operation, reply.to_string(), format!("$.{CACHED_DECLINE}")],
    )?;
    Ok(())
}

pub(super) fn turn_off(
    tx: &Transaction<'_>,
    package: &str,
    agent: &str,
    generation: i64,
    now: i64,
) -> EnsureResult<(Value, bool)> {
    if generation < 0 {
        return Err(invalid("generation", "generation must be nonnegative"));
    }
    let id = instance_id(package, agent);
    if let Some(reply) = replay(tx, package, agent, &id, generation, "remove", None)? {
        return Ok((reply, false));
    }
    let was_on = CopyIntent::read(tx, package, agent)?.on;
    let has_intent = tx.execute(
        "UPDATE catalog_copies SET intent='off',intent_seq=intent_seq+1,
         first_use_code=NULL,update_version=NULL,update_code=NULL,
         declined_card_id=NULL,declined_generation=NULL,approved_via=NULL WHERE flow_id=?1 AND package=?2 AND agent_id=?3",
        params![id, package, agent],
    )? != 0;
    if has_intent {
        supersede_open(tx, &id, now)?;
        enqueue_copy_changed(tx, &id, CopyState::NotInstalled, now)?;
    }
    let removed = tx.execute(
        "UPDATE flows SET removed=1,removed_at=?4 WHERE flow_id=?1 AND package=?2 AND owner=?3 AND removed=0",
        params![id, package, agent, now],
    )? != 0;
    if removed {
        clear_copy_use(tx, &id, package, agent)?;
    }
    let reply = json!({"flow_id":id,"generation":generation,"removed":removed});
    record(tx, package, agent, generation, "remove", &reply)?;
    if was_on || removed {
        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    }
    Ok((reply, removed))
}

// Removal stops the schedule without disabling the flow. Only a serving
// copy with matching approvals and no independent stop can resume that clock.
const RESUMABLE_SCHEDULES: &str = "FROM schedules s
    JOIN catalog_copies c USING (flow_id)
    JOIN flows f ON f.flow_id=s.flow_id AND f.package=c.package AND f.owner=c.agent_id
    WHERE s.state='disabled' AND c.intent='on' AND f.removed=0 AND f.state='enabled'
      AND s.version=c.version AND s.version=f.approved_version
      AND c.removed_by IS NULL AND c.detach_generation IS NULL AND c.detach_deferred IS NULL
      AND f.agent_retirement IS NULL AND f.disabled_reason IS NOT 'agent_retired'
      AND NOT EXISTS (SELECT 1 FROM audit a WHERE a.action='schedule.corrupt' AND a.at>=s.updated_at
          AND json_extract(CASE WHEN json_valid(a.detail) THEN a.detail END,'$.flow_id')=s.flow_id)";

pub(crate) fn resume_copy_schedules(
    tx: &Transaction<'_>,
    only_flow: Option<&str>,
    now: Timestamp,
) -> crate::Result<Vec<String>> {
    let candidates: Vec<(String, String)> = if let Some(flow) = only_flow {
        tx.prepare_cached(&format!(
            "SELECT s.flow_id,c.agent_id {RESUMABLE_SCHEDULES} AND s.flow_id=?1"
        ))?
        .query_row([flow], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
        .into_iter()
        .collect()
    } else {
        tx.prepare(&format!(
            "SELECT s.flow_id,c.agent_id {RESUMABLE_SCHEDULES} ORDER BY s.flow_id"
        ))?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?
    };
    let mut resumed = Vec::new();
    for (flow, agent) in candidates {
        if agent_move::flow_held(tx, &flow)?
            || home_wait::contains(tx, &agent)?
            || identity::for_agent(tx, &agent)?.is_some()
            || crate::persona_off::instance_is_off(tx, &flow)?
            || crate::grant_loss::has_polling(tx, &flow)?
            || serving_denied(tx, &flow, None)?
        {
            continue;
        }
        match crate::schedule::table::enable(tx, &flow, now) {
            Ok(true) => resumed.push(flow),
            Ok(false) => {}
            Err(error @ (CoreError::Corrupt(_) | CoreError::Invalid(_))) => {
                tracing::warn!(flow_id = %flow, %error, "leaving malformed catalog copy schedule disabled");
            }
            Err(error) => return Err(error),
        }
    }
    Ok(resumed)
}

pub(crate) fn reconcile_schedules_at_startup(rt: &Runtime) -> crate::Result<()> {
    let now = Timestamp::from_millisecond(rt.config().clock.now_ms())
        .map_err(|error| CoreError::Invalid(error.to_string()))?;
    let resumed = rt
        .store()
        .write(|tx| resume_copy_schedules(tx, None, now))?;
    for flow in &resumed {
        tracing::info!(flow_id = %flow, "resumed catalog copy schedule at startup");
    }
    tracing::info!(
        resumed = resumed.len(),
        "reconciled catalog copy schedules at startup"
    );
    Ok(())
}

struct Installed {
    version: u32,
    generation: i64,
    hash: [u8; 32],
    manifest: String,
    revoked: bool,
    has_connect_ref: bool,
    has_connect_refs: bool,
    op_kinds: String,
}

impl Installed {
    fn read(conn: &Connection, package: &str) -> rusqlite::Result<Option<Self>> {
        conn.query_row(
            "SELECT version,code_hash,manifest,revoked_at IS NOT NULL,
                    json_type(connect_refs) IS 'text' AND json_extract(connect_refs,'$') <> '',
                    connect_refs IS NOT NULL,op_kinds,generation
             FROM checked_catalog_installs
             WHERE package=?1 AND installed=1",
            [package],
            |r| {
                Ok(Self {
                    version: r.get(0)?,
                    hash: r.get(1)?,
                    manifest: r.get(2)?,
                    revoked: r.get(3)?,
                    has_connect_ref: r.get(4)?,
                    has_connect_refs: r.get(5)?,
                    op_kinds: r.get(6)?,
                    generation: r.get(7)?,
                })
            },
        )
        .optional()
    }
}

pub(crate) fn stop_revoked_version(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
) -> crate::Result<()> {
    // Keep the copy's approved version for comparison with the next update.
    // Drop its schedule and pending fires so the successor can arm a fresh schedule.
    for flow in revoked_version_copies(tx, package, version)? {
        crate::schedule::table::remove(tx, &flow)?;
    }
    Ok(())
}

pub(crate) fn revoked_version_copies(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
) -> crate::Result<Vec<String>> {
    Ok(tx
        .prepare(
            "SELECT f.flow_id FROM flows f JOIN catalog_copies c
             ON c.flow_id=f.flow_id AND c.package=f.package AND c.agent_id=f.owner
             WHERE c.package=?1 AND c.version=?2 AND f.approved_version=?2",
        )?
        .query_map(params![package, version], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?)
}

fn supersede_open(tx: &Transaction<'_>, flow: &str, now: i64) -> crate::Result<()> {
    supersede_attempts(tx, flow, now, None)
}

fn supersede_attempts(
    tx: &Transaction<'_>,
    flow: &str,
    now: i64,
    replacement: Option<u32>,
) -> crate::Result<()> {
    let open = tx
        .prepare(
            "SELECT card_id FROM catalog_copy_cards WHERE flow_id=?1 AND state='pending'
            AND (?2 IS NULL OR (origin<>'update' AND version<>?2)) ORDER BY version,attempt",
        )?
        .query_map(params![flow, replacement], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for card in open {
        catalog_copy_cards::supersede_catalog_attempt(tx, &card, now)?;
    }
    Ok(())
}

pub(crate) fn detach_package(
    tx: &Transaction<'_>,
    package: &str,
    generation: i64,
    now: i64,
    runs: &mut Vec<String>,
    materialized: &mut Vec<String>,
) -> crate::Result<()> {
    let copies = tx
        .prepare("SELECT flow_id,agent_id FROM catalog_copies WHERE package=?1 AND detach_generation IS NULL ORDER BY flow_id")?
        .query_map([package], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow, agent) in copies {
        if defer_detach_if_held(tx, &flow, &agent, generation)? {
            enqueue_copy_changed(tx, &flow, CopyState::NotInstalled, now)?;
        } else {
            let (detached_runs, had_flow) =
                detach_copy(tx, &flow, package, &agent, generation, now)?;
            runs.extend(detached_runs);
            if had_flow {
                materialized.push(flow);
            }
        }
    }
    Ok(())
}

pub(crate) fn defer_detach_if_held(
    tx: &Transaction<'_>,
    flow: &str,
    agent: &str,
    generation: i64,
) -> crate::Result<bool> {
    let reason = match agent_move::hold(tx, agent)? {
        Some(agent_move::Hold::Frozen { .. }) => "moving",
        Some(agent_move::Hold::Archived { .. }) => "archived",
        None | Some(agent_move::Hold::Moved { .. }) => return Ok(false),
    };
    // Leave the flow intact for the transaction that settles the hold.
    tx.execute(
        "UPDATE catalog_copies SET detach_deferred=?2,detach_generation=?3 WHERE flow_id=?1",
        params![flow, reason, generation],
    )?;
    Ok(true)
}

pub(crate) fn finish_deferred_detaches(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> crate::Result<()> {
    let copies = tx
        .prepare(
            "SELECT flow_id,package,detach_generation FROM catalog_copies
        WHERE agent_id=?1 AND detach_generation IS NOT NULL ORDER BY flow_id",
        )?
        .query_map([agent], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow, package, generation) in copies {
        detach_copy(tx, &flow, &package, agent, generation, now)?;
    }
    Ok(())
}

pub(crate) fn settle_local_hold(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> crate::Result<()> {
    settle_local_hold_with_catalog(tx, agent, now, schedule, &CatchUpCatalog::default())
}

/// Share release evidence across the owners confirmed in one store write.
#[derive(Default)]
pub(crate) struct CatchUpCatalog(OnceCell<Option<Marker>>);

impl CatchUpCatalog {
    fn allows_replacement(
        &self,
        tx: &Transaction<'_>,
        agent: &str,
        package: &str,
        version: u32,
        generation: i64,
    ) -> crate::Result<bool> {
        if agent_move::restored_use::read(tx, agent)?.is_none() {
            return Ok(true);
        }
        if self.0.get().is_none() {
            let marker = match Marker::load_released(tx) {
                Ok(marker) => marker,
                // Without trustworthy Catalog evidence, a copied mismatch does
                // not justify a replacement, even if the owner is confirmed here.
                Err(CoreError::Corrupt(_)) => None,
                Err(error) => return Err(error),
            };
            let _ = self.0.set(marker);
        }
        Ok(self
            .0
            .get()
            .and_then(Option::as_ref)
            .is_some_and(|marker| marker.replacement_since_release(package, version, generation)))
    }
}

pub(crate) fn settle_local_hold_with_catalog(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
    schedule: &SchedulerConfig,
    catalog: &CatchUpCatalog,
) -> crate::Result<()> {
    finish_deferred_detaches(tx, agent, now)?;
    if identity::for_agent(tx, agent)?.is_some() {
        // The agent was retired while the hold kept its flows as they were.
        identity::end_catalog_flows(tx, agent, now)?;
        return Ok(());
    }
    // A new version below must not turn on a flow that the person keeps off.
    crate::grant_loss::keep_disabled(tx, Some(agent), now)?;
    if home_wait::contains(tx, agent)? {
        return Ok(());
    }
    crate::grant_loss::resume_replaced_versions(tx, None, Some(agent), now)?;
    // Reconcile only serving copies that missed a replacement. A decline
    // clears update_version, so the latest attempt for the target also has
    // to be checked before interpreting a version mismatch as missed work.
    // A copy that waits for the approval of another version than the installed
    // one missed something too. The Catalog can have gone back to the version
    // that the copy runs, and then nothing but this ends the card.
    let flows = tx
        .prepare(
            "SELECT c.flow_id,c.package,i.version,i.generation
         FROM catalog_copies c JOIN checked_catalog_installs i USING(package)
         JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
         WHERE c.agent_id=?1 AND i.installed=1 AND i.revoked_at IS NULL
         AND c.intent='on' AND f.removed=0 AND f.approved_version=c.version AND c.removed_by IS NULL
         AND c.detach_deferred IS NULL AND c.detach_generation IS NULL
         AND (c.update_version<>i.version OR (c.version<>i.version AND c.update_version IS NULL
             AND COALESCE((SELECT a.state FROM catalog_copy_cards a WHERE a.flow_id=c.flow_id
                 AND a.origin='update' AND a.version=i.version AND a.code_hash=i.code_hash
                 AND a.intent_seq=c.intent_seq ORDER BY a.attempt DESC LIMIT 1),'')<>'declined'))
         ORDER BY c.flow_id",
        )?
        .query_map([agent], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get(2)?,
                row.get(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow, package, version, generation) in flows {
        if catalog.allows_replacement(tx, agent, &package, version, generation)? {
            reconcile_copy_version(tx, &flow, now, schedule)?;
        }
    }
    catalog_copy_cards::recover(tx, Some(agent), now)?;
    ask_again_with_catalog(tx, Some(agent), now, catalog)?;
    crate::flow_card_renewal::ask_again(tx, Some(agent), now)?;
    announce_missed_declines(tx, Some(agent), now)
}

fn restore_coverage(disposition: Option<&str>) -> Option<&str> {
    match disposition? {
        // No unrevoked version was installed, so only the attempt's own
        // version is covered.
        "backup_restored" => Some(""),
        mark => mark.strip_prefix("backup_restored:"),
    }
}

fn restore_covers(disposition: Option<&str>, attempt: u32, installed: u32) -> bool {
    restore_coverage(disposition)
        .is_some_and(|version| attempt == installed || version.parse() == Ok(installed))
}

/// Tell Agent Coordination about each first use that the person declined while
/// the agent was archived or moving. The end of a hold does this for its agent.
/// The start does it for every agent without a hold, because an earlier version
/// ended the card without telling. `declined_card_id` shows whether a decline
/// was announced, so each one is announced once.
pub(crate) fn announce_missed_declines(
    tx: &Transaction<'_>,
    only_agent: Option<&str>,
    now: i64,
) -> crate::Result<()> {
    let cards = tx
        .prepare(
            "SELECT a.card_id,a.disposition FROM catalog_copies c
             JOIN catalog_copy_cards a ON a.rowid=(SELECT MAX(n.rowid) FROM catalog_copy_cards n
                 WHERE n.flow_id=c.flow_id AND n.intent_seq=c.intent_seq)
             WHERE (?1 IS NULL OR c.agent_id=?1) AND c.intent='on' AND c.removed_by IS NULL
               AND c.detach_deferred IS NULL AND c.detach_generation IS NULL
               AND a.state='declined' AND a.origin<>'update'
               AND c.declined_card_id IS NOT a.card_id
               AND NOT EXISTS (SELECT 1 FROM flows f WHERE f.flow_id=c.flow_id AND f.package=c.package
                   AND f.owner=c.agent_id AND f.removed=0 AND f.approved_version=c.version)
               AND NOT EXISTS (SELECT 1 FROM agent_move_holds h WHERE h.agent_id=c.agent_id)
               AND NOT EXISTS (SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=c.agent_id)
             ORDER BY c.flow_id",
        )?
        .query_map([only_agent], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (card, disposition) in cards {
        if restore_coverage(disposition.as_deref()).is_none() {
            catalog_copy_cards::announce_first_use_decline(tx, &card, now)?;
        }
    }
    Ok(())
}

/// Ask once more about each copy that is still wanted and whose last card ended
/// without a decision that counts. Either it was cut off, or it expired together
/// with what Claustrum, the vault, had prepared for the flow's keys. While an
/// agent is archived or moving, such a card gets no successor, so this runs when
/// the hold ends, for that agent. The start looks at every agent, because earlier
/// versions left such copies behind. Those wrote `stale` for every answer during
/// a hold, so a person who declined then is asked once more.
pub(crate) fn ask_again(
    tx: &Transaction<'_>,
    only_agent: Option<&str>,
    now: i64,
) -> crate::Result<()> {
    ask_again_with_catalog(tx, only_agent, now, &CatchUpCatalog::default())
}

fn ask_again_with_catalog(
    tx: &Transaction<'_>,
    only_agent: Option<&str>,
    now: i64,
    catalog: &CatchUpCatalog,
) -> crate::Result<()> {
    ask_again_for(tx, only_agent, None, now, catalog).map(drop)
}

fn ask_again_for(
    tx: &Transaction<'_>,
    only_agent: Option<&str>,
    cleared_package: Option<&str>,
    now: i64,
    catalog: &CatchUpCatalog,
) -> crate::Result<bool> {
    // A copy that serves can only wait for an update, any other copy only for
    // its first use. Turning a copy off, detaching it and moving it away change
    // its intent or `intent_seq`, so their superseded cards don't match here.
    // The row id tells the last attempt even if the clock was put back.
    // A superseded card usually has a successor or isn't wanted any more.
    // A hold or the installation of an unchecked Catalog version can end it
    // without a successor. In the latter case the install id proves that the
    // question was reserved on this computer.
    // A refused first use is asked again only for another version, which may not
    // have what it was refused for. If the agent is neither archived nor moving
    // when that version is installed, `replace_first_use` asks at once.
    let scope = if cleared_package.is_some() {
        "c.package=?2"
    } else {
        "(?1 IS NULL OR c.agent_id=?1)"
    };
    let copies = tx
        .prepare(
            &format!("SELECT c.flow_id,c.package,c.agent_id,c.intent_seq,a.origin='update',a.version,a.disposition,a.card_id
             FROM catalog_copies c
              JOIN checked_catalog_installs i ON i.package=c.package AND i.installed=1 AND i.revoked_at IS NULL
             JOIN catalog_copy_cards a ON a.rowid=(SELECT MAX(n.rowid) FROM catalog_copy_cards n
                 WHERE n.flow_id=c.flow_id AND n.intent_seq=c.intent_seq)
             LEFT JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package AND f.owner=c.agent_id
                 AND f.removed=0 AND f.approved_version=c.version
              WHERE {scope} AND c.intent='on' AND c.removed_by IS NULL
               AND c.detach_deferred IS NULL AND c.detach_generation IS NULL
                AND (a.rejected_reason IS NOT ?3 OR (
                     a.disposition IS NOT 'backup_restored'
                     AND COALESCE(a.disposition,'') NOT GLOB 'backup_restored:*'
                     AND EXISTS (SELECT 1 FROM local_install_ids l WHERE l.install_id=a.install_id)))
                AND CASE WHEN ?2 IS NULL THEN
                     a.state IN ('withdrawn','stale')
                     OR (a.state='superseded' AND ?1 IS NOT NULL)
                     OR (a.state='refused' AND a.version<>i.version AND ?1 IS NOT NULL)
                     OR (a.state='expired' AND a.had_statements=1)
                    ELSE a.rejected_reason=?3 AND a.state IN ('superseded','stale')
                    END
               AND CASE WHEN f.flow_id IS NULL THEN a.origin<>'update'
                   ELSE a.origin='update' AND a.version=i.version
                        AND c.update_version=i.version AND c.version<>i.version END
               AND NOT EXISTS (SELECT 1 FROM catalog_installs r WHERE r.package=c.package
                   AND r.version=a.version AND r.revoked_at IS NOT NULL)
              ORDER BY c.flow_id"),
        )?
        .query_map(params![only_agent, cleared_package, catalog_copy_cards::SUPERSEDED_FOR_CHECK], |r| {
            Ok((
                WantedCopy {
                    flow: r.get(0)?,
                    package: r.get(1)?,
                    agent: r.get(2)?,
                    intent_seq: r.get(3)?,
                },
                r.get::<_, bool>(4)?,
                r.get::<_, u32>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, String>(7)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut reserved = false;
    for (copy, update, attempted_version, disposition, card) in copies {
        if copy_unavailable(tx, &copy.agent)? {
            continue;
        }
        let Some(target) = Installed::read(tx, &copy.package)? else {
            continue;
        };
        if !restore_covers(disposition.as_deref(), attempted_version, target.version)
            && (catalog.allows_replacement(
                tx,
                &copy.agent,
                &copy.package,
                target.version,
                target.generation,
            )? || locally_requested(tx, &card, &target)?)
            && card_target(tx, &copy.package, &target)?.askable
            && catalog_copy_cards::owns_flow_id(tx, &copy.flow, &copy.package, &copy.agent)?
        {
            let origin = if update { "update" } else { "replacement" };
            let created = reserve_without_ensure(tx, &copy, &target, origin, now)?;
            reserved |= created;
            if created && !update {
                tx.execute(
                    "UPDATE catalog_copies SET first_use_code=NULL
                     WHERE flow_id=?1 AND first_use_code IS NOT NULL",
                    [&copy.flow],
                )?;
            }
        }
    }
    Ok(reserved)
}

pub(crate) fn catch_up_after_catalog_check(
    tx: &Transaction<'_>,
    package: &str,
    replacement: bool,
    now: i64,
    schedule: &SchedulerConfig,
) -> crate::Result<bool> {
    let mut reserved = false;
    if replacement {
        reserved |= replace_first_use(tx, package, now)?;
        reserved |= replace_approved_copies_for(
            tx,
            package,
            now,
            schedule,
            CopyReconciliation::CatalogConfirmation,
        )?;
    }
    reserved |= ask_again_for(tx, None, Some(package), now, &CatchUpCatalog::default())?;
    agent_move::recheck(tx, None, Some(package), now)?;
    Ok(reserved)
}

/// A local reservation can be interrupted before its request is saved. The
/// install ID is recorded in the same write and does not survive another restore
/// as proof that the request was made here.
fn locally_requested(tx: &Transaction<'_>, card: &str, target: &Installed) -> crate::Result<bool> {
    Ok(tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM catalog_copy_cards JOIN local_install_ids USING(install_id)
             WHERE card_id=?1 AND version=?2 AND code_hash=?3)",
        )?
        .query_row(params![card, target.version, target.hash], |row| row.get(0))?)
}

struct WantedCopy {
    flow: String,
    package: String,
    agent: String,
    intent_seq: i64,
}

fn copy_unavailable(tx: &Transaction<'_>, agent: &str) -> crate::Result<bool> {
    Ok(home_wait::contains(tx, agent)?
        || agent_move::hold(tx, agent)?.is_some()
        || identity::for_agent(tx, agent)?.is_some())
}

/// Reserve a card that no ensure asked for, only for an available owner.
fn reserve_without_ensure(
    tx: &Transaction<'_>,
    copy: &WantedCopy,
    target: &Installed,
    origin: &str,
    now: i64,
) -> crate::Result<bool> {
    if copy_unavailable(tx, &copy.agent)? || serving_denied(tx, &copy.flow, None)? {
        return Ok(false);
    }
    let ensure_generation = tx
        .query_row(
            "SELECT generation FROM catalog_ensure_generations
            WHERE package=?1 AND agent_id=?2 AND operation='ensure' AND ?3<>'update'",
            params![copy.package, copy.agent, origin],
            |r| r.get(0),
        )
        .optional()?;
    catalog_copy_cards::reserve(
        tx,
        catalog_copy_cards::Reservation {
            flow_id: &copy.flow,
            agent: &copy.agent,
            version: target.version,
            hash: &target.hash,
            intent_seq: copy.intent_seq,
            origin,
            ensure_generation,
            now,
        },
    )?;
    Ok(true)
}

struct CardTarget {
    /// The version is a template that needs settings, so it has no copies.
    template: bool,
    /// A card can ask for a copy of the version.
    askable: bool,
}

fn card_target(
    tx: &Transaction<'_>,
    package: &str,
    target: &Installed,
) -> crate::Result<CardTarget> {
    let manifest = Manifest::parse_stored(&target.manifest)
        .map_err(|error| CoreError::Corrupt(error.to_string()))?;
    let template = crate::catalog_templates::has_history(tx, package)?
        && !crate::templates::ensure_template_eligible(&manifest);
    Ok(CardTarget {
        template,
        askable: !target.revoked
            && !template
            && (!manifest.has_provider_secrets() || target.has_connect_ref),
    })
}

/// Retire the local authority without deleting attempt history. Replies to
/// cards already sent can still trigger cleanup but can no longer approve.
pub(crate) fn release_agent_copies(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> crate::Result<()> {
    let copies = tx.prepare(
        "SELECT flow_id,package,version,CASE WHEN serving_had_statements=1 THEN serving_install_id END
         FROM catalog_copies WHERE agent_id=?1 AND removed_by IS NULL ORDER BY flow_id",
    )?.query_map([agent], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?,
            row.get::<_, Option<u32>>(2)?, row.get::<_, Option<String>>(3)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow, package, version, grant) in copies {
        release_copy(tx, &flow, version.zip(grant), now)?;
        clear_copy_use(tx, &flow, &package, agent)?;
    }
    Ok(())
}

/// `grant` is the approved version and the install id its vault statements name.
fn release_copy(
    tx: &Transaction<'_>,
    flow: &str,
    grant: Option<(u32, String)>,
    now: i64,
) -> crate::Result<()> {
    supersede_open(tx, flow, now)?;
    if let Some((version, grant)) = grant {
        crate::secret_revocation::remove_catalog_install(tx, flow, &grant, version, now)?;
    }
    tx.execute(
        "UPDATE catalog_copies SET intent='off',version=NULL,approved_card_id=NULL,serving_install_id=NULL,
         serving_had_statements=0,update_version=NULL,update_code=NULL,first_use_code=NULL,
         declined_card_id=NULL,declined_generation=NULL,approved_via=NULL WHERE flow_id=?1",
        [flow],
    )?;
    Ok(())
}

// A copy that was turned off keeps its approved version, and with it a vault
// grant. A copy whose detach is deferred is ended by that detach.
const OPEN_COPIES: &str = "FROM catalog_copies WHERE agent_id=?1 AND removed_by IS NULL
    AND detach_generation IS NULL AND (intent='on' OR version IS NOT NULL)";

pub(crate) fn has_open_copies(conn: &Connection, agent: &str) -> crate::Result<bool> {
    Ok(conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 {OPEN_COPIES})"),
        [agent],
        |row| row.get(0),
    )?)
}

/// End every copy of an agent that is gone for good. It leaves what turning the
/// copy off leaves, and also gives up its approval, because nobody can turn it
/// on again. Returns the flows that were still there.
pub(crate) fn end_agent_copies(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> crate::Result<Vec<String>> {
    let copies = tx
        .prepare(&format!(
            "SELECT flow_id,package,version,CASE WHEN serving_had_statements=1 THEN serving_install_id END
             {OPEN_COPIES} ORDER BY flow_id"
        ))?
        .query_map([agent], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<u32>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut ended = Vec::new();
    for (flow, package, version, grant) in copies {
        let removed = tx.execute(
            "UPDATE flows SET removed=1,removed_at=?4 WHERE flow_id=?1 AND package=?2 AND owner=?3 AND removed=0",
            params![flow, package, agent, now],
        )? != 0;
        release_copy(tx, &flow, version.zip(grant), now)?;
        // An approval on its way can't serve the copy again.
        tx.execute(
            "UPDATE catalog_copies SET intent_seq=intent_seq+1 WHERE flow_id=?1",
            [&flow],
        )?;
        if removed {
            crate::run_removal::capture(tx, &flow, now)?;
            stop_flow(tx, &flow)?;
            clear_copy_use(tx, &flow, &package, agent)?;
            ended.push(flow.clone());
        }
        enqueue_copy_changed(tx, &flow, CopyState::NotInstalled, now)?;
    }
    Ok(ended)
}

/// Nothing starts another run of a removed flow.
pub(crate) fn stop_flow(tx: &Transaction<'_>, flow: &str) -> crate::Result<()> {
    crate::schedule::table::remove(tx, flow)?;
    tx.execute(
        "UPDATE event_receipts SET state='refused' WHERE flow_id=?1 AND state='backlog'",
        [flow],
    )?;
    Ok(())
}

fn detach_copy(
    tx: &Transaction<'_>,
    flow: &str,
    package: &str,
    agent: &str,
    generation: i64,
    now: i64,
) -> crate::Result<(Vec<String>, bool)> {
    let grant = tx
        .query_row(
            "SELECT version,serving_install_id FROM catalog_copies
        WHERE flow_id=?1 AND serving_had_statements=1",
            [flow],
            |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    let had_flow = mark_detached_flow(tx, flow, package, agent, now)?;
    let runs = if had_flow {
        let runs = crate::run_removal::capture_catalog(tx, flow, now, generation)?;
        clear_detached_flow_work(tx, flow)?;
        runs
    } else {
        Vec::new()
    };
    clear_detached_intent(tx, flow)?;
    supersede_open(tx, flow, now)?;
    if let Some((version, id)) = grant {
        crate::secret_revocation::remove_catalog_install(tx, flow, &id, version, now)?;
    }
    clear_copy_use(tx, flow, package, agent)?;
    enqueue_copy_changed(tx, flow, CopyState::NotInstalled, now)?;
    Ok((runs, had_flow))
}

pub(crate) fn mark_detached_flow(
    tx: &Transaction<'_>,
    flow: &str,
    package: &str,
    agent: &str,
    now: i64,
) -> crate::Result<bool> {
    // An intent can exist without a flow, and its flow id might now belong to
    // an unrelated flow. Only detach rows owned by this copy.
    Ok(tx.execute(
        "UPDATE flows SET removed=1,removed_by='catalog',removed_at=?4,approved_version=NULL
        WHERE flow_id=?1 AND package=?2 AND owner=?3",
        params![flow, package, agent, now],
    )? != 0)
}

pub(crate) fn clear_detached_flow_work(tx: &Transaction<'_>, flow: &str) -> crate::Result<()> {
    stop_flow(tx, flow)?;
    tx.execute("DELETE FROM kv WHERE flow_id=?1", [flow])?;
    Ok(())
}

pub(crate) fn clear_detached_intent(tx: &Transaction<'_>, flow: &str) -> crate::Result<()> {
    tx.execute("UPDATE catalog_copies SET intent='off',intent_seq=intent_seq+1,version=NULL,
         approved_card_id=NULL,approved_via=NULL,serving_install_id=NULL,serving_had_statements=0,kv_epoch=NULL,
        update_version=NULL,update_code=NULL,first_use_code=NULL,declined_card_id=NULL,declined_generation=NULL,
        removed_by='catalog',detach_deferred=NULL,detach_generation=NULL WHERE flow_id=?1", [flow])?;
    Ok(())
}

fn clear_copy_use(
    tx: &Transaction<'_>,
    flow: &str,
    package: &str,
    agent: &str,
) -> crate::Result<()> {
    let has_params: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_copies WHERE flow_id=?1 AND params IS NOT NULL)",
        [flow],
        |r| r.get(0),
    )?;
    // The catalog index counts a package once per agent, even when both a
    // persona copy and a separately instantiated template are still in use.
    if !has_params || !crate::catalog_templates::live_for(tx, package, agent)? {
        catalog_use::append(tx, catalog_use::Change::Clear, flow, package, agent)?;
    }
    Ok(())
}

pub(crate) fn replace_first_use(
    tx: &Transaction<'_>,
    package: &str,
    now: i64,
) -> crate::Result<bool> {
    let Some(target) = Installed::read(tx, package)? else {
        return Ok(false);
    };
    let waiting = home_wait::contains_sql("catalog_copies.agent_id");
    let copies = tx
        .prepare(&format!(
            "UPDATE catalog_copies SET first_use_code=NULL
         WHERE package=?1 AND intent='on'
         AND detach_generation IS NULL AND detach_deferred IS NULL AND removed_by IS NULL
          AND NOT {waiting} AND NOT {denied}
         AND (first_use_code IS NOT NULL OR EXISTS (SELECT 1 FROM catalog_copy_cards a
             WHERE a.flow_id=catalog_copies.flow_id AND a.state='pending' AND a.origin<>'update'
               AND a.version<>?2))
          RETURNING flow_id,agent_id,intent_seq",
            denied = denial::denied!(
                "catalog_copies.serving_install_id",
                "catalog_copies.version"
            ),
        ))?
        .query_map(params![package, target.version], |row| {
            Ok(WantedCopy {
                flow: row.get(0)?,
                package: package.to_owned(),
                agent: row.get(1)?,
                intent_seq: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if copies.is_empty() {
        return Ok(false);
    }
    let CardTarget { template, askable } = card_target(tx, package, &target)?;
    let mut reserved = false;
    for copy in copies {
        supersede_attempts(tx, &copy.flow, now, (!template).then_some(target.version))?;
        reserved |= askable && reserve_without_ensure(tx, &copy, &target, "replacement", now)?;
    }
    Ok(reserved)
}

pub(crate) fn replace_approved_copies(
    tx: &Transaction<'_>,
    package: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> crate::Result<bool> {
    replace_approved_copies_for(tx, package, now, schedule, CopyReconciliation::Ordinary)
}

fn replace_approved_copies_for(
    tx: &Transaction<'_>,
    package: &str,
    now: i64,
    schedule: &SchedulerConfig,
    reason: CopyReconciliation,
) -> crate::Result<bool> {
    let flows = tx
        .prepare(
            "SELECT flow_id FROM catalog_copies WHERE package=?1 AND version IS NOT NULL
             AND intent='on' AND detach_deferred IS NULL AND detach_generation IS NULL ORDER BY flow_id",
        )?
        .query_map([package], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut reserved = false;
    for flow in flows {
        reserved |= reconcile_copy_version_for(tx, &flow, now, schedule, reason)?;
    }
    Ok(reserved)
}

/// Apply a replacement only after any move hold, wait for the owner's location,
/// and deferred detach have been settled.
pub(crate) fn reconcile_copy_version(
    tx: &Transaction<'_>,
    flow: &str,
    now: i64,
    schedule: &SchedulerConfig,
) -> crate::Result<bool> {
    reconcile_copy_version_for(tx, flow, now, schedule, CopyReconciliation::Ordinary)
}

fn reconcile_copy_version_for(
    tx: &Transaction<'_>,
    flow: &str,
    now: i64,
    schedule: &SchedulerConfig,
    reason: CopyReconciliation,
) -> crate::Result<bool> {
    let copy = tx
        .query_row(
            "SELECT c.package,c.agent_id,c.version,c.serving_had_statements,c.intent_seq,c.update_version,
                    c.approved_via IS 'catalog_install'
             FROM catalog_copies c JOIN flows f ON f.flow_id=c.flow_id AND f.package=c.package
               AND f.owner=c.agent_id AND f.approved_version=c.version AND f.removed=0
             WHERE c.flow_id=?1 AND c.intent='on' AND c.removed_by IS NULL
               AND c.detach_deferred IS NULL AND c.detach_generation IS NULL",
            [flow],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, u32>(2)?,
                    r.get::<_, bool>(3)?, r.get::<_, i64>(4)?, r.get::<_, Option<u32>>(5)?, r.get::<_, bool>(6)?)),
        )
        .optional()?;
    let Some((package, agent, version, had_statements, seq, update_version, approved_via_install)) =
        copy
    else {
        return Ok(false);
    };
    if copy_unavailable(tx, &agent)? || serving_denied(tx, flow, None)? {
        return Ok(false);
    }
    let Some(target) = Installed::read(tx, &package)? else {
        return Ok(false);
    };
    if serving_denied(tx, flow, Some(target.version))? {
        return Ok(false);
    }
    let target_manifest = Manifest::parse_stored(&target.manifest)
        .map_err(|error| CoreError::Corrupt(error.to_string()))?;
    let template = crate::catalog_templates::has_history(tx, &package)?
        && !crate::templates::ensure_template_eligible(&target_manifest);
    if !target.revoked
        && !template
        && version != target.version
        && let Some(manifest) =
            catalog_consumer::catalog_install_approval(tx, &package, target.version, &target.hash)?
    {
        if let Some(prepared) = prepare_update(tx, flow, manifest, now)? {
            serve_catalog_install(
                tx,
                flow,
                (&package, &agent),
                prepared,
                now,
                schedule,
                reason,
            )?;
        }
        return Ok(false);
    }
    if !target.revoked && !template && update_version == Some(target.version) {
        return Ok(false);
    }
    if update_version.is_some() {
        let open = tx
            .prepare("SELECT card_id FROM catalog_copy_cards WHERE flow_id=?1 AND origin='update' AND state='pending' ORDER BY version,attempt")?
            .query_map([flow], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for card in open {
            catalog_copy_cards::supersede_catalog_attempt(tx, &card, now)?;
        }
        tx.execute(
            "UPDATE catalog_copies SET update_version=NULL,update_code=NULL WHERE flow_id=?1",
            [flow],
        )?;
    }
    if target.revoked || version == target.version || template {
        return Ok(false);
    }

    use catalog_consumer::StoredGrants;
    let previous = StoredGrants::checked_previous(tx, &package, version)?;
    let next = StoredGrants::load(tx, &package, target.version)?;
    // A copy approved by the catalog install needs a card if that approval
    // cannot cover the target version, even if the grants did not grow. A copy
    // with statements also needs a card: the vault has not confirmed the grant.
    if approved_via_install
        || had_statements
        || previous
            .as_ref()
            .is_none_or(|previous| !next.growth_from(previous).is_empty())
    {
        let last_attempt = tx
            .query_row(
                "SELECT version,disposition FROM catalog_copy_cards
                 WHERE flow_id=?1 AND intent_seq=?2 ORDER BY rowid DESC LIMIT 1",
                params![flow, seq],
                |r| Ok((r.get::<_, u32>(0)?, r.get::<_, Option<String>>(1)?)),
            )
            .optional()?;
        if last_attempt.is_some_and(|(version, disposition)| {
            restore_covers(disposition.as_deref(), version, target.version)
        }) {
            return Ok(false);
        }
        tx.execute(
            "UPDATE catalog_copies SET update_version=?2 WHERE flow_id=?1",
            params![flow, target.version],
        )?;
        catalog_copy_cards::reserve(
            tx,
            catalog_copy_cards::Reservation {
                flow_id: flow,
                agent: &agent,
                version: target.version,
                hash: &target.hash,
                intent_seq: seq,
                origin: "update",
                ensure_generation: None,
                now,
            },
        )?;
        return Ok(true);
    }

    let Some(prepared) = prepare_update(tx, flow, next.manifest, now)? else {
        return Ok(false);
    };
    tx.execute(
        "UPDATE flows SET approved_version=?2 WHERE flow_id=?1",
        params![flow, target.version],
    )?;
    tx.execute(
        "UPDATE catalog_copies SET version=?2,params=?3 WHERE flow_id=?1",
        params![flow, target.version, prepared.params],
    )?;
    tx.execute(
        "INSERT INTO catalog_copy_history (flow_id,seq,version,code_hash,via,card_id,install_id,from_version,
         requested_by,requested_at,decided_at,state) SELECT flow_id,
           (SELECT COALESCE(MAX(seq),0)+1 FROM catalog_copy_history WHERE flow_id=?1),
           version,?2,'no_growth',approved_card_id,serving_install_id,?3,agent_id,?4,?4,'approved'
         FROM catalog_copies WHERE flow_id=?1",
        params![flow, target.hash.as_slice(), version, now],
    )?;
    catalog_copy_cards::arm_copy_schedule(tx, flow, prepared.manifest, now, schedule)?;
    crate::grant_loss::copy_reconciled(tx, flow, now, reason)?;
    enqueue_copy_changed(tx, flow, CopyState::Ensured(target.version), now)?;
    Ok(false)
}

fn prepare_update(
    tx: &Transaction<'_>,
    flow: &str,
    manifest: Manifest,
    now: i64,
) -> crate::Result<Option<catalog_copy_cards::PreparedCopy>> {
    match catalog_copy_cards::prepare_params(tx, flow, manifest, now) {
        Ok(prepared) => Ok(Some(prepared)),
        Err(PackageError::Store(error)) => Err(error),
        // The current approved copy can keep running if a replacement's
        // defaults cannot be resolved on this computer.
        Err(PackageError::Refused { .. }) => Ok(None),
        Err(error) => Err(CoreError::Invalid(format!(
            "cannot bind catalog copy settings: {error:?}"
        ))),
    }
}

fn serve_catalog_install(
    tx: &Transaction<'_>,
    flow: &str,
    (package, agent): (&str, &str),
    prepared: catalog_copy_cards::PreparedCopy,
    now: i64,
    schedule: &SchedulerConfig,
    reason: CopyReconciliation,
) -> crate::Result<()> {
    let serving = tx.query_row(
        "SELECT serving_install_id FROM catalog_copies WHERE flow_id=?1 AND approved_via='catalog_install'",
        [flow], |r| r.get::<_, String>(0),
    ).optional()?;
    let install_id = match serving {
        Some(id) => id,
        None => crate::cards::mint_install_id(tx)?,
    };
    supersede_open(tx, flow, now)?;
    catalog_copy_cards::serve(
        tx,
        ServingCopy {
            flow,
            package,
            agent,
            install_id: &install_id,
            approval: CopyApproval::CatalogInstall,
        },
        prepared,
        now,
        schedule,
        reason,
    )
}

fn serving_denied(conn: &Connection, flow: &str, version: Option<u32>) -> crate::Result<bool> {
    Ok(conn
        .prepare_cached(concat!(
            "SELECT EXISTS(SELECT 1 FROM catalog_copies c WHERE c.flow_id=?1 AND ",
            denial::denied!("c.serving_install_id", "COALESCE(?2,c.version)"),
            ")"
        ))?
        .query_row(params![flow, version], |r| r.get(0))?)
}

fn record_intent(
    tx: &Transaction<'_>,
    id: &str,
    package: &str,
    agent: &str,
    seq: i64,
    now: i64,
) -> crate::Result<()> {
    agent_move::residence::changes::before(tx, agent, now)?;
    tx.execute(
        "INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq) VALUES (?1,?2,?3,'on',?4)
         ON CONFLICT(package,agent_id) DO UPDATE SET intent='on',intent_seq=excluded.intent_seq,
             first_use_code=NULL,declined_card_id=NULL,declined_generation=NULL
         WHERE catalog_copies.intent='off'",
        params![id, package, agent, seq],
    )?;
    Ok(())
}

struct EnsureTarget {
    intent: CopyIntent,
    active: Option<catalog_templates::VersionStatus>,
    pin: Option<catalog_templates::VersionStatus>,
    require_covered: bool,
}

impl EnsureTarget {
    // A restore wait blocks even a cached success. A revoked version must
    // still give its permanent refusal instead of asking the caller to wait.
    fn read(
        tx: &Transaction<'_>,
        package: &str,
        agent: &str,
        options: &CatalogEnsureOptions,
    ) -> EnsureResult<Self> {
        let intent = CopyIntent::read(tx, package, agent)?;
        let active = catalog_templates::version_status(tx, package, None)?;
        let pin = match intent.version {
            Some(version) => catalog_templates::version_status(tx, package, Some(version))?,
            None => None,
        };
        let target = Self {
            intent,
            active,
            pin,
            require_covered: options.require_covered.unwrap_or_default(),
        };
        if active.is_some_and(|row| row.waiting) {
            target.check_revocation(package)?;
            return Err(PackageError::Install(InstallError::CatalogCheckPending));
        }
        Ok(target)
    }

    fn check_revocation(&self, package: &str) -> EnsureResult<()> {
        if self
            .active
            .is_some_and(|row| row.revoked || self.pin.is_some_and(|pin| pin.revoked))
        {
            return Err(self.revoked(package));
        }
        Ok(())
    }

    fn revoked(&self, package: &str) -> PackageError {
        if self.require_covered {
            PackageError::CatalogCopyNotCovered {
                reason: "revoked",
                package: package.to_owned(),
                version: self.active.map(|row| row.version),
            }
        } else {
            refused("version_revoked")
        }
    }
}

fn ensure_copy(
    tx: &Transaction<'_>,
    package: &str,
    agent: &str,
    generation: i64,
    target: EnsureTarget,
    now: i64,
    schedule: &SchedulerConfig,
) -> EnsureResult<Value> {
    let id = instance_id(package, agent);
    let id = id.as_str();
    let active = target.active;
    let require_covered = target.require_covered;
    let not_covered = |reason| PackageError::CatalogCopyNotCovered {
        reason,
        package: package.to_owned(),
        version: active.map(|active| active.version),
    };
    if let Some(reply) = replay(
        tx,
        package,
        agent,
        id,
        generation,
        "ensure",
        target.intent.declined.as_ref(),
    )? {
        if reply["state"] == "ensured"
            && let Some(active) = active
            && let Some(version) = reply["version"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
            && let Some(saved) = catalog_templates::version_status(tx, package, Some(version))?
            && saved.unchecked_history(active)
        {
            target.check_revocation(package)?;
            if saved.revoked {
                return Err(target.revoked(package));
            }
            return Err(PackageError::Install(InstallError::CatalogPinNotInstalled));
        }
        // A flagless ensure may have consumed this generation without serving.
        if require_covered && reply["state"] != "ensured" {
            return Err(refused("generation_conflict"));
        }
        return Ok(reply);
    }
    // A repeat reports the original answer without granting access again.
    // Only a new request reaches this check of the current permissions.
    target.check_revocation(package)?;
    let intent = target.intent;
    let pin = target.pin;
    let installed = Installed::read(tx, package)?;
    if require_covered && installed.is_none() {
        return Err(not_covered("not_installed"));
    }

    let seq = intent.seq + i64::from(!intent.on);
    let active_version = if let Some(version) = intent.version.filter(|_| intent.on) {
        // Turning a copy back on can leave its old approval and values in
        // place while the new first-use card waits. Only a live flow is ensured.
        let live = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND package=?2 AND owner=?3
               AND approved_version=?4 AND removed=0)",
            params![id, package, agent, version],
            |r| r.get::<_, bool>(0),
        )?;
        live.then_some(version)
    } else {
        None
    };
    // The old flow still owns this copy, but its unchecked approval cannot
    // satisfy ensure. Ask about the installed version, using an update attempt.
    let replacing_unchecked = active_version.is_some()
        && pin
            .zip(active)
            .is_some_and(|(pin, active)| pin.unchecked_history(active));
    let denied = serving_denied(tx, id, None)?
        || match &installed {
            Some(target) if active_version.is_none() || replacing_unchecked => {
                serving_denied(tx, id, Some(target.version))?
            }
            _ => false,
        };
    let active_version = active_version.filter(|_| !replacing_unchecked && !denied);
    let target_manifest = installed
        .as_ref()
        .map(|target| {
            Manifest::parse_stored(&target.manifest)
                .map_err(|error| CoreError::Corrupt(error.to_string()))
        })
        .transpose()?;
    // Check install coverage before any copy writes and before template
    // eligibility, which is the last reason a covered install can be refused.
    if require_covered
        && active_version.is_none()
        && let (Some(target), Some(manifest)) = (&installed, &target_manifest)
        && let Some(reason) = catalog_consumer::catalog_install_uncovered_reason(
            tx,
            package,
            target.version,
            manifest,
            &target.op_kinds,
            target.has_connect_refs,
            crate::persona::catalog_install_bound,
        )?
    {
        return Err(not_covered(reason));
    }
    if active_version.is_none()
        && crate::catalog_templates::has_history(tx, package)?
        && !target_manifest
            .as_ref()
            .is_some_and(crate::templates::ensure_template_eligible)
    {
        return Err(if require_covered {
            not_covered("template")
        } else {
            refused("package_has_params")
        });
    }
    if require_covered && denied {
        return Err(refused("version_not_approved"));
    }
    let mut changed = !intent.on;
    let mut reply = match (installed, active_version) {
        (None, _) => {
            record_intent(tx, id, package, agent, seq, now)?;
            enqueue_copy_changed(tx, id, CopyState::NotInstalled, now)?;
            json!({"flow_id":id,"generation":generation,"state":"not_installed"})
        }
        (Some(target), Some(version)) => {
            // An update card can have been reserved before install approval
            // covered copies. Recheck the target before reporting the serving version.
            if target.version != version
                && catalog_consumer::catalog_install_approval(
                    tx,
                    package,
                    target.version,
                    &target.hash,
                )?
                .is_some()
            {
                changed |= reconcile_copy_version(tx, id, now, schedule)?;
            }
            let (version, approved_via_install): (u32, bool) = tx.query_row(
                "SELECT version,approved_via IS 'catalog_install' FROM catalog_copies WHERE flow_id=?1",
                [id], |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            changed |= Some(version) != active_version;
            let mut reply =
                json!({"flow_id":id,"generation":generation,"state":"ensured","version":version});
            if approved_via_install {
                reply["approval"] = json!({"kind":"catalog_install"});
            }
            reply
        }
        (Some(target), None) => {
            let covered = if require_covered {
                target_manifest.clone()
            } else {
                let covered = catalog_consumer::catalog_install_approval(
                    tx,
                    package,
                    target.version,
                    &target.hash,
                )?;
                let covered = covered.filter(|_| !denied);
                if covered.is_none() {
                    let update_code = intent
                        .update_refusal
                        .filter(|(version, _)| {
                            (replacing_unchecked || denied) && *version == target.version
                        })
                        .map(|(_, code)| code);
                    if let Some(code) = update_code.or(intent.first_use_code.filter(|_| intent.on))
                    {
                        return Err(PackageError::CatalogFirstUseRefused(code));
                    }
                    let manifest = target_manifest
                        .as_ref()
                        .expect("an installed target has a manifest");
                    if manifest.has_provider_secrets() && !target.has_connect_ref {
                        return Err(refused("connect_ref_required"));
                    }
                }
                covered
            };
            check_instance_id(tx, id, package, agent)?;
            if denied {
                let manifest = target_manifest.expect("an installed target has a manifest");
                catalog_copy_cards::prepare_params(tx, id, manifest, now)?;
                record_intent(tx, id, package, agent, seq, now)?;
                tx.execute("UPDATE catalog_copies SET removed_by=NULL WHERE flow_id=?1 AND removed_by='catalog'", [id])?;
                let card =
                    reserve_update_for_ensure(tx, id, agent, &target, seq, Some(generation), now)?;
                json!({"flow_id":id,"generation":generation,"state":"pending","card_id":card})
            } else if replacing_unchecked {
                let manifest = covered
                    .as_ref()
                    .or(target_manifest.as_ref())
                    .expect("an installed target has a manifest");
                catalog_copy_cards::prepare_params(tx, id, manifest.clone(), now)?;
                if covered.is_some() {
                    reconcile_copy_version(tx, id, now, schedule)?;
                    let served = CopyIntent::read(tx, package, agent)?.version;
                    if served != Some(target.version) {
                        return Err(CoreError::Corrupt(
                            "Catalog replacement did not serve its covered version".into(),
                        )
                        .into());
                    }
                    changed = true;
                    json!({"flow_id":id,"generation":generation,"state":"ensured","version":target.version,
                        "approval":{"kind":"catalog_install"}})
                } else {
                    let card = reserve_update_for_ensure(tx, id, agent, &target, seq, None, now)?;
                    json!({"flow_id":id,"generation":generation,"state":"pending","card_id":card})
                }
            } else {
                let prepared = covered
                    .map(|manifest| catalog_copy_cards::prepare_params(tx, id, manifest, now))
                    .transpose()?;
                record_intent(tx, id, package, agent, seq, now)?;
                tx.execute("UPDATE catalog_copies SET removed_by=NULL WHERE flow_id=?1 AND removed_by='catalog'", [id])?;
                if let Some(prepared) = prepared {
                    serve_catalog_install(
                        tx,
                        id,
                        (package, agent),
                        prepared,
                        now,
                        schedule,
                        CopyReconciliation::Ordinary,
                    )?;
                    changed = true;
                    json!({"flow_id":id,"generation":generation,"state":"ensured","version":target.version,
                        "approval":{"kind":"catalog_install"}})
                } else {
                    let card = reserve_card(tx, id, agent, &target, seq, generation, now)?;
                    json!({"flow_id":id,"generation":generation,"state":"pending","card_id":card})
                }
            }
        }
    };

    if reply["state"] == "ensured" {
        let values: Option<String> = tx.query_row(
            "SELECT params FROM catalog_copies WHERE flow_id=?1",
            [id],
            |r| r.get(0),
        )?;
        if let Some(values) = values {
            reply["params"] = serde_json::from_str(&values)
                .map_err(|error| CoreError::Corrupt(format!("ensure copy params: {error}")))?;
        }
    }
    let event_seq = tx.query_row(
        "SELECT event_seq FROM catalog_copies WHERE flow_id=?1 AND package=?2 AND agent_id=?3",
        params![id, package, agent],
        |row| row.get::<_, i64>(0),
    )?;
    reply["seq"] = json!(event_seq);
    record(tx, package, agent, generation, "ensure", &reply)?;
    if changed {
        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    }
    Ok(reply)
}

fn reserve_update_for_ensure(
    tx: &Transaction<'_>,
    id: &str,
    agent: &str,
    target: &Installed,
    seq: i64,
    regrant_generation: Option<i64>,
    now: i64,
) -> crate::Result<String> {
    if let Some(card) = catalog_copy_cards::current_update(tx, id)? {
        return Ok(card);
    }
    supersede_open(tx, id, now)?;
    tx.execute(
        "UPDATE catalog_copies SET update_version=?2,update_code=NULL WHERE flow_id=?1",
        params![id, target.version],
    )?;
    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    catalog_copy_cards::reserve(
        tx,
        catalog_copy_cards::Reservation {
            flow_id: id,
            agent,
            version: target.version,
            hash: &target.hash,
            intent_seq: seq,
            origin: "update",
            ensure_generation: regrant_generation,
            now,
        },
    )
}

fn reserve_card(
    tx: &Transaction<'_>,
    id: &str,
    agent: &str,
    target: &Installed,
    seq: i64,
    generation: i64,
    now: i64,
) -> EnsureResult<String> {
    let last = tx
        .query_row(
            "SELECT card_id,state='pending' AND intent_seq=?3 AND origin<>'update'
         FROM catalog_copy_cards WHERE flow_id=?1 AND version=?2 ORDER BY attempt DESC LIMIT 1",
            params![id, target.version, seq],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()?;
    if let Some((card, true)) = last
        && !catalog_copy_cards::retire_denied_attempt(tx, &card, now)?
    {
        tx.execute("UPDATE catalog_copy_cards SET ensure_generation=?2 WHERE card_id=?1 AND origin='ensure' AND ensure_generation IS NULL", params![card, generation])?;
        return Ok(card);
    }
    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    Ok(catalog_copy_cards::reserve(
        tx,
        catalog_copy_cards::Reservation {
            flow_id: id,
            agent,
            version: target.version,
            hash: &target.hash,
            intent_seq: seq,
            origin: "ensure",
            ensure_generation: Some(generation),
            now,
        },
    )?)
}
