//! The `schedules` table and a schedule's lifecycle: approve (create or
//! replace), disable, enable and remove.
//!
//! One row per flow: the approved version whose manifest has a schedule
//! trigger, its spec, whether it is active, the instant intervals count
//! from, the next due time and the last due time that fired. The row keeps
//! no code: a fire runs the flow's approved version at the moment it is
//! admitted. The install path updates schedules in the transactions that
//! approve, disable and enable the flow.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use jiff::{SignedDuration, Timestamp};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::config::SchedulerConfig;
use super::skips::{self, Windows};
use super::spec::{CompiledSchedule, ScheduleSpec, validate};
use super::tick;
use crate::error::{CoreError, Result};

/// An approved flow version whose trigger is a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledFlow {
    pub flow_id: String,
    pub version: u64,
    pub spec: ScheduleSpec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleState {
    Active,
    /// The flow is disabled: the schedule keeps its row but never ticks.
    Disabled,
}

impl ScheduleState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Disabled => "disabled",
        }
    }

    fn parse(s: &str) -> Result<Self> {
        match s {
            "active" => Ok(Self::Active),
            "disabled" => Ok(Self::Disabled),
            other => Err(CoreError::Corrupt(format!("schedule state {other:?}"))),
        }
    }
}

/// A schedule as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRow {
    pub flow_id: String,
    pub version: u64,
    pub(crate) generation: i64,
    pub spec: ScheduleSpec,
    pub state: ScheduleState,
    /// When this version's schedule was created; intervals count from it.
    pub anchor: Timestamp,
    /// The next due time; `None` when the pattern never matches again.
    pub next_due: Option<Timestamp>,
    /// The newest due time that produced a fire, across versions.
    pub last_fired_due: Option<Timestamp>,
}

impl ScheduleRow {
    /// The stored spec, compiled. It was validated when it was approved, so
    /// a failure here means the store holds something this build did not
    /// write.
    pub fn compiled(&self) -> Result<CompiledSchedule> {
        type Cache = std::collections::VecDeque<(ScheduleSpec, CompiledSchedule)>;
        static CACHE: std::sync::OnceLock<std::sync::Mutex<Cache>> = std::sync::OnceLock::new();
        let mut cache = CACHE
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some((_, compiled)) = cache.iter().find(|(spec, _)| spec == &self.spec) {
            return Ok(compiled.clone());
        }
        let compiled = validate(&self.spec)
            .map_err(|e| CoreError::Corrupt(format!("schedule of {}: {e}", self.flow_id)))?;
        // A compiled spec depends only on the spec itself: the validation
        // rules and the bundled timezone database never change while the
        // process runs, so the cache is keyed by the exact spec and never
        // needs invalidating. Only valid specs are cached, so a bad one stays
        // an error every time. The cache is one static for the whole process,
        // shared by every flow and store, so its size is a fixed number of
        // specs (oldest dropped first) rather than one entry per flow: memory
        // stays bounded however many flows there are or however often their
        // schedules change.
        const MAX_COMPILED_SPECS: usize = 128;
        if cache.len() == MAX_COMPILED_SPECS {
            cache.pop_front();
        }
        cache.push_back((self.spec.clone(), compiled.clone()));
        Ok(compiled)
    }
}

thread_local! {
    /// The count of the store that this thread is writing to.
    static STARTS: RefCell<Option<Arc<AtomicU64>>> = const { RefCell::new(None) };
}

/// How many schedules were started in one store since it was opened. A schedule
/// can start without a write to its flow, and SQLite's update hook is silent for
/// a `WITHOUT ROWID` table like this one, so whoever keeps something that
/// depends on which schedules run compares this number.
#[derive(Default)]
pub(crate) struct Starts(Arc<AtomicU64>);

impl Starts {
    pub(crate) fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Counts here the schedules that this thread starts until the returned
    /// value is dropped. The functions of this module get only a transaction,
    /// which doesn't say which store it belongs to.
    pub(crate) fn during_write(&self) -> CountingStarts {
        CountingStarts(STARTS.replace(Some(self.0.clone())))
    }
}

/// Holds what [`Starts::during_write`] replaced.
pub(crate) struct CountingStarts(Option<Arc<AtomicU64>>);

impl Drop for CountingStarts {
    fn drop(&mut self) {
        STARTS.set(self.0.take());
    }
}

fn note_start() {
    STARTS.with_borrow(|starts| {
        if let Some(starts) = starts {
            starts.fetch_add(1, Ordering::Relaxed);
        }
    });
}

/// What an approval did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Approval {
    /// The flow had no schedule; it has one now.
    Created,
    /// An older version's schedule was replaced.
    Replaced { previous_version: u64 },
    /// The same version with the same code was approved again; nothing
    /// changed.
    Unchanged,
}

pub(crate) fn to_ms(t: Timestamp) -> i64 {
    t.as_millisecond()
}

pub(crate) fn from_ms(ms: i64, what: &str) -> Result<Timestamp> {
    Timestamp::from_millisecond(ms).map_err(|e| CoreError::Corrupt(format!("{what} {ms}: {e}")))
}

pub(super) fn version_sql(version: u64) -> Result<i64> {
    i64::try_from(version).map_err(|_| CoreError::Invalid(format!("version {version} too large")))
}

fn next_generation(flow_id: &str, prior: i64) -> Result<i64> {
    prior
        .checked_add(1)
        .ok_or_else(|| CoreError::Corrupt(format!("schedule generation overflow for {flow_id}")))
}

/// The instant a new schedule counts from: the approval, to the whole
/// second, so interval due times read cleanly in trigger ids.
fn anchor_at(now: Timestamp) -> Result<Timestamp> {
    let secs = now.as_second();
    // A timestamp before 1970 with a fractional second floors downwards.
    let secs = if now.subsec_nanosecond() < 0 {
        secs - 1
    } else {
        secs
    };
    Timestamp::from_second(secs).map_err(|e| CoreError::Invalid(format!("anchor {now}: {e}")))
}

pub(super) fn due_error(flow_id: &str, e: super::due::DueError) -> CoreError {
    CoreError::Corrupt(format!("schedule of {flow_id}: {e}"))
}

const COLUMNS: &str =
    "flow_id, version, spec, state, anchor_ms, next_due_ms, last_fired_ms, generation";

fn decode_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<ScheduleRow>> {
    let flow_id: String = row.get(0)?;
    let version: i64 = row.get(1)?;
    let spec: String = row.get(2)?;
    let state: String = row.get(3)?;
    let anchor: i64 = row.get(4)?;
    let next_due: Option<i64> = row.get(5)?;
    let last_fired: Option<i64> = row.get(6)?;
    let generation = row.get(7)?;
    Ok((|| {
        Ok(ScheduleRow {
            version: u64::try_from(version)
                .map_err(|_| CoreError::Corrupt(format!("schedule version {version}")))?,
            generation,
            spec: serde_json::from_str(&spec)
                .map_err(|e| CoreError::Corrupt(format!("schedule spec of {flow_id}: {e}")))?,
            flow_id,
            state: ScheduleState::parse(&state)?,
            anchor: from_ms(anchor, "schedule anchor")?,
            next_due: next_due
                .map(|ms| from_ms(ms, "next due time"))
                .transpose()?,
            last_fired_due: last_fired
                .map(|ms| from_ms(ms, "last fired due time"))
                .transpose()?,
        })
    })())
}

pub fn load(c: &Connection, flow_id: &str) -> Result<Option<ScheduleRow>> {
    c.query_row(
        &format!("SELECT {COLUMNS} FROM schedules WHERE flow_id=?1"),
        [flow_id],
        decode_row,
    )
    .optional()
    .map_err(|error| match error {
        rusqlite::Error::FromSqlConversionFailure(..)
        | rusqlite::Error::IntegralValueOutOfRange(..)
        | rusqlite::Error::InvalidColumnType(..) => {
            CoreError::Corrupt(format!("schedule of {flow_id}: {error}"))
        }
        other => other.into(),
    })?
    .transpose()
}

/// Every flow with a schedule, in flow id order, in one query.
pub fn list(c: &Connection) -> Result<Vec<ScheduleRow>> {
    let mut stmt = c.prepare(&format!("SELECT {COLUMNS} FROM schedules ORDER BY flow_id"))?;
    let rows = stmt
        .query_map([], decode_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter().collect()
}

/// Records an approved flow version with a schedule trigger.
///
/// - No schedule yet: one is created, anchored at `now`, first due after
///   `now`.
/// - An older version's schedule: due times of the old version that have
///   already passed are planned first (they fell due while it was the
///   approved one, so they are owed). Like every fire, they run the version
///   approved when they are admitted, which is the new one. Then the new
///   version takes over, anchored at `now` and first due after `now`: the
///   new pattern's due times between the old schedule's last fire and the
///   approval never fire, because the new version was not approved at
///   those times. The schedule's state (active or disabled) is kept.
/// - The same version again: nothing changes, so a retried approval is
///   harmless (installs refuse the same version with other code). An older
///   version is refused.
pub fn approve(
    tx: &Transaction,
    flow: &ScheduledFlow,
    now: Timestamp,
    config: &SchedulerConfig,
) -> Result<Approval> {
    approve_inner(tx, flow, now, config, ApprovalMode::Install)
}

/// Starts a restored flow at its new boundary. A one-shot due at the boundary
/// belongs to the stopped period, like one due before it.
pub(crate) fn approve_restored(
    tx: &Transaction,
    flow: &ScheduledFlow,
    boundary: Timestamp,
    config: &SchedulerConfig,
) -> Result<Approval> {
    approve_inner(tx, flow, boundary, config, ApprovalMode::Restore)
}

/// Like `approve`, but a package instance may move to a lower version: core
/// orders instance changes by its own per-instance generation number, and a
/// persona can legitimately pin an older package version.
pub(crate) fn approve_instance(
    tx: &Transaction,
    flow: &ScheduledFlow,
    now: Timestamp,
    config: &SchedulerConfig,
) -> Result<Approval> {
    approve_inner(tx, flow, now, config, ApprovalMode::Instance)
}

/// Like `approve_instance`, but the spec may differ although the version is the
/// same: the copy got other values for its settings. It then counts from `now`,
/// as after a replacement by another version. A disabled schedule stays
/// disabled.
pub(crate) fn rebind_instance(
    tx: &Transaction,
    flow: &ScheduledFlow,
    now: Timestamp,
    config: &SchedulerConfig,
) -> Result<Approval> {
    approve_inner(tx, flow, now, config, ApprovalMode::Rebind)
}

struct ApprovalSchedule<'a> {
    flow_id: &'a str,
    compiled: CompiledSchedule,
    version: i64,
    spec: String,
    anchor: Timestamp,
}

impl<'a> ApprovalSchedule<'a> {
    fn new(flow: &'a ScheduledFlow, now: Timestamp) -> Result<Self> {
        let compiled = validate(&flow.spec)
            .map_err(|e| CoreError::Invalid(format!("{}: {e}", flow.flow_id)))?;
        let version = version_sql(flow.version)?;
        let spec = serde_json::to_string(&flow.spec)
            .map_err(|e| CoreError::Invalid(format!("schedule spec: {e}")))?;
        Ok(Self {
            flow_id: &flow.flow_id,
            compiled,
            version,
            spec,
            anchor: anchor_at(now)?,
        })
    }

    fn next_due_after(&self, after: Timestamp) -> Result<Option<i64>> {
        if let super::When::At { at } = &self.compiled.when
            && *at == after
        {
            return Ok(Some(to_ms(*at)));
        }
        Ok(self
            .compiled
            .next_due_after(self.anchor, after)
            .map_err(|e| due_error(self.flow_id, e))?
            .map(to_ms))
    }
}

/// A preview must be schedulable, but only real approvals store the schedule.
pub(crate) fn check_new_approval(flow: &ScheduledFlow, now: Timestamp) -> Result<()> {
    ApprovalSchedule::new(flow, now)?.next_due_after(now)?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ApprovalMode {
    Install,
    Restore,
    Instance,
    Rebind,
}

fn approve_inner(
    tx: &Transaction,
    flow: &ScheduledFlow,
    now: Timestamp,
    config: &SchedulerConfig,
    mode: ApprovalMode,
) -> Result<Approval> {
    let schedule = ApprovalSchedule::new(flow, now)?;

    let Some(old) = load(tx, &flow.flow_id)? else {
        let next_due = if mode != ApprovalMode::Restore {
            schedule.next_due_after(now)?
        } else {
            schedule
                .compiled
                .next_due_after(schedule.anchor, now)
                .map_err(|e| due_error(&flow.flow_id, e))?
                .map(to_ms)
        };
        // A flow may have queued fires but no schedule when Undo is applied.
        // Apply its records before a new schedule can be mistaken for old debt.
        let prior = tx.query_row(
            "SELECT COALESCE(MAX(COALESCE(generation, 1)), 0) FROM schedule_fires WHERE flow_id=?1",
            [&flow.flow_id],
            |r| r.get(0),
        )?;
        let generation = next_generation(&flow.flow_id, prior)?;
        skips::retire_for_replacement(tx, &flow.flow_id, prior)?;
        tx.execute(
            "INSERT INTO schedules (flow_id, version, spec, state, anchor_ms, next_due_ms, \
             last_fired_ms, updated_at, generation) VALUES (?1, ?2, ?3, 'active', ?4, ?5, NULL, ?6, ?7)",
            params![
                flow.flow_id,
                schedule.version,
                schedule.spec,
                to_ms(schedule.anchor),
                next_due,
                to_ms(now),
                generation
            ],
        )?;
        note_start();
        return Ok(Approval::Created);
    };

    if matches!(mode, ApprovalMode::Install | ApprovalMode::Restore) && flow.version < old.version {
        return Err(CoreError::Invalid(format!(
            "{}: version {} is older than the approved version {}",
            flow.flow_id, flow.version, old.version
        )));
    }
    if flow.version == old.version {
        if old.spec == flow.spec {
            return Ok(Approval::Unchanged);
        }
        if mode != ApprovalMode::Rebind {
            return Err(CoreError::Invalid(format!(
                "{}: version {} already has a different schedule",
                flow.flow_id, flow.version
            )));
        }
    }

    // Plan the old version's due times that have already passed before its
    // schedule is replaced: they fell due while it was the approved version,
    // so they are owed. They run whatever version is approved when they are
    // admitted.
    if old.state == ScheduleState::Active {
        tick::plan_flow(tx, &flow.flow_id, now, config)?;
    }
    let generation = next_generation(&flow.flow_id, old.generation)?;
    skips::retire_for_replacement(tx, &flow.flow_id, old.generation)?;
    // The new version counts from its own approval. Its pattern's due times
    // between the old version's last fire and now were never its to fire,
    // so the swap itself creates no missed time.
    let counted_from = now;
    let next_due = schedule.next_due_after(counted_from)?;
    tx.execute(
        "UPDATE schedules SET version = ?2, spec = ?3, anchor_ms = ?4, next_due_ms = ?5, \
         updated_at = ?6, generation = ?7 WHERE flow_id = ?1",
        params![
            flow.flow_id,
            schedule.version,
            schedule.spec,
            to_ms(schedule.anchor),
            next_due,
            to_ms(now),
            generation
        ],
    )?;
    Ok(Approval::Replaced {
        previous_version: old.version,
    })
}

/// Stops a flow's schedule and deletes planned but unadmitted fires without
/// individual `schedule_dropped` records: the disable explains the discarded
/// work. Disabled schedules do not tick. Returns whether the flow had a schedule.
pub fn disable(tx: &Transaction, flow_id: &str, now: Timestamp) -> Result<bool> {
    disable_at_ms(tx, flow_id, to_ms(now))
}

/// Stops a schedule with the exact millisecond time supplied by the caller.
pub(crate) fn disable_at_ms(tx: &Transaction, flow_id: &str, now_ms: i64) -> Result<bool> {
    let changed = tx.execute(
        "UPDATE schedules SET state = 'disabled', updated_at = ?2 WHERE flow_id = ?1",
        params![flow_id, now_ms],
    )?;
    tx.execute("DELETE FROM schedule_fires WHERE flow_id = ?1", [flow_id])?;
    Ok(changed > 0)
}

/// Starts a disabled schedule again at its first due time after `now`, without
/// catching up. An interval keeps its original anchor. Only an authorized
/// manual Resume can also use [`resume_reminder`]. Returns whether the flow
/// had a schedule.
pub fn enable(tx: &Transaction, flow_id: &str, now: Timestamp) -> Result<bool> {
    let Some(row) = load(tx, flow_id)? else {
        return Ok(false);
    };
    if row.state == ScheduleState::Active {
        return Ok(true);
    }
    let compiled = row.compiled()?;
    let next_due = compiled
        .next_due_after(row.anchor, now)
        .map_err(|e| due_error(flow_id, e))?;
    let next_due = Windows::load(tx, &row)?
        .first_allowed(&row, &compiled, row.anchor, next_due)?
        .map(to_ms);
    tx.execute(
        "UPDATE schedules SET state = ?2, next_due_ms = ?3, updated_at = ?4 WHERE flow_id = ?1",
        params![
            flow_id,
            ScheduleState::Active.as_str(),
            next_due,
            to_ms(now)
        ],
    )?;
    note_start();
    Ok(true)
}

/// Restores an unfired reminder's original due time after an authorized manual
/// Resume changed the flow to enabled. An elapsed due time is ready for the
/// next tick; planning and admission still use the ordinary scheduler path.
pub(crate) fn resume_reminder(tx: &Transaction, flow_id: &str, now: Timestamp) -> Result<()> {
    let Some(row) = load(tx, flow_id)? else {
        return Ok(());
    };
    if row.state != ScheduleState::Active || row.spec.at.is_none() {
        return Ok(());
    }
    let live_reminder: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows f JOIN template_instances t USING(flow_id)
         WHERE f.flow_id=?1 AND f.package IN ('remind-at','cortexkit--flow-remind-at')
           AND f.state='enabled' AND f.removed=0 AND t.expires_at>?2 AND t.expiry_notified=0)",
        params![flow_id, to_ms(now)],
        |r| r.get(0),
    )?;
    if !live_reminder
        || !crate::serving_install::current(tx, flow_id)?
            .is_some_and(|install| !install.revoked && u64::from(install.version) == row.version)
    {
        return Ok(());
    }
    let super::When::At { at } = row.compiled()?.when else {
        return Ok(());
    };
    // Planning alone sets last_fired_ms, even if a subsequent pause deleted the
    // queued fire. Only an admission (including a failed run) or its tombstone
    // means this due time was consumed.
    let trigger = tick::fire_trigger_id(at);
    let consumed: bool = skips::suppresses(tx, &row, at)?
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2)
             OR EXISTS(SELECT 1 FROM tombstones WHERE kind='trigger' AND key=?3)",
            params![
                flow_id,
                trigger,
                crate::admission::trigger_key(flow_id, &trigger)
            ],
            |r| r.get(0),
        )?;
    let next_due = (!consumed).then_some(at);
    if next_due != row.next_due {
        tx.execute(
            "UPDATE schedules SET next_due_ms=?2, updated_at=?3 WHERE flow_id=?1",
            params![flow_id, next_due.map(to_ms), to_ms(now)],
        )?;
    }
    if !consumed {
        crate::template_events::enqueue_after_resume(tx, flow_id, to_ms(now))?;
    }
    Ok(())
}

/// Chooses an active schedule's next due time again, as the first after `now`,
/// because the clock was put back since it was last written. A due time that
/// already fired can come up again, but its trigger id admits no second run. An
/// interval counted from a time still to come counts from `now` instead.
pub(crate) fn resume_from(tx: &Transaction, flow_id: &str, now: Timestamp) -> Result<()> {
    let Some(row) = load(tx, flow_id)? else {
        return Ok(());
    };
    let windows = Windows::load(tx, &row)?;
    let after = windows.repair_from(now)?;
    let (anchor, next_due) = if windows.preserves_debt(row.next_due) {
        (row.anchor, row.next_due)
    } else {
        let mut anchor = row.anchor;
        if anchor > now && after == now {
            let proposed = anchor_at(now)?;
            if skips::preserves_legacy_debt(tx, &row, proposed)? {
                anchor = proposed;
            }
        }
        let compiled = row.compiled()?;
        let next_due = compiled
            .next_due_after(anchor, after)
            .map_err(|e| due_error(flow_id, e))?;
        (
            anchor,
            windows.first_allowed(&row, &compiled, anchor, next_due)?,
        )
    };
    tx.execute(
        "UPDATE schedules SET anchor_ms = ?2, next_due_ms = ?3, updated_at = ?4 WHERE flow_id = ?1",
        params![flow_id, to_ms(anchor), next_due.map(to_ms), to_ms(now)],
    )?;
    if next_due != row.next_due {
        crate::template_events::enqueue_rescheduled(tx, flow_id, to_ms(now))?;
    }
    tracing::warn!(
        flow_id,
        next_due = next_due.map(|due| due.to_string()),
        "the computer's clock was put back; the schedule goes on from the time it shows now"
    );
    Ok(())
}

/// The key in `meta` for the release of the time zone rules that the next due
/// times of the active schedules were worked out with.
const ZONE_DATA: &str = "schedule_zone_data";

/// Two due times this close, of which only the second is one by the present
/// rules, stand for the same time of day: a rule moves the time by an hour, or
/// at most by a few.
const MOVED_BY_A_RULE: SignedDuration = SignedDuration::from_hours(3);

/// Works out the next due time of every active cron schedule again if it was
/// worked out with another `release` of the time zone rules. The rules are part
/// of this program, so they can only change between two starts. A due time that
/// has passed stays as it is: the next tick fires it. So does the schedule of an
/// agent that is being moved or is archived, because its rows must not change.
/// One more fire may then come by the old rules. Returns how many moved.
pub(crate) fn follow_zone_data(
    store: &crate::Store,
    release: &str,
    now: Timestamp,
) -> Result<usize> {
    let known: Option<String> = store.read(|c| {
        Ok(
            c.query_row("SELECT value FROM meta WHERE key=?1", [ZONE_DATA], |r| {
                r.get(0)
            })
            .optional()?,
        )
    })?;
    if known.as_deref() == Some(release) {
        return Ok(0);
    }
    store.write(|tx| {
        let ahead = tx
            .prepare(&format!(
                "SELECT flow_id, updated_at FROM schedules \
                 WHERE state = 'active' AND next_due_ms > ?1 AND {} ORDER BY flow_id",
                crate::agent_move::not_held("schedules.flow_id")
            ))?
            .query_map([to_ms(now)], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut moved = 0;
        for (flow_id, updated_at) in ahead {
            match follow_rules(tx, &flow_id, updated_at, now) {
                Ok(changed) => moved += usize::from(changed),
                // The next tick finds the same fault and switches the schedule
                // off. It must not keep the program from starting.
                Err(error @ (CoreError::Corrupt(_) | CoreError::Invalid(_))) => {
                    tracing::warn!(flow_id, %error, "a schedule could not follow the new time zone rules");
                }
                Err(error) => return Err(error),
            }
        }
        tx.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2) \
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            [ZONE_DATA, release],
        )?;
        Ok(moved)
    })
}

/// Moves one schedule's next due time to where the present rules put it.
/// Returns whether it moved.
fn follow_rules(tx: &Transaction, flow_id: &str, updated_at: i64, now: Timestamp) -> Result<bool> {
    let Some(row) = load(tx, flow_id)? else {
        return Ok(false);
    };
    let compiled = row.compiled()?;
    if !matches!(compiled.when, super::When::Cron { .. }) {
        return Ok(false);
    }
    let next_after = |after: Timestamp| {
        compiled
            .next_due_after(row.anchor, after)
            .map_err(|e| due_error(flow_id, e))
    };
    // The stored due time was the first one after the schedule was last
    // written. Counted from there, a due time that the new rules put before
    // `now` isn't lost: it becomes the next one, and the next tick fires it.
    let written = from_ms(updated_at.min(to_ms(now)), "schedule written")?;
    let windows = Windows::load(tx, &row)?;
    if windows.preserves_debt(row.next_due) {
        return Ok(false);
    }
    let mut next = next_after(windows.repair_from(written)?)?;
    // By the old rules this version may have fired a little early what the new
    // ones put later on the same day.
    if let (Some(fired), Some(again)) = (row.last_fired_due, next)
        && fired >= row.anchor
        && again.duration_since(fired) <= MOVED_BY_A_RULE
        && next_after(from_ms(to_ms(fired) - 1, "fired due time")?)? != Some(fired)
    {
        next = next_after(again)?;
    }
    let next = windows.first_allowed(&row, &compiled, row.anchor, next)?;
    if next == row.next_due {
        return Ok(false);
    }
    // `updated_at` stays, because the due time still counts from there.
    tx.execute(
        "UPDATE schedules SET next_due_ms = ?2 WHERE flow_id = ?1",
        params![flow_id, next.map(to_ms)],
    )?;
    crate::template_events::enqueue_rescheduled(tx, flow_id, to_ms(now))?;
    Ok(true)
}

/// Deletes a flow's schedule and any fires planned but not yet admitted.
/// Used when a flow is removed, or when a newer approved version has no
/// schedule trigger. Returns whether the flow had a schedule.
pub fn remove(tx: &Transaction, flow_id: &str) -> Result<bool> {
    tx.execute("DELETE FROM schedule_fires WHERE flow_id = ?1", [flow_id])?;
    let removed = tx.execute("DELETE FROM schedules WHERE flow_id = ?1", [flow_id])?;
    skips::retire(tx, flow_id)?;
    Ok(removed > 0)
}
