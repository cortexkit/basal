//! The time basal's own limits are measured on: rate windows, rolling
//! dollar caps and run deadlines.
//!
//! It is separate from the clock a script reads (`Date.now()`, which comes
//! from the host and is journaled): these decisions are the runtime's, and
//! tests drive them by setting the time rather than by waiting for it.

use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use crate::store::system_now_ms;
use std::cell::Cell;

thread_local! {
    // A transaction samples its store's clock once. Keeping the scope on the
    // calling thread also lets low-level state transitions share that sample
    // without giving a second store or another thread the wrong clock.
    static WRITE_TIME: Cell<Option<i64>> = const { Cell::new(None) };
}

pub(crate) fn write_time() -> Option<i64> {
    WRITE_TIME.with(Cell::get)
}

pub(crate) struct WriteTime(Option<i64>);

impl WriteTime {
    pub(crate) fn enter(now: i64) -> Self {
        Self(WRITE_TIME.with(|time| time.replace(Some(now))))
    }
}

impl Drop for WriteTime {
    fn drop(&mut self) {
        WRITE_TIME.with(|time| time.set(self.0));
    }
}

/// How far ahead of the present a stored time must lie to show that the clock
/// was put back since it was stored. A little ahead is normal while nobody
/// touches the clock: a caller reads the time first and may then wait for the
/// store while someone else writes to it with a later time.
pub(crate) const PUT_BACK_MS: i64 = 60_000;

/// Whether the clock was put back since `stored` was the present.
pub(crate) fn put_back_since(stored: i64, now: i64) -> bool {
    stored > now.saturating_add(PUT_BACK_MS)
}

/// How far the time of day must move beyond the time the computer was awake
/// before the difference counts as sleep. Smaller differences come from the
/// ordinary correction of the clock.
const SLEPT_MS: u64 = 60_000;

/// A deadline that was set while [`Clock::slept_ms`] read `from`, moved by what
/// the computer has slept since. The computer's sleep isn't a run's time.
///
/// A clock that was put back moves the deadline back with it: the time that
/// was left stays the same. A clock that somebody puts ahead can't be told
/// from sleep, so it moves the deadline ahead.
pub(crate) fn past_sleep(deadline: i64, from: i64, slept: i64) -> i64 {
    let slept = slept.saturating_sub(from);
    if slept.unsigned_abs() < SLEPT_MS {
        deadline
    } else {
        deadline.saturating_add(slept)
    }
}

/// Milliseconds this process has been able to run since the first call, without
/// the time the computer slept.
#[cfg(not(windows))]
fn awake_ms() -> i64 {
    // `Instant` stands still while a Mac or a Linux computer sleeps.
    static FIRST: OnceLock<std::time::Instant> = OnceLock::new();
    let awake = FIRST.get_or_init(std::time::Instant::now).elapsed();
    i64::try_from(awake.as_millis()).unwrap_or(i64::MAX)
}

/// Milliseconds the computer was awake since it started. `Instant` goes on
/// during sleep on Windows, and this counter doesn't.
#[cfg(windows)]
fn awake_ms() -> i64 {
    use windows_sys::Win32::System::WindowsProgramming::QueryUnbiasedInterruptTime;
    let mut ticks = 0_u64;
    // It fails only for a null pointer.
    // SAFETY: the pointer is valid for this call, which writes one u64.
    unsafe { QueryUnbiasedInterruptTime(&mut ticks) };
    // A tick is 100 nanoseconds.
    i64::try_from(ticks / 10_000).unwrap_or(i64::MAX)
}

fn system_slept_ms() -> i64 {
    static START: OnceLock<i64> = OnceLock::new();
    let apart = system_now_ms().saturating_sub(awake_ms());
    apart.saturating_sub(*START.get_or_init(|| apart))
}

/// Whether a wait that ends at `at` is over, given the longest wait that can
/// have set it. An end further ahead was set before the clock was put back and
/// says nothing any more: without this, a wait of seconds would last as long
/// as the clock was put back.
pub fn timer_due(at: i64, now: i64, longest: Duration) -> bool {
    now >= at || at > set_before_put_back(now, longest)
}

/// The same for a query over stored ends of waits: one that lies beyond this
/// was set before the clock was put back.
pub(crate) fn set_before_put_back(now: i64, longest: Duration) -> i64 {
    let longest = i64::try_from(longest.as_millis()).unwrap_or(i64::MAX);
    now.saturating_add(longest).saturating_add(PUT_BACK_MS)
}

/// Called after a manual clock moves.
pub type Watcher = Arc<dyn Fn() + Send + Sync>;

/// Wall time in milliseconds since the Unix epoch, or a manual time a test
/// sets. Cloning shares the same manual time.
#[derive(Debug, Clone, Default)]
pub struct Clock {
    manual: Option<Arc<Manual>>,
}

struct Manual {
    now: AtomicI64,
    /// The part of `now` that passed in sleep.
    slept: AtomicI64,
    /// Weak so that a sleeper which has finished is dropped from the list
    /// instead of being kept alive by the clock.
    watchers: Mutex<Vec<Weak<dyn Fn() + Send + Sync>>>,
}

impl fmt::Debug for Manual {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Manual")
            .field(&self.now.load(Ordering::SeqCst))
            .finish()
    }
}

impl Manual {
    fn moved(&self) {
        // Call the watchers outside the lock, so a watcher may itself read
        // the clock or register another watcher.
        let live: Vec<Watcher> = {
            let mut watchers = self.watchers.lock().unwrap_or_else(|p| p.into_inner());
            watchers.retain(|w| w.strong_count() > 0);
            watchers.iter().filter_map(Weak::upgrade).collect()
        };
        for watcher in live {
            watcher();
        }
    }
}

impl Clock {
    /// The system's wall clock.
    pub fn system() -> Self {
        Self { manual: None }
    }

    /// A clock that reads `start_ms` until it is moved.
    pub fn manual(start_ms: i64) -> Self {
        Self {
            manual: Some(Arc::new(Manual {
                now: AtomicI64::new(start_ms),
                slept: AtomicI64::new(0),
                watchers: Mutex::new(Vec::new()),
            })),
        }
    }

    pub fn now_ms(&self) -> i64 {
        match &self.manual {
            Some(t) => t.now.load(Ordering::SeqCst),
            None => system_now_ms(),
        }
    }

    /// How long the computer has slept since the program started: how much
    /// further the time of day has moved than the time the computer was awake.
    /// It is worked out from both clocks at each call, so no sleep is missed
    /// between two calls. A clock put ahead counts as sleep, and one put back
    /// lowers the value, even below zero. Only `past_sleep` judges by it.
    pub fn slept_ms(&self) -> i64 {
        match &self.manual {
            Some(t) => t.slept.load(Ordering::SeqCst),
            None => system_slept_ms(),
        }
    }

    /// Moves a manual clock as the computer's sleep does, or with a negative
    /// value as putting the clock back does: only the time of day moves. A
    /// system clock ignores it.
    pub fn sleep(&self, ms: i64) {
        if let Some(t) = &self.manual {
            t.slept.fetch_add(ms, Ordering::SeqCst);
        }
        self.advance(ms);
    }

    /// Sets a manual clock. A system clock ignores it.
    pub fn set(&self, ms: i64) {
        if let Some(t) = &self.manual {
            t.now.store(ms, Ordering::SeqCst);
            t.moved();
        }
    }

    /// Moves a manual clock forward. A system clock ignores it.
    pub fn advance(&self, ms: i64) {
        if let Some(t) = &self.manual {
            t.now.fetch_add(ms, Ordering::SeqCst);
            t.moved();
        }
    }

    /// Sets a manual clock without calling its watchers. A computer that wakes
    /// up shows a later time too, and nothing tells a sleeping thread of it.
    #[cfg(test)]
    pub(crate) fn set_unnoticed(&self, ms: i64) {
        if let Some(t) = &self.manual {
            t.now.store(ms, Ordering::SeqCst);
        }
    }

    /// Calls `watcher` after every later move of a manual clock, until the
    /// caller drops its last reference to `watcher`. A thread that sleeps
    /// until a deadline measured on this clock uses it to wake when a test
    /// moves the time, since a manual clock does not move with real time.
    /// A system clock is never moved this way, so it records nothing.
    pub fn watch(&self, watcher: &Watcher) {
        if let Some(t) = &self.manual {
            let mut watchers = t.watchers.lock().unwrap_or_else(|p| p.into_inner());
            watchers.retain(|w| w.strong_count() > 0);
            watchers.push(Arc::downgrade(watcher));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn manual_moves_call_live_watchers_and_forget_dropped_ones() {
        let clock = Clock::manual(0);
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let watcher: Watcher = Arc::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
        });
        clock.watch(&watcher);
        clock.set(5);
        clock.clone().advance(1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        drop(watcher);
        clock.advance(1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let watchers = clock.manual.as_ref().unwrap().watchers.lock().unwrap();
        assert!(watchers.is_empty(), "a dropped watcher must not be kept");
    }

    /// What waits in the store is due, too, if its time was written while the
    /// clock was an hour ahead.
    #[test]
    fn stored_retries_do_not_wait_as_long_as_the_clock_was_put_back() {
        const HOUR: i64 = 3_600_000;
        let mut f = crate::runtime_authorization_regressions::TestRuntime::new();
        Arc::make_mut(&mut f.rt.config).clock = Clock::manual(0);
        f.rt.store()
            .write(|tx| {
                // The vault's jobs can't be read, so a look only sets a new time.
                tx.execute_batch(&format!(
                    "INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES
                       ({HOUR},'secret.revoke_flow_grants','flow','{{}}',{HOUR}),
                       ({HOUR},'secret.flow_install_status','flow','{{}}',{HOUR});
                     INSERT INTO outbox(at,kind,flow_id,body,bus_retry_at) VALUES
                       ({HOUR},'flow.owner_notice','flow','{{\"notice_id\":\"n\"}}',{HOUR});
                     INSERT INTO flows(flow_id,created_at,owner,package,approved_version)
                       VALUES ('flow',0,'agent_a','flow',1);
                     INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                       VALUES ('flow','{{}}','[]',9000,1);
                     INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at)
                       VALUES ('flow',1,'flow_instance_ended','{{}}',{HOUR});
                     INSERT INTO flow_version_event_outbox(flow_id,version,seq,body,retry_at)
                       VALUES ('flow',1,1,'{{}}',{HOUR});"
                ))?;
                Ok(())
            })
            .unwrap();
        assert_eq!(f.rt.next_bus_event_at().unwrap(), Some(0));
        assert_eq!(f.rt.pending_bus_events(10).unwrap().len(), 1);
        assert_eq!(f.rt.pending_template_events(10).unwrap().len(), 1);
        assert_eq!(f.rt.pending_version_events(10).unwrap().len(), 1);
        f.rt.drain_secret_revocations().unwrap();
        f.rt.poll_flow_install_keys().unwrap();
        let retries: Vec<i64> =
            f.rt.store()
                .read(|c| {
                    Ok(
                        c.prepare("SELECT retry_at FROM outbox WHERE kind LIKE 'secret.%'")?
                            .query_map([], |r| r.get(0))?
                            .collect::<rusqlite::Result<_>>()?,
                    )
                })
                .unwrap();
        assert_eq!(retries, [1_000, 1_000]);
    }

    #[test]
    fn a_deadline_moves_with_sleep_and_with_a_clock_put_back() {
        const MINUTE: i64 = 60_000;
        assert_eq!(past_sleep(1_000, 0, 0), 1_000);
        assert_eq!(past_sleep(1_000, 0, MINUTE - 1), 1_000);
        assert_eq!(past_sleep(1_000, 0, 1 - MINUTE), 1_000);
        assert_eq!(past_sleep(1_000, 0, MINUTE), 1_000 + MINUTE);
        assert_eq!(past_sleep(1_000, 0, -MINUTE), 1_000 - MINUTE);
        // Only what was slept since the deadline was set counts.
        assert_eq!(past_sleep(1_000, 5 * MINUTE, 5 * MINUTE), 1_000);
        assert_eq!(past_sleep(i64::MAX, 0, MINUTE), i64::MAX);
    }

    #[test]
    fn only_sleep_moves_a_manual_clocks_sleep() {
        let clock = Clock::manual(10);
        clock.advance(5);
        clock.set(100);
        assert_eq!((clock.now_ms(), clock.slept_ms()), (100, 0));
        clock.sleep(1_000);
        assert_eq!((clock.now_ms(), clock.slept_ms()), (1_100, 1_000));
        clock.sleep(-400);
        assert_eq!((clock.now_ms(), clock.slept_ms()), (700, 600));
    }

    #[test]
    fn a_waking_thread_adds_no_sleep_to_the_system_clock() {
        let clock = Clock::system();
        let before = clock.slept_ms();
        std::thread::sleep(std::time::Duration::from_millis(300));
        // The time of day may be corrected a little while this test waits.
        assert!((clock.slept_ms() - before).abs() < 200);
    }

    #[test]
    fn a_wait_ends_at_its_time_or_when_the_clock_was_put_back() {
        const HOUR: i64 = 3_600_000;
        let due = |now| timer_due(HOUR + 5_000, now, Duration::from_secs(30));
        assert!(!due(HOUR));
        assert!(!due(HOUR + 4_999));
        assert!(due(HOUR + 5_000));
        // A reader that took the time a moment earlier must not end the wait.
        assert!(!due(HOUR - 1_000));
        assert!(due(0));
    }

    #[test]
    fn a_system_clock_keeps_no_watchers() {
        let watcher: Watcher = Arc::new(|| panic!("a system clock never calls watchers"));
        let clock = Clock::system();
        clock.watch(&watcher);
        clock.set(5);
        assert!(clock.manual.is_none());
        assert_eq!(Arc::strong_count(&watcher), 1);
        assert_eq!(Arc::weak_count(&watcher), 0);
    }
}
