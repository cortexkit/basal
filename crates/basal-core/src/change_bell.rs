//! A bell for one background thread. The store rings it after commits that
//! wrote the thread's inputs, so the thread sleeps without a timer while they
//! stay the same.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// What rang since the thread last took it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Rung {
    /// An input changed.
    pub changed: bool,
    /// The daemon announced a catalog or restored its connection. The thread
    /// compares both with what it last used, because many announcements leave
    /// everything it needs unchanged.
    pub daemon: bool,
}

#[derive(Default)]
pub struct ChangeBell {
    /// Set inside a write transaction and read when it ends, always under the
    /// writer connection's lock.
    dirty: Arc<AtomicBool>,
    rung: Mutex<Rung>,
    cond: Condvar,
    #[cfg(any(test, feature = "test-support"))]
    sleeps: Mutex<Sleeps>,
}

/// What tests can see of the sleeping thread.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sleeps {
    /// Whether a thread is asleep now.
    pub asleep: bool,
    /// How long it may sleep if nothing rings; `None` is for ever.
    pub limit: Option<Duration>,
}

impl ChangeBell {
    /// The flag for SQLite's update hook, which may only touch atomics.
    pub(crate) fn dirty_flag(&self) -> Arc<AtomicBool> {
        self.dirty.clone()
    }

    /// Reports a write that SQLite's update hook does not: one to a `WITHOUT
    /// ROWID` table, or a `DELETE` without a `WHERE`. Call it inside the
    /// transaction, so that the bell rings only if it commits.
    pub(crate) fn mark(&self) {
        self.dirty.store(true, Ordering::Relaxed);
    }

    /// Called as a transaction ends, before another can start. A transaction
    /// that failed uses up its flag without ringing.
    pub(crate) fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::Relaxed)
    }

    fn lock(&self) -> MutexGuard<'_, Rung> {
        self.rung.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn ring(&self) {
        self.lock().changed = true;
        self.cond.notify_all();
    }

    pub(crate) fn ring_daemon(&self) {
        self.lock().daemon = true;
        self.cond.notify_all();
    }

    /// Makes the sleeping thread check again whether it should stop and how
    /// long it may sleep, without giving it work.
    pub fn nudge(&self) {
        // Pair the notification with the lock, or it could fall between the
        // sleeper's check and its wait.
        drop(self.lock());
        self.cond.notify_all();
    }

    /// Takes what rang. Call it before reading the inputs: a change during the
    /// read then rings again.
    pub(crate) fn take(&self) -> Rung {
        std::mem::take(&mut *self.lock())
    }

    /// Sleeps until something rings, `left` runs out or `stopped` is true, and
    /// takes what rang. `left` gives the time that remains, or `None` for no
    /// limit; it is asked again after every wake-up.
    pub(crate) fn sleep(
        &self,
        left: impl Fn() -> Option<Duration>,
        stopped: impl Fn() -> bool,
    ) -> Rung {
        self.sleep_while(left, stopped, |rung| *rung == Rung::default())
    }

    /// Sleeps until `left` runs out or `stopped` is true, whatever rings.
    pub(crate) fn sleep_out(
        &self,
        left: impl Fn() -> Option<Duration>,
        stopped: impl Fn() -> bool,
    ) {
        self.sleep_while(left, stopped, |_| true);
    }

    fn sleep_while(
        &self,
        left: impl Fn() -> Option<Duration>,
        stopped: impl Fn() -> bool,
        quiet: impl Fn(&Rung) -> bool,
    ) -> Rung {
        let mut rung = self.lock();
        while quiet(&rung) && !stopped() {
            let limit = left();
            if limit == Some(Duration::ZERO) {
                break;
            }
            #[cfg(any(test, feature = "test-support"))]
            self.record(Sleeps {
                asleep: true,
                limit,
            });
            rung = match limit {
                Some(limit) => {
                    self.cond
                        .wait_timeout(rung, limit)
                        .unwrap_or_else(|p| p.into_inner())
                        .0
                }
                None => self.cond.wait(rung).unwrap_or_else(|p| p.into_inner()),
            };
        }
        #[cfg(any(test, feature = "test-support"))]
        self.record(Sleeps::default());
        std::mem::take(&mut *rung)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn record(&self, sleeps: Sleeps) {
        *self.sleeps.lock().unwrap_or_else(|p| p.into_inner()) = sleeps;
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn sleeps_for_test(&self) -> Sleeps {
        // The sleeper holds this lock from its last check until it waits, so
        // whoever sees `asleep` after taking it can no longer ring too early.
        let _rung = self.lock();
        *self.sleeps.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Waits until the thread sleeps with nothing left to do.
    #[cfg(any(test, feature = "test-support"))]
    pub fn wait_asleep_for_test(&self) -> Sleeps {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let quiet = *self.lock() == Rung::default();
            let sleeps = self.sleeps_for_test();
            if quiet && sleeps.asleep {
                return sleeps;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the thread never went to sleep"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
