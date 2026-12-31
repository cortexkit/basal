//! In-process invalidations for the operator's flow overview, and for the
//! background threads that sleep until the store changes under them. SQLite
//! callbacks only mark a flag; successful commits wake readers after releasing
//! the writer.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

use rusqlite::hooks::Action;

use crate::change_bell::ChangeBell;

/// The tables that decide which version of a flow is approved and under what
/// settings. SQLite's update hook reports all of them, except for a `DELETE`
/// without a `WHERE`, which nothing here uses.
pub(crate) const APPROVAL_TABLES: &[&str] = &[
    "flows",
    "installs",
    "template_instances",
    "instance_install_ids",
    "package_versions",
    "package_approvals",
    "catalog_copies",
    "catalog_installs",
    "instance_revocations",
];

thread_local! {
    /// Whether this thread is inside [`only_counting`]. SQLite calls the update
    /// hook on the thread that runs the statement.
    static ONLY_COUNTING: Cell<bool> = const { Cell::new(false) };
}

/// Runs an update of `template_instances` that changes nothing but `seq`, the
/// number of an instance's last event. SQLite's update hook names the table
/// and not the column, and a recurring wait counts up with every fire. No
/// access record and no event subscription depends on the number, so such an
/// update must not make either be read again. An update made outside this
/// function counts as an approval change, whichever columns it sets.
pub(crate) fn only_counting<T>(update: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            ONLY_COUNTING.with(|counting| counting.set(self.0));
        }
    }
    let _restore = Restore(ONLY_COUNTING.with(|counting| counting.replace(true)));
    update()
}

#[derive(Default)]
pub struct OverviewChanges {
    dirty: Arc<AtomicBool>,
    outbox_dirty: Arc<AtomicBool>,
    outbox: Mutex<(bool, Option<Waker>)>,
    subscribers: AtomicUsize,
    state: Mutex<State>,
    /// Rings for the access publisher (`flow_scope_publisher.rs`): the tables
    /// that decide which access records exist and what is in them.
    ///
    /// SQLite's update hook skips tables without a rowid. Writers of
    /// `retired_agent_confirmations` and `flow_scope_sessions` mark the bell
    /// directly. Temporary triggers cover `restored_customs`.
    /// The home refresh marks it when clearing a restore wait in `meta`,
    /// without ringing for unrelated metadata writes.
    ///
    /// Runs and their obligations also decide how long a replaced version
    /// keeps its record. They don't ring: a run starts under the approved
    /// version, so they can only delay the end of an old record, and the
    /// publisher's slow fallback pass finds those.
    pub(crate) scope: ChangeBell,
    /// Rings for the sender of catalog uses (`catalog_use.rs`).
    pub(crate) catalog_use: ChangeBell,
    /// Moves with every write to `APPROVAL_TABLES`, committed or not, except
    /// for those in [`only_counting`].
    approvals: Arc<AtomicU64>,
}

#[derive(Default)]
struct State {
    generation: u64,
    next_id: u64,
    waiting: BTreeMap<u64, Waker>,
}

impl OverviewChanges {
    #[cfg(any(test, feature = "test-support"))]
    pub fn waiting_subscriptions_for_test(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .waiting
            .len()
    }

    pub(crate) fn install(&self, connection: &mut rusqlite::Connection) -> rusqlite::Result<()> {
        let dirty = self.dirty.clone();
        let outbox_dirty = self.outbox_dirty.clone();
        let scope = self.scope.dirty_flag();
        let catalog_use = self.catalog_use.dirty_flag();
        let approvals = self.approvals.clone();
        connection.update_hook(Some(move |action, database: &str, table: &str, _| {
            if database == "main" {
                let counting = table == "template_instances"
                    && action == Action::SQLITE_UPDATE
                    && ONLY_COUNTING.with(Cell::get);
                let approval = APPROVAL_TABLES.contains(&table) && !counting;
                if approval {
                    approvals.fetch_add(1, Ordering::Relaxed);
                }
                if approval || table == "revoked_install_ids" {
                    scope.store(true, Ordering::Relaxed);
                }
                // A sent call is deleted; only a new one is work. The hook
                // can't tell which column of `catalog_generation` changed, so
                // the sender may wake once for nothing and read `use_dirty`.
                if (table == "catalog_use_calls" && action == Action::SQLITE_INSERT)
                    || table == "catalog_generation"
                {
                    catalog_use.store(true, Ordering::Relaxed);
                }
            }
            if database == "main"
                && matches!(
                    table,
                    "outbox" | "template_event_outbox" | "flow_version_event_outbox"
                )
            {
                outbox_dirty.store(true, Ordering::Relaxed);
            }
            if database == "main"
                && ((table == "package_owners" && action == Action::SQLITE_UPDATE)
                    || matches!(
                        table,
                        "flows"
                        | "installs"
                        | "install_cards"
                        | "catalog_installs"
                        | "catalog_copies"
                        | "catalog_copy_cards"
                        | "package_versions"
                        | "package_approvals"
                        | "package_personas"
                        | "persona_off"
                        | "template_instances"
                        | "run_history"
                        // Says why a moved flow doesn't run yet.
                        | "agent_move_pending"
                    ))
            {
                dirty.store(true, Ordering::Relaxed);
            }
        }))
    }

    /// A saved script can lose or regain access retained for an earlier run
    /// when its approval wait appears or disappears. The wait's other fields
    /// track card attempts and do not affect access. Keep the triggers on the
    /// writer connection so the database never depends on a Rust function.
    pub(crate) fn watch_restored_customs(
        &self,
        conn: &rusqlite::Connection,
    ) -> rusqlite::Result<()> {
        let scope = self.scope.dirty_flag();
        let dirty = self.dirty.clone();
        let approvals = self.approvals.clone();
        conn.create_scalar_function(
            "basal_wait_changed",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |_| {
                approvals.fetch_add(1, Ordering::Relaxed);
                scope.store(true, Ordering::Relaxed);
                dirty.store(true, Ordering::Relaxed);
                Ok(0)
            },
        )?;
        conn.execute_batch(
            "CREATE TEMP TRIGGER restored_wait_started AFTER INSERT ON main.restored_customs
             BEGIN SELECT basal_wait_changed(); END;
             CREATE TEMP TRIGGER restored_wait_ended AFTER DELETE ON main.restored_customs
             BEGIN SELECT basal_wait_changed(); END;",
        )
    }

    // Called under the writer connection's mutex, before it can serve another
    // transaction. A failed transaction consumes its flag but never publishes it.
    pub(crate) fn take_dirty(&self) -> bool {
        self.subscribers.load(Ordering::Acquire) != 0 && self.dirty.swap(false, Ordering::Relaxed)
    }

    pub(crate) fn take_outbox_dirty(&self) -> bool {
        self.outbox_dirty.swap(false, Ordering::Relaxed)
    }

    /// Changes whenever `APPROVAL_TABLES` may have changed. Read it on the
    /// store's connection, so that no writer can move it meanwhile.
    pub(crate) fn approvals_revision(&self) -> u64 {
        self.approvals.load(Ordering::Relaxed)
    }

    /// A transaction that is rolled back takes its rows back without calling
    /// the hook. What was read inside it must not stay valid.
    pub(crate) fn approvals_rolled_back(&self) {
        self.approvals.fetch_add(1, Ordering::Relaxed);
    }

    /// The access publisher's bell.
    pub fn scope_bell(&self) -> &ChangeBell {
        &self.scope
    }

    pub(crate) fn publish_outbox(&self) {
        let wake = {
            let mut state = self.outbox.lock().unwrap_or_else(|p| p.into_inner());
            state.0 = true;
            state.1.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
    }

    /// A retained permit covers commits between the publisher's query and wait.
    /// Only the bus publisher consumes this signal, independently of overview watches.
    pub async fn outbox_changed(&self) {
        poll_fn(|cx| {
            let mut state = self.outbox.lock().unwrap_or_else(|p| p.into_inner());
            if std::mem::take(&mut state.0) {
                Poll::Ready(())
            } else {
                state.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }

    pub fn subscribe(self: &Arc<Self>) -> OverviewSubscription {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let id = state.next_id;
        state.next_id += 1;
        if self.subscribers.fetch_add(1, Ordering::AcqRel) == 0 {
            // No older reader needs pre-subscription changes. The first watch's
            // initial read includes them, even if their writer is still running.
            self.dirty.store(false, Ordering::Relaxed);
        }
        OverviewSubscription {
            changes: self.clone(),
            id,
            seen: state.generation,
        }
    }

    /// Wake subscribers only; callers may hold runtime locks, so no reader or
    /// observer callback executes here. With no watch, no mutex is acquired.
    pub fn publish(&self) {
        if self.subscribers.load(Ordering::Acquire) == 0 {
            return;
        }
        let waiting = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.generation += 1;
            std::mem::take(&mut state.waiting)
        };
        for waker in waiting.into_values() {
            waker.wake();
        }
    }
}

pub struct OverviewSubscription {
    changes: Arc<OverviewChanges>,
    id: u64,
    seen: u64,
}

impl OverviewSubscription {
    /// Cover changes already pending before opening the next read snapshot.
    /// Returns the generation which that read will cover.
    pub fn acknowledge(&mut self) -> u64 {
        self.seen = self
            .changes
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .generation;
        self.seen
    }

    /// Continue after a read that covered changes up to `generation`, though
    /// another subscriber started it: only later changes wake this one.
    pub fn resume_from(&mut self, generation: u64) {
        self.seen = generation;
    }

    /// Generations retained between polls prevent a commit during a read or a
    /// slow emit from being lost. Cancelling this future keeps the subscription.
    /// Returns the generation that a read must cover to include the change.
    pub async fn changed(&mut self) -> u64 {
        poll_fn(|cx| {
            let mut state = self.changes.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.seen != state.generation {
                self.seen = state.generation;
                state.waiting.remove(&self.id);
                Poll::Ready(self.seen)
            } else {
                state.waiting.insert(self.id, cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

impl Drop for OverviewSubscription {
    fn drop(&mut self) {
        let mut state = self.changes.state.lock().unwrap_or_else(|p| p.into_inner());
        state.waiting.remove(&self.id);
        self.changes.subscribers.fetch_sub(1, Ordering::Release);
    }
}

#[cfg(test)]
#[path = "overview_changes_tests.rs"]
mod tests;

#[cfg(test)]
mod outbox_tests {
    use super::*;
    use std::future::Future;
    use std::task::Context;

    #[test]
    fn outbox_signal_is_retained_coalesced_and_separate_from_overview() {
        let changes = Arc::new(OverviewChanges::default());
        let mut overview = changes.subscribe();
        changes.publish_outbox();
        changes.publish_outbox();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            std::pin::pin!(changes.outbox_changed())
                .poll(&mut cx)
                .is_ready()
        );
        assert!(
            std::pin::pin!(changes.outbox_changed())
                .poll(&mut cx)
                .is_pending()
        );
        assert!(
            std::pin::pin!(overview.changed())
                .poll(&mut cx)
                .is_pending()
        );
        changes.publish();
        assert!(std::pin::pin!(overview.changed()).poll(&mut cx).is_ready());
        assert!(
            std::pin::pin!(changes.outbox_changed())
                .poll(&mut cx)
                .is_pending()
        );
    }

    #[test]
    fn only_committed_outbox_writes_wake_the_publisher() {
        let dir = crate::test_support::timestamp_scratch("outbox-changes", "commits");
        let store =
            crate::Store::open(dir.join("store.db"), crate::Durability::throwaway()).unwrap();
        let ready = || {
            std::pin::pin!(store.overview_changes().outbox_changed())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        };
        let insert = |tx: &rusqlite::Transaction<'_>| -> crate::Result<()> {
            tx.execute(
                "INSERT INTO outbox(at,kind,flow_id,body) VALUES (1,'flow.owner_notice','','{}')",
                [],
            )?;
            Ok(())
        };
        assert!(!ready());
        let result: crate::Result<()> = store.write(|tx| {
            insert(tx)?;
            Err(crate::CoreError::Invalid("rollback".into()))
        });
        assert!(result.is_err());
        assert!(!ready());
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO meta(key,value) VALUES ('unrelated','value')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(!ready(), "rollback must not leak into a later commit");
        store.write(insert).unwrap();
        assert!(ready(), "a durable outbox commit wakes without a timer");
        assert!(!ready());
    }
}
