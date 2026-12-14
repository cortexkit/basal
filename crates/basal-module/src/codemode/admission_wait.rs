use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use basal_core::codemode::admission::Capacity;
use serde_json::json;
use subc_protocol::ErrorBody;

pub(super) const WINDOW: Duration = Duration::from_secs(20);

#[derive(Default)]
pub(super) struct Changes {
    generation: Mutex<u64>,
    changed: Condvar,
    #[cfg(test)]
    testing: Mutex<Option<(Duration, std::sync::mpsc::Sender<()>)>>,
}

impl Changes {
    pub(super) fn now(&self) -> Instant {
        let now = Instant::now();
        #[cfg(test)]
        if let Some((offset, _)) = self.testing.lock().unwrap().as_ref() {
            return now + *offset;
        }
        now
    }

    pub(super) fn snapshot(&self) -> u64 {
        *self.generation.lock().unwrap()
    }

    pub(super) fn signal(&self) {
        let mut generation = self.generation.lock().unwrap();
        *generation = generation.wrapping_add(1);
        self.changed.notify_all();
    }

    pub(super) fn wait(&self, seen: u64, deadline: Instant) {
        basal_core::run_store::lock_order::assert_lock_free();
        let generation = self.generation.lock().unwrap();
        let remaining = deadline.saturating_duration_since(self.now());
        if *generation != seen || remaining.is_zero() {
            return;
        }
        #[cfg(test)]
        if let Some((_, notice)) = self.testing.lock().unwrap().as_ref() {
            let _ = notice.send(());
        }
        drop(
            self.changed
                .wait_timeout_while(generation, remaining, |generation| *generation == seen)
                .unwrap(),
        );
    }

    #[cfg(test)]
    pub(super) fn observe_wait(&self) -> std::sync::mpsc::Receiver<()> {
        let (notice, waiting) = std::sync::mpsc::channel();
        *self.testing.lock().unwrap() = Some((Duration::ZERO, notice));
        waiting
    }

    #[cfg(test)]
    pub(super) fn advance(&self, amount: Duration) {
        self.testing.lock().unwrap().as_mut().unwrap().0 += amount;
        self.signal();
    }
}

pub(super) fn busy(capacity: Capacity) -> ErrorBody {
    let subject = match capacity.scope {
        "agent" => "an agent",
        "worker" => "a worker scope",
        _ => "Basal",
    };
    ErrorBody::new(
        "busy",
        format!(
            "{subject} can run {} codemode programs at once; {} are still running after {} s",
            capacity.limit,
            capacity.running,
            WINDOW.as_secs(),
        ),
    )
    .with_detail(json!({
        "limit":capacity.limit,"scope":capacity.scope,"running":capacity.running,
        "waited_ms":WINDOW.as_millis() as u64,
    }))
}

/// A tool handler can be dropped while its blocking admission is still live.
/// Wake that admission as well as marking the request abandoned.
pub(crate) struct Cancellation<'a> {
    changes: &'a Changes,
    flag: Option<Arc<AtomicBool>>,
}

impl<'a> Cancellation<'a> {
    pub(super) fn new(changes: &'a Changes) -> Self {
        Self {
            changes,
            flag: Some(Arc::default()),
        }
    }

    pub(crate) fn flag(&self) -> Arc<AtomicBool> {
        self.flag.as_ref().unwrap().clone()
    }

    pub(crate) fn disarm(&mut self) {
        self.flag = None;
    }

    pub(crate) fn cancel(&mut self) {
        if let Some(flag) = self.flag.take() {
            flag.store(true, Ordering::Release);
            self.changes.signal();
        }
    }
}

impl Drop for Cancellation<'_> {
    fn drop(&mut self) {
        self.cancel();
    }
}
