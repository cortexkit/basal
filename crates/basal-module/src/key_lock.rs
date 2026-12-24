//! One lock per key, kept only while someone uses it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use basal_proto::util::lock;

#[derive(Default)]
pub(crate) struct KeyLocks(Mutex<BTreeMap<String, Arc<Mutex<()>>>>);

/// A place in line for one key. Holding it keeps the key's lock in the map, so
/// everyone who asks for the key meanwhile gets the same one.
pub(crate) struct KeyLock<'a> {
    locks: &'a KeyLocks,
    key: String,
    slot: Option<Arc<Mutex<()>>>,
}

impl KeyLocks {
    pub(crate) fn key(&self, key: impl Into<String>) -> KeyLock<'_> {
        let key = key.into();
        let slot = lock(&self.0).entry(key.clone()).or_default().clone();
        KeyLock {
            locks: self,
            key,
            slot: Some(slot),
        }
    }
}

impl KeyLock<'_> {
    pub(crate) fn lock(&self) -> MutexGuard<'_, ()> {
        lock(self.slot.as_ref().expect("held until dropped"))
    }
}

impl Drop for KeyLock<'_> {
    fn drop(&mut self) {
        let mut locks = lock(&self.locks.0);
        // Release our reference under the map lock so simultaneous drops
        // cannot each mistake the other for a caller still using this slot.
        drop(self.slot.take());
        if Arc::strong_count(&locks[&self.key]) == 1 {
            locks.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_users_share_and_release_a_slot() {
        let locks = KeyLocks::default();
        let barrier = std::sync::Barrier::new(2);
        let first = locks.key("run");
        let second = locks.key("run");
        let barrier = &barrier;
        assert!(Arc::ptr_eq(
            first.slot.as_ref().unwrap(),
            second.slot.as_ref().unwrap()
        ));
        std::thread::scope(|scope| {
            scope.spawn(move || {
                barrier.wait();
                drop(first);
            });
            scope.spawn(move || {
                barrier.wait();
                drop(second);
            });
        });
        assert!(locks.0.lock().unwrap().is_empty());
    }
}
