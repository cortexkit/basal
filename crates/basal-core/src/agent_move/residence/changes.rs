use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

use rusqlite::Transaction;

use crate::{Result, residence_epoch};

thread_local! {
    static IN_WRITE: RefCell<Option<Changes>> = const { RefCell::new(None) };
}

#[derive(Default)]
struct Changes {
    has_listener: bool,
    members_before: BTreeMap<String, Option<(bool, i64)>>,
    owed: BTreeSet<String>,
}

pub(crate) struct Write(Option<Changes>);

impl Write {
    pub(crate) fn enter(wake: &Wake) -> Self {
        Self(IN_WRITE.replace(Some(Changes {
            has_listener: wake.has_listener(),
            ..Changes::default()
        })))
    }

    pub(crate) fn finish(&self, tx: &Transaction) -> Result<BTreeSet<String>> {
        let changes = IN_WRITE.take().unwrap_or_default();
        let mut owed = changes.owed;
        for (agent, before) in changes.members_before {
            let reset_epoch = match before {
                Some((was_member, now)) => !was_member && super::is_member(tx, &agent, now)?,
                // A later reader must not infer a missed move using an epoch
                // saved before the agent may have rejoined the store.
                None => true,
            };
            if reset_epoch {
                residence_epoch::delete(tx, &agent)?;
                // A reader can register during the write, before its initial scan.
                owed.insert(agent);
            }
        }
        Ok(owed)
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        IN_WRITE.replace(self.0.take());
    }
}

/// Observe a prospective owner's membership before a change can give it a flow,
/// Catalog intent or hold. Judge entry on the transaction's final state, not an
/// intermediate one (which an install or move can still roll back).
pub(crate) fn before(tx: &Transaction, agent: &str, now: i64) -> Result<()> {
    if agent.is_empty() || agent == "operator" || agent.starts_with("local:") {
        return Ok(());
    }
    IN_WRITE.with_borrow_mut(|write| {
        if let Some(write) = write
            && !write.members_before.contains_key(agent)
        {
            let before = if write.has_listener {
                Some((super::is_member(tx, agent, now)?, now))
            } else {
                None
            };
            write.members_before.insert(agent.to_owned(), before);
        }
        Ok(())
    })
}

pub(crate) fn owe(agent: &str) {
    IN_WRITE.with_borrow_mut(|write| {
        if let Some(write) = write {
            write.owed.insert(agent.to_owned());
        }
    });
}

/// One inbox per store. With no reader there is nothing to retain: the initial
/// scan will find every member that still needs a read.
#[derive(Default)]
pub struct Wake(Mutex<Option<Weak<Listener>>>);

type Listener = dyn Fn(BTreeSet<String>) + Send + Sync;

impl Wake {
    fn has_listener(&self) -> bool {
        basal_proto::util::lock(&self.0)
            .as_ref()
            .is_some_and(|listener| listener.strong_count() > 0)
    }

    /// Only one reader owns the inbox. Register before its initial scan.
    pub fn register(&self, listener: &Arc<Listener>) -> bool {
        let mut current = basal_proto::util::lock(&self.0);
        if current.as_ref().and_then(Weak::upgrade).is_some() {
            return false;
        }
        *current = Some(Arc::downgrade(listener));
        true
    }

    pub(crate) fn committed(&self, ids: BTreeSet<String>) {
        if !ids.is_empty() {
            let listener = basal_proto::util::lock(&self.0)
                .as_ref()
                .and_then(Weak::upgrade);
            if let Some(listener) = listener {
                listener(ids);
            }
        }
    }
}
