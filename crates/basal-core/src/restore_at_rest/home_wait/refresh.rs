use std::time::Instant;

use basal_host::{residence::confirmed_here, transport::Transport};
use rusqlite::{Connection, params};

use super::{END, PREFIX};
use crate::{
    Result, Runtime, agent_move,
    packages::catalog_copies::{self, CatchUpCatalog},
    restore_at_rest::binding::{self, Evidence},
    store::HomeWaitServing,
};

#[cfg(test)]
pub(in crate::restore_at_rest) mod tests;

const PAGE_LIMIT: u8 = 64;
const PAGE_SQL: &str = "SELECT m.key,m.value,
    EXISTS(SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=substr(m.key,length(?3)+1))
    FROM meta m WHERE m.key>?1 AND m.key<?2 ORDER BY m.key LIMIT ?4";

/// A point in the local wait list. Keep it in memory and start with `None`
/// when opening a store again.
#[derive(Clone, PartialEq, Eq)]
pub struct HomeWaitPosition(String);

impl std::fmt::Debug for HomeWaitPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HomeWaitPosition").finish_non_exhaustive()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum HomeWaitRefresh {
    /// Includes the handle that submitted the restore decision. It remains held.
    NotServing,
    Page {
        cleared: usize,
        /// `None` means the next call starts from the beginning of the list.
        next_position: Option<HomeWaitPosition>,
        /// True if any non-retired owner still waits, including earlier pages.
        remaining: bool,
    },
}

impl Runtime {
    /// Ask about one page of restored owners. The lookup runs outside the
    /// store lock; the writer checks that the answers still apply before clearing.
    pub fn refresh_restored_homes(
        &self,
        transport: &dyn Transport,
        deadline: Instant,
        position: Option<&HomeWaitPosition>,
    ) -> Result<HomeWaitRefresh> {
        let store = self.store();
        if self.is_stopping() {
            return Ok(HomeWaitRefresh::NotServing);
        }
        // Use the release validated at open to select whom to ask. Full durable
        // validation reads the copied program IDs and is only needed to clear.
        let run = match store.home_wait_serving() {
            HomeWaitServing::NotServing => return Ok(HomeWaitRefresh::NotServing),
            HomeWaitServing::Pristine => {
                return Ok(HomeWaitRefresh::Page {
                    cleared: 0,
                    next_position: None,
                    remaining: false,
                });
            }
            HomeWaitServing::Released(run) => run,
        };
        let serving = || {
            !self.is_stopping()
                && matches!(store.home_wait_serving(), HomeWaitServing::Released(current) if current == run)
        };
        let (page, next_position) = store.read(|conn| {
            let tx = conn.unchecked_transaction()?;
            let result = page(&tx, position)?;
            tx.commit()?;
            Ok(result)
        })?;

        if !serving() {
            return Ok(HomeWaitRefresh::NotServing);
        }
        let candidates = || page.iter().filter(|wait| !wait.retired && wait.run == *run);
        let homes = confirmed_here(transport, candidates().map(Wait::owner), deadline);
        let mut cleared = 0;
        if !homes.is_empty() && serving() {
            cleared = store.write_after_commit(
                |tx| {
                    if !serving() || release_run(tx, store.store_id())?.as_deref() != Some(&*run) {
                        return Ok(0);
                    }
                    let mut delete = tx.prepare_cached(
                        "DELETE FROM meta WHERE key=?1 AND value=?2 AND NOT EXISTS (
                                 SELECT 1 FROM retired_agent_confirmations WHERE agent_id=?3)",
                    )?;
                    let mut cleared = 0;
                    let catalog = CatchUpCatalog::default();
                    let now = self.config().clock.now_ms();
                    for wait in candidates().filter(|wait| homes.contains_key(wait.owner())) {
                        if delete.execute(params![wait.key, wait.run, wait.owner()])? == 0 {
                            continue;
                        }
                        agent_move::residence::changes::owe(wait.owner());
                        cleared += 1;
                        if agent_move::hold(tx, wait.owner())?.is_none() {
                            catalog_copies::settle_local_hold_with_catalog(
                                tx,
                                wait.owner(),
                                now,
                                &self.config().schedule,
                                &catalog,
                            )?;
                        }
                    }
                    if cleared != 0 {
                        store.overview_changes().scope.mark();
                    }
                    Ok(cleared)
                },
                |&cleared| {
                    if cleared != 0 {
                        store.instance_ends.invalidate();
                    }
                },
            )?;
            if cleared != 0 {
                if let Err(error) = self.start_owed_creations() {
                    // The confirmation is already committed. A restart can
                    // retry the first runs without asking about their homes.
                    tracing::warn!(%error, "starting the first runs that waited for home confirmation failed");
                }
                self.shared.signal.bump();
            }
        }

        if !serving() {
            return Ok(HomeWaitRefresh::NotServing);
        }
        Ok(HomeWaitRefresh::Page {
            cleared,
            next_position,
            remaining: store.read(has_remaining)?,
        })
    }
}

struct Wait {
    key: String,
    run: String,
    retired: bool,
}

impl Wait {
    fn owner(&self) -> &str {
        &self.key[PREFIX.len()..]
    }
}

fn page(
    conn: &Connection,
    position: Option<&HomeWaitPosition>,
) -> Result<(Vec<Wait>, Option<HomeWaitPosition>)> {
    let read = |after: &str| {
        conn.prepare_cached(PAGE_SQL)?
            .query_map(params![after, END, PREFIX, PAGE_LIMIT], |row| {
                Ok(Wait {
                    key: row.get(0)?,
                    run: row.get(1)?,
                    retired: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
    };
    let mut page = read(position.map_or(PREFIX, |position| &position.0))?;
    // The waits after this position might have disappeared since the last page.
    if page.is_empty() && position.is_some() {
        page = read(PREFIX)?;
    }
    let next = match page
        .last()
        .filter(|_| page.len() == usize::from(PAGE_LIMIT))
    {
        Some(last) if has_after(conn, &last.key)? => Some(HomeWaitPosition(last.key.clone())),
        _ => None,
    };
    Ok((page, next))
}

fn has_after(conn: &Connection, key: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM meta WHERE key>?1 AND key<?2)")?
        .query_row([key, END], |row| row.get(0))?)
}

fn has_remaining(conn: &Connection) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM meta m WHERE m.key>?1 AND m.key<?2
                AND NOT EXISTS (SELECT 1 FROM retired_agent_confirmations r
                                WHERE r.agent_id=substr(m.key,length(?1)+1)))",
        )?
        .query_row([PREFIX, END], |row| row.get(0))?)
}

fn release_run(conn: &Connection, store_id: &str) -> Result<Option<String>> {
    // Acknowledging a restore review task can update the stored record without
    // starting a new release. Store id and run identify the validated release.
    match binding::load_binding(conn)? {
        Evidence::Released(record) if record.released_store_id() == Some(store_id) => {
            Ok(Some(record.run_id))
        }
        _ => Ok(None),
    }
}
