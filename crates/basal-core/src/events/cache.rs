use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use basal_proto::util::lock;

use crate::{CoreError, Manifest, Result, install::Approved};

use super::Notice;

const SUBSCRIPTION_TTL: Duration = Duration::from_secs(60);
const SUBSCRIPTION_BOUND: usize = 512;
const MANIFEST_BOUND: usize = 256;

#[derive(Default)]
pub(crate) struct SubscriptionDiagnostics(
    Mutex<HashMap<(String, String), CachedSubscription>>,
    // Flows whose subscriptions could not be read, so each is reported once
    // per process however many lookups skip it.
    Mutex<HashSet<String>>,
    // The index with the approvals revision it was read at.
    Mutex<Option<(u64, Arc<EventSubscribers>)>>,
    // For tests: how often the index was read, and a notice offered to a flow.
    #[cfg(test)] std::sync::atomic::AtomicUsize,
    #[cfg(test)] std::sync::atomic::AtomicUsize,
);

struct CachedSubscription {
    read_at: Instant,
    subscribed: bool,
}

impl SubscriptionDiagnostics {
    pub(super) fn get(&self, key: &(String, String), now: Instant) -> Option<bool> {
        let entries = lock(&self.0);
        let entry = entries.get(key)?;
        (now.saturating_duration_since(entry.read_at) < SUBSCRIPTION_TTL)
            .then_some(entry.subscribed)
    }

    pub(super) fn remember(&self, key: (String, String), now: Instant, subscribed: bool) {
        let mut entries = lock(&self.0);
        if entries.len() == SUBSCRIPTION_BOUND && !entries.contains_key(&key) {
            entries.clear();
        }
        entries.insert(
            key,
            CachedSubscription {
                read_at: now,
                subscribed,
            },
        );
    }

    /// Whether this is the first time the process skips `flow` in a lookup.
    pub(super) fn first_skip(&self, flow: &str) -> bool {
        let mut skipped = lock(&self.1);
        if skipped.contains(flow) {
            return false;
        }
        if skipped.len() == SUBSCRIPTION_BOUND {
            skipped.clear();
        }
        skipped.insert(flow.to_owned())
    }
}

/// Which enabled flows each event could concern, from their approved versions.
/// It only spares the flows an event can't match: whoever is named here is
/// still looked up and matched by its current approval.
#[derive(Default)]
pub(crate) struct EventSubscribers {
    by_event: HashMap<(String, String, u32), Vec<String>>,
    /// Every flow with an event trigger.
    all: Vec<String>,
    /// Flows whose approval, manifest or parameters can't be read, with the
    /// reason. Each event is offered to them, so that each still records it.
    pub(super) unreadable: Vec<(String, String)>,
}

impl EventSubscribers {
    pub(super) fn has(&self, module: &str, name: &str) -> bool {
        self.by_event
            .keys()
            .any(|(m, n, _)| m == module && n == name)
    }

    /// The flows to offer `notice` to, in the order of their ids.
    pub(crate) fn of(&self, notice: &Notice) -> Vec<&str> {
        let readable: &[String] = match (super::parse_subject(&notice.subject), notice.identity()) {
            // A notice for one reader starts no flow.
            (Ok(subject), _) if subject.reader.is_some() => &[],
            (Ok(_), Ok((module, name, version))) => self
                .by_event
                .get(&(module.to_owned(), name.to_owned(), version))
                .map_or(&[], Vec::as_slice),
            // Nobody can tell which event it is. Matching it fails for every
            // flow with an event trigger, and each records that.
            _ => &self.all,
        };
        let mut flows: Vec<&str> = readable
            .iter()
            .chain(self.unreadable.iter().map(|(flow, _)| flow))
            .map(String::as_str)
            .collect();
        flows.sort_unstable();
        flows
    }

    fn read(conn: &rusqlite::Connection, manifests: &ParsedManifests) -> Result<Self> {
        let flows: Vec<String> = conn
            .prepare_cached(
                "SELECT flow_id FROM flows WHERE state='enabled' AND removed=0 ORDER BY flow_id",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut index = Self::default();
        for flow in flows {
            let waiting = crate::standing::flow_catalog_wait(conn, &flow)?;
            let manifest = super::subscription(conn, &flow, waiting).and_then(|approved| {
                approved
                    .map(|approved| super::event_manifest(conn, manifests, &approved, &flow))
                    .transpose()
            });
            match manifest {
                Ok(manifest) => {
                    let Some(manifest) = manifest.flatten() else {
                        continue;
                    };
                    for event in manifest.trigger.events.iter().flatten() {
                        let flows = index
                            .by_event
                            .entry((event.module.clone(), event.name.clone(), event.version))
                            .or_default();
                        if flows.last() != Some(&flow) {
                            flows.push(flow.clone());
                        }
                    }
                    index.all.push(flow);
                }
                Err(error @ (CoreError::Corrupt(_) | CoreError::Invalid(_))) => {
                    index.unreadable.push((flow, error.to_string()));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(index)
    }
}

impl SubscriptionDiagnostics {
    /// The index of the approvals as `store`'s own connection `conn` sees
    /// them. It is read again only after a write that may have changed them.
    pub(crate) fn subscribers(
        &self,
        store: &crate::Store,
        conn: &rusqlite::Connection,
    ) -> Result<Arc<EventSubscribers>> {
        let revision = store.overview_changes().approvals_revision();
        let mut cached = lock(&self.2);
        if let Some((read_at, index)) = &*cached
            && *read_at == revision
        {
            return Ok(index.clone());
        }
        #[cfg(test)]
        self.3.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let index = Arc::new(EventSubscribers::read(conn, &store.event_manifests)?);
        *cached = Some((revision, index.clone()));
        Ok(index)
    }

    #[cfg(test)]
    pub(crate) fn count_offer(&self) {
        self.4.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// How often the index was read from the store, and how often a notice was
    /// offered to a flow, which reads the flow's approval.
    #[cfg(test)]
    pub(crate) fn reads_and_offers(&self) -> (usize, usize) {
        let count =
            |n: &std::sync::atomic::AtomicUsize| n.load(std::sync::atomic::Ordering::Relaxed);
        (count(&self.3), count(&self.4))
    }
}

type ManifestKey = (String, u32, [u8; 32]);

struct CachedManifest {
    text: String,
    parsed: std::result::Result<Arc<Manifest>, String>,
}

#[derive(Default)]
pub(crate) struct ParsedManifests {
    entries: Mutex<HashMap<ManifestKey, CachedManifest>>,
    #[cfg(test)]
    pub(crate) parses: std::sync::atomic::AtomicUsize,
}

impl ParsedManifests {
    pub(super) fn parse(&self, flow: &str, approved: &Approved) -> Result<Arc<Manifest>> {
        let key = (flow.to_owned(), approved.version, approved.code_hash);
        let mut entries = lock(&self.entries);
        if let Some(entry) = entries.get(&key)
            && entry.text == approved.manifest
        {
            return entry.parsed.clone().map_err(CoreError::Corrupt);
        }
        if entries.len() == MANIFEST_BOUND && !entries.contains_key(&key) {
            entries.clear();
        }
        #[cfg(test)]
        self.parses
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let parsed = Manifest::parse_stored(&approved.manifest)
            .map(Arc::new)
            .map_err(|error| error.to_string());
        // Check the bytes on lookup too: a damaged store can change text without
        // updating its hash, and must not serve a previously cached manifest.
        entries.insert(
            key,
            CachedManifest {
                text: approved.manifest.clone(),
                parsed: parsed.clone(),
            },
        );
        parsed.map_err(CoreError::Corrupt)
    }
}
