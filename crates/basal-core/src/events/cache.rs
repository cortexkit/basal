use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use basal_proto::util::lock;

use crate::{CoreError, Manifest, Result, install::Approved};

const SUBSCRIPTION_TTL: Duration = Duration::from_secs(60);
const SUBSCRIPTION_BOUND: usize = 512;
const MANIFEST_BOUND: usize = 256;

#[derive(Default)]
pub(crate) struct SubscriptionDiagnostics(
    Mutex<HashMap<(String, String), CachedSubscription>>,
    // Flows whose subscriptions could not be read, so each is reported once
    // per process however many lookups skip it.
    Mutex<HashSet<String>>,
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
