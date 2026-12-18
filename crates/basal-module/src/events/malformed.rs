use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use basal_core::Runtime;
use basal_proto::util::lock;

const SUMMARY_INTERVAL: Duration = Duration::from_secs(10 * 60);
const SUMMARY_SIZE: usize = 10;

pub(super) struct DecodeError {
    pub(super) class: &'static str,
    pub(super) detail: Cow<'static, str>,
}

impl DecodeError {
    pub(super) fn new(class: &'static str, detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            class,
            detail: detail.into(),
        }
    }
}

type Identity = (String, String, u32, &'static str);

#[derive(Default)]
pub(super) struct MalformedNotices {
    counts: BTreeMap<Identity, u64>,
    seen: BTreeSet<(String, String, &'static str)>,
}

impl MalformedNotices {
    pub(super) fn record_or_skip_inline(
        &mut self,
        identity: Option<(&str, &str, u32)>,
        class: &'static str,
        unsubscribed: bool,
    ) -> Option<bool> {
        if class == "inline_body" && unsubscribed {
            None
        } else {
            Some(self.record(identity, class))
        }
    }

    pub(super) fn record(
        &mut self,
        identity: Option<(&str, &str, u32)>,
        class: &'static str,
    ) -> bool {
        let (module, event, version) = identity.unwrap_or(("<invalid>", "<invalid>", 0));
        *self
            .counts
            .entry((module.into(), event.into(), version, class))
            .or_default() += 1;
        self.seen.insert((module.into(), event.into(), class))
    }

    fn summarize(&mut self) {
        let mut counts: Vec<_> = std::mem::take(&mut self.counts).into_iter().collect();
        if counts.is_empty() {
            return;
        }
        let total: u64 = counts.iter().map(|(_, count)| count).sum();
        counts.sort_unstable_by(|(left_key, left_count), (right_key, right_count)| {
            (Reverse(*left_count), left_key).cmp(&(Reverse(*right_count), right_key))
        });
        counts.truncate(SUMMARY_SIZE);
        let top = counts.into_iter().map(|((module, event, version, reason), count)| {
            serde_json::json!({"module": module, "event": event, "version": version, "reason": reason, "count": count})
        }).collect::<Vec<_>>();
        tracing::info!(target: "events", total, top = %serde_json::Value::Array(top), "malformed event notice summary");
    }
}

pub(super) async fn summarize_periodically(malformed: Arc<Mutex<MalformedNotices>>) {
    loop {
        tokio::time::sleep(SUMMARY_INTERVAL).await;
        lock(&malformed).summarize();
    }
}

pub(super) fn log_first(
    rt: &Runtime,
    identity: Option<(&str, &str, u32)>,
    subject: &str,
    error: DecodeError,
    inline_relevant: Option<bool>,
) {
    // The failed decode leaves only the subject identity usable. Ignore
    // version and treat a failed store lookup as potentially relevant.
    let could_matter = inline_relevant.unwrap_or_else(|| {
        identity.is_some_and(|(module, name, _)| {
            rt.has_enabled_event_subscription(module, name)
                .unwrap_or(true)
        })
    });
    if could_matter {
        tracing::warn!(target: "events", subject, reason_class = error.class, reason = %error.detail, "refusing malformed event notice before acknowledgement");
    } else {
        tracing::debug!(target: "events", subject, reason_class = error.class, reason = %error.detail, "refusing malformed event notice before acknowledgement");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use basal_host::test_support::logs::CapturedLogs;

    #[test]
    fn skipped_inline_does_not_enter_summary() {
        let mut malformed = MalformedNotices::default();
        let identity = Some(("subc", "activity", 1));
        assert_eq!(
            malformed.record_or_skip_inline(identity, "inline_body", true),
            None
        );
        assert!(malformed.counts.is_empty());
        assert!(malformed.seen.is_empty());
        assert_eq!(
            malformed.record_or_skip_inline(identity, "inline_body", false),
            Some(true)
        );
        assert_eq!(malformed.counts.len(), 1);
        assert_eq!(
            malformed.record_or_skip_inline(identity, "missing_digest", true),
            Some(true)
        );
        assert_eq!(malformed.counts.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn malformed_summary_logs_top_ten_on_ten_minute_ticks() {
        let logs = CapturedLogs::default();
        let summaries = || {
            logs.0
                .lock()
                .unwrap()
                .iter()
                .filter(|(level, fields)| {
                    *level == tracing::Level::INFO
                        && fields.contains("malformed event notice summary")
                })
                .map(|(_, fields)| fields.clone())
                .collect::<Vec<_>>()
        };
        let mut malformed = MalformedNotices::default();
        for n in 1..=11 {
            let event = format!("event_{n:02}");
            for i in 0..n {
                assert_eq!(
                    malformed.record(Some(("plexus", &event, 1)), "inline_body"),
                    i == 0
                );
            }
        }
        for _ in 0..3 {
            assert!(!malformed.record(Some(("plexus", "event_11", 2)), "inline_body"));
        }
        assert!(malformed.record(Some(("plexus", "event_11", 2)), "invalid_digest"));
        let malformed = Arc::new(Mutex::new(malformed));
        let periodic = tokio::spawn(summarize_periodically(malformed.clone()));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(599)).await;
        assert!(summaries().is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;

        let entries = summaries();
        assert_eq!(entries.len(), 1);
        let summary = &entries[0];
        assert!(summary.contains("total=70"), "{summary}");
        assert_eq!(summary.matches("inline_body").count(), 10, "{summary}");
        assert_eq!(summary.matches("event_11").count(), 2, "{summary}");
        assert!(summary.find("event_11").unwrap() < summary.find("event_10").unwrap());
        assert!(!summary.contains("event_01"));
        assert!(!summary.contains("invalid_digest"));

        tokio::time::advance(Duration::from_secs(600)).await;
        tokio::task::yield_now().await;
        assert_eq!(summaries(), entries, "an empty window must not log");
        assert!(!lock(&malformed).record(Some(("plexus", "event_11", 1)), "inline_body"));
        tokio::time::advance(Duration::from_secs(600)).await;
        tokio::task::yield_now().await;
        assert_eq!(summaries().len(), 2);
        assert!(summaries()[1].contains("total=1"));
        periodic.abort();
    }
}
