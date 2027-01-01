use super::*;
use cortexkit_bus_trait::{BusError, BusResult, RegisterEntry, Revision, Tombstone};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::sync::Barrier;
use tokio::sync::mpsc;

const VALID: &[u8] = br#"{"assignment_id":"assignment-1","revision":"7","change_id":"change-4"}"#;
const WAIT: Duration = Duration::from_secs(5);

fn hint(module_id: &'static str, revision: u64) -> MailHint {
    MailHint {
        module_id,
        assignment_id: "assignment-1".into(),
        revision,
    }
}

#[test]
fn exact_account_subjects_are_private_to_mail() {
    let names = AccountNames::derive("account").unwrap();
    let plexus = HintSubject::new(&names, "plexus").unwrap();
    let cerebellum = HintSubject::new(&names, "cerebellum").unwrap();
    for (listener, module) in [(&plexus, "plexus"), (&cerebellum, "cerebellum")] {
        let subject = format!("ck.account.live.{module}.mail_matches_changed.v1");
        assert_eq!(listener.subject, subject);
        assert_eq!(listener.decode(&subject, VALID), Some(hint(module, 7)));
        assert!(super::super::parse_subject(&subject).is_err());
        assert!(super::super::parse_subject(&subject.replace(".live.", ".event.")).is_ok());
    }
    for subject in [
        cerebellum.subject.as_str(),
        "ck.account.live.plexus.mail_matches_changed.v2",
        "ck.account.live.plexus.mail_matches_changed.v1.basal",
        "ck.account.event.plexus.mail_matches_changed.v1",
        "ck.another.live.plexus.mail_matches_changed.v1",
    ] {
        assert_eq!(plexus.decode(subject, VALID), None, "{subject}");
    }
}

#[test]
fn reject_malformed_and_old_wire_shapes() {
    let names = AccountNames::derive("account").unwrap();
    let listener = HintSubject::new(&names, "plexus").unwrap();
    let invalid: &[&[u8]] = &[
        b"",
        b"{",
        br#"["assignment-1","7","change-4"]"#,
        br#"{"assignment_id":"assignment-1","revision":"7"}"#,
        br#"{"assignment_id":"assignment-1","revision":"7","revision":"8","change_id":"change-4"}"#,
        br#"{"assignment_id":"assignment-1","assignment_id":"assignment-2","revision":"7","change_id":"change-4"}"#,
        br#"{"assignment_id":"assignment-1","revision":"7","change_id":"change-4","change_id":"change-5"}"#,
        br#"{"assignment_id":"assignment-1","revision":"7","change_id":"change-4","module_id":"cerebellum"}"#,
        br#"{"assignment_id":"assignment-1","revision":7,"change_id":"change-4"}"#,
        br#"{"assignment_id":"assignment-1","revision":null,"change_id":"change-4"}"#,
        br#"{"assignment_id":"","revision":"7","change_id":"change-4"}"#,
        br#"{"assignment_id":"assignment-1","revision":"7","change_id":""}"#,
        br#"{"assignment_id":"assignment 1","revision":"7","change_id":"change-4"}"#,
        br#"{"assignment_id":"assignment-1","revision":"7","change_id":"l\u0000"}"#,
        br#"{"assignment_id":"assignment-1","revision":"7","change_id":"caf\u00e9"}"#,
    ];
    for payload in invalid {
        assert_eq!(
            listener.decode(&listener.subject, payload),
            None,
            "{payload:?}"
        );
    }

    for revision in ["", "07", "-1", "+7", "7 ", "1e1", "18446744073709551616"] {
        let payload = format!(r#"{{"assignment_id":"a","revision":"{revision}","change_id":"c"}}"#);
        assert_eq!(listener.decode(&listener.subject, payload.as_bytes()), None);
    }
    for revision in [0, u64::MAX] {
        let id = "a".repeat(256);
        let payload =
            format!(r#"{{"assignment_id":"{id}","revision":"{revision}","change_id":"{id}"}}"#);
        assert_eq!(
            listener.decode(&listener.subject, payload.as_bytes()),
            Some(MailHint {
                module_id: "plexus",
                assignment_id: id,
                revision
            })
        );
    }
    let long = "a".repeat(257);
    for (assignment_id, change_id) in [(long.as_str(), "c"), ("a", long.as_str())] {
        let payload = format!(
            r#"{{"assignment_id":"{assignment_id}","revision":"7","change_id":"{change_id}"}}"#
        );
        assert_eq!(listener.decode(&listener.subject, payload.as_bytes()), None);
    }
    let mut oversized = VALID.to_vec();
    oversized.resize(MAX_PAYLOAD_BYTES + 1, b' ');
    assert_eq!(listener.decode(&listener.subject, &oversized), None);
}

#[test]
fn coalesces_pending_hints_and_bounds_overflow() {
    let signals = MailSignals::default();
    assert_eq!(signals.drain(), None);
    assert_eq!(signals.wait(Duration::ZERO), MailWait::TimedOut);
    signals.hint(hint("plexus", 7));
    signals.hint(hint("plexus", 7));
    signals.hint(hint("plexus", 8));
    signals.hint(hint("cerebellum", 7));
    assert_eq!(signals.wait(Duration::ZERO), MailWait::Ready);
    assert_eq!(
        signals.drain(),
        Some(MailBatch::Hints(vec![
            hint("cerebellum", 7),
            hint("plexus", 7),
            hint("plexus", 8),
        ]))
    );

    for revision in 0..256 {
        signals.hint(hint("plexus", revision));
    }
    signals.hint(hint("plexus", 0));
    assert!(matches!(signals.drain(), Some(MailBatch::Hints(hints)) if hints.len() == 256));
    for revision in 0..257 {
        signals.hint(hint("plexus", revision));
    }
    signals.hint(hint("cerebellum", 7));
    signals.refresh();
    assert_eq!(signals.drain(), Some(MailBatch::Refresh));
    assert_eq!(signals.drain(), None);
    signals.hint(hint("cerebellum", 7));
    assert_eq!(
        signals.drain(),
        Some(MailBatch::Hints(vec![hint("cerebellum", 7)]))
    );
}

#[test]
fn arrivals_between_drain_and_wait_and_during_wait_are_not_lost() {
    let signals = MailSignals::default();
    assert_eq!(signals.drain(), None);
    signals.hint(hint("plexus", 7));
    assert_eq!(signals.wait(Duration::ZERO), MailWait::Ready);
    assert_eq!(
        signals.drain(),
        Some(MailBatch::Hints(vec![hint("plexus", 7)]))
    );

    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let driver = scope.spawn(|| {
            barrier.wait();
            signals.wait(WAIT)
        });
        barrier.wait();
        signals.hint(hint("plexus", 8));
        signals.refresh();
        assert_eq!(driver.join().unwrap(), MailWait::Ready);
        assert_eq!(signals.drain(), Some(MailBatch::Refresh));
    });

    let barrier = Barrier::new(3);
    std::thread::scope(|scope| {
        let wait = || {
            barrier.wait();
            signals.wait(WAIT)
        };
        let first = scope.spawn(wait);
        let second = scope.spawn(wait);
        barrier.wait();
        signals.stop();
        assert_eq!(first.join().unwrap(), MailWait::Stopped);
        assert_eq!(second.join().unwrap(), MailWait::Stopped);
    });
    signals.hint(hint("plexus", 9));
    signals.refresh();
    assert_eq!(signals.wait(Duration::ZERO), MailWait::Stopped);
    assert_eq!(signals.drain(), None);
}

struct MarkerWatch(mpsc::UnboundedReceiver<WatchEvent>);

#[async_trait::async_trait]
impl RegisterWatch for MarkerWatch {
    async fn next(&mut self) -> BusResult<WatchEvent> {
        self.0
            .recv()
            .await
            .ok_or_else(|| BusError::unavailable("test watch closed"))
    }

    fn has_snapshot(&self) -> bool {
        false
    }
}

fn marker(key: &str) -> RegisterEntry {
    RegisterEntry {
        key: key.into(),
        value: b"any value".to_vec(),
        revision: Revision(1),
    }
}

#[tokio::test(start_paused = true)]
async fn only_mail_key_changes_refresh_and_reattach_recovers_missed_changes() {
    let signals = MailSignals::default();
    let (first, rx1) = mpsc::unbounded_channel();
    let (second, rx2) = mpsc::unbounded_channel();
    let watches = RefCell::new(VecDeque::from([rx1, rx2]));
    let mut registry = Box::pin(retry(
        &signals,
        async || watches.borrow_mut().pop_front().map(MarkerWatch),
        async |watch| read_registry(&signals, watch).await,
    ));
    assert!(futures_util::poll!(&mut registry).is_pending());
    assert_eq!(signals.drain(), Some(MailBatch::Refresh));

    for event in [
        WatchEvent::Snapshot {
            entries: vec![marker("mail")],
            revision: Revision(1),
        },
        WatchEvent::Update(RegisterUpdate::Put(marker("catalog.install"))),
        WatchEvent::Update(RegisterUpdate::Delete(Tombstone {
            key: "mail.other".into(),
            revision: Revision(2),
        })),
    ] {
        first.send(event).unwrap();
    }
    assert!(futures_util::poll!(&mut registry).is_pending());
    assert_eq!(signals.drain(), None);

    for event in [
        WatchEvent::Update(RegisterUpdate::Put(marker("mail"))),
        WatchEvent::Update(RegisterUpdate::Delete(Tombstone {
            key: "mail".into(),
            revision: Revision(3),
        })),
    ] {
        signals.hint(hint("plexus", 7));
        first.send(event).unwrap();
        assert!(futures_util::poll!(&mut registry).is_pending());
        assert_eq!(signals.drain(), Some(MailBatch::Refresh));
    }

    drop(first);
    assert!(futures_util::poll!(&mut registry).is_pending());
    assert_eq!(watches.borrow().len(), 1);
    tokio::time::advance(Duration::from_millis(250)).await;
    assert!(futures_util::poll!(&mut registry).is_pending());
    // Nothing was published to the new watch, but changes may have been missed.
    assert_eq!(signals.drain(), Some(MailBatch::Refresh));
    drop(registry); // The outer Reader session drops these futures on disconnect.
    assert!(second.is_closed());
    assert_eq!(signals.wait(Duration::ZERO), MailWait::TimedOut);

    let (third, rx3) = mpsc::unbounded_channel();
    watches.borrow_mut().push_back(rx3);
    let mut registry = Box::pin(retry(
        &signals,
        async || watches.borrow_mut().pop_front().map(MarkerWatch),
        async |watch| read_registry(&signals, watch).await,
    ));
    assert!(futures_util::poll!(&mut registry).is_pending());
    signals.stop();
    assert!(futures_util::poll!(&mut registry).is_ready());
    assert!(third.is_closed());
    assert_eq!(signals.wait(Duration::ZERO), MailWait::Stopped);
    assert_eq!(signals.drain(), Some(MailBatch::Refresh));
}

#[tokio::test(start_paused = true)]
async fn retries_back_off_independently_and_stop_cancels_both_read_and_backoff() {
    let signals = MailSignals::default();
    let attempts = Cell::new(0);
    let mut failing = Box::pin(retry(
        &signals,
        async || {
            attempts.set(attempts.get() + 1);
            None::<()>
        },
        async |()| panic!("failed open must not be read"),
    ));
    let (send, receive) = mpsc::unbounded_channel();
    let receive = RefCell::new(Some(receive));
    let mut healthy = Box::pin(retry(
        &signals,
        async || receive.borrow_mut().take(),
        async |mut source: mpsc::UnboundedReceiver<MailHint>| {
            while let Some(hint) = source.recv().await {
                signals.hint(hint);
            }
        },
    ));
    assert!(futures_util::poll!(&mut failing).is_pending());
    assert!(futures_util::poll!(&mut healthy).is_pending());
    assert_eq!(attempts.get(), 1);
    assert_eq!(signals.drain(), Some(MailBatch::Refresh));
    for (i, millis) in [250, 500, 1000, 2000, 4000, 8000, 16000, 30000, 30000]
        .into_iter()
        .enumerate()
    {
        tokio::time::advance(Duration::from_millis(millis - 1)).await;
        assert!(futures_util::poll!(&mut failing).is_pending());
        assert_eq!(attempts.get(), i + 1);
        send.send(hint("cerebellum", 7)).unwrap();
        assert!(futures_util::poll!(&mut healthy).is_pending());
        assert_eq!(
            signals.drain(),
            Some(MailBatch::Hints(vec![hint("cerebellum", 7)]))
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(futures_util::poll!(&mut failing).is_pending());
        assert_eq!(attempts.get(), i + 2);
    }
    signals.stop();
    assert!(futures_util::poll!(&mut failing).is_ready());
    assert!(futures_util::poll!(&mut healthy).is_ready());
    assert!(send.is_closed());
    assert_eq!(attempts.get(), 10);
}
