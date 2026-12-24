//! What watches with the same params share, and what stays each one's own.
use super::*;

/// Returns once every task waits for something other than time: the paused
/// clock moves by itself only then, and not during a blocking read either.
pub(super) async fn settled() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

pub(super) fn retitle(f: &Fixture, title: &str) {
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET manifest=json_set(manifest,'$.title',?2) WHERE flow_id=?1",
                rusqlite::params![FLOW, title],
            )?;
            Ok(())
        })
        .unwrap();
}

/// Makes a flow's row `bytes` long. Its title couldn't be longer than 80.
pub(super) fn pad(f: &Fixture, flow: &str, bytes: usize) {
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by='operator:synthetic',disabled_reason=?2 WHERE flow_id=?1",
                rusqlite::params![flow, "x".repeat(bytes)],
            )?;
            Ok(())
        })
        .unwrap();
}

fn title(frame: &Value) -> &Value {
    &frame["body"]["flows"][0]["title"]
}

/// Reads one frame for each of `corrs`, in whatever order they come.
async fn snapshots(harness: &mut ModuleHarness, corrs: &[u64]) -> BTreeMap<u64, Value> {
    let mut frames = BTreeMap::new();
    while frames.len() < corrs.len() {
        let frame = next(harness).await;
        assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
        let corr = frame.header.corr;
        assert!(corrs.contains(&corr));
        let body = serde_json::from_slice(&frame.body).unwrap();
        assert!(frames.insert(corr, body).is_none(), "one frame per watch");
    }
    frames
}

async fn watch(harness: &mut ModuleHarness, route: RouteHandle, params: Value) -> u64 {
    request(harness, route, "flow.overview_watch", params).await
}

/// Makes the next evaluation stop after its read until the sender is dropped.
fn hold(f: &Fixture) -> std::sync::mpsc::Sender<()> {
    let (release, held) = std::sync::mpsc::channel();
    *lock(&f.registry.hold) = Some(held);
    release
}

fn stream_frames(harness: &ModuleHarness) -> usize {
    harness
        .observed_frames()
        .iter()
        .filter(|frame| frame.header.ty == FrameType::StreamData)
        .count()
}

fn evaluations(f: &Fixture) -> usize {
    f.registry.evaluations.load(Ordering::SeqCst)
}

#[tokio::test(start_paused = true)]
async fn overview_watches_with_the_same_params_share_each_evaluation() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let phone = Principal::Reserved {
        module_id: "callosum".into(),
    };
    let phone = route(&mut harness, 1, phone, "phone", false).await;
    let desktop = route(&mut harness, 2, Principal::Direct, "ckdesk", true).await;
    let mine = json!({"agent_id":"agent_watch"});
    for params in [json!({}), json!({"include_removed":true}), mine.clone()] {
        assert_eq!(
            f.read(&Caller::Operator, params.clone()),
            f.read(&Caller::OperatorApp, params),
            "watches of both callers share a read; if the answer ever depends \
             on the caller, the key in Registry::share must include it"
        );
    }
    // Different forms of the same params, from both admitted callers.
    let mut same = Vec::new();
    for (route, params) in [
        (phone, Value::Null),
        (desktop, json!({})),
        (phone, json!({"include_removed":false,"agent_id":null})),
    ] {
        same.push(watch(&mut harness, route, params).await);
    }
    let opened = snapshots(&mut harness, &same).await;
    settled().await;
    assert_eq!(evaluations(&f), 1);
    let read = f.read(&Caller::Operator, Value::Null);
    assert!(opened.values().all(|frame| frame["body"] == read));

    let other = watch(&mut harness, phone, mine).await;
    snapshots(&mut harness, &[other]).await;
    settled().await;
    assert_eq!(evaluations(&f), 2, "other params are another read");

    retitle(&f, "Changed");
    tokio::time::advance(WINDOW).await;
    let all: Vec<u64> = same.iter().copied().chain([other]).collect();
    let changed = snapshots(&mut harness, &all).await;
    assert!(changed.values().all(|frame| title(frame) == "Changed"));
    settled().await;
    assert_eq!(evaluations(&f), 4, "one for each of the two params");
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_opened_beside_another_reads_only_after_the_interval() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let first = watch(&mut harness, route, json!({})).await;
    let opened = snapshot(&mut harness, first).await;
    // The second one opens with the state at hand, though a change is pending,
    // and gets that change together with the first.
    retitle(&f, "Pending");
    let second = watch(&mut harness, route, json!({})).await;
    assert_eq!(snapshot(&mut harness, second).await, opened);
    assert_eq!(evaluations(&f), 1);
    tokio::time::advance(WINDOW).await;
    let changed = snapshots(&mut harness, &[first, second]).await;
    assert!(changed.values().all(|frame| title(frame) == "Pending"));
    settled().await;
    assert_eq!(evaluations(&f), 2);

    // Later than one interval, a new watch gets a new read, and the others
    // hear nothing of it.
    tokio::time::advance(WINDOW).await;
    f.clock.set(T0 + 77);
    let third = watch(&mut harness, route, json!({})).await;
    let fresh = snapshot(&mut harness, third).await;
    assert_eq!(fresh["body"]["as_of_ms"], T0 + 77);
    settled().await;
    assert_eq!(evaluations(&f), 3);
    assert_eq!(stream_frames(&harness), 5, "nothing new for the first two");

    // The first two haven't looked at that read yet. A later change must not
    // make them stop at it, or they'd wait one more interval for the change.
    tokio::time::advance(WINDOW).await;
    let at = Instant::now();
    retitle(&f, "Later");
    let changed = snapshots(&mut harness, &[first, second, third]).await;
    assert!(changed.values().all(|frame| title(frame) == "Later"));
    assert!(at.elapsed() < WINDOW);
    settled().await;
    assert_eq!(evaluations(&f), 4);
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_change_during_a_shared_evaluation_is_in_the_next() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let mut both = Vec::new();
    for _ in 0..2 {
        both.push(watch(&mut harness, route, json!({})).await);
    }
    snapshots(&mut harness, &both).await;
    let release = hold(&f);
    retitle(&f, "Before the read");
    f.registry.held.notified().await;
    retitle(&f, "After the read");
    drop(release);
    for expected in ["Before the read", "After the read"] {
        let frames = snapshots(&mut harness, &both).await;
        assert!(frames.values().all(|frame| title(frame) == expected));
    }
    settled().await;
    assert_eq!(evaluations(&f), 3);
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watches_end_during_a_shared_evaluation() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let first = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let second = route(&mut harness, 2, Principal::Direct, "ckdesk", true).await;
    let cancelled = watch(&mut harness, first, json!({})).await;
    let kept = watch(&mut harness, first, json!({})).await;
    let closed = watch(&mut harness, second, json!({})).await;
    snapshots(&mut harness, &[cancelled, kept, closed]).await;

    let release = hold(&f);
    retitle(&f, "Survives its first watch");
    f.registry.held.notified().await;
    // `cancel` and `next` return while the evaluation is still held.
    cancel(&mut harness, first, cancelled).await;
    f.handler.on_route_gone(&second).await;
    let end = next(&mut harness).await;
    assert_eq!(
        (end.header.corr, end.header.ty),
        (closed, FrameType::StreamEnd)
    );
    assert_eq!(evaluations(&f), 1);
    drop(release);
    let frame = snapshot(&mut harness, kept).await;
    assert_eq!(title(&frame), "Survives its first watch");
    assert_eq!(evaluations(&f), 2);

    let release = hold(&f);
    retitle(&f, "Never sent");
    f.registry.held.notified().await;
    f.registry.stop();
    let end = next(&mut harness).await;
    assert_eq!(
        (end.header.corr, end.header.ty),
        (kept, FrameType::StreamEnd)
    );
    assert_eq!(evaluations(&f), 2);
    drop(release);
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_failures_stay_each_watchs_own() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let mut both = Vec::new();
    for _ in 0..2 {
        both.push(watch(&mut harness, route, json!({})).await);
    }
    snapshots(&mut harness, &both).await;
    let manifest = |text: String| {
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "UPDATE installs SET manifest=?2 WHERE flow_id=?1",
                    rusqlite::params![FLOW, text],
                )?;
                Ok(())
            })
            .unwrap();
    };
    let readable: String = f
        .module
        .rt
        .store()
        .read(|c| Ok(c.query_row("SELECT manifest FROM installs", [], |r| r.get(0))?))
        .unwrap();
    manifest("[]".into());
    f.evaluated(2).await;
    let failed_at = Instant::now();
    // A watch that opens now asks for a read of its own, and that read's
    // failure ends this watch only.
    let late = watch(&mut harness, route, json!({})).await;
    let end = next(&mut harness).await;
    assert_eq!((end.header.corr, end.header.ty), (late, FrameType::Error));
    assert_eq!(evaluations(&f), 3);
    assert!(
        failed_at.elapsed() >= WINDOW,
        "never two reads in one interval"
    );

    manifest(readable.replace("Synthetic watch flow", "Readable again"));
    let frames = snapshots(&mut harness, &both).await;
    assert!(
        frames
            .values()
            .all(|frame| title(frame) == "Readable again")
    );
    settled().await;
    assert_eq!(evaluations(&f), 4);
    harness.shutdown().await;
}

/// Fills the connection's queue of 64 frames with replies that nobody reads.
/// The overview must be padded so far that two replies don't fit in the pipe.
pub(super) async fn clog(harness: &mut ModuleHarness, route: RouteHandle) {
    for _ in 0..80 {
        request(harness, route, "flow.overview", json!({})).await;
    }
    settled().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_stuck_client_skips_states_and_delays_nobody() {
    let f = Fixture::new();
    // Two such replies are more than the test connection holds unread.
    pad(&f, FLOW, 60_000);
    let mut quick = f.harness().await;
    let mut stuck = f.harness().await;
    let quick_route = route(&mut quick, 1, Principal::Direct, "ckdesk", true).await;
    let stuck_route = route(&mut stuck, 1, Principal::Direct, "ckdesk", true).await;
    let quick_watch = watch(&mut quick, quick_route, json!({})).await;
    snapshot(&mut quick, quick_watch).await;
    let stuck_watch = watch(&mut stuck, stuck_route, json!({})).await;
    snapshot(&mut stuck, stuck_watch).await;
    clog(&mut stuck, stuck_route).await;

    for (n, text) in ["First", "Second", "Third"].into_iter().enumerate() {
        retitle(&f, text);
        tokio::time::advance(WINDOW).await;
        let frame = snapshot(&mut quick, quick_watch).await;
        assert_eq!(title(&frame), text);
        settled().await;
        assert_eq!(evaluations(&f), n + 2, "the stuck watch asks for nothing");
    }
    let shared = lock(&f.registry.state)
        .shared
        .values()
        .next()
        .and_then(Weak::upgrade)
        .expect("one group");
    let states = Arc::downgrade(
        lock(&shared.evaluations)
            .newest
            .as_ref()
            .unwrap()
            .result
            .as_ref()
            .unwrap(),
    );
    assert_eq!(
        states.strong_count(),
        2,
        "the newest state is held by the group and the quick watch"
    );
    drop(shared);

    let mut titles = Vec::new();
    while titles.len() < 2 {
        let frame = next(&mut stuck).await;
        if frame.header.corr == stuck_watch {
            assert_eq!(frame.header.ty, FrameType::StreamData);
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            titles.push(title(&body).clone());
        }
    }
    assert_eq!(
        titles,
        ["First", "Third"],
        "the parked frame, then the newest state without the one between"
    );
    settled().await;
    assert_eq!(evaluations(&f), 4, "it caught up with the shared state");
    quick.shutdown().await;
    stuck.shutdown().await;
}
