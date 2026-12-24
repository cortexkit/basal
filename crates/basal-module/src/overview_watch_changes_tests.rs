//! Watches with `changes: true`, checked with a client that keeps a list.
use super::shared::{clog, pad, retitle, settled};
use super::*;

/// What an app keeps: the digest it got last and its rows.
#[derive(Default)]
struct App {
    digest: String,
    rows: BTreeMap<String, Value>,
    removed_count: Value,
}

impl App {
    fn opened(frame: &Value) -> Self {
        let mut app = Self::default();
        app.take(frame);
        app
    }

    /// Applies a frame the way an app has to, and says which kind it was.
    fn take(&mut self, frame: &Value) -> String {
        let kind = frame["frame"].as_str().unwrap();
        let from = match kind {
            "snapshot" => {
                self.rows.clear();
                &frame["body"]
            }
            "changes" => {
                assert_eq!(frame["base"], self.digest, "builds on the state it has");
                for id in frame["gone"].as_array().unwrap() {
                    let gone = self.rows.remove(id.as_str().unwrap());
                    assert!(gone.is_some(), "{id} was in the last state");
                }
                frame
            }
            other => panic!("unexpected frame {other}"),
        };
        for row in from["flows"].as_array().unwrap() {
            let id = row["flow_id"].as_str().unwrap().to_owned();
            self.rows.insert(id, row.clone());
        }
        self.removed_count = from["removed_count"].clone();
        self.digest = frame["digest"].as_str().unwrap().to_owned();
        kind.to_owned()
    }

    fn assert_matches(&self, read: &Value) {
        let rows: Vec<_> = self.rows.values().cloned().collect();
        assert_eq!(json!(rows), read["flows"]);
        assert_eq!(self.removed_count, read["removed_count"]);
        let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(read).unwrap()));
        assert_eq!(self.digest, digest, "what a snapshot of this state carries");
    }
}

pub(super) fn add(f: &Fixture, ids: &[&str]) {
    f.module
        .rt
        .store()
        .write(|tx| {
            for id in ids {
                tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at) SELECT ?1,owner,'enabled',approved_version,created_at FROM flows WHERE flow_id=?2", [id, FLOW])?;
                tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind) SELECT ?1,version,code_hash,json_set(manifest,'$.id',?1),script,author,state,installed_at,approved_at,approval_ref,approval_kind FROM installs WHERE flow_id=?2", [id, FLOW])?;
            }
            Ok(())
        })
        .unwrap();
}

pub(super) fn uninstall(f: &Fixture, id: &str) {
    f.module
        .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":id}))
        .unwrap();
}

async fn frame_of(harness: &mut ModuleHarness, corr: u64) -> Value {
    loop {
        let frame = next(harness).await;
        if frame.header.corr == corr {
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            return serde_json::from_slice(&frame.body).unwrap();
        }
    }
}

pub(super) const MANY: [&str; 6] = ["flow-a", "flow-b", "flow-c", "flow-x", "flow-y", "flow-z"];

#[tokio::test(start_paused = true)]
async fn overview_watch_changes_carry_changed_new_and_gone_rows() {
    let f = Fixture::new();
    add(&f, &MANY);
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let whole = request(&mut harness, route, METHOD, json!({})).await;
    let opened = snapshot(&mut harness, whole).await;
    let changes = request(&mut harness, route, METHOD, json!({"changes":true})).await;
    let first = snapshot(&mut harness, changes).await;
    assert_eq!(first, opened, "both forms open with the same frame");
    let mut app = App::opened(&first);

    retitle(&f, "Changed");
    add(&f, &["flow-new"]);
    uninstall(&f, "flow-b");
    tokio::time::advance(WINDOW).await;
    let mut frames = BTreeMap::new();
    for _ in 0..2 {
        let frame = next(&mut harness).await;
        frames.insert(frame.header.corr, frame.body);
    }
    let read = f.read(&Caller::OperatorApp, json!({}));
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&read).unwrap()));
    assert_eq!(
        frames[&whole],
        serde_json::to_vec(&json!({"frame":"snapshot","digest":digest,"body":read})).unwrap(),
        "a watch without the param gets the same bytes as ever"
    );
    let row = |id: &str| {
        let rows = read["flows"].as_array().unwrap();
        rows.iter().find(|row| row["flow_id"] == id).unwrap()
    };
    let changed: Value = serde_json::from_slice(&frames[&changes]).unwrap();
    assert_eq!(
        changed,
        json!({
            "frame": "changes",
            "base": first["digest"],
            "digest": digest,
            "as_of_ms": T0,
            "flows": [row("flow-new"), row(FLOW)],
            "gone": ["flow-b"],
            "removed_count": 1,
            "removed_next_cursor": null,
        })
    );
    app.take(&changed);
    app.assert_matches(&read);
    settled().await;
    assert_eq!(
        f.registry.evaluations.load(Ordering::SeqCst),
        2,
        "both forms share their evaluations"
    );
    harness.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_changes_build_on_what_this_watch_sent_last() {
    let f = Fixture::new();
    add(&f, &MANY);
    pad(&f, "flow-a", 60_000);
    let mut quick = f.harness().await;
    let mut stuck = f.harness().await;
    let quick_route = route(&mut quick, 1, Principal::Direct, "ckdesk", true).await;
    let stuck_route = route(&mut stuck, 1, Principal::Direct, "ckdesk", true).await;
    let params = json!({"changes":true});
    let quick_watch = request(&mut quick, quick_route, METHOD, params.clone()).await;
    let mut quick_app = App::opened(&snapshot(&mut quick, quick_watch).await);
    let stuck_watch = request(&mut stuck, stuck_route, METHOD, params).await;
    let mut stuck_app = App::opened(&snapshot(&mut stuck, stuck_watch).await);
    clog(&mut stuck, stuck_route).await;

    // The stuck watch parks with the first step's frame and skips the second,
    // in which one row comes that the third takes away again.
    for step in 0..3 {
        match step {
            0 => retitle(&f, "First"),
            1 => {
                add(&f, &["flow-brief"]);
                uninstall(&f, "flow-b");
            }
            _ => {
                uninstall(&f, "flow-brief");
                add(&f, &["flow-late"]);
            }
        }
        // Each state has a time of its own, so that their digests differ in that too.
        f.clock.set(T0 + 1 + step);
        tokio::time::advance(WINDOW).await;
        let frame = frame_of(&mut quick, quick_watch).await;
        assert_eq!(quick_app.take(&frame), "changes");
        quick_app.assert_matches(&f.read(&Caller::OperatorApp, json!({})));
        settled().await;
    }
    let parked = frame_of(&mut stuck, stuck_watch).await;
    assert_eq!(stuck_app.take(&parked), "changes");
    let caught_up = frame_of(&mut stuck, stuck_watch).await;
    assert_eq!(stuck_app.take(&caught_up), "changes");
    assert_eq!(caught_up["gone"], json!(["flow-b"]));
    assert_eq!(caught_up["flows"].as_array().unwrap().len(), 1);
    stuck_app.assert_matches(&f.read(&Caller::OperatorApp, json!({})));
    quick.shutdown().await;
    stuck.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overview_watch_changes_follow_a_hint_only_after_a_snapshot() {
    let f = Fixture::new();
    add(&f, &MANY);
    for id in &MANY[..3] {
        pad(&f, id, 60_000);
    }
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, METHOD, json!({"changes":true})).await;
    let mut app = App::opened(&snapshot(&mut harness, corr).await);

    // Past the size of a snapshot, a client that has the rows still gets changes.
    pad(&f, "flow-x", 60_000);
    for title in [None, Some("Beyond the bound")] {
        if let Some(title) = title {
            retitle(&f, title);
        }
        tokio::time::advance(WINDOW).await;
        let frame = frame_of(&mut harness, corr).await;
        assert_eq!(app.take(&frame), "changes");
        app.assert_matches(&f.read(&Caller::OperatorApp, json!({})));
    }
    cancel(&mut harness, route, corr).await;

    // One that opens now has no rows from the watch, until a snapshot fits.
    let corr = request(&mut harness, route, METHOD, json!({"changes":true})).await;
    assert_eq!(frame_of(&mut harness, corr).await["frame"], "hint");
    retitle(&f, "Still a hint");
    tokio::time::advance(WINDOW).await;
    assert_eq!(frame_of(&mut harness, corr).await["frame"], "hint");
    // The app's own read may fall between a change and its undoing.
    retitle(&f, "For a moment");
    retitle(&f, "Still a hint");
    tokio::time::advance(WINDOW).await;
    assert_eq!(frame_of(&mut harness, corr).await["frame"], "hint");
    pad(&f, "flow-x", 1);
    tokio::time::advance(WINDOW).await;
    let mut app = App::opened(&snapshot(&mut harness, corr).await);
    retitle(&f, "Changes again");
    tokio::time::advance(WINDOW).await;
    let frame = frame_of(&mut harness, corr).await;
    assert_eq!(app.take(&frame), "changes");
    app.assert_matches(&f.read(&Caller::OperatorApp, json!({})));
    harness.shutdown().await;
}

#[test]
fn a_whole_state_replaces_changes_that_would_not_be_smaller_or_complete() {
    let row = |id: String, title: &str| json!({"flow_id":id,"title":title});
    let state = |rows: Vec<Value>| {
        State::new(json!({"as_of_ms":T0,"flows":rows,"removed_count":0,"removed_next_cursor":null}))
    };
    let rows = |count: usize, changed: usize, title: &str| {
        (0..count)
            .map(|n| {
                let title = if n < changed { title } else { "same" };
                row(format!("flow-{n:03}"), title)
            })
            .collect::<Vec<_>>()
    };
    let kind = |held: &State, now: &State| match now.changes_since(held) {
        Some(_) => "changes",
        None => "whole",
    };
    let held = state(rows(20, 0, ""));
    assert_eq!(kind(&held, &state(rows(20, 10, "new"))), "changes");
    assert_eq!(kind(&held, &state(rows(20, 11, "new"))), "whole");

    // Half of the rows, but nearly all of the bytes, and two digests.
    let long = "x".repeat(1_000);
    assert_eq!(
        kind(&state(rows(2, 0, "")), &state(rows(2, 1, &long))),
        "whole"
    );
    // Many ids that went away are longer than the one row that stayed.
    assert_eq!(kind(&held, &state(rows(1, 0, ""))), "whole");

    // Neither the changes nor the snapshot fit in one frame.
    let long = "x".repeat(NOTICE_BOUND / 3);
    let large = state(rows(10, 5, &long));
    assert_eq!(kind(&state(rows(10, 0, "")), &large), "whole");
    assert_eq!(
        serde_json::from_slice::<Value>(&large.frame).unwrap()["frame"],
        "hint"
    );

    // The frame has no place for this member, so a snapshot brings it.
    let read = |unavailable: bool| {
        let mut answer = json!({"as_of_ms":T0,"flows":rows(20,0,""),"removed_count":0,"removed_next_cursor":null});
        if unavailable {
            answer["workspace_membership"] = json!("unavailable");
        }
        State::new(answer)
    };
    assert_eq!(kind(&read(false), &read(true)), "whole");
    assert_eq!(kind(&read(true), &read(false)), "whole");
}

#[tokio::test]
async fn overview_watch_refuses_changes_it_cannot_serve() {
    let f = Fixture::new();
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    for (method, params) in [
        (METHOD, json!({"changes":true,"include_removed":true})),
        (METHOD, json!({"changes":"true"})),
        (METHOD, json!({"changes":null})),
        (METHOD, json!({"only_removed":true})),
        (METHOD, json!({"only_removed":true,"changes":true})),
        ("flow.overview", json!({"changes":true})),
    ] {
        let corr = request(&mut harness, route, method, params.clone()).await;
        let refused = next(&mut harness).await;
        assert_eq!(
            (refused.header.corr, refused.header.ty),
            (corr, FrameType::Error),
            "{method} {params}"
        );
        let error: Value = serde_json::from_slice(&refused.body).unwrap();
        assert_eq!(error["code"], "invalid_params");
    }
    let whole = json!({"changes":false,"include_removed":true});
    let corr = request(&mut harness, route, METHOD, whole).await;
    snapshot(&mut harness, corr).await;
    harness.shutdown().await;
}
