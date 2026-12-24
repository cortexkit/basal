//! Generates and checks the samples in `test-vectors/flows-overview-watch-v2`.
use super::changes::{MANY, add, uninstall};
use super::*;

async fn refusal(harness: &mut ModuleHarness, route: RouteHandle, params: Value) -> Value {
    let corr = request(harness, route, METHOD, params).await;
    let frame = harness.read_reply(route, corr).await;
    assert_eq!(frame.header.ty, FrameType::Error, "{frame:?}");
    json!({"error": serde_json::from_slice::<Value>(&frame.body).unwrap()})
}

async fn vectors() -> BTreeMap<&'static str, Value> {
    let f = Fixture::new();
    add(&f, &MANY);
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let mut values = BTreeMap::new();
    let corr = request(&mut harness, route, METHOD, json!({"changes":true})).await;
    values.insert("snapshot.json", next(&mut harness).await);

    f.clock.set(T0 + 1_000);
    f.module
        .rt
        .fixture_run(
            "run-watch-synthetic",
            FLOW,
            1,
            "return 1;",
            "{}",
            basal_core::run_records::State::new(T0 + 1_000),
        )
        .unwrap();
    f.module
        .rt
        .fixture_finish(
            "run-watch-synthetic",
            basal_core::RunState::Succeeded,
            None,
            None,
        )
        .unwrap();
    add(&f, &["flow-new"]);
    uninstall(&f, "flow-b");
    f.clock.set(T0 + 3_000);
    tokio::time::advance(WINDOW).await;
    values.insert("changes.json", next(&mut harness).await);

    f.clock.set(T0 + 6_000);
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET manifest=json_set(manifest,'$.title','Renamed synthetic flow') WHERE flow_id<>?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    tokio::time::advance(WINDOW).await;
    values.insert("fallback-snapshot.json", next(&mut harness).await);
    cancel(&mut harness, route, corr).await;
    let mut values: BTreeMap<_, Value> = values
        .into_iter()
        .map(|(name, frame)| {
            assert_eq!(frame.header.ty, FrameType::StreamData, "{name}");
            (name, serde_json::from_slice(&frame.body).unwrap())
        })
        .collect();

    f.clock.set(T0 + 7_000);
    uninstall(&f, "flow-c");
    values.insert(
        "overview-only-removed.json",
        f.read(
            &Caller::OperatorApp,
            json!({"only_removed":true,"removed_limit":1}),
        ),
    );
    for (name, params) in [
        (
            "refusal-changes-with-include-removed.json",
            json!({"changes":true,"include_removed":true}),
        ),
        (
            "refusal-changes-not-boolean.json",
            json!({"changes":"true"}),
        ),
        ("refusal-only-removed.json", json!({"only_removed":true})),
    ] {
        values.insert(name, refusal(&mut harness, route, params).await);
    }
    for _ in 0..MAX_WATCHES {
        let corr = request(&mut harness, route, METHOD, json!({"changes":true})).await;
        snapshot(&mut harness, corr).await;
    }
    values.insert(
        "refusal-watch-limit-reached.json",
        refusal(&mut harness, route, json!({"changes":true})).await,
    );
    harness.shutdown().await;
    values
}

#[tokio::test(start_paused = true)]
async fn overview_watch_v2_vectors_match_real_handler_and_sha256sums() {
    let values = vectors().await;
    let changes = &values["changes.json"];
    assert_eq!(values["snapshot.json"]["frame"], "snapshot");
    assert_eq!(changes["frame"], "changes");
    assert_eq!(changes["base"], values["snapshot.json"]["digest"]);
    assert_eq!(changes["gone"], json!(["flow-b"]));
    assert_eq!(values["fallback-snapshot.json"]["frame"], "snapshot");

    let files: BTreeMap<_, _> = values
        .iter()
        .map(|(name, value)| (*name, serde_json::to_string_pretty(value).unwrap() + "\n"))
        .collect();
    let sums: String = files
        .iter()
        .map(|(name, text)| format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())))
        .collect();
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flows-overview-watch-v2");
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        for (name, text) in &files {
            std::fs::write(dir.join(name), text).unwrap();
        }
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    for (name, text) in &files {
        let committed = std::fs::read_to_string(dir.join(name)).unwrap_or_default();
        assert_eq!(&committed, text, "handler vector drift: {name}");
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
    let names: std::collections::BTreeSet<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected = files.keys().copied().chain(["README.md", "SHA256SUMS"]);
    assert_eq!(names, expected.map(str::to_owned).collect());
}
