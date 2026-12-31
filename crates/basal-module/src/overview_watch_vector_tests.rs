//! Generates and checks the samples in `test-vectors/flows-overview-watch-v2`.
use super::changes::{MANY, add, uninstall};
use super::*;
use crate::cause_samples;

async fn refusal(harness: &mut ModuleHarness, route: RouteHandle, params: Value) -> Value {
    let corr = request(harness, route, METHOD, params).await;
    let frame = harness.read_reply(route, corr).await;
    assert_eq!(frame.header.ty, FrameType::Error, "{frame:?}");
    json!({"error": serde_json::from_slice::<Value>(&frame.body).unwrap()})
}

async fn vectors() -> (BTreeMap<&'static str, Value>, Value) {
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
    let changes_read = f.read(&Caller::OperatorApp, json!({}));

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
    (values, changes_read)
}

#[tokio::test(start_paused = true)]
async fn overview_watch_v2_vectors_match_real_handler_and_sha256sums() {
    let (mut values, changes_read) = vectors().await;
    let changes = &values["changes.json"];
    assert_eq!(values["snapshot.json"]["frame"], "snapshot");
    assert_eq!(changes["frame"], "changes");
    assert_eq!(changes["base"], values["snapshot.json"]["digest"]);
    assert_eq!(changes["gone"], json!(["flow-b"]));
    assert_eq!(values["fallback-snapshot.json"]["frame"], "snapshot");

    let changes = legacy_watch_changes(
        changes.clone(),
        &values["snapshot.json"]["body"],
        &changes_read,
    );
    values.insert("changes.json", changes);
    for name in ["snapshot.json", "fallback-snapshot.json"] {
        let frame = values.get_mut(name).unwrap();
        *frame = legacy_watch_snapshot(std::mem::take(frame));
    }
    crate::phone_vector_rows::strip_new_phone_fields(
        values.get_mut("overview-only-removed.json").unwrap(),
    );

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

#[tokio::test(start_paused = true)]
async fn overview_watch_vectors_carry_run_causes_in_snapshots_and_changes() {
    let f = Fixture::new();
    add(&f, &MANY);
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    let corr = request(&mut harness, route, METHOD, json!({"changes":true})).await;
    let opened = snapshot(&mut harness, corr).await;
    let recorded: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/flows-overview-watch-v2/snapshot.json"
    ))
    .unwrap();
    assert_eq!(
        legacy_watch_snapshot(opened.clone()),
        recorded,
        "starting snapshot for the changes frame"
    );
    let clock = &f.clock;
    clock.set(T0 + 1_000);
    f.module
        .rt
        .fixture_run(
            "watch-failed",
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
            "watch-failed",
            basal_core::RunState::Failed,
            None,
            Some(("script", "synthetic failure")),
        )
        .unwrap();
    tokio::time::advance(WINDOW).await;
    let frame = next(&mut harness).await;
    assert_eq!(
        (frame.header.corr, frame.header.ty),
        (corr, FrameType::StreamData)
    );
    let changed: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(changed["frame"], "changes");
    assert_eq!(changed["base"], opened["digest"]);
    let read = f.read(&Caller::OperatorApp, json!({}));
    let full = request(&mut harness, route, METHOD, json!({})).await;
    let snapshot = snapshot(&mut harness, full).await;
    assert_eq!(snapshot["body"], read);
    assert_eq!(snapshot["digest"], changed["digest"]);
    assert_eq!(
        snapshot["digest"],
        format!("{:x}", Sha256::digest(serde_json::to_vec(&read).unwrap()))
    );
    let row = read["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == FLOW)
        .unwrap();
    assert_eq!(&changed["flows"][0], row);
    assert_eq!(
        row["last_run"]["causes"],
        json!([{"code":"run_failed","group":"other"}])
    );
    cancel(&mut harness, route, corr).await;
    cancel(&mut harness, route, full).await;

    f.module
        .rt
        .store()
        .write(|tx| Ok(tx.execute("UPDATE installs SET manifest='[]' WHERE flow_id=?1", [FLOW])?))
        .unwrap();
    let watch = refusal(&mut harness, route, json!({})).await;
    let corr = request(&mut harness, route, "flow.overview", json!({})).await;
    let frame = harness.read_reply(route, corr).await;
    assert_eq!(frame.header.ty, FrameType::Error);
    assert_eq!(
        watch["error"],
        serde_json::from_slice::<Value>(&frame.body).unwrap()
    );
    assert_eq!(
        watch["error"]["detail"]["causes"],
        json!([{"code":"flow_read_failed","group":"other"}])
    );
    harness.shutdown().await;

    let mut legacy_changed = changed.clone();
    let mut legacy_error = watch["error"].clone();
    let mut legacy_snapshot = snapshot["body"].clone();
    cause_samples::legacy_overview(&mut legacy_changed);
    cause_samples::legacy_error(&mut legacy_error);
    cause_samples::legacy_overview(&mut legacy_snapshot);
    let mut expected = opened["body"].clone();
    expected["as_of_ms"] = json!(T0 + 1_000);
    let run_row = expected["flows"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["flow_id"] == FLOW)
        .unwrap();
    run_row["last_run"] = json!({"at_ms":T0 + 1_000,"outcome":"failed"});
    assert_eq!(legacy_changed["flows"], json!([run_row]));
    assert_eq!(legacy_snapshot, expected);
    assert_eq!(
        legacy_error,
        json!({"code":"internal","message":"corrupt store value: manifest does not decode: invalid length 1, expected struct Manifest with 32 elements at line 1 column 2"})
    );
    cause_samples::pin(
        "watch.json",
        &json!({"snapshot":legacy_watch_snapshot(snapshot),
             "changes":legacy_watch_changes(changed, &opened["body"], &read),"error":watch["error"]}),
    );
}
