use super::*;
use cortexkit_role_tool_display::{
    DisplayKind, DisplayWrite, canonical_body, idempotency_key,
    schema::{join_completion, join_record},
};
use cortexkit_role_tool_provider::views::{ViewEntry, ViewsReply, ViewsRequest};

pub(super) const PEER_ID: &str = "fixture-chat-views";

#[derive(Default)]
pub(super) struct Peer {
    received: Mutex<Vec<Value>>,
    stored: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
    changed: tokio::sync::Notify,
    release_flow_write: (Mutex<bool>, std::sync::Condvar),
}

impl Peer {
    fn attach(core: &MockCore) -> Arc<Self> {
        // Only the watched snapshot advertises this peer. A fresh catalog read
        // must not be used by the display publisher.
        let snapshot = CatalogSnapshot::from_value(json!({"modules":[{
            "module_id": PEER_ID,
            "capabilities":{"provides":["tool-display/v1"]}
        }]}))
        .unwrap();
        let peer = Arc::new(Self::default());
        *core.display_peer.lock().unwrap() = Some(peer.clone());
        *core.cached_catalog.lock().unwrap() = Some(snapshot);
        peer
    }

    pub(super) fn write(&self, arguments: Value) -> Result<Value, WireError> {
        let write: DisplayWrite = serde_json::from_value(arguments.clone()).unwrap();
        let runner = principal("reserved:broca");
        assert_eq!(write.runner, runner);
        self.received.lock().unwrap().push(arguments);
        self.changed.notify_one();

        if write.call_key == "flow-list" {
            // Deliberately never answer the display request until the test has
            // read the independent tool reply. Then refuse this display write.
            let (released, changed) = &self.release_flow_write;
            let (_guard, timeout) = changed
                .wait_timeout_while(released.lock().unwrap(), HARNESS_WAIT, |released| {
                    !*released
                })
                .unwrap();
            assert!(!timeout.timed_out(), "tool reply waited on display.write");
            return Err(WireError::Refused {
                code: "module_warming".into(),
                message: "fixture could not store display data".into(),
            });
        }

        let key = idempotency_key(&principal("reserved:basal"), &write).unwrap();
        let bytes = canonical_body(&write.body).unwrap();
        let mut stored = self.stored.lock().unwrap();
        let outcome = write.write_outcome(stored.get(&key).map(Vec::as_slice), &bytes);
        if outcome.is_ok() {
            stored.entry(key).or_insert(bytes);
        }
        outcome
            .map(|reply| serde_json::to_value(reply).unwrap())
            .map_err(|error| WireError::Refused {
                code: error.code,
                message: error.message,
            })
    }

    async fn wait_for(&self, call: &str, kind: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(value) = self
                    .received
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|value| value["call_key"] == call && value["kind"] == kind)
                    .cloned()
                {
                    break value;
                }
                self.changed.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let received = self.received.lock().unwrap().clone();
            panic!("missing {kind} for {call}; received {received:?}");
        })
    }
}

/// What the tool answers while its results are checked. Nobody may see it.
pub(super) const HIDDEN_TEXT: &str = "marker-hidden-by-a-check";

pub(super) fn hiding_plugin() -> Value {
    json!({"plan_id":"plan","items":[{"provider":"fixture-mask","preset":"head",
        "params":{"secret":HIDDEN_TEXT},"subscriptions":[{"hook":"post_tool","ops":["replace"],
            "on_unavailable":"refuse","budget_ms":10_000}]}],
        "user_grants":[{"module":"fixture-mask","hook":"post_tool","tools":["write_marker"]}]})
}

pub(super) fn hide(module: &str, call: &Value) -> Value {
    assert_eq!(module, "fixture-mask");
    assert!(call["blocks"][0].as_str().unwrap().contains(HIDDEN_TEXT));
    json!({"answer":"ops","ops":[{"op":"replace","block":0,"value":"[hidden]"}]})
}

#[derive(Default)]
pub(super) struct PersonWait {
    first_read: tokio::sync::Notify,
}

impl PersonWait {
    pub(super) fn begin(&self) -> Value {
        json!({"content":[{"type":"text","text":"Waiting for a person"}],"held":{"reason":"login_handoff"}})
    }

    pub(super) fn custody(&self, name: &str) -> Value {
        match name {
            "late_results" => {
                self.first_read.notify_one();
                json!({"entries":[],"cursor":{"provider_incarnation":"test","seq":0},"more":false})
            }
            "tool.withdraw" => json!({"answer":"withdrawn"}),
            _ => panic!("unexpected custody operation {name}"),
        }
    }
}

const HISTORY: [(&str, &str); 5] = [
    (
        "codemode",
        include_str!("../../src/schema_history/codemode-c917d2eb.json"),
    ),
    (
        "codemode",
        include_str!("../../src/schema_history/codemode-30a862f9.json"),
    ),
    (
        "flow",
        include_str!("../../src/schema_history/flow-f562e8b9.json"),
    ),
    (
        "flow",
        include_str!("../../src/schema_history/flow-52afe0a4.json"),
    ),
    (
        "flow",
        include_str!("../../src/schema_history/flow-8a9a9830.json"),
    ),
];

fn pin_for(tool: &cortexkit_role_tool_provider::catalog::CatalogTool) -> String {
    use cortexkit_role_tool_provider::call::SchemaPin;
    SchemaPin::new(&tool.name, &tool.schema_digest, tool.semantics)
        .encode()
        .unwrap()
}

async fn catalog(route: &Route) -> HashMap<String, String> {
    let reply: cortexkit_role_tool_provider::catalog::CatalogAnswer = serde_json::from_value(
        response(route, json!({"name":"tool.catalog","arguments":{}})).await,
    )
    .unwrap();
    reply
        .tools
        .iter()
        .map(|tool| (tool.name.clone(), pin_for(tool)))
        .collect()
}

fn save_sample(name: &str, sample: &Value) {
    if let Some(dir) = std::env::var_os("BASAL_TOOL_DISPLAY_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut bytes = serde_json::to_vec_pretty(sample).unwrap();
        bytes.push(b'\n');
        std::fs::write(dir.join(name), bytes).unwrap();
    }
}

fn check_write(views: &ViewsReply, value: &Value) {
    let write: DisplayWrite = serde_json::from_value(value.clone()).unwrap();
    let ViewEntry::Manifest(view) = &views.views[&write.schema_pin] else {
        panic!("no view")
    };
    let joined = match write.kind {
        DisplayKind::Record => join_record(write.body.clone(), &view.record_schema),
        DisplayKind::Completion => join_completion(write.body.clone(), &view.record_schema),
        other => panic!("unexpected display kind {other:?}"),
    }
    .unwrap();
    assert_eq!(joined, write.body, "undeclared field in a display body");
}

fn named_write(arguments: Value) -> Value {
    json!({"name":"display.write", "arguments":arguments})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_display_views_and_inline_records() {
    let root = common::scratch("tool-display-inline");
    let subject = Subject {
        foreground: Some(HARNESS_WAIT),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let peer = Peer::attach(&live.core);
    let route = content_route(&subject, &live, principals().stamp("reserved:broca")).await;
    let mut display_stamp = principals().stamp("reserved:broca");
    display_stamp.principal = "reserved:fixture-chat-views".into();
    display_stamp.scope = None;
    let display = content_route(&subject, &live, display_stamp).await;

    let capability = json!("tool-views/v1");
    assert!(
        basal_module::manifest::manifest()
            .capabilities
            .unwrap()
            .provides
            .contains(&"tool-views/v1".into())
    );
    let describe = response(&display, json!({"name":"role.describe","arguments":{}})).await;
    assert!(
        describe["capabilities"]
            .as_array()
            .unwrap()
            .contains(&capability)
    );
    assert!(
        describe["majors"][0]["ops"]
            .as_array()
            .unwrap()
            .contains(&json!("tool.views"))
    );

    let pins = catalog(&route).await;
    let mut wanted = vec![pins["codemode"].clone(), pins["flow"].clone()];
    for (name, schema) in HISTORY {
        let input: Value = serde_json::from_str(schema).unwrap();
        let digest = cortexkit_role_tool_provider::catalog::schema_digest(&input).unwrap();
        wanted.push(
            cortexkit_role_tool_provider::call::SchemaPin::new(name, digest, 1)
                .encode()
                .unwrap(),
        );
    }
    // Served from the release that accepts them, so that a display server
    // which asks again after a rollback still gets them.
    let majors = ["codemode", "flow"].map(|name| {
        let (_, rest) = pins[name].split_once(':').unwrap();
        format!("tp2:{rest}")
    });
    wanted.extend(majors.clone());
    wanted.push("not-a-served-pin".into());
    let reply = response(
        &display,
        json!({"name":"tool.views","arguments":{"pins":wanted}}),
    )
    .await;
    let views: ViewsReply = serde_json::from_value(reply.clone()).unwrap();
    views
        .validate_writer_for(&ViewsRequest::new(wanted.clone()))
        .unwrap();
    assert_eq!(views.views.len(), 10);
    let recorded: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/basal-tool-views-v1.1/tool-views.json"
    ))
    .unwrap();
    let recorded: ViewsReply = serde_json::from_value(recorded).unwrap();
    let with_result_reads: ViewsReply = serde_json::from_str(include_str!(
        "../../../../test-vectors/basal-tool-views-v1.2/tool-views.json"
    ))
    .unwrap();
    assert_eq!(reply["views"]["not-a-served-pin"], "unknown");
    for pin in wanted.iter().take(9) {
        let ViewEntry::Manifest(view) = &views.views[pin] else {
            panic!("pin has no view: {pin}")
        };
        assert!(view.check_pin(pin).unwrap());
        assert!(view.reads.is_empty());
        assert_eq!(view.template, json!({}));
        // Every pin, old ones included, carries the summary words at a higher
        // revision than the wordless views served before, so a display server
        // that kept one of those replaces it instead of seeing a conflict.
        let summary = view.summary.as_ref().expect("view carries summary words");
        summary.validate_for(&view.record_schema).unwrap();
        let is_codemode = view.tool.as_ref().unwrap().name == "codemode";
        assert_eq!(view.template_revision, 2);
        let mut wordless = view.clone();
        wordless.template_revision = 0;
        wordless.summary = None;
        assert_eq!(
            view.compare_with_kept(&wordless),
            cortexkit_role_tool_provider::views::ViewChange::NewerTemplate
        );
        // The two tools changed words in separate releases. A reader that
        // already knows about result reads only needs the automation wording.
        use cortexkit_role_tool_provider::views::ViewChange;
        if let Some(ViewEntry::Manifest(kept)) = recorded.views.get(pin) {
            assert_eq!(
                view.compare_with_kept(kept),
                ViewChange::NewerTemplate,
                "{pin}"
            );
        }
        if let Some(ViewEntry::Manifest(kept)) = with_result_reads.views.get(pin) {
            let expected = if is_codemode {
                ViewChange::Same
            } else {
                ViewChange::NewerTemplate
            };
            assert_eq!(view.compare_with_kept(kept), expected, "{pin}");
        }
        let words = serde_json::to_value(summary).unwrap();
        let expected = if is_codemode {
            json!([{"when":{"field":"action","is":"read_result"},
                 "verb":"Read","now":"Reading","one":"result part","many":"result parts","kind":"read"},
                {"verb":"Ran","now":"Running","one":"program","many":"programs","kind":"command"}])
        } else {
            json!([
                {"when":{"field":"action","is":["list","events"]},
                 "verb":"Checked automations","now":"Checking automations","kind":"housekeeping"},
                {"when":{"field":"action","is":"dry_run"},
                 "verb":"Previewed","now":"Previewing","one":"automation","many":"automations",
                 "same":"flow_id","kind":"read","what":{"field":"flow_id"}},
                {"when":{"field":"action","is":["install","instantiate","enable","disable","end"]},
                 "verb":"Changed","now":"Changing","one":"automation","many":"automations",
                 "same":"flow_id","kind":"edit","what":{"field":"flow_id"}}
            ])
        };
        assert_eq!(words, expected, "summary words for {pin}");
        // Every action the pinned flow tool accepts gets words.
        let tool = view.tool.as_ref().unwrap();
        if let Some(actions) = tool.input_schema["properties"]["action"]["enum"].as_array() {
            for action in actions {
                assert!(
                    words.as_array().unwrap().iter().any(|case| {
                        let is = &case["when"]["is"];
                        is == action || is.as_array().is_some_and(|is| is.contains(action))
                    }),
                    "flow action {action} has no summary words"
                );
            }
        }
    }
    save_sample("tool-views.json", &reply);

    let reply = response(&route, json!({"name":"flow","schema_pin":pins["flow"],"call_key":"flow-list","arguments":{"action":"list"}})).await;
    assert!(reply["content"][0]["text"].is_string());
    assert!(reply["structuredContent"].is_object());
    *peer.release_flow_write.0.lock().unwrap() = true;
    peer.release_flow_write.1.notify_all();
    let flow = peer.wait_for("flow-list", "record").await;
    assert_eq!(flow["body"]["action"], "list");
    assert_eq!(flow["body"]["outcome"], "success");
    assert_eq!(flow["body"]["basal_outcome"], "ok");
    assert_eq!(flow["schema_pin"], pins["flow"]);

    response(
        &route,
        json!({"name":"flow","schema_pin":majors[1],"call_key":"flow-list-major",
            "arguments":{"action":"list"}}),
    )
    .await;
    let by_major = peer.wait_for("flow-list-major", "record").await;
    assert_eq!(by_major["schema_pin"], majors[1]);
    assert_eq!(by_major["body"]["action"], "list");

    let refused = route
        .request(
            json!({"name":"flow","schema_pin":pins["flow"],"call_key":"flow-enable",
        "arguments":{"action":"enable","flow_id":"fixture-flow"}}),
        )
        .await
        .unwrap();
    let ObservedFrame::Error(error) =
        cortexkit_role_tool_provider_conformance::single_terminal(&refused).unwrap()
    else {
        panic!("expected a refusal to enable the nonexistent fixture flow");
    };
    let flow_refusal = peer.wait_for("flow-enable", "record").await;
    assert_eq!(flow_refusal["body"]["action"], "enable");
    assert_eq!(flow_refusal["body"]["flow_id"], "fixture-flow");
    assert_eq!(flow_refusal["body"]["basal_outcome"], "failed");
    assert_eq!(flow_refusal["body"]["error_code"], error.code);

    let reply = response(&route, json!({"name":"codemode","schema_pin":pins["codemode"],"call_key":"program-failed","arguments":{"code":"throw new Error('synthetic program error');"}})).await;
    assert_eq!(reply["isError"], true);
    assert!(
        reply["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("synthetic program error")
    );
    let failed = peer.wait_for("program-failed", "record").await;
    assert_eq!(failed["body"]["outcome"], "error");
    assert_eq!(failed["body"]["basal_outcome"], "failed");
    assert_eq!(failed["body"]["error_code"], reply["errorCode"]);
    assert_eq!(failed["body"]["tools_called"], 0);
    assert_eq!(failed["body"]["held"], false);
    assert_eq!(failed["schema_pin"], pins["codemode"]);

    let marker = root.join("program-ok.marker");
    let code = format!(
        "return await tools.write_marker({{path:{}}});",
        serde_json::to_string(&marker.to_string_lossy()).unwrap()
    );
    let reply = response(
        &route,
        json!({"name":"codemode","schema_pin":pins["codemode"],"call_key":"program-ok","arguments":{"code":code}}),
    )
    .await;
    assert_eq!(reply["structuredContent"]["status"], "completed");
    assert_eq!(reply["structuredContent"]["value"], 42);
    assert_eq!(std::fs::read(marker).unwrap(), b"executed");
    let succeeded = peer.wait_for("program-ok", "record").await;
    assert_eq!(succeeded["body"]["outcome"], "success");
    assert_eq!(succeeded["body"]["basal_outcome"], "ok");
    assert_eq!(succeeded["body"]["tools_called"], 1);
    assert_eq!(succeeded["body"]["held"], false);
    assert!(succeeded["body"].get("error_code").is_none());
    assert_eq!(succeeded["schema_pin"], pins["codemode"]);

    // Neither the reply nor the chat's record has what a check took out.
    live.core
        .results_checked
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let code = code.replace("program-ok.marker", "program-checked.marker");
    let reply = response(
        &route,
        json!({"name":"codemode","schema_pin":pins["codemode"],"call_key":"program-checked","arguments":{"code":code}}),
    )
    .await;
    live.core
        .results_checked
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(reply["structuredContent"]["value"], "[hidden]");
    assert!(!reply.to_string().contains(HIDDEN_TEXT));
    let checked = peer.wait_for("program-checked", "record").await;
    assert_eq!(checked["body"]["outcome"], "success");
    assert_eq!(checked["body"]["tools_called"], 1);
    assert!(!checked.to_string().contains(HIDDEN_TEXT));

    // A result shown in part is a success: the program finished.
    let reply = response(
        &route,
        json!({"name":"codemode","schema_pin":pins["codemode"],"call_key":"program-large",
            "arguments":{"code":"return 'x'.repeat(60000);"}}),
    )
    .await;
    assert_eq!(reply["structuredContent"]["partial"], true);
    let large = peer.wait_for("program-large", "record").await;
    assert_eq!(large["body"]["outcome"], "success");
    assert_eq!(large["body"]["basal_outcome"], "ok");
    assert!(large["body"].get("error_code").is_none());
    assert!(large["body"].get("action").is_none());

    let run_id = reply["structuredContent"]["run_id"].clone();
    let reply = response(
        &route,
        json!({"name":"codemode","schema_pin":pins["codemode"],"call_key":"result-read",
            "arguments":{"run_id":run_id,"offset":59_998}}),
    )
    .await;
    assert_eq!(
        reply["content"][0]["text"],
        "Bytes 59,998 to 60,000 of 60,000 (end)\nxx"
    );
    let read = peer.wait_for("result-read", "record").await;
    assert_eq!(read["body"]["action"], "read_result");
    assert_eq!(read["body"]["outcome"], "success");
    assert_eq!(read["body"]["basal_outcome"], "ok");
    // It ran no program, so it reports no calls.
    assert!(read["body"].get("tools_called").is_none());

    let refused = route
        .request(
            json!({"name":"codemode","schema_pin":pins["codemode"],"call_key":"result-missing",
                "arguments":{"run_id":"no-such-run"}}),
        )
        .await
        .unwrap();
    let ObservedFrame::Error(error) =
        cortexkit_role_tool_provider_conformance::single_terminal(&refused).unwrap()
    else {
        panic!("expected a refusal to read an unknown run");
    };
    assert_eq!(error.code, "run_not_found");
    let missing = peer.wait_for("result-missing", "record").await;
    assert_eq!(missing["body"]["action"], "read_result");
    assert_eq!(missing["body"]["outcome"], "error");
    assert_eq!(missing["body"]["error_code"], "run_not_found");

    for write in [
        &flow,
        &by_major,
        &flow_refusal,
        &failed,
        &succeeded,
        &checked,
        &large,
        &read,
        &missing,
    ] {
        check_write(&views, write);
    }

    drop(live);
    subject.join_stopped().await;
    assert_eq!(
        *peer.received.lock().unwrap(),
        vec![
            flow.clone(),
            by_major.clone(),
            flow_refusal.clone(),
            failed.clone(),
            succeeded.clone(),
            checked.clone(),
            large.clone(),
            read.clone(),
            missing.clone()
        ]
    );
    save_sample(
        "display-writes-inline.json",
        &json!([
            named_write(flow),
            named_write(flow_refusal),
            named_write(failed),
            named_write(succeeded),
            named_write(large),
            named_write(read),
            named_write(missing)
        ]),
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_display_held_record_and_one_completion() {
    let root = common::scratch("tool-display-held");
    let subject = Subject {
        foreground: Some(Duration::ZERO),
        ..Default::default()
    };
    let live = subject.spawn(&root).await.unwrap();
    let peer = Peer::attach(&live.core);
    let person = Arc::new(PersonWait::default());
    *live.core.person_wait.lock().unwrap() = Some(person.clone());
    let route = subject
        .route_with_consumer_capabilities(
            &live,
            &principals().stamp("reserved:broca"),
            &["tool-result/v1".into(), "held-reply/v1".into()],
        )
        .await
        .unwrap();
    let pin = catalog(&route).await.remove("codemode").unwrap();
    let views: ViewsReply = serde_json::from_value(
        response(
            &route,
            json!({"name":"tool.views","arguments":{"pins":[pin]}}),
        )
        .await,
    )
    .unwrap();
    let mut request = json!({"name":"codemode","call_key":"program-held","arguments":{
        "code":"return await tools.write_marker({path:'not-used'});"
    }});
    // Start the run without a pin; the same keyed call will return its held
    // reply with a pin once a person wait is genuinely in progress.
    response(&route, request.clone()).await;
    if tokio::time::timeout(Duration::from_secs(15), person.first_read.notified())
        .await
        .is_err()
    {
        let reply = response(&route, request.clone()).await;
        panic!("provider did not start late-result intake: {reply}");
    }
    request["schema_pin"] = json!(pin);
    let reply = response(&route, request).await;
    assert_eq!(reply["held"]["reason"], "login_handoff");

    let record = peer.wait_for("program-held", "record").await;
    assert_eq!(record["body"]["outcome"], "held");
    assert_eq!(record["body"]["basal_outcome"], "held");
    assert_eq!(record["body"]["held"], true);
    assert_eq!(record["body"]["tools_called"], 1);
    assert_eq!(record["body"]["durationMs"], 0);
    assert_eq!(*peer.received.lock().unwrap(), vec![record.clone()]);

    live.core.clock.advance(1000);
    let withdrawn = response(
        &route,
        json!({"name":"tool.withdraw","arguments":{"call_key":"program-held"}}),
    )
    .await;
    assert_eq!(withdrawn["answer"], "already_started");
    let completion = peer.wait_for("program-held", "completion").await;
    assert_eq!(completion["body"]["outcome"], "error");
    assert_eq!(completion["body"]["basal_outcome"], "failed");
    assert_eq!(completion["body"]["error_code"], "cancelled");
    assert_eq!(completion["body"]["held"], true);
    assert_eq!(completion["body"]["tools_called"], 1);
    assert_eq!(record["schema_pin"], pin);
    assert_eq!(completion["schema_pin"], pin);
    for write in [&record, &completion] {
        check_write(&views, write);
    }

    drop(live);
    subject.join_stopped().await;
    assert_eq!(
        *peer.received.lock().unwrap(),
        vec![record.clone(), completion.clone()]
    );
    save_sample(
        "display-writes-held.json",
        &json!([named_write(record), named_write(completion)]),
    );
    std::fs::remove_dir_all(root).unwrap();
}
