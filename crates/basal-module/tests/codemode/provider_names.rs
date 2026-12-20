use super::*;

pub(super) const DYNAMIC_TOOLS: [&str; 3] = ["notion_notion-search", "other.read-v2", "_A0"];

fn rig_with_dynamic_tools(tag: &str) -> Rig {
    let rig = rig(tag, false);
    rig.core.dynamic_tools.store(true, Ordering::SeqCst);
    rig.core
        .extra_entries
        .lock()
        .unwrap()
        .extend(
            DYNAMIC_TOOLS.map(|name| basal_host::run_scope::CatalogEntry {
                tool: name.into(),
                module: "mock".into(),
                op: name.into(),
            }),
        );
    rig.core.release();
    rig
}

#[test]
fn dynamic_plugin_tools_dispatch_original_ops_and_record_program_names() {
    let rig = rig_with_dynamic_tools("dynamic-plugin-program-names");
    let result = call(
        &rig,
        "dynamic-plugin-program-names",
        r#"
        return [Object.keys(tools), (await tools.notion_notion_search({})).op,
            (await tools.other_read_v2({})).op, (await tools._A0({})).op];
        "#,
        Duration::from_secs(10),
    );
    let run = &result["structuredContent"];
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(
        run["value"],
        json!([
            ["_A0", "echo", "notion_notion_search", "other_read_v2"],
            "notion_notion-search",
            "other.read-v2",
            "_A0"
        ])
    );
    let calls = run["calls"].as_array().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|call| call["tool"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["notion_notion_search", "other_read_v2", "_A0"]
    );
}

#[test]
fn missing_original_provider_name_suggests_only_the_admitted_program_name() {
    let rig = rig_with_dynamic_tools("dynamic-plugin-original-name-hint");
    for (original, hint) in [
        ("notion_notion-search", true),
        ("notion-notion-search", false),
    ] {
        let result = call(
            &rig,
            original,
            &format!("return await tools[{original:?}]({{}});"),
            Duration::from_secs(10),
        );
        let run = &result["structuredContent"];
        assert_eq!(run["status"], "failed", "{run}");
        assert_eq!(run["error"]["code"], "script");
        assert_eq!(run["call_count"], 0);
        let message = run["error"]["message"].as_str().unwrap();
        assert_eq!(
            message.contains("Use tools.notion_notion_search instead."),
            hint,
            "{message}"
        );
        assert!(
            message.contains("Available tools: _A0, echo, notion_notion_search, other_read_v2"),
            "{message}"
        );
    }
}
