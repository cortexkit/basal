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

const REMOVAL_REPLY: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-tool-catalog-removed-v1/removed.reply.json");
const REMOVAL_REQUEST: &[u8] =
    include_bytes!("../../../../test-vectors/plexus-tool-catalog-removed-v1/removed.request.json");

pub(super) struct RemovalCatalog {
    pub advertises: bool,
    pub reply: Value,
}

fn rig_with_removal_catalog(tag: &str, advertises: bool) -> Rig {
    let rig = rig(tag, false);
    *rig.core.removal_catalog.lock().unwrap() = Some(RemovalCatalog {
        advertises,
        reply: serde_json::from_slice(REMOVAL_REPLY).unwrap(),
    });
    rig
}

fn extend_removal_catalog(rig: &Rig, names: impl IntoIterator<Item = String>) {
    let mut catalog = rig.core.removal_catalog.lock().unwrap();
    let tools = catalog.as_mut().unwrap().reply["tools"]
        .as_array_mut()
        .unwrap();
    let mut entries = rig.core.extra_entries.lock().unwrap();
    for name in names {
        tools.push(json!({
            "name": name, "schema_digest": "0".repeat(64), "semantics": 1,
            "capabilities": [], "input_schema": {}, "modes": ["codemode"],
        }));
        entries.push(basal_host::run_scope::CatalogEntry {
            tool: name.clone(),
            module: "plexus".into(),
            op: name,
        });
    }
}

const CLOSING: &str = "Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep.";

#[test]
fn compact_missing_tool_errors_keep_provider_notes_before_the_catalog_pointer() {
    let rig = rig_with_removal_catalog("compact-missing-tool", true);
    extend_removal_catalog(
        &rig,
        (0..348)
            .map(|i| format!("linear_list_{i}"))
            .chain(["linear_UpdateIssue", "linear_CreateIssue"].map(str::to_owned)),
    );
    for (key, hint, similar) in [
        (
            "linear_save_issue",
            "",
            " Similar: linear_CreateIssue, linear_UpdateIssue.",
        ),
        ("linear_publish", "", ""),
        (
            "zeta_Old_Search",
            " Provider note: \"Zeta Workspace Search removed this tool on 21 December 2000. Read the plugin's current tool list.\"",
            " Similar: web_search.",
        ),
    ] {
        let result = call(
            &rig,
            key,
            &format!("return await tools[{key:?}]({{}});"),
            Duration::from_secs(10),
        );
        let run = &result["structuredContent"];
        assert_eq!(run["status"], "failed", "{run}");
        assert_eq!(run["error"]["code"], "script");
        assert_eq!(run["call_count"], 0);
        assert_eq!(
            run["error"]["message"],
            format!(
                "TypeError: tools.{key} is not available in this codemode run.{hint}{similar} Object.keys(tools) lists all 351. {CLOSING}\nat line 1: return await tools[{key:?}]({{}});"
            )
        );
    }
}

#[test]
fn compact_missing_tool_error_keeps_the_original_provider_name_hint() {
    let rig = rig_with_dynamic_tools("compact-original-name-hint");
    let fillers = (0..347).map(|i| {
        let name = format!("linear_list_{i}");
        basal_host::run_scope::CatalogEntry {
            tool: name.clone(),
            module: "mock".into(),
            op: name,
        }
    });
    rig.core.extra_entries.lock().unwrap().extend(fillers);
    let result = call(
        &rig,
        "missing-original",
        "return await tools['notion_notion-search']({});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["error"]["message"],
        format!(
            "TypeError: tools.notion_notion-search is not available in this codemode run. Use tools.notion_notion_search instead. Similar: notion_notion_search. Object.keys(tools) lists all 351. {CLOSING}\nat line 1: return await tools['notion_notion-search']({{}});"
        )
    );
}

#[test]
fn compact_missing_tool_error_bounds_a_small_catalog_of_long_names() {
    let rig = rig_with_removal_catalog("compact-long-names", true);
    extend_removal_catalog(&rig, (0..19).map(|i| format!("{}_{i:02}", "x".repeat(125))));
    let result = call(
        &rig,
        "bounded-list",
        "return await tools.missing({});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["error"]["message"],
        format!(
            "TypeError: tools.missing is not available in this codemode run. Object.keys(tools) lists all 20. {CLOSING}\nat line 1: return await tools.missing({{}});"
        )
    );
}

#[test]
fn removed_tool_catalog_samples_match_pinned_checksums() {
    use sha2::{Digest, Sha256};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/plexus-tool-catalog-removed-v1");
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "861f2cc292f5644d78d93407eeae30559434ab3e4e04edf210aa6f964ae59272"
    );
    for line in sums.lines() {
        let (hash, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash, "{name}");
    }
}

const MISSING: &str = "tools.zeta_Old_Search is not available in this codemode run.";
const AVAILABLE: &str = "Available tools: web_search (1). Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep.";

#[test]
fn removed_tool_catalog_adds_recorded_reason_only_to_the_uncaught_error() {
    let rig = rig_with_removal_catalog("removed-tool-error", true);
    let result = call(
        &rig,
        "missing-tool",
        "return await tools.zeta_Old_Search({});",
        Duration::from_secs(10),
    );
    let run = &result["structuredContent"];
    assert_eq!(run["status"], "failed", "{run}");
    assert_eq!(run["error"]["code"], "script");
    assert_eq!(run["call_count"], 0);
    assert_eq!(
        run["error"]["message"],
        format!(
            "TypeError: {MISSING} Provider note: \"Zeta Workspace Search removed this tool on 21 December 2000. Read the plugin's current tool list.\" {AVAILABLE}\nat line 1: return await tools.zeta_Old_Search({{}});"
        )
    );
    let result = call(
        &rig,
        "caught-missing-tool",
        "try { await tools.zeta_Old_Search({}); } catch (e) { return [Object.keys(tools), e.message]; }",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["value"],
        json!([["web_search"], format!("{MISSING} {AVAILABLE}")])
    );
    let request: Value = serde_json::from_slice(REMOVAL_REQUEST).unwrap();
    assert_eq!(
        *rig.core.catalog_arguments.lock().unwrap(),
        vec![request; 2]
    );
}

#[test]
fn removed_tool_catalog_neither_requests_nor_displays_unsupported_notices() {
    let rig = rig_with_removal_catalog("unsupported-removal-catalog", false);
    let result = call(
        &rig,
        "missing-tool",
        "return await tools.zeta_Old_Search({});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["error"]["message"],
        format!(
            "TypeError: {MISSING} {AVAILABLE}\nat line 1: return await tools.zeta_Old_Search({{}});"
        )
    );
    assert_eq!(
        *rig.core.catalog_arguments.lock().unwrap(),
        [json!({"params": {}})]
    );
}

#[test]
fn removed_tool_catalog_finds_a_hyphenated_name_by_its_program_spelling() {
    let rig = rig_with_removal_catalog("mapped-removal-catalog", true);
    rig.core
        .removal_catalog
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .reply["removed"][0]["name"] = json!("zeta_Old-Search");
    let result = call(
        &rig,
        "missing-tool",
        "return await tools.zeta_Old_Search({});",
        Duration::from_secs(10),
    );
    assert_eq!(
        result["structuredContent"]["error"]["message"],
        format!(
            "TypeError: {MISSING} Provider note: \"Zeta Workspace Search removed this tool on 21 December 2000. Read the plugin's current tool list.\" {AVAILABLE}\nat line 1: return await tools.zeta_Old_Search({{}});"
        )
    );
}
