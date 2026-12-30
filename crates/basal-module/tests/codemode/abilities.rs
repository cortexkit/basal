use super::*;

const CODEMODE_REQUEST: &str =
    include_str!("../../../../test-vectors/ability-access-v1/list.codemode.request.json");
pub(super) const CODEMODE_REPLY: &str =
    include_str!("../../../../test-vectors/ability-access-v1/list.codemode.reply.json");
const FOREIGN_AGENT: &str =
    include_str!("../../../../test-vectors/ability-access-v1/list.foreign-agent.reply.json");

pub(super) struct Provider {
    reply: Value,
    reads: usize,
    listed: Option<mpsc::Sender<()>>,
    calls: Vec<(String, Value)>,
}

impl Provider {
    pub(super) fn list(&mut self, op: &str, params: Value) -> Result<Value, WireError> {
        assert_eq!(
            json!({"method": op, "params": params}),
            serde_json::from_str::<Value>(CODEMODE_REQUEST).unwrap()
        );
        self.reads += 1;
        if let Some(listed) = self.listed.take() {
            listed.send(()).unwrap();
        }
        self.reply
            .get("result")
            .cloned()
            .ok_or_else(|| WireError::Unreadable("missing management result".into()))
    }

    pub(super) fn call(&mut self, name: &str, input: Value) -> Value {
        let reply = match name {
            "browser_use" => json!({
                "structuredContent": {"browser": input},
                "content": [{"type":"text","text":"Browser response"}],
            }),
            "ability_use" if input["input"]["refuse"] == true => json!({
                "content": [{"type":"text","text":"Try again after the approval"}],
                "structuredContent": {"consent":"approved"}, "isError": true, "errorCode": "not_started",
            }),
            "ability_use" => json!({
                "content": [{"type":"text","text":"Ability response"}],
                "structuredContent": {"ability": input["ability"],
                "action": input["action"], "version": "1.0.0", "result": {"items": ["Ada"]}},
            }),
            other => panic!("unexpected tool {other}"),
        };
        self.calls.push((name.into(), input));
        reply
    }
}

pub(super) fn rig_with_reply(reply: Value) -> Rig {
    let rig = rig("codemode-abilities", false);
    *rig.core.abilities.lock().unwrap() = Some(Provider {
        reply,
        reads: 0,
        listed: None,
        calls: Vec::new(),
    });
    rig
}

pub(super) fn entries() -> Vec<basal_host::run_scope::CatalogEntry> {
    ["ability_use", "browser_use"]
        .into_iter()
        .map(|name| basal_host::run_scope::CatalogEntry {
            tool: name.into(),
            module: "cerebellum".into(),
            op: name.into(),
        })
        .collect()
}

pub(super) fn catalog() -> Value {
    json!({"modules":[{"module_id":"cerebellum","capabilities":{"provides":["call-modes/v1"]},"roles":[{
        "role":"tool_provider","identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false,
        "tools":[{"name":"ability_use","execution_mode":"mutating","schema":{
            "type":"object","required":["ability","action","input"],"additionalProperties":false,
            "properties":{"ability":{"type":"string"},"action":{"type":"string"},"input":{"type":"object"}}
        }},{"name":"browser_use","execution_mode":"mutating","schema":{"type":"object"}}]
    }]}]})
}

pub(super) fn role_catalog() -> Value {
    let tools: Vec<_> = entries().into_iter().map(|entry| json!({
        "name": entry.op, "schema_digest": "0".repeat(64), "semantics":1,
        "capabilities":[], "input_schema":{}, "result_format":"tool-result/v1", "modes":["codemode"],
    })).collect();
    json!({"generation":"test","catalog_digest":"test","tools":tools})
}

#[test]
fn diagnostic_only_tools_and_abilities_are_get_only() {
    for (fillers, id) in [(19, "small-diagnostics"), (20, "large-diagnostics")] {
        let rig = rig_with_reply(serde_json::from_str(CODEMODE_REPLY).unwrap());
        *rig.core.checker.lock().unwrap() = Some(checks::Checker::Approval);
        let filler_names: Vec<_> = (0..fillers).map(|i| format!("filler_{i:02}")).collect();
        rig.core
            .extra_entries
            .lock()
            .unwrap()
            .extend(
                filler_names
                    .iter()
                    .map(|name| basal_host::run_scope::CatalogEntry {
                        tool: name.clone(),
                        module: "cerebellum".into(),
                        op: "browser_use".into(),
                    }),
            );
        let reply = call(
            &rig,
            id,
            r#"
            const reflect = (object, key) => [key in object, Object.hasOwn(object, key),
                Object.getOwnPropertyDescriptor(object, key) === undefined];
            const refusal = async (call) => {
                try { await call(); } catch (e) { return [e.name, e.code, e.message, e.outcome, e.detail]; }
            };
            const miss = (get) => {
                try { get(); } catch (e) { return [e.name, e.message]; }
            };
            return {
                keys: Object.keys(tools),
                ownKeys: Reflect.ownKeys(tools),
                frozen: Object.isFrozen(tools) && Object.isFrozen(tools.contacts),
                frozenCalls: [tools.browser_use, tools.bash_watch, tools.contacts.contacts_list].every(Object.isFrozen),
                top: ['bash_watch', 'ability_use', 'contacts'].map(key => reflect(tools, key)),
                actions: Object.keys(tools.contacts),
                action: reflect(tools.contacts, 'contacts_list'),
                miss: miss(() => tools.browser_watch),
                actionMiss: miss(() => tools.contacts.contacts_lis),
                omitted: await refusal(() => tools.bash_watch({})),
                admitted: await refusal(() => tools.ability_use({})),
                alias: await refusal(() => tools.contacts.contacts_list({query: 'Ada'})),
            };
            "#,
            Duration::from_secs(30),
        );
        let run = &reply["structuredContent"];
        assert_eq!(run["status"], "completed", "{reply}");
        let value = &run["value"];
        let keys: Vec<_> = std::iter::once("browser_use".to_owned())
            .chain(filler_names)
            .collect();
        assert_eq!(value["keys"], json!(keys), "{id}");
        assert_eq!(value["ownKeys"], json!(keys), "{id}");
        assert_eq!(value["frozen"], true);
        assert_eq!(value["frozenCalls"], true);
        assert_eq!(
            value["top"],
            json!([
                [false, false, true],
                [false, false, true],
                [false, false, true]
            ])
        );
        assert_eq!(value["actions"], json!([]));
        assert_eq!(value["action"], json!([false, false, true]));
        let listing = if keys.len() == 20 {
            format!(" Available tools: {} (20).", keys.join(", "))
        } else {
            " Similar: browser_use. Object.keys(tools) lists all 21.".to_owned()
        };
        assert_eq!(
            value["miss"],
            json!([
                "TypeError",
                format!(
                    "tools.browser_watch is not available in this codemode run.{listing} Not every tool is available inside programs; call a missing one directly, outside the program. To wait inside a program, use waitFor or sleep."
                )
            ])
        );
        assert_eq!(
            value["actionMiss"],
            json!([
                "TypeError",
                "tools.contacts.contacts_lis is not available in this codemode run. Object.keys(tools.contacts) lists all 0."
            ])
        );
        assert_eq!(
            value["omitted"],
            json!([
                "HostError", "step_hook_approval", "bash_watch was left out for approval.", "refused", {"module":"aft"}
            ])
        );
        assert_eq!(
            value["admitted"],
            json!([
                "HostError",
                "step_hook_approval",
                "ability_use isn't available in programs: a module asks a person to approve this tool's calls, and a program can't wait for that.",
                "refused",
                null
            ])
        );
        assert_eq!(value["alias"], value["admitted"]);
        assert_eq!(run["call_count"], 3);
        assert!(
            rig.core
                .abilities
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .calls
                .is_empty()
        );
        assert_eq!(rig.core.state.lock().unwrap().0, 0);
    }
}

#[test]
fn approval_blocked_original_spelling_does_not_get_a_hint() {
    let rig = rig_with_reply(serde_json::from_str(CODEMODE_REPLY).unwrap());
    *rig.core.checker.lock().unwrap() = Some(checks::Checker::Approval);
    let entry = basal_host::run_scope::CatalogEntry {
        tool: "ability-use-extra".into(),
        module: "cerebellum".into(),
        op: "ability_use".into(),
    };
    rig.core.extra_entries.lock().unwrap().push(entry);
    let result = call(
        &rig,
        "blocked-original-name",
        "return tools['ability-use-extra'];",
        Duration::from_secs(30),
    );
    let error = &result["structuredContent"]["error"];
    assert_eq!(error["code"], "script", "{result}");
    let message = error["message"].as_str().unwrap();
    assert!(
        message.contains("Available tools: browser_use (1)."),
        "{message}"
    );
    assert!(!message.contains("ability_use_extra"), "{message}");
}

#[test]
fn codemode_ability_list_supplies_names_and_routes_calls_without_shadowing_tools() {
    let rig = rig_with_reply(serde_json::from_str(CODEMODE_REPLY).unwrap());
    let reply = call(
        &rig,
        "named-abilities",
        r#"
        const keys = Object.keys(tools);
        const contacts = Object.keys(tools.contacts);
        const result = await tools.contacts.contacts_list({query: 'Ada'});
        let refusal;
        try { await tools.contacts.contacts_list({refuse: true}); }
        catch (e) { refusal = [e.code, e.detail]; }
        const browser = await tools.browser_use({page: 'sample'});
        return {keys, contacts, result, refusal, browser};
    "#,
        Duration::from_secs(30),
    );
    let run = &reply["structuredContent"];
    assert_eq!(run["status"], "completed", "{reply}");
    assert_eq!(
        run["value"],
        json!({
            "keys":["ability_use", "browser_use", "contacts", "reminders"],
            "contacts":["contacts_get", "contacts_list", "groups_list"],
            "result":{"items":["Ada"]}, "refusal":["not_started", {"consent":"approved"}],
            "browser":{"browser":{"page":"sample"}},
        })
    );
    assert_eq!(run["call_count"], 3);
    assert_eq!(run["calls"][0]["tool"], "ability_use");
    assert_eq!(run["calls"][1]["tool"], "ability_use");
    let warnings = recorded_warnings(&rig, &reply);
    let conflicts: Vec<_> = warnings
        .iter()
        .filter(|w| w["code"] == "ability_name_unavailable")
        .collect();
    assert_eq!(conflicts.len(), 3, "{warnings:?}");
    for (ability, name, reason) in [
        (
            "@acme/ability-browser-notes",
            "browser_use",
            "matches a tool",
        ),
        ("@acme/ability-planner", "calendar", "multiple abilities"),
        (
            "@cortexkit/ability-calendar",
            "calendar",
            "multiple abilities",
        ),
    ] {
        assert!(
            conflicts.iter().any(|w| w["ability"] == ability
                && w["name"] == name
                && w["message"].as_str().unwrap().contains(reason)),
            "missing clash for {ability}: {warnings:?}"
        );
    }
    let provider = rig.core.abilities.lock().unwrap();
    let provider = provider.as_ref().unwrap();
    assert_eq!(provider.reads, 1);
    let scopes = rig.core.catalog_scopes.lock().unwrap();
    assert_eq!(
        scopes.len(),
        2,
        "role.describe and tool.catalog: {scopes:?}"
    );
    assert_eq!(
        provider.calls,
        [
            (
                "ability_use".to_owned(),
                json!({"ability":"@cortexkit/ability-contacts", "action":"contacts.list", "input":{"query":"Ada"}})
            ),
            (
                "ability_use".to_owned(),
                json!({"ability":"@cortexkit/ability-contacts", "action":"contacts.list", "input":{"refuse":true}})
            ),
            ("browser_use".to_owned(), json!({"page":"sample"})),
        ]
    );
}

/// The provider answers with its tool list only after the ability list was
/// asked for, so this ends only if neither read waits for the other.
#[test]
fn the_ability_list_is_read_alongside_the_tool_lists() {
    let rig = rig_with_reply(serde_json::from_str(CODEMODE_REPLY).unwrap());
    let (listed, held) = mpsc::channel();
    rig.core.abilities.lock().unwrap().as_mut().unwrap().listed = Some(listed);
    *rig.core.hold_catalog.lock().unwrap() = Some(held);
    let reply = call(
        &rig,
        "abilities-alongside",
        "return Object.keys(tools);",
        Duration::from_secs(30),
    );
    assert_eq!(
        reply["structuredContent"]["value"],
        json!(["ability_use", "browser_use", "contacts", "reminders"]),
        "{reply}"
    );
}

#[test]
fn compact_missing_tool_errors_suggest_callable_ability_actions() {
    let operations: Vec<_> = (0..19)
        .map(|i| format!("calendars.item_{i}"))
        .chain(["events.get", "events.list"].map(str::to_owned))
        .collect();
    let rig = rig_with_reply(json!({"result":{"abilities":[
        {"ability":"@acme/ability-calendar", "namespace":"calendar", "operations":operations},
    ]}}));
    let reply = call(
        &rig,
        "missing-action",
        "return await tools.calendar.events_save({});",
        Duration::from_secs(30),
    );
    let run = &reply["structuredContent"];
    assert_eq!(run["status"], "failed", "{run}");
    assert_eq!(run["error"]["code"], "script");
    assert_eq!(run["call_count"], 0);
    assert_eq!(
        run["error"]["message"],
        "TypeError: tools.calendar.events_save is not available in this codemode run. Similar: calendar.events_get, calendar.events_list. Object.keys(tools.calendar) lists all 21.\nat line 1: return await tools.calendar.events_save({});"
    );
}

#[test]
fn codemode_ability_list_refusal_leaves_ability_use_callable() {
    let rig = rig_with_reply(serde_json::from_str(FOREIGN_AGENT).unwrap());
    let reply = call(
        &rig,
        "refused-list",
        r#"
        const answer = await tools.ability_use({ability: '@cortexkit/ability-contacts', action: 'contacts.list', input: {}});
        return [Object.keys(tools), answer.ability, answer.action, answer.result];
    "#,
        Duration::from_secs(30),
    );
    let run = &reply["structuredContent"];
    assert_eq!(run["status"], "completed", "{reply}");
    assert_eq!(
        run["value"],
        json!([
            ["ability_use", "browser_use"], "@cortexkit/ability-contacts", "contacts.list", {"items":["Ada"]}
        ])
    );
    assert_eq!(
        rig.core.abilities.lock().unwrap().as_ref().unwrap().reads,
        1
    );
}

#[test]
fn codemode_ability_list_omits_unnamed_abilities_and_colliding_actions() {
    let rig = rig_with_reply(json!({"result":{"abilities":[
        {"ability":"@acme/ability-unnamed", "operations":["sample.read"]},
        {"ability":"@acme/ability-agenda", "namespace":"agenda", "operations":["item.get", "item_get", "item.list"]},
        {"ability":"@acme/ability-archive", "namespace":"archive", "operations":["item.get", "item_get"]},
    ]}}));
    let reply = call(
        &rig,
        "colliding-actions",
        "return [Object.keys(tools), Object.keys(tools.agenda), Object.keys(tools.archive)];",
        Duration::from_secs(30),
    );
    let run = &reply["structuredContent"];
    assert_eq!(run["status"], "completed", "{reply}");
    assert_eq!(
        run["value"],
        json!([
            ["ability_use", "browser_use", "agenda", "archive"],
            ["item_list"],
            []
        ])
    );
    let warnings = recorded_warnings(&rig, &reply);
    for name in ["agenda.item_get", "archive.item_get"] {
        assert!(
            warnings.iter().any(|w| w["name"] == name
                && w["message"]
                    .as_str()
                    .unwrap()
                    .contains("item.get, item_get")),
            "{warnings:?}"
        );
    }
}
