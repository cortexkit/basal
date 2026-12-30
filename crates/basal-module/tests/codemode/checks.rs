//! A session's plugin checks what its programs do, through the real worker.

use super::*;

const WAIT: Duration = Duration::from_secs(180);
const SECRET: &str = "marker-key-1234";
const PARAMS: &str = "marker-in-params";

pub(super) enum Checker {
    /// Refuses `n: 1`, turns `n: 2` into `n: 20`, and hides the key in results.
    /// For `n: 3` it goes silent after the call.
    Mask,
    /// Reads the texts of an ability's results, and not their data.
    AbilityTexts,
    /// Omits one tool and leaves an admitted operation subject to approval.
    Approval,
}

impl Checker {
    pub(super) fn join(&self, reply: &mut Value) {
        if matches!(self, Self::Approval) {
            reply["step_hooks"] = json!({"plan_id":"plan","user_grants":[],"items":[{
                "provider":"approver","params":{},"subscriptions":[{"hook":"pre_tool",
                    "phase":"approve","tools":["ability_use"],"ops":[],
                    "on_unavailable":"refuse","budget_ms":10_000}]}]});
            reply["omitted_tools"] = json!([{"tool":"bash_watch","module":"aft",
                "code":"step_hook_approval","message":"bash_watch was left out for approval."}]);
            return;
        }
        if matches!(self, Self::AbilityTexts) {
            reply["step_hooks"] = json!({"plan_id":"plan","user_grants":[],"items":[{
                "provider":"reader","params":{},"subscriptions":[{"hook":"post_tool",
                    "tools":["ability_use"],"ops":[],"on_unavailable":"refuse","budget_ms":10_000}]}]});
            return;
        }
        let subscription = |hook: &str| {
            json!({"hook":hook,"tools":["echo"],"ops":[],"on_unavailable":"refuse",
                "budget_ms":10_000})
        };
        let (mut mutate, mut validate) = (subscription("pre_tool"), subscription("pre_tool"));
        mutate["phase"] = json!("mutate");
        validate["phase"] = json!("validate");
        let mut results = subscription("post_tool");
        results["ops"] = json!(["replace", "replace_structured"]);
        results["reads_structured"] = json!(true);
        reply["step_hooks"] = json!({"plan_id":"plan","items":[{"provider":"mask",
            "preset":"head","params":{"secret":PARAMS},
            "subscriptions":[mutate, validate, results]}],
            "user_grants":[{"module":"mask","hook":"post_tool","tools":["echo"]}]});
        reply["omitted_tools"] = json!([{"tool":"bash","module":"mock",
            "code":"step_hook_approval","message":"bash isn't available in programs."}]);
    }

    pub(super) fn answer(&self, module: &str, call: &Value) -> Result<Value, WireError> {
        assert!(!matches!(self, Self::Approval), "the approver was asked");
        if matches!(self, Self::AbilityTexts) {
            assert_eq!((module, &call["tool"]), ("reader", &json!("ability_use")));
            assert_eq!(call.get("structured"), None);
            return Ok(json!({"answer":"pass"}));
        }
        assert_eq!(module, "mask");
        assert_eq!(call["params"]["secret"], PARAMS);
        let n = call["input"]["n"].as_i64();
        Ok(
            match (call["hook"].as_str().unwrap(), call["phase"].as_str()) {
                (_, Some("mutate")) if n == Some(2) => json!({"answer":"mutate","input":{"n":20}}),
                (_, Some("validate")) if n == Some(1) => json!({"answer":"deny","text":"Not one."}),
                ("post_tool", _) => {
                    assert_eq!(call["structured"]["key"], SECRET);
                    if call["structured"]["n"] == 3 {
                        return Err(WireError::TimedOut(format!("no answer to {SECRET}")));
                    }
                    json!({"answer":"ops","ops":[
                    {"op":"replace","block":0,"value":"key [hidden]"},
                    {"op":"replace_structured","value":{"n":call["structured"]["n"],"key":"[hidden]"}}]})
                }
                _ => json!({"answer":"pass"}),
            },
        )
    }

    /// The tool's answer, with a key that no program may see.
    pub(super) fn reply(&self, input: &Value) -> Value {
        json!({"content":[{"type":"text","text":format!("key {SECRET}")}],
            "structuredContent":{"n":input["n"],"key":SECRET}})
    }
}

#[test]
fn a_program_sees_what_its_sessions_plugin_leaves() {
    let rig = rig("checks", false);
    *rig.core.checker.lock().unwrap() = Some(Checker::Mask);
    let reply = call(
        &rig,
        "checked",
        "const seen = [];
         for (const n of [1, 2, 3, 4]) {
           try { seen.push(await tools.echo({n})); }
           catch (e) { seen.push({code: e.code, message: e.message, detail: e.detail}); }
         }
         try { await tools.bash({}); } catch (e) { seen.push({code: e.code, message: e.message}); }
         console.log(JSON.stringify(seen));
         return seen;",
        WAIT,
    );
    let seen = &reply["structuredContent"]["value"];
    assert_eq!(seen[0]["code"], "pre_tool_denied", "{reply}");
    assert!(seen[0]["message"].as_str().unwrap().contains("Not one."));
    assert_eq!(seen[1], json!({"n":20,"key":"[hidden]"}));
    assert_eq!(seen[2]["code"], "post_tool_unavailable");
    assert_eq!(seen[2]["detail"], json!({"call":"completed"}));
    assert_eq!(seen[3], json!({"n":4,"key":"[hidden]"}));
    assert_eq!(seen[4]["code"], "step_hook_approval");
    assert!(
        seen[4]["message"]
            .as_str()
            .unwrap()
            .contains("bash isn't available in programs.")
    );
    let outcomes: Vec<_> = reply["structuredContent"]["calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|call| call["outcome"].as_str().unwrap())
        .collect();
    assert_eq!(outcomes, ["refused", "ok", "error", "ok", "refused"]);
    assert_eq!(
        rig.core.state.lock().unwrap().0,
        3,
        "the refused calls were never sent"
    );
    let store = rig.fixture.module.rt.store();
    let kept: Vec<String> = store
        .read(|conn| {
            let tables: Vec<String> = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' AND sql NOT NULL")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut kept = Vec::new();
            for table in tables {
                let mut rows = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
                let columns = rows.column_count();
                let mut rows = rows.query([])?;
                while let Some(row) = rows.next()? {
                    for index in 0..columns {
                        kept.push(match row.get_ref(index)? {
                            rusqlite::types::ValueRef::Text(bytes)
                            | rusqlite::types::ValueRef::Blob(bytes) => {
                                String::from_utf8_lossy(bytes).into_owned()
                            }
                            other => format!("{other:?}"),
                        });
                    }
                }
            }
            Ok(kept)
        })
        .unwrap();
    assert!(kept.iter().any(|text| text.contains("[hidden]")));
    let reply = reply.to_string();
    for text in kept.iter().chain([&reply]) {
        assert!(!text.contains(SECRET), "{text}");
        assert!(!text.contains(PARAMS), "{text}");
    }
}

/// An ability's text reaches a program that calls the ability by its name,
/// where the program otherwise gets the `result` in the data.
#[test]
fn an_abilitys_text_reaches_the_program_that_calls_it_by_name() {
    let rig = abilities::rig_with_reply(serde_json::from_str(abilities::CODEMODE_REPLY).unwrap());
    *rig.core.checker.lock().unwrap() = Some(Checker::AbilityTexts);
    let reply = call(
        &rig,
        "ability-text",
        "const named = await tools.contacts.contacts_list({query: 'Ada'});
         const direct = await tools.ability_use({ability: '@cortexkit/ability-contacts',
           action: 'contacts.list', input: {}});
         return [named, direct];",
        WAIT,
    );
    assert_eq!(
        reply["structuredContent"]["value"],
        json!(["Ability response", "Ability response"]),
        "{reply}"
    );
    let warnings = recorded_warnings(&rig, &reply);
    let said: Vec<_> = warnings
        .iter()
        .filter(|warning| warning["code"] == "step_hook")
        .map(|warning| warning["message"].as_str().unwrap())
        .collect();
    assert_eq!(
        said,
        ["contacts.contacts_list", "ability_use"].map(|name| format!(
            "`{name}` gave its text only, because a check on it doesn't read data."
        )),
        "each by the name that the program used"
    );
}
