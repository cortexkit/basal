use super::*;

const WAIT: Duration = Duration::from_secs(30);

fn object_result(rig: &Rig, result: Value) {
    *rig.core.tool_result.lock().unwrap() = Some(json!({
        "content":[{"type":"text","text":"synthetic fallback"}],
        "structuredContent":result,
    }));
}

#[test]
fn script_diagnostics_show_user_lines_and_safe_result_shapes() {
    let rig = rig("script-diagnostics-lines", false);
    let secret = "SYNTHETIC_VALUE_NOT_FOR_DIAGNOSTICS";
    object_result(
        &rig,
        json!({"byte_size":52,"complete":true,"content":secret,"lines_read":1}),
    );
    for (key, program, location) in [
        (
            "plain",
            "const r = await tools.echo({n:1});\n// Try the wrong result shape.\nconst lines = r.split('\\n');",
            "at line 3: const lines = r.split('\\n');",
        ),
        (
            "comments",
            "// First line\r\n/* Another comment */\r\nconst r = await tools.echo({n:1});\nr.split('\\n');",
            "at line 4: r.split('\\n');",
        ),
        (
            "awaited",
            "const r = await tools.echo({n:1});\nasync function split() {\n  await Promise.resolve();\n  return r.split('\\n');\n}\nawait split();",
            "at line 4:   return r.split('\\n');",
        ),
    ] {
        let reply = call(&rig, key, program, WAIT);
        let run = &reply["structuredContent"];
        let expected = format!(
            "TypeError: not a function\n{location}\nWhat the tools returned last: echo: object with byte_size, complete, content (text), lines_read"
        );
        assert_eq!(run["error"], json!({"code":"script","message":expected}));
        let attached = call(&rig, key, program, WAIT);
        assert_eq!(attached["structuredContent"]["error"], run["error"]);
        for answer in [&reply, &attached] {
            let text = answer["content"][0]["text"].as_str().unwrap();
            assert!(
                text.contains(&format!("Error (script): {expected}\n")),
                "{text}"
            );
        }
        assert!(!reply.to_string().contains(secret));
    }
}

#[test]
fn script_diagnostics_only_show_shapes_for_type_and_runtime_syntax_errors() {
    let rig = rig("script-diagnostics-kinds", false);
    *rig.core.tool_result.lock().unwrap() = Some(json!({
        "content":[{"type":"text","text":"SYNTHETIC_NOT_JSON"}],
    }));
    for (key, program, expected) in [
        (
            "no-tool",
            "const r = {}; r.split('');",
            "TypeError: not a function\nat line 1: const r = {}; r.split('');",
        ),
        (
            "explicit-error",
            "await tools.echo({n:1});\nthrow new Error('x');",
            "Error: x\nat line 2: throw new Error('x');",
        ),
    ] {
        let reply = call(&rig, key, program, WAIT);
        assert_eq!(reply["structuredContent"]["error"]["message"], expected);
    }
    let reply = call(
        &rig,
        "parse",
        "const r = await tools.echo({n:1});\nJSON.parse(r);",
        WAIT,
    );
    let message = reply["structuredContent"]["error"]["message"]
        .as_str()
        .unwrap();
    assert!(message.starts_with("SyntaxError: "), "{message}");
    assert!(
        message.ends_with("\nat line 2: JSON.parse(r);\nWhat the tools returned last: echo: text"),
        "{message}"
    );
}

#[test]
fn script_diagnostics_bound_and_escape_wide_or_nested_shapes() {
    let rig = rig("script-diagnostics-shapes", false);
    let result = json!({"a\n\u{001b}":null,"content":[{"text":"SYNTHETIC_VALUE","type":"text"},{"text":"SYNTHETIC_VALUE","type":"text"}],"nested":[[null],["SYNTHETIC_VALUE"]],"texts":vec!["SYNTHETIC_VALUE"; 58]});
    let program = "const r = await tools.echo({n:1});\nr.split('');";
    object_result(&rig, result);
    let reply = call(&rig, "nested", program, WAIT);
    let message = reply["structuredContent"]["error"]["message"]
        .as_str()
        .unwrap();
    assert!(message.ends_with("\nWhat the tools returned last: echo: object with a\\n\\u{1b} (null), content (array of 2: object with text, type), nested (array of 2: array of 1 null or array of 1 text), texts (array of 58 texts)"), "{message}");
    assert!(!message.contains("SYNTHETIC_VALUE"));

    let wide = (0..20)
        .map(|i| (format!("key_{i:02}"), Value::Null))
        .collect();
    object_result(&rig, Value::Object(wide));
    let reply = call(&rig, "wide", program, WAIT);
    let message = reply["structuredContent"]["error"]["message"]
        .as_str()
        .unwrap();
    assert!(message.ends_with("key_11 (null), …"), "{message}");
    assert!(!message.contains("key_12"));

    object_result(&rig, json!({("é".repeat(900)): "SECRET"}));
    let reply = call(&rig, "long-key", program, WAIT);
    let message = reply["structuredContent"]["error"]["message"]
        .as_str()
        .unwrap();
    let start = message.find("\nWhat the tools returned last: ").unwrap();
    assert!((599..=600).contains(&message[start..].len()), "{message}");
    assert!(!message.contains("SECRET"));
}

#[test]
fn script_diagnostics_limits_refusal_names_the_value_and_bound() {
    let rig = rig("limits-diagnostics", false);
    let refusal = rig
        .fixture
        .module
        .handle_tool(
            &context(),
            ToolCallRequest::new(
                "codemode",
                json!({"code":"return 1;","limits":{"output_bytes":200000}}),
            )
            .with_call_key("limit-example"),
            WAIT,
        )
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_limits");
    assert_eq!(
        refusal.message,
        "limits.output_bytes is 200000; it must be a whole number from 1 to 65536."
    );
}
