//! The route over which a program's tool calls are checked, on the wire.

use super::tests::{run_scope, with_reply_override};
use super::*;
use subc_protocol::FrameType;

const RUN: &str = "codemode:run";

fn check(tool: &str) -> Value {
    json!({"hook":"pre_tool","phase":"validate","step_id":"run","tool":tool,"tool_call_id":"0",
        "input":{},"params":{}})
}

/// Passes every call except those of the tool `silent`, which it never
/// answers, and `broken`, which it refuses.
fn provider(body: &Value) -> Option<(FrameType, Vec<u8>)> {
    if body["method"] != "transform.hook" {
        return None;
    }
    Some(match body["params"]["tool"].as_str().unwrap() {
        "silent" => (FrameType::Response, Vec::new()),
        "broken" => (
            FrameType::Error,
            json!({"code":"not_subscribed","message":"no"})
                .to_string()
                .into_bytes(),
        ),
        _ => (
            FrameType::Response,
            json!({"answer":"pass"}).to_string().into_bytes(),
        ),
    })
}

fn with_provider(
    test: impl FnOnce(Arc<SubcTransport>, Arc<Mutex<Vec<Value>>>, Arc<Mutex<Vec<(u16, Value)>>>),
) {
    with_reply_override(
        None,
        Duration::from_secs(10),
        |_, _| {},
        provider,
        |transport, opens, calls, _| {
            test(transport.clone(), opens, calls);
            transport.configure_flow(RUN, None);
        },
    );
}

#[test]
fn checks_have_one_route_of_their_own_with_the_role_and_the_runs_identity() {
    with_provider(|transport, opens, calls| {
        let options = run_scope(&transport);
        for tool in ["bash", "read"] {
            assert_eq!(
                transport
                    .hook_for_run(RUN, "mock", check(tool), &options)
                    .unwrap(),
                json!({"answer":"pass"})
            );
        }
        transport
            .tool_for_run(RUN, "mock", "echo", json!(7), "key", &options)
            .unwrap();
        let opens = opens.lock().unwrap();
        assert_eq!(opens.len(), 2, "one for the checks, one for the tools");
        let (checks, tools) = (&opens[0], &opens[1]);
        assert_eq!(
            checks["role_versions"],
            json!({"step-transform-provider":"v2"})
        );
        assert!(tools.get("role_versions").is_none_or(Value::is_null));
        assert!(
            checks
                .get("consumer_capabilities")
                .is_none_or(|list| list.is_null() || list == &json!([]))
        );
        for field in ["target", "identity", "scope"] {
            assert_eq!(checks[field], tools[field], "{field}");
        }
        let calls = calls.lock().unwrap();
        let sent: Vec<_> = calls
            .iter()
            .filter(|(_, body)| body["method"] == "transform.hook")
            .collect();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].0, sent[1].0, "both on the same route");
        assert_eq!(
            sent[0].1,
            json!({"method":"transform.hook","params":check("bash")})
        );
    });
}

#[test]
fn a_module_outside_the_run_and_a_refusal_give_no_answer() {
    with_provider(|transport, opens, _| {
        let options = run_scope(&transport);
        assert!(
            transport
                .hook_for_run(RUN, "elsewhere", check("bash"), &options)
                .is_err()
        );
        assert!(opens.lock().unwrap().is_empty());
        assert_eq!(
            transport.hook_for_run(RUN, "mock", check("broken"), &options),
            Err(WireError::Refused {
                code: "not_subscribed".into(),
                message: "no".into()
            })
        );
        // It is asked again for the next call.
        assert!(
            transport
                .hook_for_run(RUN, "mock", check("bash"), &options)
                .is_ok()
        );
    });
}

/// The silent call has an hour, so only its own budget can end it, and the
/// others get their answers while it still waits.
#[test]
fn a_silent_check_ends_at_its_budget_and_holds_up_no_other() {
    with_provider(|transport, _, calls| {
        let mut options = run_scope(&transport);
        let mut waiting = options.clone();
        waiting.reply_timeout = Duration::from_secs(3_600);
        let silent = {
            let transport = transport.clone();
            std::thread::spawn(move || {
                transport.hook_for_run(RUN, "mock", check("silent"), &waiting)
            })
        };
        let asked = || {
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["params"]["tool"] == "silent")
                .count()
        };
        let until = Instant::now() + Duration::from_secs(10);
        while asked() == 0 {
            assert!(Instant::now() < until, "the silent check was never asked");
            std::thread::yield_now();
        }
        for _ in 0..20 {
            transport
                .hook_for_run(RUN, "mock", check("bash"), &options)
                .unwrap();
        }
        assert!(!silent.is_finished(), "nothing has ended its wait yet");
        options.reply_timeout = Duration::from_millis(50);
        assert!(matches!(
            transport.hook_for_run(RUN, "mock", check("silent"), &options),
            Err(WireError::TimedOut(_))
        ));
        // The end of the run closes the route, which ends the wait.
        transport.configure_flow(RUN, None);
        assert!(silent.join().unwrap().is_err());
    });
}
