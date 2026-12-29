use super::*;

use crate::codemode::admission::{self, Admission as ProgramAdmission, RunCaller, ToolInvocation};
use basal_host::run_scope::Scope;
use basal_host::transport::{Transport, WireError};

// A scope refusal arrives after the program was admitted. It cannot undo the
// use mark, even though no worker started and no external tool ran.
struct RefuseScope;

impl Transport for RefuseScope {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("a refused scope cannot read catalogs")
    }

    fn management(&self, _: &str, op: &str, _: Value) -> Result<Value, WireError> {
        assert_eq!(op, "codemode.run_scope.open");
        Err(WireError::Refused {
            code: "not_granted".into(),
            message: "fixture scope refusal".into(),
        })
    }

    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("a refused scope cannot send tool calls")
    }
}

#[test]
fn exchange_use_keyed_keyless_and_elapsed_program_admissions_suppress_the_timer() {
    for author in ["operator", "local:direct"] {
        for key in [Some("carrier-key"), None] {
            exercise(
                &format!("{author}-program-{}", key.is_some()),
                ReplacementUse::Used,
                |_| (),
                |rt, (), _| {
                    let bind = subc_protocol::BindIdentity::new("test", "session");
                    let invocation = ToolInvocation {
                        run_id: "run",
                        caller: RunCaller::Agent(author),
                        invoking_scope: Scope {
                            reference: "parent".into(),
                            epoch: 1,
                        },
                        carrier: "reserved:broca",
                        call_key: key,
                        record_scope: "parent",
                        custodian: "reserved:prefrontal",
                        bind_identity: &bind,
                        read_on: true,
                        asked_at: std::time::Instant::now(),
                        cancelled: &|| false,
                    };
                    let result = admission::admit_tool(
                        rt.store(),
                        &MockHost::new(),
                        &RefuseScope,
                        &rt.config().clock,
                        &invocation,
                        &json!({"code":"return 1;"}),
                        |_| (),
                    )
                    .unwrap();
                    assert!(matches!(
                        result,
                        ProgramAdmission::Admitted { start: None, .. }
                    ));
                    assert_eq!(
                        rt.store()
                            .read(|c| Ok(c.query_row(
                                "SELECT keyless FROM codemode_runs WHERE run_id='run'",
                                [],
                                |r| r.get::<_, bool>(0)
                            )?))
                            .unwrap(),
                        key.is_none()
                    );
                },
            );
        }
        exercise(
            &format!("{author}-elapsed-program"),
            ReplacementUse::Used,
            |_| (),
            |rt, (), _| {
                let host = MockHost::new();
                host.set_scope_description(subc_protocol::Principal::Reserved { module_id: "prefrontal".into() }, "scope:run",
                Ok(serde_json::from_value(json!({"status":"live","scope_epoch":19,"daemon_incarnation":"synthetic-daemon",
                    "owner_synced":true,"owner_configured":true,"scope":{"owner":{"kind":"reserved","module_id":"prefrontal"},
                    "ref":"scope:run","scope_epoch":19,"kind":"head","owner_authorized":true,"attributes":{"agent_id":author,"run_id":"run"}}})).unwrap()));
                let result = admission::admit(rt.store(), &host, &rt.config().clock, admission::Platform::Unix,
                &json!({"run_id":"run","agent_id":author,"program":"return 1;","catalog":[],"deadline_ms":PLACED,
                    "scope":{"owner":{"kind":"reserved","module_id":"prefrontal"},"ref":"scope:run","epoch":19}})).unwrap();
                let ProgramAdmission::Admitted { run, start: None } = result else {
                    panic!("expected a terminal admission, got {result:?}");
                };
                assert_eq!(
                    run.status,
                    crate::codemode::store::Status::BudgetExhausted(
                        crate::codemode::store::Budget::Wall
                    )
                );
            },
        );
    }
}
