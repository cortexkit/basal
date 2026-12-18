use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

use basal_core::test_support::ScriptedWorker;
use basal_core::{ActivationEnd, Clock, Config, Durability, InstallGate, RevokeCause, RunState};
use basal_host::subc_catalog::SubcCatalog;
use basal_module::dryrun::DryRunConfig;
use basal_module::module::{Module, ModuleConfig};
use basal_module::pool::ProcessSpawner;
use basal_proto::{ActivationResult, CallKind, HostCall, JsonText, ParentMessage, WorkerMessage};

use super::*;

const OTHER_AGENT: &str = "agent_47120287c700722c";
const RESTART_AGENT: &str = "agent_47120287c700722d";
const MODEL_TAG: &str = "llm.classify/v1";

#[derive(Clone, Copy, Default)]
enum Provider {
    #[default]
    Online,
    Offline,
    MissingOp,
}

type CatalogPause = (Sender<()>, Receiver<()>);

#[derive(Default)]
struct Wire {
    provider: Mutex<Provider>,
    daemon_reads: AtomicUsize,
    tool_catalog_reads: AtomicUsize,
    model_tool: AtomicBool,
    pause: Mutex<Vec<CatalogPause>>,
}

impl Wire {
    fn pause_next_catalog(&self) -> (Receiver<()>, Sender<()>) {
        let (entered, did_enter) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        self.pause.lock().unwrap().push((entered, wait));
        (did_enter, resume)
    }

    fn counts(&self) -> (usize, usize) {
        (
            self.daemon_reads.swap(0, Ordering::Relaxed),
            self.tool_catalog_reads.swap(0, Ordering::Relaxed),
        )
    }
}

impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        self.daemon_reads.fetch_add(1, Ordering::Relaxed);
        let provider = *self.provider.lock().unwrap();
        let pause = self.pause.lock().unwrap().pop();
        if let Some((entered, resume)) = pause {
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        if matches!(provider, Provider::Offline) {
            return Ok(json!({"modules":[]}));
        }
        let tools = if matches!(provider, Provider::MissingOp) {
            json!([])
        } else {
            json!([{"name":"echo","execution_mode":"pure","schema":{}}])
        };
        Ok(json!({"modules":[{
            "module_id":"mock", "capabilities":{"provides":["flow-scopes/v1"]},
            "flow_operations":["echo","read"],
            "roles":[
                {"role":"tool_provider","tools":tools,"identity_scope":[],"concurrency":"serial",
                 "emits_push":false,"sub_supervises":false},
                {"role":"management_surface","operations":[{"name":"read","kind":"query"}],
                 "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"}
            ]
        }]}))
    }

    fn management(&self, module: &str, name: &str, params: Value) -> Result<Value, WireError> {
        if let Some(reply) = basal_module::unconfigured::no_waiting_reply(module, name, &params) {
            return Ok(reply);
        }
        assert_eq!(module, basal_host::core_identity::CORE_MODULE);
        assert_eq!(name, "agent.list");
        Ok(
            json!({"agents":[{"agent_id":OWNER},{"agent_id":OTHER_AGENT},{"agent_id":RESTART_AGENT}]}),
        )
    }

    fn tool(&self, module: &str, name: &str, _: Value, _: &str) -> Result<Value, WireError> {
        assert_eq!(module, "mock");
        Ok(match name {
            "role.describe" => json!({"majors":[{"version":"tool-provider/v1",
                "ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"1"}),
            "tool.catalog" => {
                self.tool_catalog_reads.fetch_add(1, Ordering::Relaxed);
                let capabilities = if self.model_tool.load(Ordering::Relaxed) {
                    vec![MODEL_TAG]
                } else {
                    vec![]
                };
                json!({"generation":"g","catalog_digest":"d","tools":[{"name":"echo",
                    "schema_digest":"0".repeat(64),"semantics":1,"capabilities":capabilities,
                    "input_schema":{"type":"object"},"modes":["flow"],"emits_events":false}]})
            }
            _ => panic!("unexpected tool request {name}"),
        })
    }
}

struct Rig {
    module: Option<Module>,
    dir: PathBuf,
    config: ModuleConfig,
    wire: Arc<Wire>,
    catalog: Arc<dyn Catalog>,
    consent: Arc<MockConsent>,
}

impl Rig {
    fn new(name: &str, catalog: Option<Arc<dyn Catalog>>) -> Self {
        let wire = Arc::new(Wire::default());
        let dir = common::scratch(name);
        let config = ModuleConfig {
            store_path: dir.join("basal.db"),
            durability: Durability::throwaway(),
            runtime: Config {
                clock: Clock::manual(common::T0),
                install_gate: InstallGate::Off,
                ..Config::default()
            },
            pool: common::pool_config(&Options::default()),
            engine: Default::default(),
            dry_run: DryRunConfig::new(dir.join("dry-run")),
        };
        let mut rig = Self {
            module: None,
            dir,
            config,
            catalog: catalog.unwrap_or_else(|| Arc::new(SubcCatalog::new(wire.clone()))),
            wire,
            consent: Arc::new(MockConsent::new()),
        };
        rig.start();
        rig
    }

    fn start(&mut self) {
        self.module = Some(
            Module::start(
                self.config.clone(),
                Hosts {
                    transport: self.wire.clone(),
                    ..hosts(self.catalog.clone(), self.consent.clone())
                },
                Arc::new(ProcessSpawner::new(&self.config.pool)),
            )
            .unwrap(),
        );
    }

    fn restart(&mut self) {
        drop(self.module.take());
        self.consent = Arc::new(MockConsent::new());
        self.start();
    }

    fn module(&self) -> &Module {
        self.module.as_ref().unwrap()
    }

    fn register(&self, manifest: &Value) {
        let reply = self
            .module()
            .handle(
                &Caller::Core,
                "package.register",
                register_args(SCRIPT, manifest, person()),
            )
            .unwrap();
        assert_eq!(reply["approval"], json!({"kind":"persona"}), "{reply}");
    }

    fn ensure(&self, id: &str, version: u32, agent: &str, generation: u32) -> String {
        let reply = self
            .module()
            .handle(
                &Caller::Core,
                "flow.instance.ensure",
                json!({
                    "package":id,"version":version,"agent_id":agent,"generation":generation
                }),
            )
            .unwrap();
        reply["flow_id"].as_str().unwrap().into()
    }

    fn admit(&self, flow: &str, trigger: &str) -> String {
        self.module()
            .rt
            .admit_trigger(flow, trigger, JsonText::null())
            .unwrap()
            .run_id()
            .unwrap()
            .into()
    }

    fn assert_no_cards(&self) {
        assert!(self.consent.cards().is_empty());
        self.module()
            .rt
            .store()
            .read(|c| {
                assert_eq!(
                    c.query_row("SELECT COUNT(*) FROM package_cards", [], |r| r
                        .get::<_, i64>(0))?,
                    0
                );
                Ok(())
            })
            .unwrap();
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        drop(self.module.take());
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

fn manifest(id: &str) -> Value {
    let mut m = package(id);
    m["ops"] = json!([{"module":"mock","op":"echo"}]);
    m
}

fn completed_worker() -> ScriptedWorker {
    ScriptedWorker::new(vec![finished()])
}

fn finished() -> WorkerMessage {
    WorkerMessage::Finished {
        activation_id: 0,
        result: ActivationResult::Completed {
            value: JsonText::null(),
        },
    }
}

fn assert_persona_cancelled(module: &Module, run: &str, end: ActivationEnd) {
    assert!(
        matches!(
            end,
            ActivationEnd::Revoked {
                version: 1,
                cause: RevokeCause::PersonaBound,
                ..
            }
        ),
        "{end:?}"
    );
    let run = module.rt.run(run).unwrap();
    assert_eq!(run.state, RunState::Cancelled);
    assert_eq!(run.error_kind.as_deref(), Some("persona_bound_violation"));
    module
        .rt
        .store()
        .read(|c| {
            assert_eq!(basal_core::install::revocation(c, &run.flow_id, 1)?, None);
            assert_eq!(
                c.query_row(
                    "SELECT approved_version,state FROM flows WHERE flow_id=?1",
                    [&run.flow_id],
                    |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?)),
                )?,
                (1, "enabled".into())
            );
            Ok(())
        })
        .unwrap();
}

type Approval = (String, Option<String>, Option<String>, Option<String>);

fn approval(rig: &Rig, id: &str, version: u32) -> Approval {
    rig.module()
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT state,approval_kind,approval_rule,reason FROM package_approvals
             JOIN package_personas USING(package,version) WHERE package=?1 AND version=?2",
                rusqlite::params![id, version],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })
        .unwrap()
}

#[test]
fn outage_defers_then_restored_op_runs_with_the_stored_tool_policy() {
    let id = "persona-activation-outage";
    let rig = Rig::new(id, None);
    let mut m = manifest(id);
    m["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module":"mock","op":"read"}));
    rig.register(&m);
    let flow = rig.ensure(id, 1, OWNER, 1);
    let run = rig.admit(&flow, "outage");
    let module = rig.module();
    let before = approval(&rig, id, 1);
    let mut worker = completed_worker();

    *rig.wire.provider.lock().unwrap() = Provider::Offline;
    assert!(
        rig.wire.counts().1 > 0,
        "registration read the provider tool contract"
    );
    let end = module.rt.activate(&run, &mut worker).unwrap();
    let ActivationEnd::Deferred { retry_in, .. } = end else {
        panic!("an unreadable provider must defer activation, got {end:?}");
    };
    assert!(worker.sent.is_empty());
    assert_eq!(rig.wire.counts(), (1, 0));
    assert_eq!(approval(&rig, id, 1), before);
    rig.assert_no_cards();

    *rig.wire.provider.lock().unwrap() = Provider::Online;
    rig.wire.model_tool.store(true, Ordering::Relaxed);
    let metadata = rig.catalog.tool_contract("mock", "echo").unwrap().unwrap();
    assert_eq!(metadata["capabilities"], json!([MODEL_TAG]));
    rig.wire.counts();
    rig.config
        .runtime
        .clock
        .advance(retry_in.as_millis().try_into().unwrap());
    let end = module.rt.activate(&run, &mut worker).unwrap();
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
    assert_eq!(
        rig.wire.counts(),
        (1, 0),
        "one snapshot for both grants, no tool.catalog"
    );

    let call_run = rig.admit(&flow, "tagged-op");
    let mut worker = ScriptedWorker::new(vec![
        WorkerMessage::HostCall(HostCall {
            position: 0,
            kind: CallKind::Op {
                module: "mock".into(),
                op: "echo".into(),
            },
            args: JsonText::new(r#"{"value":"ordinary"}"#).unwrap(),
        }),
        finished(),
    ]);
    let end = module.rt.activate(&call_run, &mut worker).unwrap();
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");
    assert!(
        worker
            .sent
            .iter()
            .any(|msg| matches!(msg, ParentMessage::Deliver(reply)
        if reply.position == 0 && reply.value.as_str() == r#"{"value":"ordinary"}"#))
    );
    assert_eq!(rig.wire.counts().1, 0);
    assert_eq!(approval(&rig, id, 1), before);
    rig.assert_no_cards();
}

#[test]
fn drift_holds_only_the_pinned_version_across_concurrent_activations_and_restart() {
    let id = "persona-activation-drift";
    let other = "persona-activation-unrelated";
    let mut rig = Rig::new(id, None);
    let m = manifest(id);
    rig.register(&m);
    let flow = rig.ensure(id, 1, OWNER, 1);
    let concurrent = rig.ensure(id, 1, OTHER_AGENT, 1);
    let restart = rig.ensure(id, 1, RESTART_AGENT, 1);
    let first = rig.admit(&flow, "drift-1");
    let second = rig.admit(&concurrent, "drift-2");
    let later = rig.admit(&restart, "drift-after-restart");
    let mut v2 = next_version(&m);
    v2["ops"] = json!([]);
    rig.register(&v2);
    rig.register(&manifest(other));
    let v2_before = approval(&rig, id, 2);
    let unrelated_before = approval(&rig, other, 1);

    *rig.wire.provider.lock().unwrap() = Provider::MissingOp;
    rig.wire.counts();
    let module = rig.module();
    std::thread::scope(|scope| {
        let (entered, resume): (Vec<_>, Vec<_>) =
            (0..2).map(|_| rig.wire.pause_next_catalog()).unzip();
        let activations = [&first, &second].map(|run| {
            scope.spawn(move || {
                let mut worker = completed_worker();
                let end = module.rt.activate(run, &mut worker).unwrap();
                assert!(
                    worker.sent.is_empty(),
                    "drift must not start a worker: {end:?}"
                );
                end
            })
        });
        // Both gates saw the approved row before either catalog lookup returns.
        for rx in entered {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        for go in resume {
            go.send(()).unwrap();
        }
        for (run, activation) in [&first, &second].into_iter().zip(activations) {
            assert_persona_cancelled(module, run, activation.join().unwrap());
        }
    });
    assert_eq!(rig.wire.counts(), (2, 0));
    assert_eq!(
        approval(&rig, id, 1),
        (
            "declined".into(),
            None,
            None,
            Some("bound_op_unresolved".into())
        )
    );
    assert_eq!(approval(&rig, id, 2), v2_before);
    assert_eq!(approval(&rig, other, 1), unrelated_before);
    rig.assert_no_cards();

    assert_eq!(rig.ensure(id, 2, OWNER, 2), flow);
    let next = rig.admit(&flow, "v2-after-drift");
    assert_eq!(module.rt.run(&next).unwrap().flow_version, Some(2));
    let end = module.rt.activate(&next, &mut completed_worker()).unwrap();
    assert!(matches!(end, ActivationEnd::Succeeded { .. }), "{end:?}");

    *rig.wire.provider.lock().unwrap() = Provider::Online;
    rig.restart();
    rig.wire.counts();
    let module = rig.module();
    let end = module.rt.activate(&later, &mut completed_worker()).unwrap();
    assert_persona_cancelled(module, &later, end);
    let mut args = ensure_args(id);
    args["generation"] = json!(3);
    args["persona"] = person();
    let err = module
        .handle(&Caller::Core, "flow.instance.ensure", args)
        .unwrap_err();
    assert_eq!(err.code, "version_not_approved");
    assert!(err.detail.is_none(), "no retryable hint or persona detail");
    for args in [
        register_args(SCRIPT, &m, person()),
        json!({"script":SCRIPT,"manifest":m.to_string()}),
    ] {
        let reply = module
            .handle(&Caller::Core, "package.register", args)
            .unwrap();
        assert_eq!(reply["state"], "declined", "{reply}");
        assert!(reply.get("persona").is_none());
        assert!(reply["card_id"].is_null());
    }
    assert_eq!(rig.wire.counts(), (0, 0));
    rig.assert_no_cards();
}

#[test]
fn drift_does_not_rewrite_an_approval_for_a_different_hash() {
    let id = "persona-activation-hash";
    let rig = Rig::new(id, None);
    rig.register(&manifest(id));
    let flow = rig.ensure(id, 1, OWNER, 1);
    let run = rig.admit(&flow, "different-hash");
    let before = approval(&rig, id, 1);

    *rig.wire.provider.lock().unwrap() = Provider::MissingOp;
    let (entered, resume) = rig.wire.pause_next_catalog();
    let rt = &rig.module().rt;
    std::thread::scope(|scope| {
        let activation = scope.spawn(|| rt.activate(&run, &mut completed_worker()).unwrap());
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        rt.store()
            .write(|tx| {
                tx.execute(
                    "UPDATE package_approvals SET code_hash=zeroblob(32) WHERE package=?1 AND version=1",
                    [id],
                )?;
                Ok(())
            })
            .unwrap();
        resume.send(()).unwrap();
        let end = activation.join().unwrap();
        assert!(matches!(end, ActivationEnd::Deferred { .. }), "{end:?}");
    });
    assert_eq!(approval(&rig, id, 1), before);
    rig.assert_no_cards();
}

#[test]
fn kindless_grant_holds_the_version() {
    let id = "persona-activation-kindless";
    let catalog = Arc::new(MockCatalog::standard());
    catalog.add_named_agent(OWNER, "Owner");
    let rig = Rig::new(id, Some(catalog.clone()));
    rig.register(&manifest(id));
    let flow = rig.ensure(id, 1, OWNER, 1);
    let run = rig.admit(&flow, "kindless");
    catalog.set_op(
        "mock",
        "echo",
        OpDecl {
            kind: None,
            cause_echo: false,
            shell_capable: false,
        },
    );
    let module = rig.module();
    let end = module.rt.activate(&run, &mut completed_worker()).unwrap();
    assert_persona_cancelled(module, &run, end);
    assert_eq!(
        approval(&rig, id, 1).3.as_deref(),
        Some("bound_op_unresolved")
    );
    let reply = module
        .handle(
            &Caller::Operator,
            "flow.persona.switch",
            json!({"package":id,"persona_id":person()["id"],"on":true}),
        )
        .unwrap();
    assert_eq!(reply["cards"], json!([]));
    rig.assert_no_cards();
}
