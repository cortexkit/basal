use super::common::{Fixture, Options, fixture_with_store};
use basal_core::{CoreError, agent_move};
use basal_host::{CardDecision, EventBody, EventDecl, EventOrigin, OpDecl, OpKind};
use basal_module::caller::{Caller, from_route};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};
use subc_protocol::Principal;

const PACKAGE: &str = "github-bot";
const VERSION: u32 = 2;
const MANIFEST: &str = include_str!("../../../../packages/github-bot/manifest.json");
const SCRIPT: &str = include_str!("../../../../packages/github-bot/flow.js");
const AGENT: &str = "agent_0000000000000001";
const MOVED_AGENT: &str = "agent_0000000000000002";
const ARCHIVED_AGENT: &str = "agent_0000000000000003";
const HOLDER_BOX: &str = "00000000000000000000000000000002";
const ARCHIVE_ID: &str = "00000000000000000000000000000003";

fn fixture() -> Fixture {
    let f = fixture_with_store("package-owner-vectors", Options::default(), |store| {
        // Pin the random install ID in the test store so the handler emits stable replies.
        store
            .write(|tx| {
                tx.execute_batch(
                    "CREATE TRIGGER vector_package_install_id AFTER INSERT ON package_approvals BEGIN
                         UPDATE package_approvals SET install_id=printf('%032x', NEW.rowid)
                         WHERE rowid=NEW.rowid;
                     END;",
                )?;
                Ok(())
            })
            .map_err(|error| error.to_string())
    });
    for (op, kind) in [
        ("events_get", OpKind::Query),
        ("github_react", OpKind::Mutate),
    ] {
        f.catalog.set_op(
            "plexus",
            op,
            OpDecl {
                kind: Some(kind),
                cause_echo: false,
                shell_capable: false,
            },
        );
    }
    f.catalog
        .set_emits_events("plexus", "github_react", Some(false));
    for name in ["github_issue_changed", "github_pr_changed"] {
        f.catalog.set_event(
            "plexus",
            name,
            2,
            EventDecl {
                headers: ["kind", "repo", "agent"].map(str::to_owned).into(),
                origin: EventOrigin::External,
                body: EventBody::Resolved {
                    resolve_op: "events_get".into(),
                },
            },
        );
    }
    f.catalog.set_event(
        "plexus",
        "github_security_report_submitted",
        1,
        EventDecl {
            headers: ["kind", "repo", "agent"].map(str::to_owned).into(),
            origin: EventOrigin::External,
            body: EventBody::Resolved {
                resolve_op: "events_get".into(),
            },
        },
    );
    for agent in [AGENT, MOVED_AGENT, ARCHIVED_AGENT] {
        f.catalog.add_agent(agent);
    }
    f
}

fn module_caller(module_id: &str) -> Caller {
    from_route(
        Some(&Principal::Reserved {
            module_id: module_id.into(),
        }),
        None,
    )
}

fn instance_params(agent_id: &str, version: Option<u32>, generation: i64) -> Value {
    let mut params = json!({"package": PACKAGE, "agent_id": agent_id, "generation": generation});
    if let Some(version) = version {
        params["version"] = json!(version);
    }
    params
}

#[derive(Default)]
struct Exchanges(BTreeMap<&'static str, Value>);

impl Exchanges {
    fn call(
        &mut self,
        name: &'static str,
        f: &Fixture,
        caller: &Caller,
        method: &str,
        params: Value,
    ) -> Value {
        let reply = match f.module.handle(caller, method, params.clone()) {
            Ok(result) => json!({"result": result}),
            Err(error) => {
                let mut body = json!({"code": error.code, "message": error.message});
                if let Some(detail) = error.detail {
                    body["detail"] = detail;
                }
                json!({"error": body})
            }
        };
        let previous = self.0.insert(
            name,
            json!({"request": {"method": method, "params": params}, "reply": reply}),
        );
        assert!(previous.is_none(), "duplicate vector name: {name}");
        reply
    }
}

fn freeze(f: &Fixture, agent: &str, cut: &str) {
    f.module
        .rt
        .store()
        .write(|tx| {
            agent_move::freeze(tx, agent, cut, f.clock.now_ms())?
                .map_err(|busy| CoreError::Invalid(busy.reason))
        })
        .unwrap();
}

fn exchanges() -> BTreeMap<&'static str, Value> {
    let f = fixture();
    let plexus = module_caller("plexus");
    let other = module_caller("magic-context");
    let mut samples = Exchanges::default();
    let register = |samples: &mut Exchanges, name, caller| {
        samples.call(
            name,
            &f,
            caller,
            "package.register",
            json!({"manifest": MANIFEST, "script": SCRIPT}),
        )
    };
    let ensure = |samples: &mut Exchanges, name, agent, generation| {
        samples.call(
            name,
            &f,
            &plexus,
            "flow.instance.ensure",
            instance_params(agent, Some(VERSION), generation),
        )
    };
    let remove = |samples: &mut Exchanges, name, generation| {
        samples.call(
            name,
            &f,
            &plexus,
            "flow.instance.remove",
            instance_params(AGENT, None, generation),
        )
    };

    let first = register(&mut samples, "register-first.json", &plexus);
    assert_eq!(first["result"]["state"], "pending", "{first}");
    assert_eq!(first["result"]["outcome"], "card_raised", "{first}");
    assert_eq!(first["result"]["new"], true);
    let card = first["result"]["card_id"].as_str().unwrap();
    let repeat = register(&mut samples, "register-same-bytes.json", &plexus);
    assert_eq!(repeat["result"]["card_id"], card);
    assert_eq!(repeat["result"]["new"], false);
    assert_eq!(f.consent.raise_count(card), 1);
    let non_owner = register(&mut samples, "register-non-owner.json", &other);
    assert_eq!(non_owner["error"]["code"], "package_owned_by_other_module");

    let pending = ensure(&mut samples, "ensure-version-pending.json", AGENT, 2);
    assert_eq!(pending["error"]["code"], "version_pending");
    assert_eq!(pending["error"]["detail"], json!({"retryable": true}));
    assert!(f.consent.decide(card, CardDecision::Approve, "operator"));

    let created = ensure(&mut samples, "ensure-new.json", AGENT, 2);
    assert_eq!(created["result"]["new"], true, "{created}");
    let approved = register(&mut samples, "register-approved.json", &plexus);
    assert_eq!(approved["result"]["state"], "approved", "{approved}");
    assert_eq!(approved["result"]["new"], false);
    assert_eq!(
        ensure(&mut samples, "ensure-replay.json", AGENT, 2),
        created
    );

    let stale = ensure(&mut samples, "ensure-generation-stale.json", AGENT, 1);
    assert_eq!(stale["error"]["code"], "generation_stale");
    assert_eq!(stale["error"]["detail"], json!({"current": 2}));
    assert_eq!(
        remove(&mut samples, "remove-present.json", 3)["result"]["removed"],
        true
    );
    let conflict = ensure(&mut samples, "ensure-generation-conflict.json", AGENT, 3);
    assert_eq!(conflict["error"]["code"], "generation_conflict");
    assert_eq!(
        remove(&mut samples, "remove-already-absent.json", 4)["result"]["removed"],
        false
    );

    let move_cut = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    freeze(&f, MOVED_AGENT, move_cut);
    f.module
        .rt
        .release_agent(MOVED_AGENT, move_cut, HOLDER_BOX, |tx, _| {
            // A moved refusal reads the destination from the recorded release request.
            agent_move::record_reply(
                tx,
                move_cut,
                "release",
                &json!({
                    "refs": [{"ref_kind": "agent", "ref": MOVED_AGENT}],
                    "cutId": move_cut,
                    "holderBox": HOLDER_BOX,
                }),
                &json!({"enforced": true}),
            )
        })
        .unwrap();
    let moved = ensure(&mut samples, "ensure-agent-moved.json", MOVED_AGENT, 1);
    assert_eq!(moved["error"]["code"], "agent_moved");
    assert_eq!(moved["error"]["detail"]["holder_box"], HOLDER_BOX);

    let archive_cut = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    freeze(&f, ARCHIVED_AGENT, archive_cut);
    f.module
        .rt
        .archive_agent(ARCHIVED_AGENT, archive_cut, ARCHIVE_ID, |_, _| Ok(()))
        .unwrap();
    let archived = ensure(
        &mut samples,
        "ensure-agent-archived.json",
        ARCHIVED_AGENT,
        1,
    );
    assert_eq!(archived["error"]["code"], "agent_archived");
    assert_eq!(archived["error"]["detail"]["archive_id"], ARCHIVE_ID);

    samples.0
}

#[test]
fn package_owner_vectors_match_real_dispatch_and_sha256sums() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/package-owner-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let samples = exchanges();
    let mut sums = String::new();
    for (name, sample) in &samples {
        let actual = serde_json::to_string_pretty(sample).unwrap() + "\n";
        let path = dir.join(name);
        if write {
            fs::write(&path, &actual).unwrap();
        }
        assert_eq!(
            fs::read_to_string(path).unwrap_or_else(|error| panic!("cannot read {name}: {error}")),
            actual,
            "handler vector drift: {name}"
        );
        sums.push_str(&format!(
            "{:x}  {name}\n",
            Sha256::digest(actual.as_bytes())
        ));
    }
    let sums_path = dir.join("SHA256SUMS");
    if write {
        fs::write(&sums_path, &sums).unwrap();
    }
    assert_eq!(fs::read_to_string(sums_path).unwrap(), sums);

    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let mut expected: Vec<_> = ["README.md", "SHA256SUMS"]
        .into_iter()
        .chain(samples.keys().copied())
        .collect();
    expected.sort_unstable();
    assert_eq!(names, expected, "every vector must be exercised");
}
