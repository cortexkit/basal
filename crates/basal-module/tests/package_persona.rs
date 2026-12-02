mod common;

use basal_module::caller::Caller;
use common::{Fixture, Options, fixture_with_store};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

const PACKAGE: &str = "persona-sample";
const ALFONSO_AGENT: &str = "agent_1111111111111111";
const ALFONSO_SAY_AGENT: &str = "agent_2222222222222222";

fn persona(id: &str, digest_digit: &str, module: &str) -> Value {
    json!({"id": id, "digest": digest_digit.repeat(64), "source": {"kind": "module", "module": module}})
}

fn exchange(f: &Fixture, method: &str, params: Value) -> Value {
    match f.module.handle(&Caller::Core, method, params.clone()) {
        Ok(reply) => json!({"method": method, "params": params, "reply": reply}),
        Err(error) => json!({
            "method": method,
            "params": params,
            "error": {"code": error.code, "message": error.message, "detail": error.detail},
        }),
    }
}

fn register(f: &Fixture, manifest: &Value, persona: &Value) -> Value {
    exchange(
        f,
        "package.register",
        json!({"script": "return 1;", "manifest": manifest.to_string(), "persona": persona}),
    )
}

fn ensure(f: &Fixture, agent: &str, persona: &Value) -> Value {
    exchange(
        f,
        "flow.instance.ensure",
        json!({"package": PACKAGE, "version": 1, "agent_id": agent, "generation": 1, "persona": persona}),
    )
}

fn exchanges() -> BTreeMap<&'static str, Value> {
    let f = fixture_with_store("package-persona-vectors", Options::default(), |store| {
        // Pin the random install IDs before the card filer reads them, so
        // the recorded reply needs no normalization.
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
    f.catalog.add_named_agent(ALFONSO_AGENT, "Sample Alfonso");
    f.catalog
        .add_named_agent(ALFONSO_SAY_AGENT, "Sample Alfonso Say");

    let manifest = json!({
        "id": PACKAGE,
        "version": 1,
        "purpose": "Exercise package persona approval.",
        "explanation": "Handles a review event for the agent assigned to this package.",
        "trigger": {"events": [{"module": "plexus", "name": "pull_request_review", "version": 1}]},
        "audience": {"kind": "agent", "id": "$self"},
        "sinks": [{"agent": "$audience", "digest_max": "silent"}],
    });
    let alfonso = persona("alfonso", "a", "prefrontal");
    let alfonso_say = persona("alfonso-say", "b", "prefrontal");
    let approved_status = json!({"approved": true, "reason": null, "grew": [], "card": "none"});
    let mut exchanges = BTreeMap::new();

    for (name, persona) in [
        ("register-first-persona.json", &alfonso),
        ("register-second-persona.json", &alfonso_say),
        ("register-same-id-again.json", &alfonso),
    ] {
        let capture = register(&f, &manifest, persona);
        let reply = &capture["reply"];
        assert_eq!(reply["state"], "approved", "{name}: {capture}");
        assert_eq!(reply["approval"], json!({"kind": "persona"}), "{name}");
        assert_eq!(reply["persona"], approved_status, "{name}");
        assert!(reply["card_id"].is_null(), "{name}: {reply}");
        exchanges.insert(name, capture);
    }
    assert!(f.consent.cards().is_empty());

    // A new revision of a bound persona (its files changed, so its digest did)
    // keeps the version approved: the register is a no-op.
    let changed = persona("alfonso", "c", "prefrontal");
    let revised = register(&f, &manifest, &changed);
    assert_eq!(revised["reply"]["state"], "approved", "{revised}");
    assert_eq!(revised["reply"]["persona"], approved_status, "{revised}");
    exchanges.insert("register-same-id-new-digest.json", revised);

    for (name, agent, persona) in [
        ("ensure-alfonso.json", ALFONSO_AGENT, &alfonso),
        ("ensure-alfonso-say.json", ALFONSO_SAY_AGENT, &alfonso_say),
    ] {
        let capture = ensure(&f, agent, persona);
        let reply = &capture["reply"];
        assert_eq!(
            reply["flow_id"],
            basal_core::packages::instance_id(PACKAGE, agent),
            "{name}: {capture}"
        );
        assert_eq!(reply["persona"], approved_status, "{name}");
        exchanges.insert(name, capture);
    }

    let mut outside_bound = manifest;
    outside_bound["id"] = json!("persona-sample-outside-bound");
    outside_bound["sinks"] =
        json!([{"agent": "$audience", "digest_max": "wake", "break_through": true}]);
    let capture = register(&f, &outside_bound, &alfonso);
    let reply = &capture["reply"];
    assert_eq!(reply["state"], "pending", "{capture}");
    assert_eq!(reply["outcome"], "card_raised", "{capture}");
    assert_eq!(
        reply["persona"],
        json!({"approved": false, "reason": "bound_break_through", "grew": [], "card": "filed"})
    );
    exchanges.insert("register-outside-bound.json", capture);

    let mismatch = ensure(&f, ALFONSO_AGENT, &persona("alfonso", "a", "magic-context"));
    assert_eq!(
        mismatch["error"]["code"], "persona_source_mismatch",
        "{mismatch}"
    );
    exchanges.insert("ensure-source-mismatch.json", mismatch);

    exchanges
}

#[test]
fn package_persona_vectors_match_real_dispatch_and_sha256sums() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/package-persona-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let exchanges = exchanges();
    let mut sums = String::new();
    for (name, capture) in &exchanges {
        let actual = serde_json::to_string_pretty(capture).unwrap() + "\n";
        let path = dir.join(name);
        if write {
            fs::write(&path, &actual).unwrap();
        }
        assert_eq!(
            fs::read_to_string(&path).unwrap_or_else(|error| panic!("cannot read {name}: {error}")),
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
    let expected: Vec<_> = ["README.md", "SHA256SUMS"]
        .into_iter()
        .chain(exchanges.keys().copied())
        .collect();
    assert_eq!(names, expected, "every vector must be exercised");
}
