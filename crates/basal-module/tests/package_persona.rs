mod common;

use basal_host::CardDecision;
use basal_module::caller::Caller;
use common::{Fixture, Options, fixture, fixture_with_store};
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

fn ensure(f: &Fixture, agent: &str, generation: i64, persona: &Value) -> Value {
    exchange(
        f,
        "flow.instance.ensure",
        json!({"package": PACKAGE, "version": 1, "agent_id": agent, "generation": generation, "persona": persona}),
    )
}

fn persona_manifest() -> Value {
    json!({
        "id": PACKAGE,
        "version": 1,
        "purpose": "Exercise package persona approval.",
        "explanation": "Handles a review event for the agent assigned to this package.",
        "trigger": {"events": [{"module": "plexus", "name": "pull_request_review", "version": 1}]},
        "audience": {"kind": "agent", "id": "$self"},
        "sinks": [{"agent": "$audience", "digest_max": "silent"}],
    })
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

    let manifest = persona_manifest();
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
        let capture = ensure(&f, agent, 1, persona);
        let reply = &capture["reply"];
        assert_eq!(
            reply["flow_id"],
            basal_core::packages::instance_id(PACKAGE, agent),
            "{name}: {capture}"
        );
        assert_eq!(reply["persona"], approved_status, "{name}");
        exchanges.insert(name, capture);
    }

    let mut titled = alfonso.clone();
    titled["title"] = json!("Alfonso");
    let capture = register(&f, &manifest, &titled);
    assert_eq!(capture["reply"]["new"], false, "{capture}");
    assert_eq!(capture["reply"]["persona"], approved_status, "{capture}");
    exchanges.insert("register-with-title.json", capture);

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

    let mismatch = ensure(
        &f,
        ALFONSO_AGENT,
        1,
        &persona("alfonso", "a", "magic-context"),
    );
    assert_eq!(
        mismatch["error"]["code"], "persona_source_mismatch",
        "{mismatch}"
    );
    exchanges.insert("ensure-source-mismatch.json", mismatch);

    exchanges
}

#[test]
fn persona_title_only_register_preserves_binding_and_generation() {
    let f = fixture("persona-title-only", Options::default());
    f.catalog.add_named_agent(ALFONSO_AGENT, "Sample Alfonso");
    let manifest = persona_manifest();
    let untitled = persona("alfonso", "a", "prefrontal");
    let mut original = untitled.clone();
    original["title"] = json!("Alfonso");
    let first = register(&f, &manifest, &original);
    assert_eq!(first["reply"]["new"], true, "{first}");
    let ensured = ensure(&f, ALFONSO_AGENT, 1, &original);
    let flow_id = ensured["reply"]["flow_id"].as_str().unwrap();
    let details = || {
        f.module
            .handle(
                &Caller::Operator,
                "flow.details",
                json!({"flow_id":flow_id}),
            )
            .unwrap()
    };
    let snapshot = || -> String {
        f.module
            .rt
            .store()
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT json_array(p.persona_id,p.digest,p.source,p.op_kinds,p.reason,p.grew,
                                       a.state,a.approval_kind,a.approval_rule,a.install_id,
                                       g.generation,g.operation,g.version,g.reply,
                                       (SELECT COUNT(*) FROM package_personas),
                                       (SELECT COUNT(*) FROM package_cards))
                     FROM package_personas p JOIN package_approvals a USING(package,version)
                     JOIN instance_generations g ON g.package=p.package AND g.version=p.version",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap()
    };
    let mut expected = details();
    assert_eq!(expected["persona"]["title"], "Alfonso");
    let before = snapshot();
    let mut renamed = original.clone();
    renamed["title"] = json!("Sample Alfonso");
    let repeated = register(&f, &manifest, &renamed);
    let mut expected_reply = first["reply"].clone();
    expected_reply["new"] = json!(false);
    assert_eq!(repeated["reply"], expected_reply, "{repeated}");
    assert_eq!(snapshot(), before);
    assert!(f.consent.cards().is_empty());
    expected["persona"]["title"] = json!("Sample Alfonso");
    expected["managed_by"]["title"] = json!("Sample Alfonso");
    assert_eq!(details(), expected);

    assert_eq!(ensure(&f, ALFONSO_AGENT, 1, &original), ensured);
    assert_eq!(
        details(),
        expected,
        "a generation replay must not rename the persona"
    );
    let advanced = ensure(&f, ALFONSO_AGENT, 2, &original);
    assert_eq!(advanced["reply"]["generation"], 2, "{advanced}");
    assert_eq!(details()["persona"]["title"], "Alfonso");

    assert_eq!(register(&f, &manifest, &untitled)["reply"], expected_reply);
    expected["persona"].as_object_mut().unwrap().remove("title");
    expected["managed_by"]
        .as_object_mut()
        .unwrap()
        .remove("title");
    assert_eq!(details(), expected);
}

#[test]
fn persona_title_intake_validates_register_and_ensure() {
    let f = fixture("persona-title-intake", Options::default());
    let manifest = persona_manifest();
    let mut person = persona("alfonso", "a", "prefrontal");
    for bad_title in [
        Value::Null,
        json!(123),
        json!(""),
        json!("é".repeat(65)),
        json!(" Leading"),
        json!("Trailing\u{a0}"),
        json!("Line\nbreak"),
        json!("Hidden\u{85}control"),
    ] {
        person["title"] = bad_title;
        for capture in [
            register(&f, &manifest, &person),
            ensure(&f, ALFONSO_AGENT, 1, &person),
        ] {
            assert_eq!(capture["error"]["code"], "invalid_params", "{capture}");
            assert!(
                capture["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("persona.title"),
                "{capture}"
            );
        }
    }
    person["title"] = json!("é".repeat(64));
    let valid = register(&f, &manifest, &person);
    assert_eq!(valid["reply"]["new"], true, "{valid}");
    assert_eq!(valid["reply"]["persona"]["approved"], true, "{valid}");
}

#[test]
fn package_persona_vectors_match_real_dispatch_and_sha256sums() {
    check_vectors("package-persona-v1", exchanges());
}

/// A version approved by its own card, then bound to a persona, next to a
/// version the persona approves.
fn approved_by_exchanges() -> BTreeMap<&'static str, Value> {
    let f = fixture_with_store("package-persona-approved-by", Options::default(), |store| {
        // Pin the random install IDs, as in `exchanges`.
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
    let alfonso = persona("alfonso", "a", "prefrontal");
    let mut exchanges = BTreeMap::new();

    let capture = register(&f, &persona_manifest(), &alfonso);
    assert_eq!(
        capture["reply"]["approval"],
        json!({"kind": "persona"}),
        "{capture}"
    );
    assert_eq!(
        capture["reply"]["persona"],
        json!({"approved": true, "reason": null, "grew": [], "card": "none"})
    );
    exchanges.insert("register-persona-approved.json", capture);

    let mut card_approved = persona_manifest();
    card_approved["id"] = json!("persona-sample-card-approved");
    let filed = exchange(
        &f,
        "package.register",
        json!({"script": "return 1;", "manifest": card_approved.to_string()}),
    );
    let card = filed["reply"]["card_id"].as_str().unwrap();
    assert!(f.consent.decide(card, CardDecision::Approve, "operator"));
    let capture = register(&f, &card_approved, &alfonso);
    assert_eq!(capture["reply"]["state"], "approved", "{capture}");
    assert_eq!(
        capture["reply"]["approval"],
        json!({"kind": "card"}),
        "{capture}"
    );
    assert_eq!(
        capture["reply"]["persona"],
        json!({"approved": false, "reason": "approved_by_card", "grew": [], "card": "none"})
    );
    exchanges.insert("register-card-approved.json", capture);
    exchanges
}

#[test]
fn package_persona_approved_by_vectors_match_real_dispatch_and_sha256sums() {
    check_vectors("package-persona-v1.1", approved_by_exchanges());
}

fn check_vectors(folder: &str, exchanges: BTreeMap<&'static str, Value>) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(folder);
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    if write {
        fs::create_dir_all(&dir).unwrap();
    }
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
