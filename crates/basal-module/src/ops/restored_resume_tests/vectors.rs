use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

use basal_host::consent::InstallChoice;
use sha2::{Digest, Sha256};

use super::handlers::{answer, assert_saved_row, details, enable, overview};
use super::*;

type Vectors = BTreeMap<&'static str, Value>;

fn press(module: &Module) -> Value {
    match enable(module, &Caller::OperatorApp) {
        Ok(reply) => json!({"reply":reply}),
        Err(error) => {
            let mut body = json!({"code":error.code,"message":error.message});
            if let Some(detail) = error.detail {
                body["detail"] = detail;
            }
            json!({"error":body})
        }
    }
}

fn rows(module: &Module, cause: Option<&str>, can_resume: bool) -> Value {
    rows_with_pause(
        module,
        cause,
        can_resume,
        &json!({"by":"owner","reason":"pause for the report"}),
    )
}

fn rows_with_pause(
    module: &Module,
    cause: Option<&str>,
    can_resume: bool,
    disabled: &Value,
) -> Value {
    let response = overview(module, json!({}));
    let mut flows = response["flows"].as_array().unwrap().iter();
    let overview = flows.next().unwrap();
    assert!(flows.next().is_none());
    let mut details = details(module);
    let all_actions = ["resume", "uninstall"];
    let actions = if can_resume {
        &all_actions[..]
    } else {
        &all_actions[1..]
    };
    for row in [overview, &details] {
        assert_saved_row(row, cause, actions, disabled);
    }
    // The full manifest is install input, not part of the display-row sample.
    assert!(
        details
            .as_object_mut()
            .unwrap()
            .remove("manifest")
            .is_some()
    );
    json!({"overview":overview,"details":details})
}

fn delivery_vectors(values: &mut Vectors) {
    let (module, dir, _, _, provider) = restored_fixture("restored-vectors-delivery", false, true);
    values.insert("no-request.json", rows(&module, None, true));
    *provider.replies.lock().unwrap() = [
        Err(WireError::Unknown("invented missing receipt".into())),
        Ok("example-card".into()),
        Ok("example-expiring-card".into()),
        Err(WireError::Refused {
            code: "invalid_request".into(),
            message: "invented provider refusal".into(),
        }),
        Ok("example-cancelled-card".into()),
    ]
    .into();

    let delivery_unknown = press(&module);
    assert_eq!(
        delivery_unknown["error"]["code"],
        "approval_delivery_unknown"
    );
    assert_eq!(
        delivery_unknown["error"]["detail"],
        json!({"causes":[{"code":"waiting_for_card","group":"wait","started":"unknown"}]})
    );
    let mut unconfirmed = rows(&module, None, true);
    unconfirmed["enable"] = delivery_unknown;
    values.insert("delivery-unconfirmed.json", unconfirmed);

    provider.read.store(true, Ordering::SeqCst);
    let filed = press(&module);
    assert_eq!(filed["error"]["code"], "waiting_for_card");
    assert_eq!(
        filed["error"]["detail"],
        json!({"card_filed":true,"elicitation_id":"example-card",
            "causes":[{"code":"waiting_for_card","group":"wait"}]})
    );
    let before = module.rt.store().write_transactions_for_test();
    let catalog_reads = provider.catalog_reads.load(Ordering::SeqCst);
    let repeat = press(&module);
    assert_eq!(repeat, filed);
    assert_eq!(module.rt.store().write_transactions_for_test(), before);
    assert_eq!(provider.catalog_reads.load(Ordering::SeqCst), catalog_reads);
    let sends = provider.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0], sends[1], "resend must reuse the stored request");
    let mut confirmed = rows(&module, Some("waiting_for_card"), false);
    confirmed["enable"] = filed;
    confirmed["enable_repeat"] = repeat;
    values.insert("card-confirmed.json", confirmed);

    answer(
        &module.rt,
        &sends[1],
        "example-card",
        InstallChoice::Declined,
    );
    values.insert(
        "declined.json",
        rows(&module, Some("approval_declined"), true),
    );
    assert_eq!(press(&module)["error"]["code"], "waiting_for_card");
    let next = provider.sends.lock().unwrap()[2].clone();
    answer(
        &module.rt,
        &next,
        "example-expiring-card",
        InstallChoice::Expired,
    );
    values.insert(
        "expired.json",
        rows(&module, Some("approval_expired"), true),
    );

    let error = press(&module);
    assert_eq!(error["error"]["code"], "consent_refused");
    assert!(error["error"].get("detail").is_none());
    let mut refused = rows(&module, None, true);
    refused["enable"] = error;
    values.insert("provider-refused.json", refused);

    let pause = |reason| {
        module
            .handle(
                &Caller::OperatorApp,
                "flow.disable",
                json!({"flow_id":FLOW,"reason":reason}),
            )
            .unwrap()
    };
    assert_eq!(pause("pause by operator")["changed"], true);
    assert_eq!(press(&module)["error"]["code"], "waiting_for_card");
    let paused = pause("do not replace the existing pause");
    assert_eq!(
        paused,
        json!({"flow_id":FLOW,"state":"disabled","changed":false})
    );
    values.insert(
        "cancelled.json",
        rows_with_pause(
            &module,
            None,
            true,
            &json!({"by":"operator","reason":"pause by operator"}),
        ),
    );
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

fn key_vectors(values: &mut Vectors) {
    let (module, dir, _, _, provider) = restored_fixture("restored-vectors-keys", true, true);
    provider.locked.store(true, Ordering::SeqCst);
    let unavailable = press(&module);
    assert_eq!(unavailable["error"]["code"], "consent_unavailable");
    assert_eq!(unavailable["error"]["detail"], json!({"retryable":true}));
    assert!(provider.sends.lock().unwrap().is_empty());
    let mut unsent = rows(&module, None, true);
    unsent["enable"] = unavailable;
    values.insert("temporarily-unsent.json", unsent);

    provider.locked.store(false, Ordering::SeqCst);
    provider
        .replies
        .lock()
        .unwrap()
        .push_back(Ok("example-key-card".into()));
    assert_eq!(press(&module)["error"]["code"], "waiting_for_card");
    let sent = provider.sends.lock().unwrap()[0].clone();
    let prepared = provider.prepared.lock().unwrap();
    assert_ne!(prepared[0]["install_id"], prepared[1]["install_id"]);
    drop(prepared);
    answer(
        &module.rt,
        &sent,
        "example-key-card",
        InstallChoice::Approved,
    );

    let waiting = press(&module);
    assert_eq!(waiting["error"]["code"], "waiting_for_key");
    assert_eq!(
        waiting["error"]["detail"],
        json!({"causes":[{"code":"waiting_for_key","group":"wait"}]})
    );
    assert_eq!(provider.sends.lock().unwrap().len(), 1);
    let mut keys = rows(&module, Some("waiting_for_key"), false);
    for row in ["overview", "details"] {
        assert_eq!(keys[row]["waiting_on"], "keys");
    }
    keys["enable"] = waiting;
    values.insert("waiting-for-key.json", keys);

    module.rt.config().clock.set(KEY_DEADLINE);
    module.rt.poll_flow_install_keys().unwrap();
    let denied = rows(&module, Some("key_not_granted"), true);
    for row in ["overview", "details"] {
        assert_eq!(
            denied[row]["install_decline_reason"],
            "keys_deadline_elapsed"
        );
        assert!(denied[row].get("waiting_on").is_none());
    }
    values.insert("key-not-granted.json", denied);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

fn ordinary_control() -> Value {
    let dir = basal_testkit::harness::scratch("restored-vectors-ordinary");
    let provider = Arc::new(Provider::default());
    let config = Config {
        clock: Clock::manual(1_000_000),
        ..Default::default()
    };
    let module = super::super::catalog_status_tests::fixture_at(&dir, config, provider.clone());
    let params = json!({
        "script":"return 1;",
        "manifest":json!({"id":FLOW,"version":1,"purpose":"Test an ordinary install.",
            "explanation":"Produces a sample report.","trigger":{"schedule":{"interval":"1m"}}}).to_string(),
    });
    provider
        .replies
        .lock()
        .unwrap()
        .push_back(Ok("example-ordinary-card".into()));
    let install = || {
        module
            .handle(&Caller::Operator, "flow.install", params.clone())
            .unwrap()
    };
    let fresh = install();
    assert_eq!(fresh["state"], "pending");
    assert_eq!(fresh["outcome"], "card_raised");
    let sent = provider.sends.lock().unwrap()[0].clone();
    answer(
        &module.rt,
        &sent,
        "example-ordinary-card",
        InstallChoice::Approved,
    );
    let paused = module
        .handle(&Caller::Operator, "flow.disable", json!({"flow_id":FLOW}))
        .unwrap();
    assert_eq!(
        paused,
        json!({"flow_id":FLOW,"state":"disabled","changed":true})
    );
    assert_eq!(install()["state"], "approved");
    assert!(!module.rt.flow(FLOW).unwrap().unwrap().enabled);

    let resume = press(&module);
    assert_eq!(
        resume["reply"],
        json!({"flow_id":FLOW,"state":"enabled","changed":true})
    );
    assert!(module.rt.flow(FLOW).unwrap().unwrap().enabled);
    assert_eq!(provider.sends.lock().unwrap().len(), 1);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
    json!({"enable":resume})
}

#[test]
fn restored_resume_vectors_match_real_handlers_and_sha256sums() {
    let mut values = Vectors::new();
    delivery_vectors(&mut values);
    key_vectors(&mut values);
    values.insert("ordinary-resume.json", ordinary_control());

    values
        .values_mut()
        .for_each(crate::phone_vector_rows::strip_new_phone_fields_in_all);

    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/restore-resume-v1-pretag");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let mut sums = String::new();
    for (name, value) in &values {
        let text = serde_json::to_string_pretty(value).unwrap() + "\n";
        for excluded in [
            "\"script\":",
            "\"manifest\":",
            "\"manifest_json\":",
            "\"install_id\":",
            "\"binding\":",
            "\"statement_b64url\":",
            "invented-vault",
            "invented missing receipt",
            "invented provider refusal",
            "/tmp/",
            "/Users/",
        ] {
            assert!(!text.contains(excluded), "{name} contains {excluded}");
        }
        writeln!(sums, "{:x}  {name}", Sha256::digest(text.as_bytes())).unwrap();
        check_file(&dir, name, &text, write);
    }
    check_file(&dir, "SHA256SUMS", &sums, write);
    let names: BTreeSet<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected = values.keys().copied().chain(["README.md", "SHA256SUMS"]);
    assert_eq!(names, expected.map(str::to_owned).collect());
}

fn check_file(dir: &Path, name: &str, text: &str, write: bool) {
    let path = dir.join(name);
    if write {
        std::fs::write(&path, text).unwrap();
    }
    let committed = std::fs::read_to_string(path).unwrap_or_default();
    assert_eq!(committed, text, "handler vector drift: {name}");
}
