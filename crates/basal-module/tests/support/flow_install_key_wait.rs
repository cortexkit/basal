use super::*;

const STATUS: &str = "secret.flow_install_status";
const REVOKE: &str = "secret.revoke_flow_grants";
const DEADLINE: i64 = 2_000_000_000_000;

fn fleet(capability: bool) -> (Arc<Fake>, SecretFixture) {
    let fake = Fake::new().with_consent_provider();
    let mut catalog = fake.catalog().unwrap();
    let modules = catalog["modules"].as_array_mut().unwrap();
    let provider = modules
        .iter_mut()
        .find(|module| module["module_id"] == "cingulate")
        .unwrap();
    provider["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .extend([json!(ENTRY_STATEMENT_CARDS), json!(FLEET_STATEMENT_CARDS)]);
    if capability {
        modules.retain(|module| module["module_id"] != "claustrum");
        modules.push(json!({"module_id":"claustrum","capabilities":{"provides":["secret-flow-install-status/v1"]}}));
    }
    *fake.cached_catalog.lock().unwrap() =
        Some(CatalogSnapshot::from_value(catalog.clone()).unwrap());
    *fake.catalog.lock().unwrap() = catalog;
    let f = fixture(fake.clone());
    (fake, f)
}

fn file(f: &SecretFixture, version: u32) -> Value {
    file_keys(f, version, false)
}

fn file_keys(f: &SecretFixture, version: u32, two_keys: bool) -> Value {
    let mut manifest = manifest(version);
    manifest["secrets"][0]["credential"] = json!("apikey:openai:fleet-work");
    if two_keys {
        let mut second = manifest["secrets"][0].clone();
        second["credential"] = json!("apikey:openai:fleet-second");
        second["name"] = json!("second");
        second["target"]["path"] = json!("/repos/b");
        manifest["secrets"].as_array_mut().unwrap().push(second);
    }
    f.module
        .handle(
            &common::agent("ag_synapse"),
            "flow.install",
            json!({"script":SCRIPT,"manifest":manifest.to_string()}),
        )
        .unwrap()
}

fn reply(state: &str) -> Value {
    json!({"items":[{"kind":"credential","name":"key","state":state}]})
}

fn status(f: &SecretFixture, version: u32) -> Value {
    f.module
        .handle(
            &Caller::Operator,
            "flow.install_status",
            json!({"flow_id":FLOW,"version":version}),
        )
        .unwrap()
}

fn poll(f: &SecretFixture) {
    f.module.rt.poll_flow_install_keys().unwrap();
}

fn assert_revoke(f: &SecretFixture, fake: &Fake, install: &Value, version: u32) {
    fake.enqueue(REVOKE, vec![Ok(json!({"status":"revoked","grants":1}))]);
    f.module.rt.drain_secret_revocations().unwrap();
    let calls = fake.calls(REVOKE);
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0]["params"],
        json!({"flow_install_id":install["install_id"],"flow_version":version})
    );
}

#[test]
fn fleet_key_wait_does_not_activate_until_every_key_is_granted() {
    let (fake, f) = fleet(true);
    let stored = file_keys(&f, 1, true);
    approve(&f, &fake, 1);
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        None
    );
    assert_eq!(
        status(&f, 1),
        json!({"state":"pending","waiting_on":"keys","code_hash":stored["code_hash"]})
    );
    assert_eq!(file_keys(&f, 1, true)["waiting_on"], "keys");
    assert_eq!(
        fake.install_requests().len(),
        1,
        "do not refile an answered card"
    );
    // One expected key is granted. A grant with the same name as the second
    // key cannot satisfy the wait for that credential.
    fake.enqueue(
        STATUS,
        vec![
            Ok(
                json!({"items":[{"kind":"credential","name":"key","state":"granted"},
        {"kind":"grant","name":"second","state":"granted"},
        {"kind":"credential","name":"second","state":"pending"}]}),
            ),
            Ok(json!({"items":[
        {"kind":"credential","name":"key","state":"granted"},
        {"kind":"credential","name":"second","state":"granted"}]})),
        ],
    );
    poll(&f);
    assert_eq!(status(&f, 1)["waiting_on"], "keys");
    poll(&f);
    assert_eq!(fake.calls(STATUS).len(), 1, "a pending reply must back off");
    f.clock.advance(1000);
    poll(&f);
    assert_eq!(status(&f, 1)["state"], "active");
    assert!(status(&f, 1).get("waiting_on").is_none());
    assert_eq!(
        f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
        Some(1)
    );
    let reads = fake.calls_to("claustrum", STATUS);
    assert_eq!(reads.len(), 2);
    assert_eq!(
        reads[1]["params"],
        json!({"flow_install_id":stored["install_id"],"flow_code_hash":stored["code_hash"],"flow_version":1})
    );
}

#[test]
fn fleet_key_wait_activates_on_the_first_all_granted_reply() {
    let (fake, f) = fleet(true);
    file(&f, 1);
    approve(&f, &fake, 1);
    fake.enqueue(STATUS, vec![Ok(reply("granted"))]);
    poll(&f);
    assert_eq!(status(&f, 1)["state"], "active");
    assert_eq!(fake.calls(STATUS).len(), 1);
}

#[test]
fn fleet_key_wait_ended_or_cleaned_up_declines_and_revokes() {
    for ended in [reply("ended"), json!({"items":[]})] {
        let (fake, f) = fleet(true);
        let stored = file(&f, 1);
        approve(&f, &fake, 1);
        fake.enqueue(STATUS, vec![Ok(ended)]);
        poll(&f);
        assert_eq!(
            status(&f, 1),
            json!({"state":"declined","reason":"keys_ended","code_hash":stored["code_hash"]})
        );
        assert_eq!(
            f.module.rt.flow(FLOW).unwrap().unwrap().approved_version,
            None
        );
        assert_revoke(&f, &fake, &stored, 1);
    }
}

#[test]
fn fleet_key_wait_pending_backs_off_then_declines_at_deadline() {
    let (fake, f) = fleet(true);
    f.clock.set(DEADLINE - 1);
    let stored = file(&f, 1);
    approve(&f, &fake, 1);
    fake.enqueue(STATUS, vec![Ok(reply("pending")), Ok(reply("pending"))]);
    poll(&f);
    poll(&f);
    assert_eq!(fake.calls(STATUS).len(), 1);
    assert_eq!(status(&f, 1)["waiting_on"], "keys");
    f.clock.set(DEADLINE);
    poll(&f);
    assert_eq!(
        status(&f, 1),
        json!({"state":"declined","reason":"keys_deadline_elapsed","code_hash":stored["code_hash"]})
    );
    assert_eq!(fake.calls(STATUS).len(), 2);
    assert_revoke(&f, &fake, &stored, 1);
}

#[test]
fn fleet_key_wait_without_an_answer_goes_on_after_the_deadline() {
    for refusal in ["vault_locked", "limit_exceeded", "not_found"] {
        let (fake, f) = fleet(true);
        f.clock.set(DEADLINE - 1);
        file(&f, 1);
        approve(&f, &fake, 1);
        let unreadable = || Ok(json!({"error":{"code":refusal}}));
        fake.enqueue(
            STATUS,
            vec![unreadable(), unreadable(), Ok(reply("granted"))],
        );
        poll(&f);
        f.clock.advance(1000);
        poll(&f);
        assert_eq!(status(&f, 1)["waiting_on"], "keys", "{refusal}");
        poll(&f);
        assert_eq!(fake.calls(STATUS).len(), 2, "the usual delay goes on");
        // The key was given in time, and the vault says so once it can answer.
        f.clock.advance(2000);
        poll(&f);
        assert_eq!(status(&f, 1)["state"], "active", "{refusal}");
        f.module.rt.drain_secret_revocations().unwrap();
        assert!(fake.calls(REVOKE).is_empty());
    }
}

/// An older vault that was put back can't say what became of the keys. One that
/// isn't running yet will.
#[test]
fn fleet_key_wait_ends_at_the_deadline_if_the_vault_cannot_answer() {
    for runs in [true, false] {
        let (fake, f) = fleet(true);
        f.clock.set(DEADLINE - 1);
        let stored = file(&f, 1);
        approve(&f, &fake, 1);
        let mut catalog = fake.catalog.lock().unwrap().clone();
        let modules = catalog["modules"].as_array_mut().unwrap();
        modules.retain(|module| module["module_id"] != "claustrum");
        if runs {
            modules.push(json!({"module_id":"claustrum","capabilities":{"provides":[]}}));
        }
        *fake.cached_catalog.lock().unwrap() =
            Some(CatalogSnapshot::from_value(catalog.clone()).unwrap());
        *fake.catalog.lock().unwrap() = catalog;
        poll(&f);
        assert_eq!(status(&f, 1)["waiting_on"], "keys", "runs: {runs}");
        f.clock.advance(60 * 60 * 1000);
        poll(&f);
        if runs {
            assert_eq!(status(&f, 1)["reason"], "keys_deadline_elapsed");
            assert_revoke(&f, &fake, &stored, 1);
        } else {
            assert_eq!(status(&f, 1)["waiting_on"], "keys");
        }
        assert!(fake.calls(STATUS).is_empty());
    }
}

#[test]
fn fleet_key_wait_lets_a_grant_arrive_after_a_long_sleep_past_the_deadline() {
    // Basal either looked once before the computer slept, or never.
    for looked in [false, true] {
        for given in [false, true] {
            let (fake, f) = fleet(true);
            f.clock.set(DEADLINE - 1);
            let stored = file(&f, 1);
            approve(&f, &fake, 1);
            if looked {
                fake.enqueue(STATUS, vec![Ok(reply("pending"))]);
                poll(&f);
            }
            f.clock.set(DEADLINE + 60 * 60 * 1000);
            fake.enqueue(STATUS, vec![Ok(reply("pending"))]);
            poll(&f);
            assert_eq!(status(&f, 1)["waiting_on"], "keys", "looked: {looked}");

            f.clock.advance(5 * 60 * 1000);
            let answer = if given { "granted" } else { "pending" };
            fake.enqueue(STATUS, vec![Ok(reply(answer))]);
            poll(&f);
            if given {
                assert_eq!(status(&f, 1)["state"], "active");
            } else {
                assert_eq!(status(&f, 1)["reason"], "keys_deadline_elapsed");
                assert_revoke(&f, &fake, &stored, 1);
            }
        }
    }
}

#[test]
fn fleet_key_wait_without_capability_and_nonfleet_entries_keep_legacy_behavior() {
    let (fake, f) = fleet(false);
    file(&f, 1);
    approve(&f, &fake, 1);
    assert_eq!(status(&f, 1)["state"], "active");
    poll(&f);
    assert!(fake.calls(STATUS).is_empty());
    let (fake, f) = fleet(true);
    install(&f, 1).unwrap();
    approve(&f, &fake, 1);
    assert_eq!(status(&f, 1)["state"], "active");
    poll(&f);
    assert!(fake.calls(STATUS).is_empty());
}

#[test]
fn fleet_key_wait_startup_warns_once_for_untracked_fleet_entries() {
    let (_, f) = fleet(true);
    let stored = file_keys(&f, 1, true);
    let logs = CapturedLogs::new();
    f.module.rt.warn_untracked_fleet_cards().unwrap();
    assert!(captured_warnings(&logs).is_empty());
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE install_cards SET statements=json_remove(statements,'$[0].fleet_key','$[1].fleet_key') WHERE flow_id=?1", [FLOW])?;
        Ok(())
    }).unwrap();
    f.module.rt.warn_untracked_fleet_cards().unwrap();
    let warnings = captured_warnings(&logs);
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains(stored["card_id"].as_str().unwrap()));
    assert!(!warnings[0].contains("statement_b64url"));
}

#[test]
fn fleet_key_wait_fresh_attempt_survives_old_attempts_late_revoke() {
    let (fake, f) = fleet(true);
    let old = file(&f, 1);
    fake.settle_install(FLOW, 1, None);
    f.reader.poll_once().unwrap();
    let new = file(&f, 1);
    assert_ne!(old["install_id"], new["install_id"]);
    assert_eq!(new["install_id"], file(&f, 1)["install_id"]);
    approve(&f, &fake, 1);
    fake.enqueue(STATUS, vec![Ok(reply("granted"))]);
    poll(&f);
    assert_revoke(&f, &fake, &old, 1);
    assert_eq!(status(&f, 1)["state"], "active");
    assert_eq!(
        fake.calls(STATUS)[0]["params"]["flow_install_id"],
        new["install_id"]
    );
}

#[test]
fn fleet_key_wait_superseded_attempt_revokes_only_its_id() {
    let (fake, f) = fleet(true);
    let old = file(&f, 1);
    file(&f, 2);
    approve(&f, &fake, 2);
    fake.enqueue(STATUS, vec![Ok(reply("granted"))]);
    poll(&f);
    assert_eq!(status(&f, 2)["state"], "active");
    assert_revoke(&f, &fake, &old, 1);
}

#[test]
fn fleet_key_wait_standalone_pending_rows_keep_details_and_uninstall() {
    for reason in [None, Some("keys_ended")] {
        let (fake, f) = fleet(true);
        file(&f, 1);
        approve(&f, &fake, 1);
        if reason.is_some() {
            fake.enqueue(STATUS, vec![Ok(reply("ended"))]);
            poll(&f);
        }
        let overview = f
            .module
            .handle(&Caller::Operator, "flow.overview", json!({}))
            .unwrap();
        let row = &overview["flows"][0];
        let details = f
            .module
            .handle(&Caller::Operator, "flow.details", json!({"flow_id":FLOW}))
            .unwrap();
        for value in [row, &details] {
            assert_eq!(value["state"], "pending_approval");
            assert!(value.get("managed_by").is_none());
            assert!(value.get("projected").is_none());
            assert_eq!(value["install_decline_reason"].as_str(), reason);
            assert_eq!(
                value["waiting_on"].as_str(),
                reason.is_none().then_some("keys")
            );
        }
        assert_eq!(details["installs"][0]["reason"].as_str(), reason);
        assert_eq!(
            f.module
                .handle(&Caller::Operator, "flow.uninstall", json!({"flow_id":FLOW}))
                .unwrap()["removed"],
            true
        );
    }
}
