use super::*;
use crate::cause_samples;

const VECTORS: &str = "flows-phone-v1-key-wait-pretag";
const CONNECT_VECTORS: &str = "flows-phone-v1-connect-needed-pretag";
const SECOND_REF: &str = "00000000000000000000000000000042";
const BOUND_PHONE: &str =
    include_str!("../../../test-vectors/vault-connect-ref-bound-v1-pretag/phone.json");

#[test]
fn vault_connect_ref_bound_recording_checksums() {
    const SUMS: &str =
        include_str!("../../../test-vectors/vault-connect-ref-bound-v1-pretag/SHA256SUMS");
    let readme = include_str!("../../../test-vectors/vault-connect-ref-bound-v1-pretag/README.md");
    let desktop =
        include_str!("../../../test-vectors/vault-connect-ref-bound-v1-pretag/desktop.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(SUMS)),
        "4c8a6df639f9d9129dbb13561b4c20816efc543faa40f5916adf76df0030ca10"
    );
    let expected: String = [
        ("README.md", readme),
        ("desktop.json", desktop),
        ("phone.json", BOUND_PHONE),
    ]
    .map(|(name, contents)| format!("{:x}  {name}\n", Sha256::digest(contents)))
    .concat();
    assert_eq!(SUMS, expected);
}

/// Waits until the update's card reached the peer and its filing is recorded.
/// The filing thread writes that record after the peer has the request, and a
/// watch opened by the test would otherwise see the write as a change.
fn second_card_filed(f: &Fixture, peer: &CardPeer) {
    wait_for(|| peer.requests.lock().unwrap().len() == 2);
    wait_for(|| {
        f.module
            .rt
            .store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT NOT EXISTS(SELECT 1 FROM catalog_copy_cards WHERE send_result IS NOT 'filed')",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    });
}

fn fixture() -> (Fixture, Arc<CardPeer>, Arc<CoreConsent>) {
    let f = Fixture::new();
    let mut peer = CardPeer::new(&f.entorhinal.db);
    peer.entry_statement_cards = true;
    peer.fleet_install_status = true;
    let peer = Arc::new(peer);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(vault_host(&peer)), false);
    (f, peer, consent)
}

fn vault_host(peer: &Arc<CardPeer>) -> basal_host::routing::ModuleOpsHost {
    basal_host::routing::ModuleOpsHost::new(
        peer.clone(),
        Arc::new(basal_host::subc_catalog::SubcCatalog::new(peer.clone())),
    )
}

fn publish(f: &Fixture, version: u32) {
    publish_with_ref(f, version, &format!("{version:032}"));
}

fn publish_with_ref(f: &Fixture, version: u32, connect_ref: &str) {
    let mut manifest = bound_manifest(version);
    manifest["changes"] = json!("Connect to the configured provider.");
    manifest["net"] = json!({"fetch":[{"host":"api.openai.com","methods":["GET"]}]});
    manifest["secrets"] = json!([{"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]}]);
    let mut entry = f.version(NAME, &format!("{version}.0.0"), manifest, "return 1;");
    entry["connect_ref"] = json!(connect_ref);
    f.generation(i64::from(version), vec![entry]);
    f.apply().unwrap();
}

fn poll(f: &Fixture, peer: &CardPeer, state: &str) {
    poll_items(
        f,
        peer,
        json!([{"kind":"connect","name":"openai","state":state}]),
    );
}

fn poll_items(f: &Fixture, peer: &CardPeer, items: Value) {
    peer.queue_install_status(None, json!({"items":items}));
    f.module.rt.poll_flow_install_keys().unwrap();
    assert!(peer.install_status_replies.lock().unwrap().is_empty());
}

fn panel(f: &Fixture) -> Value {
    view(f, "flow.overview", json!({"agent_id":AGENT}))
}

fn row(panel: &Value) -> &Value {
    &panel["response"]["result"]["flows"][0]
}

fn connection(peer: &CardPeer, version: u32, name: &str, connect_ref: &str) -> Value {
    let vault = peer.vault.lock().unwrap();
    let flow = &vault
        .iter()
        .find(|ask| ask["flow"]["version"] == version)
        .unwrap()["flow"];
    json!({"name":name,"provider":"openai","connect_ref":connect_ref,
        "vault":"fed-computer:00000000000000000000000000000011",
        "install":{"flow_install_id":flow["install_id"],"flow_version":version,
            "flow_code_hash":flow["code_hash"]}, "expires_at_ms":120000})
}

fn extra_fleet_items(f: &Fixture, version: u32, second_connection: bool) {
    // The catalog fixture files one connection per version. Seed the additional
    // checked entries on that card to exercise the wait's per-item matching.
    f.module.rt.store().write(|tx| {
        let (card, stored): (String, String) = tx.query_row(
            "SELECT card_id,statements FROM catalog_copy_cards WHERE version=?1 AND state='pending'",
            [version], |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut entries: Vec<Value> = serde_json::from_str(&stored).unwrap();
        if second_connection {
            let mut second = entries[0].clone();
            let encoding = base64::engine::general_purpose::URL_SAFE_NO_PAD;
            let bytes = encoding.decode(second["statement_b64url"].as_str().unwrap()).unwrap();
            let mut statement: Value = serde_json::from_slice(&bytes).unwrap();
            statement["connect"]["connect_ref"] = json!(SECOND_REF);
            statement["request_id"] = json!("synthetic-vault-second-connection");
            second["request_id"] = statement["request_id"].clone();
            second["statement_b64url"] = json!(encoding.encode(statement.to_string()));
            second["fleet_key"]["name"] = json!("openai-second");
            entries.push(second);
        } else {
            entries.push(json!({"request_id":"synthetic-grant", "grant":{}, "expires_at_ms":120000,
                "fleet_key":{"kind":"grant","name":"saved"}}));
        }
        tx.execute("UPDATE catalog_copy_cards SET statements=?2 WHERE card_id=?1",
            rusqlite::params![card, serde_json::to_string(&entries).unwrap()])?;
        Ok(())
    }).unwrap();
}

fn view(f: &Fixture, method: &str, params: Value) -> Value {
    let result = f
        .module
        .handle(&Caller::OperatorApp, method, params.clone())
        .unwrap();
    json!({"request":{"method":method,"params":params},"response":{"result":result}})
}

fn assert_no_projected_actions(f: &Fixture, flow: &Value) {
    for (method, caller, params, code) in [
        (
            "flow.details",
            Caller::OperatorApp,
            json!({"flow_id":flow}),
            "not_found",
        ),
        (
            "flow.uninstall",
            Caller::OperatorApp,
            json!({"flow_id":flow}),
            "not_found",
        ),
        (
            "flow.disable",
            Caller::Operator,
            json!({"flow_id":flow}),
            "not_found",
        ),
        (
            "flow.enable",
            Caller::Operator,
            json!({"flow_id":flow}),
            "not_found",
        ),
        (
            "flow.instance.remove",
            Caller::OperatorApp,
            ensure_params(2),
            "operator_attestation_required",
        ),
        (
            "flow.persona.switch",
            Caller::OperatorApp,
            json!({"package":ID,"persona_id":flow,"on":false}),
            "persona_unknown",
        ),
    ] {
        assert_eq!(
            f.module.handle(&caller, method, params).unwrap_err().code,
            code,
            "{method}"
        );
        assert_eq!(count(&f.module, "flows"), 0, "{method} created a flow");
    }
}

#[test]
fn vault_connect_ref_bound_phone_replays_two_install_attempts() {
    let recording: Value = serde_json::from_str(BOUND_PHONE).unwrap();
    let steps = recording["steps"].as_array().unwrap();
    let status_steps: Vec<_> = steps
        .iter()
        .filter(|step| step["method"] == "secret.flow_install_status")
        .collect();
    let [ended, unbound, granted, still_ended] = status_steps.as_slice() else {
        panic!("expected four recorded status reads");
    };
    let request = &steps
        .iter()
        .find(|step| step["method"] == "secret.request_flow_approval")
        .unwrap()["params"];
    assert_eq!(ended["params"], still_ended["params"]);
    assert_eq!(unbound["params"], granted["params"]);
    assert_ne!(
        ended["params"]["flow_install_id"],
        request["flow"]["install_id"]
    );
    assert_eq!(
        unbound["params"]["flow_install_id"],
        request["flow"]["install_id"]
    );

    let version = serde_json::from_value::<u32>(request["flow"]["version"].clone()).unwrap();
    let reference = request["connect_ref"].as_str().unwrap();
    let name = request["name"].as_str().unwrap();
    let (f, peer, consent) = fixture();
    publish_with_ref(&f, version, reference);
    let approve_attempt = |number: usize| {
        let pending = ensure(&f.module, ensure_params(i64::try_from(number).unwrap())).unwrap();
        assert_eq!(pending["state"], "pending", "attempt {number}");
        let card = filed(&f.module, &pending).to_owned();
        let identity = {
            let asks = peer.vault.lock().unwrap();
            let ask = &asks[number - 1];
            assert_eq!(ask["connect_ref"], reference);
            assert_eq!(ask["flow"]["version"], version);
            assert_eq!(ask["flow"]["install_id"], read_state(&f.module, &card).1);
            Identity {
                flow_install_id: ask["flow"]["install_id"].as_str().unwrap().into(),
                flow_version: version,
                flow_code_hash: ask["flow"]["code_hash"].as_str().unwrap().into(),
            }
        };
        // The recording names the connection openai-second, but Basal names
        // provider keys after their providers. Seed the filed key name to replay
        // the status replies, not the recorded approval request.
        let seeded = f.module.rt.store().write(|tx| {
            Ok(tx.execute(
                "UPDATE catalog_copy_cards SET statements=json_set(statements,'$[0].fleet_key.name',?2)
                 WHERE card_id=?1 AND state='pending' AND json_array_length(statements)=1",
                rusqlite::params![card, name],
            )?)
        }).unwrap();
        assert_eq!(seeded, 1, "attempt {number} has one filed fleet statement");
        peer.answer(number, Some("approve"));
        consent.poll_once().unwrap();
        (pending["flow_id"].clone(), card, identity)
    };

    // The test catalog mints its own install IDs and code hashes. Match each
    // queued reply to that attempt's actual request without changing its body.
    let queue = |step: &Value, install: &Identity| {
        assert_eq!(step["params"]["flow_version"], install.flow_version);
        assert_eq!(step["reply"]["frame"], "Response");
        peer.queue_install_status(
            Some(install.clone()),
            step["reply"]["body"]["result"].clone(),
        );
    };
    let poll = |step: &Value, install: &Identity| {
        queue(step, install);
        f.module.rt.poll_flow_install_keys().unwrap();
        assert!(peer.install_status_replies.lock().unwrap().is_empty());
    };

    let (flow, first_card, first_install) = approve_attempt(1);
    let install_status = || {
        f.module
            .handle(
                &Caller::Operator,
                "flow.install_status",
                json!({"flow_id":flow,"version":version}),
            )
            .unwrap()
    };
    poll(ended, &first_install);
    let declined = install_status();
    assert_eq!(declined["state"], "declined", "attempt 1 after key removal");
    assert_eq!(declined["reason"], "keys_ended");

    let (retry_flow, second_card, second_install) = approve_attempt(2);
    assert_eq!(flow, retry_flow);
    assert_ne!(
        first_install.flow_install_id,
        second_install.flow_install_id
    );
    poll(unbound, &second_install);
    assert_eq!(
        install_status()["state"],
        "pending",
        "attempt 2 before the new key"
    );
    let waiting = panel(&f);
    assert_eq!(row(&waiting)["waiting_on"], "keys");
    assert_eq!(
        row(&waiting)["connect_needed"],
        json!([{
            "name": name, "provider": request["provider"], "connect_ref": reference,
            "vault": "fed-computer:00000000000000000000000000000011",
            "install": second_install, "expires_at_ms": 120000,
        }])
    );

    f.module.rt.config().clock.advance(1000);
    poll(granted, &second_install);
    assert_eq!(
        read_state(&f.module, &second_card).0,
        "approved",
        "attempt 2 after the new key"
    );
    let active = panel(&f);
    assert_eq!(row(&active)["state"], "enabled");
    assert!(row(&active).get("connect_needed").is_none());

    // The ended wait is terminal, so only a direct vault read consumes the
    // last recorded reply; the first card must still be declined in Basal.
    queue(still_ended, &first_install);
    let status =
        basal_host::Host::flow_install_key_status(&vault_host(&peer), &first_install).unwrap();
    assert_eq!(
        serde_json::to_value(status).unwrap(),
        still_ended["reply"]["body"]["result"]["items"]
    );
    let details = view(&f, "flow.details", json!({"flow_id":flow}));
    let first = details["response"]["result"]["installs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|install| install["approval"]["card_id"] == first_card)
        .expect("attempt 1 remains in the install history");
    assert_eq!(first["state"], "declined");
    assert_eq!(first["reason"], "keys_ended");
}

#[test]
fn catalog_fleet_key_wait_phone_vectors() {
    let mut vectors = CopyVectors::default();
    for update in [false, true] {
        for (outcome, vault_state, reason) in [
            ("ended", "ended", "keys_ended"),
            ("deadline", "pending", "keys_deadline_elapsed"),
        ] {
            let (f, peer, consent) = fixture();
            publish(&f, 1);
            let pending = ensure(&f.module, ensure_params(1)).unwrap();
            let first_card = filed(&f.module, &pending);
            let flow = &pending["flow_id"];
            let panel = || view(&f, "flow.overview", json!({"agent_id":AGENT}));
            assert!(
                panel()["response"]["result"]["flows"]
                    .as_array()
                    .unwrap()
                    .is_empty(),
                "an unanswered first-use card is not a projected row"
            );
            peer.answer(1, Some("approve"));
            consent.poll_once().unwrap();
            let (attempt, version) = if update {
                poll(&f, &peer, "granted");
                assert_eq!(read_state(&f.module, first_card).0, "approved");
                publish(&f, 2);
                second_card_filed(&f, &peer);
                peer.answer(2, Some("approve"));
                consent.poll_once().unwrap();
                ("update", 2)
            } else {
                ("first", 1)
            };
            let install_status = || {
                f.module
                    .handle(
                        &Caller::Operator,
                        "flow.install_status",
                        json!({"flow_id":flow,"version":version}),
                    )
                    .unwrap()
            };
            assert_eq!(install_status()["waiting_on"], "keys");
            let waiting = panel();
            let row = &waiting["response"]["result"]["flows"][0];
            assert_eq!(row["owner"], AGENT);
            assert_eq!(row["audience"], json!({"kind":"agent","id":AGENT}));
            if !update {
                assert_eq!(
                    row["managed_by"],
                    json!({"kind":"module","module":"prefrontal"})
                );
            }
            assert_eq!(row["projected"].as_bool(), (!update).then_some(true));
            assert_eq!(row["version"], 1);
            assert_eq!(
                row["state"],
                if update {
                    "enabled"
                } else {
                    "pending_approval"
                }
            );
            assert_eq!(count(&f.module, "flows"), i64::from(update));
            if update {
                assert_eq!(row["update_pending"]["waiting_on"], "keys");
                assert!(row.get("causes").is_none());
                assert!(row["update_pending"].get("causes").is_none());
                let details = view(&f, "flow.details", json!({"flow_id":flow}));
                assert_eq!(
                    details["response"]["result"]["update_pending"]["waiting_on"],
                    "keys"
                );
                if outcome == "ended" {
                    vectors.exchange("details-update-waiting.json".into(), &details);
                }
            } else {
                assert_eq!(row["waiting_on"], "keys");
                assert_eq!(row["causes"][0]["code"], "waiting_for_key");
                assert_no_projected_actions(&f, flow);
            }
            if outcome == "ended" {
                vectors.exchange(format!("overview-{attempt}-waiting.json"), &waiting);
            } else {
                f.module.rt.config().clock.set(120_000);
            }
            poll(&f, &peer, vault_state);
            assert_eq!(install_status()["state"], "declined");
            assert_eq!(install_status()["reason"], reason);
            let declined = panel();
            let row = &declined["response"]["result"]["flows"][0];
            assert_eq!(
                row["state"],
                if update {
                    "enabled"
                } else {
                    "pending_approval"
                }
            );
            assert_eq!(row["install_decline_reason"], reason);
            assert!(row.get("waiting_on").is_none());
            assert!(row.get("update_pending").is_none());
            if !update {
                assert!(!row["managed_by"].is_null());
                assert_eq!(row["causes"][0]["code"], "key_not_granted");
            }
            assert_eq!(row["projected"].as_bool(), (!update).then_some(true));
            if update {
                let details = view(&f, "flow.details", json!({"flow_id":flow}));
                assert_eq!(
                    details["response"]["result"]["installs"][0]["reason"],
                    reason
                );
                vectors.exchange(format!("details-update-{outcome}.json"), &details);
            } else {
                assert_no_projected_actions(&f, flow);
                turn_off(&f.module, 2).unwrap();
                assert!(
                    panel()["response"]["result"]["flows"]
                        .as_array()
                        .unwrap()
                        .is_empty()
                );
            }
            vectors.exchange(format!("overview-{attempt}-{outcome}.json"), &declined);
        }
    }
    let dir = std::env::var_os("BASAL_RECORD_KEY_WAIT_PHONE_VECTORS")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors")
                .join(VECTORS)
        });
    let legacy = "overview-revoked-legacy-module.json";
    vectors.0.insert(
        legacy.into(),
        std::fs::read_to_string(dir.join(legacy)).unwrap(),
    );
    cause_samples::legacy_catalog_exchanges(&mut vectors.0, "catalog-keys.json");
    vectors.check_in(VECTORS, "BASAL_RECORD_KEY_WAIT_PHONE_VECTORS");
}

#[test]
fn a_moved_copy_shows_once_while_it_waits_for_a_key_and_when_that_ends() {
    for (vault_state, served) in [("granted", true), ("ended", false)] {
        let (f, peer, consent) = fixture();
        publish(&f, 1);
        let pending = ensure(&f.module, ensure_params(1)).unwrap();
        filed(&f.module, &pending);
        // The row a move leaves for a copy that nobody has approved here yet.
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,package,created_at,removed,removed_at)
                     SELECT flow_id,agent_id,package,1,1,1 FROM catalog_copies",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let shown = || {
            let reply = view(&f, "flow.overview", json!({"include_removed":true}));
            let result = &reply["response"]["result"];
            assert_eq!(result["removed_count"], 0);
            result["flows"].as_array().unwrap().clone()
        };
        assert!(shown().is_empty(), "the card is still unanswered");

        peer.answer(1, Some("approve"));
        consent.poll_once().unwrap();
        poll(&f, &peer, "pending");
        let waiting = shown();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0]["flow_id"], pending["flow_id"]);
        assert_eq!(waiting[0]["projected"], true);
        assert_eq!(waiting[0]["waiting_on"], "keys");
        assert_eq!(
            waiting[0]["connect_needed"],
            json!([connection(&peer, 1, "openai", &format!("{:032}", 1))])
        );
        assert_eq!(waiting[0]["allowed_actions"], json!([]));

        f.module.rt.config().clock.advance(1000);
        poll(&f, &peer, vault_state);
        let ended = shown();
        assert_eq!(ended.len(), 1);
        if served {
            assert_eq!(ended[0]["state"], "enabled");
            assert!(ended[0].get("projected").is_none());
        } else {
            assert_eq!(ended[0]["install_decline_reason"], "keys_ended");
            assert_eq!(ended[0]["allowed_actions"], json!([]));
        }
    }
}

#[test]
fn catalog_fleet_connect_needed_phone_vectors() {
    let mut vectors = CopyVectors::default();
    let (f, peer, consent) = fixture();
    publish(&f, 1);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &pending);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    assert!(row(&panel(&f)).get("connect_needed").is_none());

    let mut changes = f.module.rt.store().overview_changes().subscribe();
    let mut changed = || {
        use std::{
            future::Future,
            task::{Context, Waker},
        };
        std::pin::pin!(changes.changed())
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    };
    poll_items(
        &f,
        &peer,
        json!([{"kind":"connect","name":"openai","state":"pending","request_id":"synthetic-request"}]),
    );
    let unanswered = panel(&f);
    assert_eq!(row(&unanswered)["waiting_on"], "keys");
    assert!(row(&unanswered).get("connect_needed").is_none());
    assert!(!changed(), "an unanswered vault request cannot take a key");
    f.module.rt.config().clock.advance(1000);
    poll(&f, &peer, "pending");
    let first = panel(&f);
    let first_connection = connection(&peer, 1, "openai", &format!("{:032}", 1));
    assert_eq!(row(&first)["connect_needed"], json!([first_connection]));
    assert_eq!(row(&first)["projected"], true);
    assert_eq!(row(&first)["waiting_on"], "keys");
    assert_eq!(
        row(&view(&f, "flow.overview", json!({})))["connect_needed"],
        row(&first)["connect_needed"]
    );
    assert!(
        changed(),
        "an outbox-only target change must wake the watch"
    );
    vectors.exchange("overview-first-waiting.json".into(), &first);

    f.module.rt.config().clock.advance(2000);
    poll_items(
        &f,
        &peer,
        json!([{"kind":"connect","name":"openai","state":"pending","bound":true}]),
    );
    let bound = panel(&f);
    assert_eq!(row(&bound)["waiting_on"], "keys");
    assert!(row(&bound).get("connect_needed").is_none());
    assert!(
        changed(),
        "a newly bound key must remove the Add action on the watch"
    );
    vectors.exchange("overview-bound-unavailable.json".into(), &bound);

    f.module.rt.config().clock.advance(4000);
    poll(&f, &peer, "granted");
    let active = panel(&f);
    assert_eq!(row(&active)["state"], "enabled");
    assert!(row(&active).get("connect_needed").is_none());

    publish(&f, 2);
    second_card_filed(&f, &peer);
    extra_fleet_items(&f, 2, false);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    let update_reply = |state: &str| {
        json!([
            {"kind":"connect","name":"openai","state":state},
            {"kind":"grant","name":"saved","state":"pending"}
        ])
    };
    poll_items(&f, &peer, update_reply("pending"));
    let update = panel(&f);
    let open = &row(&update)["update_pending"];
    let update_connection = connection(&peer, 2, "openai", &format!("{:032}", 2));
    assert_eq!(open["connect_needed"], json!([update_connection]));
    assert_eq!(open["waiting_on"], "keys");
    assert!(row(&update).get("connect_needed").is_none());
    assert_eq!(row(&update)["version"], 1);
    let details = view(&f, "flow.details", json!({"flow_id":pending["flow_id"]}));
    assert_eq!(&details["response"]["result"]["update_pending"], open);
    vectors.exchange("overview-update-waiting.json".into(), &update);
    vectors.exchange("details-update-waiting.json".into(), &details);

    assert!(changed());
    f.module.rt.config().clock.advance(1000);
    poll_items(&f, &peer, update_reply("pending"));
    assert!(!changed(), "an identical reply must not wake the watch");
    f.module.rt.config().clock.advance(2000);
    poll_items(&f, &peer, update_reply("granted"));
    let mid = panel(&f);
    assert_eq!(row(&mid)["update_pending"]["waiting_on"], "keys");
    assert!(row(&mid)["update_pending"].get("connect_needed").is_none());
    assert!(changed());
    vectors.exchange("overview-granted-mid-wait.json".into(), &mid);

    f.module.rt.config().clock.set(120_000);
    poll_items(&f, &peer, update_reply("granted"));
    let deadline = panel(&f);
    assert_eq!(
        row(&deadline)["install_decline_reason"],
        "keys_deadline_elapsed"
    );
    assert!(row(&deadline).get("update_pending").is_none());
    assert!(row(&deadline).get("connect_needed").is_none());
    vectors.exchange("overview-deadline.json".into(), &deadline);

    let (f, peer, consent) = fixture();
    publish(&f, 1);
    let pending = ensure(&f.module, ensure_params(1)).unwrap();
    filed(&f.module, &pending);
    extra_fleet_items(&f, 1, true);
    peer.answer(1, Some("approve"));
    consent.poll_once().unwrap();
    let pair = |state: &str| {
        json!([
            {"kind":"connect","name":"openai","state":state},
            {"kind":"connect","name":"openai-second","state":"pending"}
        ])
    };
    poll_items(&f, &peer, pair("pending"));
    assert_eq!(
        row(&panel(&f))["connect_needed"],
        json!([
            connection(&peer, 1, "openai", &format!("{:032}", 1)),
            connection(&peer, 1, "openai-second", SECOND_REF)
        ])
    );
    f.module.rt.config().clock.advance(1000);
    poll_items(&f, &peer, pair("granted"));
    let same_provider = panel(&f);
    let remaining = connection(&peer, 1, "openai-second", SECOND_REF);
    assert_eq!(row(&same_provider)["connect_needed"], json!([remaining]));
    vectors.exchange(
        "overview-two-connections-one-granted.json".into(),
        &same_provider,
    );

    turn_off(&f.module, 2).unwrap();
    publish(&f, 2);
    let replacement = ensure(&f.module, ensure_params(3)).unwrap();
    filed(&f.module, &replacement);
    peer.answer(2, Some("approve"));
    consent.poll_once().unwrap();
    assert!(
        row(&panel(&f)).get("connect_needed").is_none(),
        "the replacement has not been polled"
    );
    poll(&f, &peer, "pending");
    let replaced = panel(&f);
    let replacement_connection = connection(&peer, 2, "openai", &format!("{:032}", 2));
    assert_ne!(replacement_connection["install"], remaining["install"]);
    assert_eq!(
        row(&replaced)["connect_needed"],
        json!([replacement_connection])
    );
    vectors.exchange("overview-replacement-attempt.json".into(), &replaced);
    // The assertions above check the exact IDs sent to the vault. Replace the
    // randomly minted IDs only in the recorded exchanges so they can be pinned.
    let connections = [
        first_connection,
        update_connection,
        remaining,
        replacement_connection,
    ];
    for (number, connection) in connections.into_iter().enumerate() {
        let actual = connection["install"]["flow_install_id"].to_string();
        let sample = format!("\"{:032x}\"", 0x101 + number);
        for exchange in vectors.0.values_mut() {
            *exchange = exchange.replace(&actual, &sample);
        }
    }
    cause_samples::legacy_catalog_exchanges(&mut vectors.0, "catalog-connect.json");
    vectors.check_in(CONNECT_VECTORS, "BASAL_RECORD_CONNECT_NEEDED_PHONE_VECTORS");
}
