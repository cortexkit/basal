use super::*;

const VECTORS: &str = "flows-phone-v1-key-wait-pretag";

fn fixture() -> (Fixture, Arc<CardPeer>, Arc<CoreConsent>) {
    let f = Fixture::new();
    let mut peer = CardPeer::new(&f.entorhinal.db);
    peer.entry_statement_cards = true;
    peer.fleet_install_status = true;
    let peer = Arc::new(peer);
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let vault = Arc::new(basal_host::routing::ModuleOpsHost::new(
        peer.clone(),
        Arc::new(basal_host::subc_catalog::SubcCatalog::new(peer.clone())),
    ));
    let f = reopen(f, consent.clone(), vault, false);
    (f, peer, consent)
}

fn publish(f: &Fixture, version: u32) {
    let mut manifest = bound_manifest(version);
    manifest["changes"] = json!("Connect to the configured provider.");
    manifest["net"] = json!({"fetch":[{"host":"api.openai.com","methods":["GET"]}]});
    manifest["secrets"] = json!([{"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]}]);
    let mut entry = f.version(NAME, &format!("{version}.0.0"), manifest, "return 1;");
    entry["connect_ref"] = json!(format!("{version:032}"));
    f.generation(i64::from(version), vec![entry]);
    f.apply().unwrap();
}

fn poll(f: &Fixture, peer: &CardPeer, state: &str) {
    peer.install_status_replies
        .lock()
        .unwrap()
        .push_back(json!({"items":[{"kind":"connect","name":"openai","state":state}]}));
    f.module.rt.poll_flow_install_keys().unwrap();
    assert!(peer.install_status_replies.lock().unwrap().is_empty());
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
                wait_for(|| peer.requests.lock().unwrap().len() == 2);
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
    vectors.check_in(VECTORS, "BASAL_RECORD_KEY_WAIT_PHONE_VECTORS");
}
