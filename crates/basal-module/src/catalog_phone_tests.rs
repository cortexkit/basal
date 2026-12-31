use super::*;
use sha2::{Digest, Sha256};

fn overview(module: &Module) -> Value {
    module
        .handle(&Caller::Operator, "flow.overview", json!({}))
        .unwrap()
}

fn details(module: &Module, flow: &str) -> Value {
    module
        .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
        .unwrap()
}

fn assert_hidden(module: &Module, flow: &str) {
    let reply = module
        .handle(
            &Caller::Operator,
            "flow.overview",
            json!({"include_removed":true}),
        )
        .unwrap();
    assert_eq!(reply["flows"], json!([]));
    assert_eq!(reply["removed_count"], 0);
    assert_eq!(
        module
            .handle(&Caller::Operator, "flow.details", json!({"flow_id":flow}))
            .unwrap_err()
            .code,
        "not_found"
    );
}

#[test]
fn catalog_phone_vectors_match_real_handlers() {
    let f = Fixture::with_catalog_secrets();
    // Seed a bound declaration in the future target so the real filer can
    // exercise a vault refusal without allowing published manifests to bind secrets.
    generation(&f, 1, update_manifest(5), "return 5;");
    bind_stored_secret(&f, update_manifest(5), "return 5;");
    generation(&f, 2, manifest(1), "return 1;");
    let peer = Arc::new(CardPeer {
        refuse_version: Some(5),
        ..CardPeer::new(&f.entorhinal.db)
    });
    let consent = Arc::new(CoreConsent::new(peer.clone()));
    let f = reopen(f, consent.clone(), Arc::new(MockHost::new()), false);
    let module = &f.module;
    let clock = &module.rt.config().clock;

    clock.set(21_000);
    let pending = ensure(module, ensure_params(1)).unwrap();
    let flow = pending["flow_id"].as_str().unwrap();
    let card = filed(module, &pending);
    assert_hidden(module, flow);
    clock.set(22_000);
    decision(&peer, &consent, 1, "approve");
    let direct = details(module, flow);
    let card_approval = json!({"kind":"flow_install","card_id":card});
    assert_eq!(direct["approval"], card_approval);
    assert!(direct.get("update_pending").is_none());
    let v1 = &direct["installs"][0];
    assert_eq!(v1["version"], 1);
    assert_eq!(v1["approval"], card_approval);
    assert_eq!(v1["requested_by"], AGENT);
    assert_eq!(v1["requested_at_ms"], 21_000);
    assert_eq!(v1["decided_at_ms"], 22_000);
    assert_eq!(v1["state"], "approved");

    for (number, version, now, title) in
        [(3, 2, 23_000, "Catalog v2"), (4, 3, 24_000, "Catalog v3")]
    {
        clock.set(now);
        let mut next = update_manifest(version);
        next["title"] = json!(title);
        generation(&f, number, next, "return 2;");
    }
    let moved = details(module, flow);
    assert_eq!(moved["version"], 3);
    assert_eq!(moved["manifest"]["version"], 3);
    assert_eq!(moved["title"], "Catalog v3");
    assert!(moved.get("update_pending").is_none());
    assert_eq!(moved["installs"].as_array().unwrap().len(), 3);
    for (index, version, now) in [(0, 3, 24_000), (1, 2, 23_000)] {
        let entry = &moved["installs"][index];
        assert_eq!(entry["version"], version);
        assert_eq!(
            entry["approval"],
            json!({"kind":"flow_install","card_id":card,
            "via":"no_growth","from_version":version - 1})
        );
        assert_eq!(entry["requested_by"], AGENT);
        assert_eq!(entry["requested_at_ms"], now);
        assert_eq!(entry["decided_at_ms"], now);
        assert_eq!(entry["state"], "approved");
    }
    assert_eq!(moved["installs"][2], *v1);
    assert_eq!(moved["approval"], moved["installs"][0]["approval"]);

    clock.set(25_000);
    let mut wider = update_manifest(4);
    wider["net"] = json!({"fetch":[{"host":"api.example.com"}]});
    generation(&f, 5, wider, "return 4;");
    let update = update_card(module, flow, 4);
    let open_overview = overview(module);
    let open_details = details(module, flow);
    let expected_open = json!({"version":4,"card_id":update});
    for row in [&open_overview["flows"][0], &open_details] {
        assert_eq!(row["version"], 3);
        assert_eq!(row["update_pending"], expected_open);
    }
    decision(&peer, &consent, 2, "decline");
    assert!(overview(module)["flows"][0].get("update_pending").is_none());
    assert!(details(module, flow).get("update_pending").is_none());

    clock.set(26_000);
    generation(
        &f,
        6,
        stored_secret_manifest(update_manifest(5)),
        "return 5;",
    );
    let code = "secret_vault_choice_required";
    wait_for(|| pointers(module, flow).3.as_deref() == Some(code));
    let failure_overview = overview(module);
    let failure_details = details(module, flow);
    let expected_failure = json!({"version":5,"card_id":null,"code":code});
    for row in [&failure_overview["flows"][0], &failure_details] {
        assert_eq!(row["version"], 3);
        assert_eq!(row["update_pending"], expected_failure);
    }

    turn_off(module, 2).unwrap();
    assert_hidden(module, flow);
    module
        .rt
        .store()
        .write(|tx| {
            // A moved copy retains its removed flows row without local approval.
            tx.execute(
                "UPDATE catalog_copies SET version=NULL,approved_card_id=NULL WHERE flow_id=?1",
                [flow],
            )?;
            tx.execute(
                "UPDATE flows SET approved_version=NULL WHERE flow_id=?1",
                [flow],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        ensure(module, ensure_params(3)).unwrap()["state"],
        "pending"
    );
    assert_hidden(module, flow);

    check_vectors([
        ("details-catalog-approved.json", direct),
        ("details-catalog-no-growth.json", moved),
        ("details-catalog-update-open.json", open_details),
        ("details-catalog-update-vault-failed.json", failure_details),
        ("overview-catalog-update-open.json", open_overview),
        (
            "overview-catalog-update-vault-failed.json",
            failure_overview,
        ),
    ]);
}

fn check_vectors(vectors: [(&str, Value); 6]) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/flows-phone-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut entries: BTreeMap<String, String> = sums
        .lines()
        .map(|line| {
            let (digest, file) = line.split_once("  ").expect("checksum entry");
            (file.into(), digest.into())
        })
        .collect();
    for (name, mut value) in vectors {
        crate::phone_vector_rows::strip_new_phone_fields(&mut value);
        let actual = serde_json::to_string_pretty(&value).unwrap() + "\n";
        let digest = format!("{:x}", Sha256::digest(actual.as_bytes()));
        if write {
            std::fs::write(dir.join(name), &actual).unwrap();
            entries.insert(name.into(), digest.clone());
        }
        assert_eq!(
            std::fs::read_to_string(dir.join(name)).unwrap(),
            actual,
            "handler vector drift: {name}"
        );
        assert_eq!(entries.get(name), Some(&digest), "checksum drift: {name}");
    }
    if write {
        let sums: String = entries
            .iter()
            .map(|(file, digest)| format!("{digest}  {file}\n"))
            .collect();
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    }
}
