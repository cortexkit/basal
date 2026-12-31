use super::*;

const OLD: &str = "remind-at";
const KIND: &str = "cortexkit--flow-remind-at";

fn reminder(id: &str, title: &str, purpose: &str) -> Value {
    let mut m = managed_copy_manifest(id, title);
    m["purpose"] = json!(purpose);
    m["trigger"] = json!({"schedule":{"at":"$params.at","missed":"once"}});
    m["params"] = json!({
        "at":{"type":"timestamp","max_ahead":"1d"},
        "note":{"type":"string","max_bytes":512}
    });
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1h","fire_is_due":true});
    m
}

fn catalog_install(f: &Fixture, manifest: &Value, version: u32) {
    let text = manifest.to_string();
    let script = "return 1;";
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE catalog_installs SET installed=0 WHERE package=?1", [KIND])?;
        tx.execute(
            "INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
             VALUES (?1,?2,'synthetic-reminder','synthetic',?3,?4,?5,1,'{}',?2,1)",
            params![KIND, version, basal_core::ids::code_hash(script, &text).as_slice(), script, text],
        )?;
        Ok(())
    }).unwrap();
}

fn start(f: &Fixture, package: &str, owner: &str, note: &str) -> String {
    f.module
        .handle(
            &agent(owner),
            "flow.instantiate",
            json!({"template":package,"params":{"at":COPY_AT,"note":note},"expires_in":"1h"}),
        )
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn check_samples(samples: BTreeMap<&str, Value>) {
    let recorded = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flows-phone-v1-kind-summary-pretag");
    let write = std::env::var_os("BASAL_RECORD_PHONE_KIND_VECTORS").map(std::path::PathBuf::from);
    let mut files = BTreeMap::new();
    for (name, value) in samples {
        files.insert(name, serde_json::to_string_pretty(&value).unwrap() + "\n");
    }
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    files.insert("SHA256SUMS", sums);
    for (name, bytes) in files {
        if let Some(dir) = &write {
            std::fs::write(dir.join(name), bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(recorded.join(name)).unwrap(),
                bytes,
                "{name}"
            );
        }
    }
}

#[test]
fn phone_kind_summary_and_next_run_vectors() {
    let f = setup("phone-kind-summary");
    let old = reminder(
        OLD,
        "Old reminder",
        "Send a reminder using the old package.",
    );
    register_copy_package(&f, &Caller::Core, &old, None);
    let old_id = start(&f, OLD, OWNER, "Send the old reminder");
    let details = |id| op(&f, "flow.details", json!({"flow_id":id}));
    assert_eq!(details(&old_id)["kind"]["id"], OLD);

    let first = reminder(KIND, "Reminder", "Remind the owner at the time they chose.");
    catalog_install(&f, &first, 1);
    f.module
        .handle(
            &Caller::Core,
            "package.supersede",
            json!({"package":OLD,"by":KIND}),
        )
        .unwrap();
    assert_eq!(details(&old_id)["kind"]["title"], "Reminder");
    let copies = [
        start(&f, KIND, OWNER, "Order filters"),
        start(&f, KIND, OWNER, "Email the team"),
        start(&f, KIND, TARGET, "Check the report"),
    ];
    let mut latest = reminder(
        KIND,
        "Timed reminder",
        "Send a reminder at a chosen time. The owner picks the time.",
    );
    latest["version"] = json!(2);
    latest["changes"] = json!("Clarifies the description.");
    catalog_install(&f, &latest, 2);

    let persona = alfonso_persona(None);
    let m = managed_copy_manifest("persona-board-notes", "File board notes");
    register_copy_package(&f, &Caller::Core, &m, Some(&persona));
    let persona_copy = ensure_copy(&f, &Caller::Core, &m, Some(&persona));

    let module = Caller::Module {
        module_id: "magic-context".into(),
    };
    let m = managed_copy_manifest("module-notes", "File module notes");
    register_copy_package(&f, &module, &m, None);
    let module_copy = ensure_copy(&f, &module, &m, None);

    let mut own = manifest("phone-interval-notes", None);
    own["title"] = json!("Summarize project changes");
    own["purpose"] = json!(
        "Summarize recent changes from every project and send the results to the owner without repeating entries from the previous report."
    );
    own["sinks"][0]["agent"] = json!(OWNER);
    own["trigger"] = json!({"schedule":{"interval":"15m"}});
    let own_id = install_approved(&f, &agent(OWNER), "return 1;", &own);

    let overview = op(&f, "flow.overview", json!({}));
    let rows = overview["flows"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    let row = |id: &str| rows.iter().find(|r| r["flow_id"] == id).unwrap();
    let expected_kind =
        json!({"id":KIND,"title":"Timed reminder","summary":"Send a reminder at a chosen time."});
    let due = T0 + 30 * 60_000;
    for id in copies.iter().chain(std::iter::once(&old_id)) {
        let r = row(id);
        assert_eq!(r["kind"], expected_kind);
        assert_eq!(r["version"], 1);
        assert_eq!(r["next_run_at_ms"], due);
        assert!(r["persona"].is_null());
    }
    assert_eq!(row(&copies[2])["owner"], TARGET);
    assert_eq!(row(&old_id)["template"], OLD);
    let old_detail = details(&old_id);
    assert_eq!(old_detail["kind"], expected_kind);
    assert_eq!(
        old_detail["summary"],
        "Send a reminder using the old package."
    );
    assert_eq!(old_detail["next_run_at_ms"], due);
    assert_eq!(old_detail["title"], "Send the old reminder");
    let persona_row = row(persona_copy["flow_id"].as_str().unwrap());
    assert_eq!(persona_row["persona"]["id"], "alfonso");
    assert_eq!(persona_row["kind"]["id"], "persona-board-notes");
    assert!(persona_row.get("next_run_at_ms").is_none());
    let module_row = row(module_copy["flow_id"].as_str().unwrap());
    assert_eq!(module_row["made_by"]["module"], "magic-context");
    assert_eq!(module_row["kind"]["id"], "module-notes");
    let own_row = row(&own_id);
    assert!(own_row.get("kind").is_none());
    assert_eq!(own_row["next_run_at_ms"], T0 + 15 * 60_000);
    assert_eq!(
        own_row["summary"],
        "Summarize recent changes from every project and send the results to the owner…"
    );

    let templates = op(&f, "flow.templates", json!({}));
    let template = templates["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == KIND)
        .unwrap();
    assert_eq!(template["summary"], expected_kind["summary"]);
    check_samples(BTreeMap::from([
        ("overview.json", overview),
        ("details-old-reminder.json", old_detail),
        ("templates.json", templates),
    ]));

    let store = f.module.rt.store();
    store
        .write(|tx| basal_core::agent_move::freeze(tx, OWNER, "phone-kind-cut", T0))
        .unwrap()
        .unwrap();
    assert!(details(&old_id).get("next_run_at_ms").is_none());
    assert_eq!(details(&copies[2])["next_run_at_ms"], due);
    store
        .write(|tx| basal_core::agent_move::lift(tx, OWNER, "phone-kind-cut", T0))
        .unwrap();

    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE catalog_installs SET installed=0 WHERE package=?1",
                [KIND],
            )?;
            Ok(())
        })
        .unwrap();
    let fallback = details(&old_id);
    assert_eq!(
        fallback["kind"],
        json!({"id":KIND,"title":"Reminder","summary":"Remind the owner at the time they chose."})
    );

    op(&f, "flow.uninstall", json!({"flow_id":old_id}));
    let removed = op(&f, "flow.overview", json!({"only_removed":true}));
    let row = &removed["flows"][0];
    assert_eq!(row["kind"], fallback["kind"]);
    assert_eq!(row["summary"], "Send a reminder using the old package.");
    assert!(row.get("next_run_at_ms").is_none());
}
