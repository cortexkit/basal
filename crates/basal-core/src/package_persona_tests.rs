use std::sync::Arc;

use basal_host::{MockCatalog, mock::MockHost};

use super::*;
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Config, Durability, NoHooks, Store};

const REGISTRAR: PackageRegistrar<'_> = PackageRegistrar::Reconciler(PackageReconciler::Core);
const PACKAGE: &str = "persona-reg";
const SCRIPT: &str = "return 1;";

fn manifest(version: u32, ops: &[&str]) -> String {
    let mut m = json!({"id":PACKAGE,"version":version,"purpose":"Test persona registration.",
        "explanation":"Runs on a schedule for its assigned agent.","trigger":{"schedule":{"interval":"1h"}},
        "ops":ops.iter().map(|op| json!({"module":"mock","op":op})).collect::<Vec<_>>()});
    if version > 1 {
        m["changes"] = json!("Revises the operations this package can call.");
    }
    m.to_string()
}

fn persona() -> Persona {
    Persona {
        id: "test".into(),
        digest: "a".repeat(64),
        source: PersonaSource::Module {
            module: "prefrontal".into(),
        },
    }
}

#[test]
fn committed_registration_recovers_after_a_cut_before_filing() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../target/scratch/persona-commit-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("basal.db");
    let open = || Arc::new(Store::open(&path, Durability::default()).unwrap());
    let rt = Runtime::new(
        open(),
        Arc::new(MockHost::new()),
        Arc::new(MockCatalog::standard()),
        Arc::new(NoHooks),
        None,
        Config::default(),
    )
    .unwrap();
    rt.register_package_with_persona(
        REGISTRAR,
        SCRIPT,
        &manifest(1, &["echo"]),
        None,
        Some(&persona()),
    )
    .unwrap();
    // Simulate the process stopping after registration commits and before any card can be filed.
    rt.store().cut();
    drop(rt);
    let store = open();
    store.read(|conn| {
        let (state, policy, rule, persona_id, owner, tool): (String, String, String, String, String, String) = conn.query_row(
            "SELECT a.state,a.approval_kind,a.approval_rule,p.persona_id,o.owner,t.policy FROM package_versions v
             JOIN package_approvals a USING(package,version) JOIN package_personas p USING(package,version)
             JOIN package_tool_policies t USING(package,version) JOIN package_owners o USING(package)
             WHERE v.package=?1 AND v.version=1", [PACKAGE],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?;
        assert_eq!([state, policy, rule, persona_id, owner, tool],
            ["approved", "policy", "persona", "test", "reserved:prefrontal", "ordinary"]);
        let cards: u32 = conn.query_row("SELECT COUNT(*) FROM package_cards", [], |r| r.get(0))?;
        assert_eq!(cards, 0);
        Ok(())
    }).unwrap();
    drop(store);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn growth_is_recomputed_when_the_approved_baseline_changes_before_decide() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    rt.register_package_with_persona(
        REGISTRAR,
        SCRIPT,
        &manifest(1, &["echo", "fail"]),
        None,
        Some(&persona()),
    )
    .unwrap();
    rt.register_package(SCRIPT, &manifest(2, &["echo"]))
        .unwrap();
    let v3 = rt
        .register_package_inner(
            REGISTRAR,
            SCRIPT,
            &manifest(3, &["echo", "fail"]),
            None,
            Some(&persona()),
            || {
                rt.approve_package_fixture(PACKAGE, 2).unwrap();
            },
        )
        .unwrap();
    let status = v3.persona.unwrap();
    assert!(!status.approved);
    assert_eq!(status.reason.as_deref(), Some("persona_grew"));
    assert_eq!(
        json!(status.grew),
        json!([{"kind":"op_added","item":"mock.fail"}])
    );
    assert!(matches!(
        rt.install_filing(InstallKind::Package, PACKAGE, 3).unwrap(),
        Filing::New
    ));
}

#[test]
fn stored_pending_version_with_prepared_unsent_card_approves_and_withdraws() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    let text = manifest(1, &["echo"]);
    rt.register_package(SCRIPT, &text).unwrap();
    let Filing::Send(attempt) = rt
        .begin_install_filing(InstallKind::Package, PACKAGE, 1, "cingulate", &Value::Null)
        .unwrap()
    else {
        panic!("expected a reserved unsent card");
    };
    assert!(
        rt.store_install_request(&attempt, &json!({"binding":{},"dedup_key":"pkg-test"}), &[])
            .unwrap()
    );
    let registered = rt
        .register_package_with_persona(REGISTRAR, SCRIPT, &text, None, Some(&persona()))
        .unwrap();
    assert!(registered.persona.unwrap().approved);
    assert!(rt.mark_install_sending(&attempt).unwrap().is_none());
    let Filing::Approved {
        card: Some(card),
        approval,
    } = rt.install_filing(InstallKind::Package, PACKAGE, 1).unwrap()
    else {
        panic!("expected persona approval and a withdrawn card");
    };
    assert_eq!(approval, json!({"kind":"persona"}));
    assert_eq!(card.state, cards::CardState::Withdrawn);
    assert_eq!(card.decided_by.as_deref(), Some("basal"));
}
