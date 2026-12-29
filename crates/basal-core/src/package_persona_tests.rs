use std::sync::Arc;

use basal_host::{
    DecisionPath, MockCatalog,
    consent::{InstallAnswer, InstallChoice},
    install_settings::InstallMode,
    mock::MockHost,
};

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
        title: None,
    }
}

fn allow(persona: &Persona) -> Option<PersonaIntake<'_>> {
    Some(PersonaIntake {
        persona,
        mode: InstallMode::Allow,
    })
}

#[test]
fn restored_use_of_an_ensured_copy_requires_changed_settings() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    let f = TestRuntime::new();
    let rt = &f.rt;
    let agent = "agent_0000000000000031";
    f.catalog.add_agent(agent);
    let mut template: Value = serde_json::from_str(&manifest(1, &[])).unwrap();
    template["params"] = json!({"label":{"type":"string","max_bytes":16,"default":"initial"}});
    template["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
    rt.register_approved_package_fixture(SCRIPT, &template.to_string())
        .unwrap();
    let copy = rt.ensure_instance(PACKAGE, 1, agent, 1).unwrap();

    for (label, expected) in [
        ("initial", State::Unused),
        ("updated", State::Used),
        ("updated", State::Unused),
    ] {
        reset_marks(rt, &[agent]);
        let (reply, notes) = rt
            .instantiate_selected(
                PACKAGE,
                Some(1),
                agent,
                &json!({"label":label}),
                "1h",
                InstanceMaker::Agent { agent_id: agent },
            )
            .unwrap();
        assert!(notes.persona_managed);
        assert_eq!(reply["flow_id"], copy["flow_id"]);
        assert_eq!(reply["params"]["label"], label);
        assert_mark(rt, agent, expected);
    }
}

#[test]
fn restored_use_of_a_persona_switch_belongs_only_to_the_copies_it_changed() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    let f = TestRuntime::new();
    let rt = &f.rt;
    let persona = persona();
    let changed = "agent_0000000000000031";
    let stopped = "agent_0000000000000032";
    f.catalog.add_agent(changed);
    f.catalog.add_agent(stopped);
    reset_marks(rt, &[changed, stopped]);
    rt.register_package_with_persona(REGISTRAR, SCRIPT, &manifest(1, &["echo"]), allow(&persona))
        .unwrap();
    rt.ensure_instance(PACKAGE, 1, changed, 1).unwrap();
    rt.ensure_instance(PACKAGE, 1, changed, 2).unwrap();
    rt.ensure_instance(PACKAGE, 1, stopped, 1).unwrap();
    assert_mark(rt, changed, State::Unused);
    assert_mark(rt, stopped, State::Unused);
    rt.disable_flow(
        &instance_id(PACKAGE, stopped),
        &crate::Actor::Operator("operator".into()),
        "manual",
    )
    .unwrap();
    reset_marks(rt, &[stopped]);

    for on in [false, true] {
        assert_eq!(
            rt.switch_persona(PACKAGE, &persona.id, on, "operator")
                .unwrap(),
            Some((true, 1))
        );
        assert_mark(rt, changed, State::Used);
        assert_mark(rt, stopped, State::Unused);
        reset_marks(rt, &[changed]);
        assert_eq!(
            rt.switch_persona(PACKAGE, &persona.id, on, "operator")
                .unwrap(),
            Some((false, 0))
        );
        assert_mark(rt, changed, State::Unused);
    }
    rt.remove_instance_as(PackageReconciler::Core, PACKAGE, changed, 3)
        .unwrap();
    assert_mark(rt, changed, State::Unused);
}

#[test]
fn restored_home_wait_rolls_back_a_binding_that_would_resume_a_copy() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    let agent = "agent_0000000000000031";
    f.catalog.add_agent(agent);
    let first = persona();
    let mut second = persona();
    second.id = "another".into();
    let manifest = manifest(1, &[]);
    rt.register_package_with_persona(REGISTRAR, SCRIPT, &manifest, allow(&first))
        .unwrap();
    rt.ensure_instance(PACKAGE, 1, agent, 1).unwrap();
    let flow = instance_id(PACKAGE, agent);
    rt.switch_persona(PACKAGE, &first.id, false, "operator")
        .unwrap();
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta VALUES (?1,'restore')",
                [format!("restore.home.wait:{agent}")],
            )?;
            Ok(())
        })
        .unwrap();

    let attach = || rt.register_package_with_persona(REGISTRAR, SCRIPT, &manifest, allow(&second));
    assert!(matches!(
        attach(),
        Err(PackageError::Store(CoreError::RestoreHomePending))
    ));
    assert!(!rt.flow(&flow).unwrap().unwrap().enabled);
    assert!(
        rt.store()
            .read(|c| {
                Ok(c.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM package_personas WHERE package=?1 AND persona_id=?2)",
        params![PACKAGE, second.id],
        |r| r.get::<_, bool>(0),
    )?)
            })
            .unwrap()
    );

    rt.store()
        .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, agent))
        .unwrap();
    assert!(!rt.flow(&flow).unwrap().unwrap().enabled);
    attach().unwrap();
    assert!(rt.flow(&flow).unwrap().unwrap().enabled);
}

#[test]
fn persona_off_filing_fences_preparation_and_marking_but_not_completion() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    let persona = persona();
    for (version, ops) in [(1, vec!["echo"]), (2, vec!["echo", "fail"])] {
        rt.register_package_with_persona(
            REGISTRAR,
            SCRIPT,
            &manifest(version, &ops),
            allow(&persona),
        )
        .unwrap();
    }
    let kind = InstallKind::Package;
    let Filing::Send(attempt) = rt
        .begin_install_filing(
            kind,
            PACKAGE,
            2,
            "test",
            &Value::Null,
            crate::cards::FilingOrigin::Basal,
        )
        .unwrap()
    else {
        panic!("expected a reserved attempt");
    };
    let request = json!({"dedup_key":"test-attempt","binding":{}});
    let switch = |on| {
        assert_eq!(
            rt.switch_persona(PACKAGE, &persona.id, on, "operator")
                .unwrap(),
            Some((true, 0))
        );
    };
    switch(false);
    assert!(matches!(
        rt.begin_install_filing(
            kind,
            PACKAGE,
            2,
            "test",
            &Value::Null,
            crate::cards::FilingOrigin::Basal
        )
        .unwrap(),
        Filing::DeferredPersonaOff { attempt: Some(1) }
    ));
    assert!(!rt.store_install_request(&attempt, &request, &[]).unwrap());
    switch(true);
    assert!(matches!(
        rt.install_filing(kind, PACKAGE, 2).unwrap(),
        Filing::Send(reserved) if reserved.attempt == attempt.attempt && reserved.request.is_none()
    ));
    assert!(rt.store_install_request(&attempt, &request, &[]).unwrap());
    switch(false);
    assert!(rt.mark_install_sending(&attempt).unwrap().is_none());
    switch(true);
    assert_eq!(rt.mark_install_sending(&attempt).unwrap(), Some(request));
    switch(false);
    rt.finish_install_send(&attempt, &Ok("request-1".into()))
        .unwrap();
    assert!(matches!(
        rt.install_filing(kind, PACKAGE, 2).unwrap(),
        Filing::Filed(filed) if filed.attempt == attempt.attempt
    ));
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
        allow(&persona()),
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
        allow(&persona()),
    )
    .unwrap();
    rt.register_package(SCRIPT, &manifest(2, &["echo"]))
        .unwrap();
    let v3 = rt
        .register_package_inner(
            REGISTRAR,
            SCRIPT,
            &manifest(3, &["echo", "fail"]),
            allow(&persona()),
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
fn ensure_recomputes_growth_when_the_approved_baseline_changes_before_commit() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    rt.register_package_with_persona(
        REGISTRAR,
        SCRIPT,
        &manifest(1, &["echo", "fail"]),
        allow(&persona()),
    )
    .unwrap();
    rt.register_package(SCRIPT, &manifest(2, &["echo"]))
        .unwrap();
    rt.register_package(SCRIPT, &manifest(3, &["echo", "fail"]))
        .unwrap();
    let error = rt
        .ensure_instance_inner(
            PackageReconciler::Core,
            (PACKAGE, 3),
            "SYNAPSE",
            1,
            allow(&persona()),
            || rt.approve_package_fixture(PACKAGE, 2).unwrap(),
        )
        .unwrap_err();
    assert!(matches!(error, PackageError::PersonaRefused {
        refusal, status: Some(status),
    } if matches!(*refusal, PackageError::Refused { code: "version_pending", .. })
        && !status.approved && status.reason.as_deref() == Some("persona_grew")
        && json!(status.grew) == json!([{"kind":"op_added","item":"mock.fail"}])));
    assert!(matches!(
        rt.install_filing(InstallKind::Package, PACKAGE, 3).unwrap(),
        Filing::New
    ));
    assert_eq!(
        rt.store()
            .read(|conn| Ok(conn.query_row(
                "SELECT COUNT(*) FROM instance_generations",
                [],
                |r| r.get::<_, u32>(0),
            )?))
            .unwrap(),
        0
    );
}

#[test]
fn ensure_cannot_approve_a_card_declined_before_send_completion() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    let f = TestRuntime::new();
    let rt = &f.rt;
    reset_marks(rt, &["SYNAPSE"]);
    rt.register_package(SCRIPT, &manifest(1, &["echo"]))
        .unwrap();
    let Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Package,
            PACKAGE,
            1,
            "cingulate",
            &Value::Null,
            crate::cards::FilingOrigin::Basal,
        )
        .unwrap()
    else {
        panic!("expected a reserved unsent card");
    };
    let binding = json!({"package":PACKAGE});
    assert!(
        rt.store_install_request(
            &attempt,
            &json!({"binding":binding,"dedup_key":"pkg-test"}),
            &[]
        )
        .unwrap()
    );
    assert!(rt.mark_install_sending(&attempt).unwrap().is_some());
    assert!(
        rt.answer_install_on(
            &DecisionPath::Consent("cingulate".into()),
            &InstallAnswer {
                kind: InstallKind::Package,
                elicitation_id: "declined-card".into(),
                dedup_key: Some("pkg-test".into()),
                subject: PACKAGE.into(),
                version: 1,
                code_hash: hex(&attempt.card.code_hash),
                binding,
                attempt: attempt.attempt,
                choice: InstallChoice::Declined,
                presence_verified: false,
            }
        )
        .unwrap()
    );
    assert_mark(rt, "SYNAPSE", State::Unused);
    let error = rt
        .ensure_instance_with_persona(
            PackageReconciler::Core,
            PACKAGE,
            1,
            "SYNAPSE",
            1,
            allow(&persona()),
        )
        .unwrap_err();
    assert!(matches!(error, PackageError::PersonaRefused {
        refusal, status: Some(status),
    } if matches!(*refusal, PackageError::Refused { code: "version_not_approved", .. })
        && !status.approved && status.reason.as_deref() == Some("persona_card_exists")));
    rt.store().read(|conn| {
        let stored: (String, String, Option<String>) = conn.query_row(
            "SELECT a.state,c.state,c.send_result FROM package_approvals a JOIN package_cards c USING(package,version)
             WHERE a.package=?1 AND a.version=1", [PACKAGE], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        )?;
        assert_eq!(stored, ("pending".into(), "declined".into(), None));
        Ok(())
    }).unwrap();
}

#[test]
fn stored_pending_version_with_prepared_unsent_card_approves_and_withdraws() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    let text = manifest(1, &["echo"]);
    rt.register_package(SCRIPT, &text).unwrap();
    let Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Package,
            PACKAGE,
            1,
            "cingulate",
            &Value::Null,
            crate::cards::FilingOrigin::Basal,
        )
        .unwrap()
    else {
        panic!("expected a reserved unsent card");
    };
    assert!(
        rt.store_install_request(&attempt, &json!({"binding":{},"dedup_key":"pkg-test"}), &[])
            .unwrap()
    );
    let registered = rt
        .register_package_with_persona(REGISTRAR, SCRIPT, &text, allow(&persona()))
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
    rt.store().read(|conn| {
        let state: String = conn.query_row(
            "SELECT json_extract(body,'$.state') FROM flow_version_event_outbox WHERE flow_id=?1 AND version=1",
            [PACKAGE], |r| r.get(0),
        )?;
        assert_eq!(state, "active");
        Ok(())
    }).unwrap();
}

#[test]
fn identical_resend_of_a_version_stored_before_current_intake_rules_binds_a_persona() {
    // The version was stored before `explanation` became required at intake.
    // Binding it to a second persona re-sends the same bytes; that must not be
    // judged by rules added after the bytes were accepted.
    let f = TestRuntime::new();
    let rt = &f.rt;
    let old = json!({"id":PACKAGE,"version":1,"purpose":"Test persona registration.",
        "trigger":{"schedule":{"interval":"1h"}},"ops":[{"module":"mock","op":"echo"}]})
    .to_string();
    crate::test_support::seed_stored_version(rt, SCRIPT, &old, true).unwrap();
    let registered = rt
        .register_package_with_persona(REGISTRAR, SCRIPT, &old, allow(&persona()))
        .unwrap();
    assert!(!registered.new);
    rt.store()
        .read(|conn| {
            let bound: u32 = conn.query_row(
                "SELECT COUNT(*) FROM package_personas WHERE package=?1 AND version=1 AND persona_id='test'",
                [PACKAGE],
                |r| r.get(0),
            )?;
            assert_eq!(bound, 1);
            Ok(())
        })
        .unwrap();
    // A new version with the same gap is still refused.
    let new = json!({"id":PACKAGE,"version":2,"purpose":"Test persona registration.",
        "changes":"Adds nothing.","trigger":{"schedule":{"interval":"1h"}},
        "ops":[{"module":"mock","op":"echo"}]})
    .to_string();
    assert!(
        rt.register_package_with_persona(REGISTRAR, SCRIPT, &new, allow(&persona()))
            .is_err()
    );
}
