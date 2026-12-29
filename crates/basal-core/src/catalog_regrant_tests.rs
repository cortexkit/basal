use super::*;
use crate::cards::{self, Filing, FilingAttempt, FilingOrigin};
use crate::restore_at_rest::undo::denial::fixture_denial;
use crate::runtime_authorization_regressions::TestRuntime;
use basal_host::DecisionPath;
use basal_host::consent::{
    CarriedApproval, InstallAnswer, InstallChoice, InstallKind, PreparedStatement,
};

const PACKAGE: &str = "regrant-example";
const AGENT: &str = "ALF";
const PROVIDER: &str = "approvals";

fn set_target(rt: &Runtime, version: u32, secrets: bool, no_growth: bool) {
    let mut manifest = json!({"id":PACKAGE,"version":version,"purpose":"Test Catalog regrant",
        "explanation":"Exercises fresh consent for a denied installation.","trigger":{"schedule":{"interval":"1h"}}});
    if secrets {
        manifest["secrets"] = json!([{"name":"example", "target":{"scheme":"https","host":"example.test","path":"/"},"methods":["GET"]}]);
    }
    if no_growth {
        manifest["status"] = json!(["agent"]);
    }
    let manifest = manifest.to_string();
    let script = "return 1;";
    let hash = crate::ids::code_hash(script, &manifest);
    rt.store().write(|tx| {
        tx.execute("UPDATE catalog_installs SET installed=0 WHERE package=?1", [PACKAGE])?;
        tx.execute("INSERT INTO catalog_installs (package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed,connect_refs)
            VALUES (?1,?2,'item','fixture',?3,?4,?5,0,'[]',?2,1,?6)",
            params![PACKAGE, version, hash, script, manifest, secrets.then_some(r#""synthetic-connect-ref""#)])?;
        Ok(())
    }).unwrap();
}

fn ensure(rt: &Runtime, agent: &str, generation: i64, covered: bool) -> EnsureResult<Value> {
    rt.ensure_catalog_instance(
        PackageReconciler::Core,
        PACKAGE,
        agent,
        generation,
        CatalogEnsureOptions {
            require_covered: covered.then_some(true),
            ..Default::default()
        },
    )
}

fn start_filing(rt: &Runtime, flow: &str) -> FilingAttempt {
    let Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::CatalogCopy,
            flow,
            1,
            PROVIDER,
            &json!({}),
            FilingOrigin::Basal,
        )
        .unwrap()
    else {
        panic!("a new explicit card must be ready to file")
    };
    let statement = PreparedStatement {
        request_id: "prepared-key".into(),
        carried: CarriedApproval::Statement {
            statement_b64url: "c3RhdGVtZW50".into(),
        },
        expires_at_ms: rt.config().clock.now_ms() + 120_000,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: None,
    };
    assert!(rt.mark_catalog_statements_requested(&attempt).unwrap());
    assert!(rt.store_install_request(&attempt, &json!({
        "dedup_key":format!("catalog/{flow}/{}", attempt.attempt),
        "binding":{"flow_id":flow,"attempt":attempt.attempt,"code_hash":crate::ids::hex(&attempt.card.code_hash),"version":1},
        "require_presence":true,
    }), &[statement]).unwrap());
    attempt
}

fn mark_send(rt: &Runtime, attempt: &FilingAttempt) -> InstallAnswer {
    let sent = rt.mark_install_sending(attempt).unwrap().unwrap();
    InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: format!("answer-{}", attempt.attempt),
        dedup_key: sent["dedup_key"].as_str().map(str::to_owned),
        subject: attempt.card.flow_id.clone(),
        version: attempt.card.version,
        code_hash: crate::ids::hex(&attempt.card.code_hash),
        binding: sent["binding"].clone(),
        attempt: attempt.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    }
}

fn answer(rt: &Runtime, answer: &InstallAnswer) -> bool {
    rt.answer_install_on(&DecisionPath::Consent(PROVIDER.into()), answer)
        .unwrap()
}

fn deny(rt: &Runtime, flow: &str, id: &str) {
    rt.store()
        .write(|tx| fixture_denial(tx, flow, id, 1, true))
        .unwrap();
}

fn cleanup_ids(rt: &Runtime) -> Vec<String> {
    rt.store()
        .read(|c| {
            Ok(c.prepare(
                "SELECT json_extract(body,'$.request.flow_install_id') FROM outbox
                      WHERE kind='secret.revoke_flow_grants' ORDER BY seq",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

fn catalog_card(rt: &Runtime, id: &str) -> cards::CardRecord {
    rt.store()
        .read(|c| cards::catalog_card(c, id))
        .unwrap()
        .expect("a reserved Catalog card")
}

#[test]
fn undo_catalog_regrant_requires_a_fresh_card_and_keeps_old_run_pins() {
    let f = TestRuntime::new();
    let rt = &f.rt;
    set_target(rt, 1, true, false);
    let pending = ensure(rt, AGENT, 1, false).unwrap();
    assert_eq!(pending["state"], "pending");
    let flow = pending["flow_id"].as_str().unwrap();
    let original = start_filing(rt, flow);
    let original_answer = mark_send(rt, &original);
    assert!(answer(rt, &original_answer));
    let cached = ensure(rt, AGENT, 2, false).unwrap();
    assert_eq!(cached["state"], "ensured");
    let admit = |key| {
        rt.admit_trigger(flow, key, basal_proto::JsonText::null())
            .unwrap()
    };
    let crate::Admission::Admitted { run_id: old_run } = admit("old") else {
        panic!("approved copy must admit a run");
    };
    deny(rt, flow, &original.install_id);
    assert_eq!(admit("blocked-before-card"), crate::Admission::NotApproved);
    assert_eq!(ensure(rt, AGENT, 2, false).unwrap(), cached);
    assert!(matches!(
        ensure(rt, AGENT, 3, true),
        Err(PackageError::CatalogCopyNotCovered {
            reason: "secrets",
            ..
        })
    ));
    assert!(rt.catalog_cards_to_file().unwrap().is_empty());

    let fresh_reply = ensure(rt, AGENT, 3, false).unwrap();
    assert_eq!(fresh_reply["state"], "pending");
    assert_ne!(fresh_reply["card_id"], pending["card_id"]);
    assert_eq!(ensure(rt, AGENT, 3, false).unwrap(), fresh_reply);
    let fresh = start_filing(rt, flow);
    assert_eq!(fresh.card.card_id, fresh_reply["card_id"].as_str().unwrap());
    assert_ne!(fresh.install_id, original.install_id);
    assert!(
        rt.store()
            .read(|c| {
                Ok(c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM local_install_ids WHERE install_id=?1)",
                    [&fresh.install_id],
                    |r| r.get::<_, bool>(0),
                )?)
            })
            .unwrap()
    );
    assert_eq!(
        admit("blocked-before-answer"),
        crate::Admission::NotApproved
    );
    assert!(answer(rt, &original_answer));
    assert_eq!(
        admit("original-answer-cannot-approve"),
        crate::Admission::NotApproved
    );
    assert!(answer(rt, &mark_send(rt, &fresh)));
    let crate::Admission::Admitted { run_id: new_run } = admit("new") else {
        panic!("fresh approval must permit admission");
    };
    rt.store()
        .read(|c| {
            let pin = |run: &str| {
                c.query_row(
                    "SELECT install_id FROM catalog_run_installs WHERE run_id=?1",
                    [run],
                    |r| r.get::<_, String>(0),
                )
            };
            assert_eq!(pin(&old_run)?, original.install_id);
            assert_eq!(pin(&new_run)?, fresh.install_id);
            assert!(denial::is_denied(c, &original.install_id, 1)?);
            assert!(denial::is_run_denied(c, &old_run)?);
            assert!(!denial::is_run_denied(c, &new_run)?);
            Ok(())
        })
        .unwrap();
    assert!(cleanup_ids(rt).is_empty());
}

#[test]
fn undo_catalog_regrant_blocks_both_carry_forwards_but_not_other_installations() {
    for (no_growth, expected_via) in [(true, "no_growth"), (false, "catalog_install")] {
        let f = TestRuntime::new();
        let rt = &f.rt;
        set_target(rt, 1, false, no_growth);
        let denied_flow = instance_id(PACKAGE, AGENT);
        let other_flow = instance_id(PACKAGE, "BASAL");
        rt.store().write(|tx| {
            for (flow, agent, id) in [(&denied_flow, AGENT, "denied"), (&other_flow, "BASAL", "other")] {
                tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package) VALUES (?1,?2,1,0,?3)", params![flow, agent, PACKAGE])?;
                tx.execute("INSERT INTO catalog_copies (flow_id,agent_id,package,intent,intent_seq,version,approved_card_id,serving_install_id)
                  VALUES (?1,?2,?3,'on',1,1,'original',?4)", params![flow, agent, PACKAGE, id])?;
            }
            Ok(())
        }).unwrap();
        deny(rt, &denied_flow, "denied");
        set_target(rt, 2, false, no_growth);
        rt.store().write(|tx| {
            assert!(!replace_approved_copies(tx, PACKAGE, 2_000, &rt.config().schedule)?);
            let copy = |flow: &str| tx.query_row("SELECT c.version,f.approved_version,serving_install_id FROM catalog_copies c JOIN flows f USING(flow_id) WHERE flow_id=?1", [flow],
                |r| Ok((r.get::<_, u32>(0)?,r.get::<_, u32>(1)?,r.get::<_, String>(2)?)));
            assert_eq!(copy(&denied_flow)?, (1, 1, "denied".into()));
            let (version, approved, id) = copy(&other_flow)?;
            assert_eq!((version, approved), (2, 2));
            assert_ne!(id, "denied");
            if no_growth {
                let via: String = tx.query_row("SELECT via FROM catalog_copy_history WHERE flow_id=?1", [&other_flow], |r| r.get(0))?;
                assert_eq!(via, expected_via);
            } else {
                assert_eq!(tx.query_row("SELECT approved_via FROM catalog_copies WHERE flow_id=?1", [&other_flow], |r| r.get::<_, String>(0))?, expected_via);
            }
            assert_eq!(tx.query_row("SELECT count(*) FROM catalog_copy_cards WHERE flow_id=?1", [&denied_flow], |r| r.get::<_, u32>(0))?, 0);
            Ok(())
        }).unwrap();
        assert_eq!(ensure(rt, "BASAL", 2, false).unwrap()["version"], 2);
        if !no_growth {
            assert!(matches!(
                ensure(rt, AGENT, 2, true),
                Err(PackageError::Refused {
                    code: "version_not_approved",
                    ..
                })
            ));
        }
        let reply = ensure(rt, AGENT, 2, false).unwrap();
        assert_eq!(reply["state"], "pending");
        assert_eq!(
            catalog_card(rt, reply["card_id"].as_str().unwrap()).version,
            2
        );
        assert_eq!(
            rt.admit_trigger(&denied_flow, "still-blocked", basal_proto::JsonText::null())
                .unwrap(),
            crate::Admission::NotApproved
        );
    }
}

#[test]
fn undo_catalog_regrant_denied_attempt_never_resends_and_requires_exact_local_approval() {
    for (sent, proof, receipt) in [
        (false, true, false),
        (true, false, true),
        (true, true, false),
        (true, true, true),
    ] {
        let f = TestRuntime::new();
        let rt = &f.rt;
        set_target(rt, 1, true, false);
        let pending = ensure(rt, AGENT, 1, false).unwrap();
        let flow = pending["flow_id"].as_str().unwrap();
        let attempt = start_filing(rt, flow);
        let reply = sent.then(|| mark_send(rt, &attempt));
        deny(rt, flow, &attempt.install_id);
        if !proof {
            rt.store()
                .write(|tx| {
                    assert_eq!(
                        tx.execute(
                            "DELETE FROM local_install_ids WHERE install_id=?1",
                            [&attempt.install_id]
                        )?,
                        1
                    );
                    Ok(())
                })
                .unwrap();
        }
        assert!(rt.catalog_cards_to_file().unwrap().is_empty());
        assert!(rt.mark_install_sending(&attempt).unwrap().is_none());
        assert!(cleanup_ids(rt).is_empty());
        let successor = start_filing(rt, flow);
        assert_ne!(successor.install_id, attempt.install_id);
        if let Some(reply) = reply {
            if receipt {
                assert!(
                    !rt.finish_install_send(&attempt, &Ok(reply.elicitation_id.clone()))
                        .unwrap()
                );
                let mut wrong_id = reply.clone();
                wrong_id.elicitation_id = "other-elicitation".into();
                answer(rt, &wrong_id);
            } else {
                let mut missing_key = reply.clone();
                missing_key.dedup_key = None;
                answer(rt, &missing_key);
            }
            let mut wrong_binding = reply.clone();
            wrong_binding.binding["flow_id"] = json!("other-flow");
            answer(rt, &wrong_binding);
            for choice in [InstallChoice::Declined, InstallChoice::Expired] {
                let mut no_grant = reply.clone();
                no_grant.choice = choice;
                assert!(answer(rt, &no_grant));
            }
            assert!(cleanup_ids(rt).is_empty());
            assert!(answer(rt, &reply));
            assert!(answer(rt, &reply));
            assert_eq!(
                cleanup_ids(rt),
                if proof {
                    vec![attempt.install_id.clone()]
                } else {
                    vec![]
                }
            );
        }
        assert_eq!(
            catalog_card(rt, &successor.card.card_id).state,
            cards::CardState::Pending
        );
    }
}

#[test]
fn undo_catalog_regrant_does_not_make_packages_or_parameterized_templates_secret_eligible() {
    use crate::manifest::{IntakeKind, ManifestError};

    let f = TestRuntime::new();
    let mut manifest = json!({"id":"secret-template","version":1,"purpose":"Test template eligibility",
        "explanation":"Packages and parameterized templates cannot request secrets.",
        "trigger":{"schedule":{"interval":"1h"}},
        "secrets":[{"provider":"openai","target":{"scheme":"https","host":"api.openai.com","path":"/apps"},"methods":["GET"]}]});
    for template in [false, true] {
        if template {
            manifest["params"] = json!({"note":{"type":"string","max_bytes":32}});
            manifest["template"] = json!({"max_per_agent":1,"max_live":2,"max_lifetime":"1d"});
        }
        let text = manifest.to_string();
        assert!(matches!(
            f.rt.register_package("return 1;", &text),
            Err(PackageError::Install(InstallError::Manifest(
                ManifestError::SecretsRequireFlowInstall
            )))
        ));
        if template {
            assert!(matches!(
                Manifest::parse_stored(&text)
                    .unwrap()
                    .check_for_intake(IntakeKind::CatalogPackage),
                Err(ManifestError::SecretsRequireFlowInstall)
            ));
        }
    }
}
