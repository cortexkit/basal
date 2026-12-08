use super::{PackageError, RegistrationIntake};
use crate::{cards, install, manifest::Manifest};
use basal_host::consent::InstallKind;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;

/// Facts from an approved status read by Basal on its own Entorhinal route.
/// Registration still checks them against the bytes and requested scope.
pub struct CatalogCardProof {
    pub card_id: String,
    pub agent_id: Option<String>,
    pub facts: Value,
}

impl CatalogCardProof {
    pub(super) fn matches(&self, intake: &RegistrationIntake) -> bool {
        if self.card_id.is_empty()
            || self.card_id.contains('\0')
            || self.agent_id.as_deref() == Some("")
        {
            return false;
        }
        let expected = intake.card_facts(self.agent_id.as_deref());
        let Some(flows) = self
            .facts
            .as_object()
            .filter(|fields| fields.len() == 1)
            .and_then(|fields| fields.get("flows"))
            .and_then(Value::as_array)
        else {
            return self.facts == expected;
        };
        let mut matching = flows.iter().filter(|entry| {
            entry["basal_id"] == expected["basal_id"] && entry["version"] == expected["version"]
        });
        // Compare the entire entry, not just its hash: audience and agent still
        // scope the approval, and a marked entry is not approved by this card.
        matching.next() == Some(&expected) && matching.next().is_none()
    }
}

pub(super) fn template_requires_basal_approval(
    conn: &Connection,
    manifest: &Manifest,
    agent: &str,
) -> rusqlite::Result<bool> {
    if manifest.params.is_none() {
        return Ok(false);
    }
    let earlier_template: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM package_versions v JOIN package_approvals a USING(package,version)
          WHERE v.package=?1 AND v.version<?2 AND a.state='approved' AND a.code_hash=v.code_hash
            AND json_type(v.manifest,'$.params')='object')",
        params![manifest.id, manifest.version],
        |r| r.get(0),
    )?;
    Ok(!agent.is_empty() || !earlier_template)
}

pub(super) fn record(
    tx: &Transaction<'_>,
    intake: &RegistrationIntake,
    card: &CatalogCardProof,
    now_ms: i64,
) -> Result<Option<String>, PackageError> {
    let manifest = &intake.manifest;
    let (package, version) = (&manifest.id, manifest.version);
    let agent = card.agent_id.as_deref().unwrap_or_default();
    let filing =
        cards::filing(tx, InstallKind::Package, package, version).map_err(PackageError::Install)?;
    if matches!(filing, cards::Filing::Approved { .. }) {
        // Keep the existing package-wide source of approval.
        return Ok(None);
    }
    if matches!(filing, cards::Filing::Declined(_)) {
        return Ok(None);
    }
    if !agent.is_empty() {
        let prior = tx.query_row(
            "SELECT card_id FROM package_catalog_card_approvals WHERE package=?1 AND version=?2 AND agent_id=?3",
            params![package, version, agent],
            |r| r.get::<_, String>(0),
        ).optional()?;
        if prior.is_some() {
            return Ok(prior);
        }
    }
    if matches!(filing, cards::Filing::DeferredPersonaOff { .. }) {
        return Ok(None);
    }
    if template_requires_basal_approval(tx, manifest, agent)? {
        return Ok(None);
    }
    if agent.is_empty() {
        // Do not supersede a Basal card already open or a persona decision.
        if !matches!(filing, cards::Filing::New)
            || !cards::approve_package(
                tx,
                package,
                version,
                &intake.hash,
                (&card.card_id, install::ApprovalProvenance::Card),
                install::ApprovalProof::Card,
                now_ms,
            )?
        {
            return Ok(None);
        }
    }
    tx.execute(
        "INSERT INTO package_catalog_card_approvals(package,version,agent_id,card_id) VALUES (?1,?2,?3,?4)",
        params![package, version, agent, card.card_id],
    )?;
    if agent.is_empty() {
        Ok(None)
    } else {
        Ok(Some(card.card_id.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Admission;
    use crate::packages::{
        CatalogCardRegistration, CatalogPinState, PackageReconciler, PackageRegistrar, instance_id,
        materialize_version,
    };
    use crate::run_driver::Gate;
    use crate::runtime_authorization_regressions::TestRuntime;
    use basal_host::DecisionPath;
    use basal_host::consent::{InstallAnswer, InstallChoice};
    use basal_proto::JsonText;
    use serde_json::json;

    #[test]
    fn catalog_card_gate_checks_copy_owner_hold_and_revocation() {
        let fixture = TestRuntime::new();
        let rt = &fixture.rt;
        rt.recover().unwrap();
        let manifest = json!({
            "id":"watch", "version":1, "purpose":"Test scoped approval",
            "explanation":"Exercises the run gate with two copies of the same version.",
            "trigger":{"schedule":{"interval":"1m"}}
        })
        .to_string();
        let script = "return 1;";
        let hash = crate::ids::hex(&crate::ids::code_hash(script, &manifest));
        let p = CatalogCardProof {
            card_id: "only-alf".into(),
            agent_id: Some("ALF".into()),
            facts: json!({"basal_id":"watch","version":1,"code_hash":hash,"audience":null,"agent_id":"ALF"}),
        };
        let got = rt
            .register_package_with_catalog_card(
                PackageRegistrar::Reconciler(PackageReconciler::Core),
                script,
                &manifest,
                None,
                None,
                Some(CatalogCardRegistration {
                    agent_id: Some("ALF"),
                    proof: Some(&p),
                }),
            )
            .unwrap();
        assert_eq!(got.scoped_catalog_card_id.as_deref(), Some("only-alf"));
        let alf = rt.ensure_instance("watch", 1, "ALF", 1).unwrap();
        let owner = alf["flow_id"].as_str().unwrap();
        assert!(rt.ensure_instance("watch", 1, "SYNAPSE", 1).is_err());

        // Even a materialized copy cannot run on another agent's proof.
        let other = instance_id("watch", "SYNAPSE");
        rt.store()
            .write(|tx| {
                tx.execute(
                    "INSERT INTO flows(flow_id,owner,package,approved_version,created_at)
                        VALUES (?1,'SYNAPSE','watch',1,0)",
                    [&other],
                )?;
                materialize_version(tx, &other, 1, 0)
            })
            .unwrap();
        let load = |flow: &str| {
            rt.set_test_flow_head_ready(flow, 1, true);
            let Admission::Admitted { run_id } =
                rt.admit_trigger(flow, "queued", JsonText::null()).unwrap()
            else {
                panic!("expected a queued run for {flow}");
            };
            rt.store()
                .read(|c| crate::run_store_sql::live(c, &run_id))
                .unwrap()
                .unwrap()
        };
        let allowed = load(owner);
        let denied = load(&other);
        assert!(matches!(
            rt.check_install_gate(&allowed).unwrap(),
            Gate::Open
        ));
        assert!(matches!(
            rt.check_install_gate(&denied).unwrap(),
            Gate::Deferred
        ));
        assert!(
            rt.report_package_catalog_status("watch", 1, CatalogPinState::Stale, 1, None)
                .unwrap()
        );
        assert!(matches!(
            rt.check_install_gate(&allowed).unwrap(),
            Gate::Deferred
        ));
        assert!(
            rt.report_package_catalog_status("watch", 1, CatalogPinState::Fresh, 2, None)
                .unwrap()
        );
        assert!(matches!(
            rt.check_install_gate(&allowed).unwrap(),
            Gate::Open
        ));

        let cards::Filing::Send(attempt) = rt
            .begin_install_filing(InstallKind::Package, "watch", 1, "cingulate", &Value::Null)
            .unwrap()
        else {
            panic!("expected a Basal card for package-wide approval");
        };
        let binding = json!({"package":"watch"});
        assert!(
            rt.store_install_request(
                &attempt,
                &json!({"binding":binding,"dedup_key":"watch-test"}),
                &[],
            )
            .unwrap()
        );
        assert!(rt.mark_install_sending(&attempt).unwrap().is_some());
        assert!(
            rt.answer_install_on(
                &DecisionPath::Consent("cingulate".into()),
                &InstallAnswer {
                    kind: InstallKind::Package,
                    elicitation_id: "basal-decline".into(),
                    dedup_key: Some("watch-test".into()),
                    subject: "watch".into(),
                    version: 1,
                    code_hash: hash,
                    binding,
                    attempt: attempt.attempt,
                    choice: InstallChoice::Declined,
                    presence_verified: false,
                },
            )
            .unwrap()
        );
        assert!(
            matches!(rt.check_install_gate(&allowed).unwrap(), Gate::Deferred),
            "Basal's declined card must block an earlier scoped approval"
        );
        assert!(matches!(
            rt.ensure_instance("watch", 1, "ALF", 2),
            Err(PackageError::Refused {
                code: "version_not_approved",
                ..
            })
        ));
        let resend = rt
            .register_package_with_catalog_card(
                PackageRegistrar::Reconciler(PackageReconciler::Core),
                script,
                &manifest,
                None,
                None,
                Some(CatalogCardRegistration {
                    agent_id: Some("ALF"),
                    proof: Some(&p),
                }),
            )
            .unwrap();
        assert_eq!(resend.scoped_catalog_card_id, None);

        assert!(
            rt.report_package_catalog_status("watch", 1, CatalogPinState::Revoked, 3, None)
                .unwrap()
        );
        assert!(matches!(
            rt.check_install_gate(&allowed).unwrap(),
            Gate::Revoked { .. }
        ));
    }
}
