use super::*;
use crate::{Actor, InstallError, decisions, restore_at_rest::review};
use basal_host::{DecisionContext, DisabledReason};
use packages::{PackageError, PackageReconciler};

const PERSONA_PACKAGE: &str = "persona-control";
const LOST: &str = "permission-control";

fn seed(rt: &Runtime) {
    let manifest = json!({
        "id":PERSONA_PACKAGE,"version":1,"purpose":"Test a persona switch.",
        "explanation":"A persona-managed copy stays stopped while its owner is waiting.",
        "trigger":{"schedule":{"interval":"1h"}}
    });
    rt.register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO flows(flow_id,owner,package,persona_id,approved_version,state,
                                   disabled_by,disabled_reason,disabled_at,created_at)
                 VALUES (?1,?2,?1,'control',1,'disabled','persona-off','persona_off',5,1),
                        (?3,?2,NULL,NULL,2,'disabled','basal','grant_lost',5,1)",
                params![PERSONA_PACKAGE, WAITING, LOST],
            )?;
            tx.execute_batch(
                "INSERT INTO package_personas(package,version,persona_id,digest,source)
                 VALUES ('persona-control',1,'control','fixture','{}');
                 INSERT INTO persona_off VALUES ('persona-control','control','operator',5);
                 INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,
                                               run_id,version,state,next_poll_at,lost_at)
                 VALUES ('permission-control','plexus','old','Permission',1,'old-run',1,'cleared',0,0);",
            )?;
            let manifest = json!({
                "id":LOST,"version":2,"purpose":"Test permission recovery.",
                "explanation":"The replaced version no longer needs the withdrawn grant.",
                "trigger":{"schedule":{"interval":"1h"}}
            });
            review::own_payload(tx, LOST, "return 1;", &manifest.to_string())
        })
        .unwrap();
}

pub(super) fn assert_deferred(rt: &Runtime) {
    seed(rt);
    let operator = Actor::Operator("operator".into());
    assert!(matches!(
        rt.enable_flow_as(LOST, &operator),
        Err(InstallError::Store(CoreError::RestoreHomePending))
    ));
    // The person's switch is saved, but it can't start a copy whose owner's
    // home isn't confirmed.
    assert!(matches!(
        rt.switch_persona(PERSONA_PACKAGE, "control", true, "operator"),
        Ok(Some((_, 0)))
    ));
    assert!(matches!(
        rt.ensure_catalog_instance(
            PackageReconciler::Core,
            "new-package",
            WAITING,
            1,
            Default::default()
        ),
        Err(PackageError::Store(CoreError::RestoreHomePending))
    ));
    assert_eq!(
        count(rt, "SELECT count(*) FROM catalog_ensure_generations"),
        0
    );

    rt.store()
        .write(|tx| {
            decisions::record_auto_disable(
                tx,
                LOST,
                &DecisionContext::Reenable {
                    disabled_at_ms: 5,
                    disabled_reason: DisabledReason::RunLimitSaturated,
                    limit: 1,
                    window_ms: 60_000,
                    saturated_windows: 2,
                },
                6,
            )
        })
        .unwrap();
    rt.resume_replaced_versions_after_update().unwrap();
    assert!(!rt.flow(LOST).unwrap().unwrap().enabled);
    rt.recover_unprepared_install_attempts().unwrap();
    rt.replace_expired_catalog_attempts(|_| true).unwrap();
    assert!(!rt.has_open_cards().unwrap());
    assert!(rt.decisions_due().unwrap().is_empty());
    assert!(rt.catalog_cards_to_file().unwrap().is_empty());
    assert!(rt.restored_cards_to_send().unwrap().is_empty());
    assert!(rt.flow_card_renewals_to_file().unwrap().is_empty());

    assert!(rt.disable_flow(LOST, &operator, "operator_stop").unwrap());
    let record = rt.flow(LOST).unwrap().unwrap();
    assert_eq!(record.disabled_reason.as_deref(), Some("operator_stop"));
    assert!(rt.uninstall_flow_as(LOST, &operator).unwrap());
    assert_still_off(rt);
}

pub(super) fn assert_still_off(rt: &Runtime) {
    assert!(!rt.flow(PERSONA_PACKAGE).unwrap().unwrap().enabled);
    assert_eq!(count(rt, "SELECT count(*) FROM persona_off"), 0);
    assert_eq!(
        count(
            rt,
            "SELECT removed FROM flows WHERE flow_id='permission-control'"
        ),
        1
    );
}
