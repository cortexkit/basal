use basal_core::catalog_consumer::Root;
use basal_core::packages::{PackageReconciler, instance_id};
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};

use super::*;

const PACKAGE: &str = "fixture-catalog-copy";

fn install_catalog(on: &Computer, packages: &[&str]) {
    let rt = &on.module.rt;
    let roots = packages
        .iter()
        .map(|package| {
            rt.prepare_catalog_root(Root {
                item_id: (*package).into(),
                incarnation: "fixture".into(),
                catalog_semver: "1.0.0".into(),
                archive_sha256: "00".repeat(32),
                package: (*package).into(),
                version: 1,
                script: "return 1;".into(),
                manifest: json!({"id":package,"version":1,"purpose":"Test agent moves",
                "explanation":"Checks whether a scheduled Catalog copy stays stopped after a move.",
                "trigger":{"schedule":{"interval":"1h"}},"status":[AGENT]})
                .to_string(),
            })
            .unwrap()
        })
        .collect::<Vec<_>>();
    rt.commit_catalog_generation(
        rt.catalog_progress().unwrap().committed,
        "fixture-generation",
        &roots,
        &[],
    )
    .unwrap();
}

fn ensure_catalog(on: &Computer, package: &str, generation: i64) {
    let rt = &on.module.rt;
    let reply = rt
        .ensure_catalog_instance(
            PackageReconciler::Core,
            package,
            AGENT,
            generation,
            Default::default(),
        )
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    let card = reply["card_id"].as_str().unwrap();
    // Record a filed card as a provider would, then use the normal answer path.
    let answer = rt.store().write(|tx| {
        Ok(tx.query_row(
            "UPDATE catalog_copy_cards SET provider='cingulate',request_id=?1,binding='{}',send_result='filed',
             had_statements=0 WHERE card_id=?1 RETURNING flow_id,version,lower(hex(code_hash)),attempt",
            [card],
            |r| Ok(InstallAnswer {
                kind: InstallKind::Flow, elicitation_id: card.into(), dedup_key: None,
                subject: r.get(0)?, version: r.get(1)?, code_hash: r.get(2)?,
                binding: json!({}), attempt: r.get(3)?, choice: InstallChoice::Approved,
                presence_verified: true,
            }),
        )?)
    }).unwrap();
    assert!(
        rt.answer_install_on(
            &basal_host::DecisionPath::Consent("cingulate".into()),
            &answer
        )
        .unwrap()
    );
}

fn arrival_keys(on: &Computer) -> Vec<String> {
    on.sql("SELECT key FROM meta WHERE key LIKE 'replacement_arrival:%' ORDER BY key")
}

#[test]
fn an_import_committed_before_the_decision_is_still_stopped_after_retry_and_first_ensure() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-staged-source", &door);
    let receiver = Computer::new("replacement-staged-receiver", &door);
    let alpha = source.flow("f-alpha");
    install_catalog(&source, &[PACKAGE]);
    install_catalog(&receiver, &[PACKAGE]);
    ensure_catalog(&source, PACKAGE, 1);
    let catalog = instance_id(PACKAGE, AGENT);
    source.exec(&format!("UPDATE flows SET state='disabled',disabled_by='operator:local',disabled_reason='leave it off',disabled_at=7 WHERE flow_id='{catalog}'"));
    seal_move_from(&door, &source, CUT);
    // The clock is ahead at import, then moves back at the decision.
    receiver.module.rt.config().clock.advance(500);
    let imported = receiver
        .sample("receiver", "agent_data.import", CUT)
        .unwrap();
    assert!(receiver.sql("SELECT flow_id FROM flows").is_empty());
    assert_eq!(
        receiver.sql("SELECT CAST(updated_at AS TEXT) FROM agent_move_cuts"),
        ["1000500"]
    );
    let receiver = receiver.reopen(&door, &decision());
    assert_eq!(
        arrival_keys(&receiver),
        [format!("replacement_arrival:{CUT}")]
    );
    assert_eq!(
        receiver
            .sample("receiver", "agent_data.import", CUT)
            .unwrap(),
        imported
    );
    receiver
        .sample("receiver", "agent_data.activate", CUT)
        .unwrap();
    assert!(arrival_keys(&receiver).is_empty());
    assert_eq!(
        stopped_keys(&receiver),
        [
            "replacement_stop:f-alpha".into(),
            format!("replacement_stop:{catalog}")
        ]
    );
    assert_eq!(receiver.sql(&format!("SELECT removed||':'||disabled_by||':'||disabled_reason||':'||disabled_at FROM flows WHERE flow_id='{catalog}'")), ["1:operator:local:leave it off:7"]);
    ensure_catalog(&receiver, PACKAGE, 2);
    assert_eq!(receiver.sql(&format!("SELECT removed||':'||state||':'||disabled_by||':'||disabled_reason||':'||disabled_at FROM flows WHERE flow_id='{catalog}'")), ["0:disabled:operator:local:leave it off:7"]);
    receiver
        .module
        .rt
        .approve("f-alpha", 1, &alpha, "receiver-card")
        .unwrap();
    assert_eq!(
        receiver.sql("SELECT disabled_by FROM flows WHERE flow_id='f-alpha'"),
        ["operator:replacement"]
    );
    assert_eq!(
        receiver.sql("SELECT state FROM schedules ORDER BY flow_id"),
        ["disabled", "disabled"]
    );
}

#[test]
fn a_fresh_import_at_the_same_clock_time_replaces_concealed_and_donor_stops() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-fresh-source", &door);
    let receiver = Computer::new("replacement-fresh-receiver", &door);
    let alpha = source.flow("f-alpha");
    let beta = source.flow("f-beta");
    source.exec("UPDATE flows SET state='disabled',disabled_by='operator:incoming',disabled_reason='leave it off',disabled_at=7 WHERE flow_id='f-beta'");
    seal_move_from(&door, &source, CUT);

    receiver.flow("f-alpha");
    receiver.flow("f-beta");
    receiver.exec("UPDATE flows SET state='disabled',disabled_by='persona-off',disabled_reason='persona_off',disabled_at=8");
    let receiver = receiver.reopen(&door, &decision());
    // Set the donor pause marker while the persona still holds beta off.
    receiver.exec(r#"UPDATE meta SET value='{"replacement":false,"donor_pause":true,"at_ms":1000000}' WHERE key='replacement_stop:f-beta'"#);
    assert_eq!(stopped_keys(&receiver).len(), 2);
    assert_eq!(
        receiver.sql("SELECT disabled_by FROM flows ORDER BY flow_id"),
        ["persona-off", "persona-off"]
    );
    receiver
        .sample("receiver", "agent_data.import", CUT)
        .unwrap();
    assert_eq!(
        receiver.sql("SELECT CAST(updated_at AS TEXT) FROM agent_move_cuts"),
        ["1000000"]
    );
    assert!(arrival_keys(&receiver).is_empty());
    receiver
        .sample("receiver", "agent_data.activate", CUT)
        .unwrap();
    assert!(stopped_keys(&receiver).is_empty());
    assert_eq!(
        receiver.sql("SELECT disabled_by FROM flows ORDER BY flow_id"),
        ["move", "move"]
    );
    receiver
        .module
        .rt
        .approve("f-alpha", 1, &alpha, "receiver-card")
        .unwrap();
    receiver
        .module
        .rt
        .approve("f-beta", 1, &beta, "receiver-card")
        .unwrap();
    assert_eq!(
        receiver.sql("SELECT state FROM flows ORDER BY flow_id"),
        ["enabled", "disabled"]
    );
    assert_eq!(receiver.sql("SELECT disabled_by||':'||disabled_reason||':'||disabled_at FROM flows WHERE flow_id='f-beta'"), ["operator:incoming:leave it off:7"]);
    let detail = receiver
        .module
        .handle(
            &Caller::Operator,
            "flow.details",
            json!({"flow_id": "f-beta"}),
        )
        .unwrap();
    assert_eq!(
        detail["disabled"],
        json!({"by": "operator", "reason": "leave it off"})
    );
    assert_eq!(
        receiver.sql("SELECT state FROM schedules ORDER BY flow_id"),
        ["active", "disabled"]
    );
}

#[test]
fn catalog_exports_only_personal_or_ordinary_pauses_and_no_serving_approval() {
    let door = FakeDoor::new();
    let source = Computer::new("replacement-catalog-source", &door);
    let receiver = Computer::new("replacement-catalog-receiver", &door);
    let cases = [
        ("copy-enabled", None),
        ("copy-restore", Some(("operator:restore", "restored"))),
        ("copy-persona", Some(("persona-off", "persona_off"))),
        ("copy-grant", Some(("core", "grant_lost"))),
        (
            "copy-fonso",
            Some(("agent:agent_0123456789abcdef", "paused")),
        ),
        ("copy-person", Some(("operator:local", "leave this off"))),
    ];
    let packages = cases.map(|(package, _)| package);
    install_catalog(&source, &packages);
    install_catalog(&receiver, &packages);
    for (package, stop) in cases {
        ensure_catalog(&source, package, 1);
        let id = instance_id(package, AGENT);
        if let Some((actor, reason)) = stop {
            source.exec(&format!("UPDATE flows SET state='disabled',disabled_by='{actor}',disabled_reason='{reason}',disabled_at=7 WHERE flow_id='{id}'"));
        }
    }
    let source = source.reopen(&door, &decision());
    move_agent(&door, &source, &receiver, CUT);
    assert!(
        receiver
            .sql("SELECT key FROM meta WHERE key LIKE 'replacement%'")
            .is_empty()
    );
    assert!(
        receiver
            .sql(
                "SELECT serving_install_id FROM catalog_copies WHERE serving_install_id IS NOT NULL"
            )
            .is_empty()
    );
    assert!(
        receiver
            .sql("SELECT flow_id FROM flows WHERE approved_version IS NOT NULL")
            .is_empty()
    );

    let staged = outbound::stream_flows(&door, CUT);
    for package in packages {
        let id = instance_id(package, AGENT);
        let row = staged
            .of_kind("catalog_copy")
            .find(|row| row["flow_id"] == id)
            .unwrap();
        let (actor, reason, at) = if package == "copy-person" {
            ("operator:local", "leave this off", 7)
        } else {
            (
                "operator:operator",
                "paused",
                source.module.rt.config().clock.now_ms(),
            )
        };
        assert_eq!(row["flow"]["disabled_by"], actor, "{package}");
        assert_eq!(row["flow"]["disabled_reason"], reason, "{package}");
        assert_eq!(row["flow"]["disabled_at"], at, "{package}");
        ensure_catalog(&receiver, package, 2);
        assert_eq!(receiver.sql(&format!("SELECT removed||':'||state||':'||disabled_by||':'||disabled_reason||':'||disabled_at FROM flows WHERE flow_id='{id}'")), [format!("0:disabled:{actor}:{reason}:{at}")]);
    }
    assert_eq!(
        receiver.sql("SELECT state FROM schedules ORDER BY flow_id"),
        ["disabled"; 6]
    );
}
