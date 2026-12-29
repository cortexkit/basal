use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use crate::{Result, cards, secret_install_wait};

pub(super) const VERSION: u32 = 2;
pub(super) const ATTEMPT: u32 = 7;
pub(super) const PROVIDER: &str = "approvals";
pub(super) const AGENT: &str = "agent-install-test";
pub(super) const CUT: &str = "install-test-cut";
pub(super) const KINDS: [InstallKind; 3] = [
    InstallKind::Flow,
    InstallKind::Package,
    InstallKind::CatalogCopy,
];

pub(super) fn subject(kind: InstallKind, case: &str) -> String {
    let prefix = match kind {
        InstallKind::Flow => "flow",
        InstallKind::Package => "package",
        InstallKind::CatalogCopy => "copy",
    };
    format!("{prefix}-{case}")
}

pub(super) fn old_id(kind: InstallKind, case: &str) -> String {
    format!("old-{}", subject(kind, case))
}

fn binding(kind: InstallKind, case: &str) -> Value {
    json!({"attempt": ATTEMPT, "install_id": old_id(kind, case)})
}

pub(super) fn answer(kind: InstallKind, case: &str, by_key: bool) -> InstallAnswer {
    let subject = subject(kind, case);
    InstallAnswer {
        kind,
        elicitation_id: if by_key {
            format!("lost-reply-{subject}")
        } else {
            format!("request-{subject}")
        },
        dedup_key: by_key.then(|| format!("dedup-{subject}")),
        subject,
        version: VERSION,
        code_hash: crate::ids::hex(&[0; 32]),
        binding: binding(kind, case),
        attempt: ATTEMPT,
        choice: InstallChoice::Approved,
        presence_verified: true,
    }
}

pub(super) fn seed(tx: &Transaction<'_>) -> Result<()> {
    for kind in KINDS {
        for case in [
            "unfiled",
            "prepared",
            "filed",
            "sending",
            "lost",
            "approved",
            "declined",
            "expired",
            "withdrawn",
        ] {
            seed_attempt(tx, kind, case)?;
        }
        if kind != InstallKind::Package {
            seed_attempt(tx, kind, "keys")?;
        }
        if kind != InstallKind::CatalogCopy {
            for case in ["different", "no-id", "approved-target", "revoked-target"] {
                seed_attempt(tx, kind, case)?;
            }
        }
    }
    for case in ["superseded-target", "approval-history"] {
        seed_attempt(tx, InstallKind::Flow, case)?;
    }
    tx.execute_batch(
        "UPDATE catalog_generation SET committed=1, acked=1, committed_id='synthetic-generation';
         INSERT INTO install_tool_policies(flow_id,version,module,op,policy)
             VALUES ('flow-approved',2,'synthetic-provider','query','ordinary');
         INSERT INTO revoked_install_ids(install_id) VALUES ('old-flow-revoked-target');
         INSERT INTO outbox(at,kind,flow_id,body,retry_at) VALUES
             (1,'secret.revoke_flow_grants','flow-revoked-target','{\"version\":2,\"request\":{\"flow_install_id\":\"old-flow-revoked-target\"}}',1),
             (2,'test.unrelated','flow-approved','{}',2);",
    )?;
    tx.execute(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES (?1,'frozen',?2,1)",
        params![AGENT, CUT],
    )?;
    Ok(())
}

pub(super) fn seed_moved_waits(tx: &Transaction<'_>) -> Result<()> {
    seed_attempt(tx, InstallKind::Flow, "filed")?;
    seed_target(tx, InstallKind::Flow, "no-card", "flow-no-card", None)?;
    tx.execute("UPDATE flows SET disabled_by='move'", [])?;
    tx.execute(
        "INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
         SELECT flow_id,?1,?2,version,code_hash,'{\"state\":\"enabled\"}',1 FROM installs",
        params![AGENT, CUT],
    )?;
    Ok(())
}

pub(super) fn seed_attempt(tx: &Transaction<'_>, kind: InstallKind, case: &str) -> Result<()> {
    let subject = subject(kind, case);
    let old_id = old_id(kind, case);
    let target_id = match case {
        "different" => Some(format!("different-{subject}")),
        "no-id" => None,
        _ => Some(old_id.clone()),
    };
    if kind != InstallKind::CatalogCopy {
        seed_target(tx, kind, case, &subject, target_id.as_deref())?;
    }
    let card_id = if kind == InstallKind::CatalogCopy {
        format!("{}:a{ATTEMPT}", cards::card_id(&subject, VERSION, &[0; 32]))
    } else {
        cards::card_id(&subject, VERSION, &[0; 32])
    };
    let state = match case {
        "approved" | "declined" | "expired" | "withdrawn" => case,
        _ => "pending",
    };
    let ended = state != "pending";
    let provider = (case != "unfiled").then_some(PROVIDER);
    let has_request = !matches!(case, "unfiled" | "prepared");
    let sending = matches!(case, "sending" | "approved");
    let send_result = match case {
        "unfiled" => None,
        "prepared" | "sending" => Some("never_sent"),
        "lost" => Some("unknown"),
        _ => Some("filed"),
    };
    let statements = match case {
        "keys" => Some(r#"[{"fleet_key":{"kind":"grant","name":"test-key"}}]"#),
        "approved" | "expired" | "withdrawn" => Some(r#"[{"test":"old-statement"}]"#),
        _ => None,
    };
    let (table, key) = cards::table(kind);
    let catalog_columns = if kind == InstallKind::CatalogCopy {
        ",origin,intent_seq,had_statements,statements_requested"
    } else {
        ""
    };
    let catalog_values = match (kind, case) {
        (InstallKind::CatalogCopy, "keys") => ",'update',1,1,1",
        (InstallKind::CatalogCopy, "approved" | "expired" | "withdrawn") => ",'ensure',1,1,1",
        (InstallKind::CatalogCopy, "prepared") => ",'ensure',1,0,1",
        (InstallKind::CatalogCopy, _) => ",'ensure',1,0,0",
        _ => "",
    };
    tx.execute(
        &format!(
            "INSERT INTO {table}({key},version,card_id,attempt,install_id,code_hash,author,card,
              state,decided_by,created_at,decided_at,rejected_reason,disposition,request_id,dedup_key,binding,
              request,statements,statements_expires_at_ms,sending,send_result,provider,answer_error,answer_error_at{catalog_columns})
             VALUES (?1,?2,?3,?4,?5,zeroblob(32),?6,'{{}}',?7,?8,1,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,
                     'old_answer_error',2{catalog_values})"
        ),
        params![
            subject, VERSION, card_id, ATTEMPT, old_id, AGENT, state, ended.then_some("operator"), ended.then_some(3),
            (case == "declined").then_some("declined"), (case == "withdrawn").then_some("late_approval"),
            (has_request && !sending).then(|| format!("request-{subject}")),
            has_request.then(|| format!("dedup-{subject}")),
            has_request.then(|| binding(kind, case).to_string()),
            has_request.then_some(r#"{"require_presence":true,"test":"old-request"}"#),
            statements, statements.map(|_| if case == "keys" { 200_000 } else { 100 }), sending, send_result, provider,
        ],
    )?;
    if kind == InstallKind::Flow {
        tx.execute(
            "UPDATE install_cards SET retry_at=10,retry_failures=3,checked_at=5 WHERE card_id=?1",
            [&card_id],
        )?;
    }
    if kind == InstallKind::CatalogCopy {
        seed_copy(tx, case, &subject, &card_id)?;
    }
    if case == "keys" {
        let card = if kind == InstallKind::Flow {
            cards::load(tx, &card_id)?
        } else {
            cards::catalog_card(tx, &card_id)?
        };
        assert!(secret_install_wait::enqueue(
            tx,
            kind,
            &card.unwrap(),
            PROVIDER,
            &answer(kind, case, false),
            2
        )?);
    }
    Ok(())
}

pub(super) fn seed_target(
    tx: &Transaction<'_>,
    kind: InstallKind,
    case: &str,
    subject: &str,
    id: Option<&str>,
) -> Result<()> {
    let approved = matches!(case, "approved" | "approved-target");
    let revoked = case == "revoked-target";
    match kind {
        InstallKind::Flow => {
            let superseded = case == "superseded-target";
            let state = if approved {
                "approved"
            } else if superseded {
                "superseded"
            } else {
                "validated"
            };
            let approved_at = (approved || superseded || case == "approval-history").then_some(2);
            tx.execute("INSERT INTO flows(flow_id,owner,created_at,state,disabled_by,approved_version) VALUES (?1,?2,1,'disabled','operator',?3)",
                params![subject, AGENT, approved.then_some(VERSION)])?;
            tx.execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref,approved_at,revoked_at,install_id)
                 VALUES (?1,?2,zeroblob(32),'{}','return 1',?3,?4,1,?5,?6,?7,?8)",
                params![subject, VERSION, AGENT, state, (approved || superseded).then_some("test-approval"), approved_at, revoked.then_some(3), id],
            )?;
        }
        InstallKind::Package => {
            let state = if approved {
                "approved"
            } else if revoked {
                "revoked"
            } else if case == "declined" {
                "declined"
            } else {
                "pending"
            };
            tx.execute("INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                VALUES (?1,?2,zeroblob(32),'{}','return 1',1)", params![subject, VERSION])?;
            tx.execute("INSERT INTO package_approvals(package,version,code_hash,state,install_id,attempt,approval_ref)
                VALUES (?1,?2,zeroblob(32),?3,?4,?5,?6)",
                params![subject, VERSION, state, id, ATTEMPT, approved.then_some("test-approval")])?;
        }
        InstallKind::CatalogCopy => unreachable!(),
    }
    Ok(())
}

fn seed_copy(tx: &Transaction<'_>, case: &str, subject: &str, card_id: &str) -> Result<()> {
    if matches!(case, "expired" | "withdrawn" | "approved") {
        // These are older attempts from an intent that is no longer present.
        return Ok(());
    }
    let package = format!("catalog-{case}");
    tx.execute("INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,state_epoch,op_kinds,generation,installed)
        VALUES (?1,?2,zeroblob(32),'{}','return 1',?1,'incarnation',1,'[]',1,1)", params![package, VERSION])?;
    let serving = case == "keys";
    if serving {
        tx.execute("INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,state_epoch,op_kinds,generation,installed)
            VALUES (?1,1,zeroblob(32),'{}','return 1',?1,'incarnation',1,'[]',1,0)", [&package])?;
        tx.execute("INSERT INTO flows(flow_id,owner,package,created_at,state,disabled_by,approved_version) VALUES (?1,?2,?3,1,'disabled','operator',1)",
            params![subject, AGENT, package])?;
    }
    tx.execute(
        "INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,serving_install_id,update_version,declined_card_id,declined_generation)
         VALUES (?1,?2,?3,'on',1,?4,?5,?6,?7,?8)",
        params![subject, package, AGENT, serving.then_some(1), serving.then_some("serving-test-copy"),
            serving.then_some(VERSION), (case == "declined").then_some(card_id), (case == "declined").then_some(1)],
    )?;
    Ok(())
}
