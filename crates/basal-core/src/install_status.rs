//! Installation status is read from the local version and card records.

use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::{Value, json};

use crate::{CoreError, Result, Runtime, gate::InstallHold};

struct VersionStatus {
    code_hash: Vec<u8>,
    state: String,
    approval_kind: Option<String>,
    approval_rule: Option<String>,
    card_state: Option<String>,
    rejected_reason: Option<String>,
}

impl VersionStatus {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            code_hash: row.get(0)?,
            state: row.get(1)?,
            approval_kind: row.get(2)?,
            approval_rule: row.get(3)?,
            card_state: row.get(4)?,
            rejected_reason: row.get(5)?,
        })
    }

    fn reply(self, revoked: bool, held: bool) -> Result<Value> {
        let state = match (revoked, self.state.as_str(), self.card_state.as_deref()) {
            (true, _, _) | (_, "revoked", _) => "revoked",
            (_, "approved" | "superseded", _) if held => "held",
            (_, "approved" | "superseded", _) => "active",
            (_, "declined", _) | (_, _, Some("declined")) => "declined",
            (_, _, Some("expired")) => "expired",
            (_, _, Some("rejected")) if self.rejected_reason.is_none() => "declined",
            _ => "pending",
        };
        let hash = crate::ids::hex(&crate::model::digest(self.code_hash)?);
        let mut reply = json!({"state":state,"code_hash":hash});
        if matches!(state, "active" | "held") {
            let kind = self.approval_kind.as_deref().unwrap_or("unknown");
            let mut approval = json!({"kind":kind});
            if kind == "policy"
                && let Some(rule) = self.approval_rule
            {
                approval["rule"] = json!(rule);
            }
            reply["approval"] = approval;
        }
        Ok(reply)
    }
}

fn flow_status(conn: &Connection, flow: &str, version: Option<u32>) -> Result<Option<Value>> {
    let stored = conn.query_row(
        "SELECT i.code_hash,i.state,i.approval_kind,i.approval_rule,c.state,c.rejected_reason,i.revoked_at IS NOT NULL,c.disposition
         FROM installs i JOIN flows f USING(flow_id) LEFT JOIN install_cards c USING(flow_id,version)
         WHERE i.flow_id=?1 AND (?2 IS NULL OR i.version=?2)
         ORDER BY (i.revoked_at IS NULL AND i.version IS f.approved_version) DESC,i.version DESC LIMIT 1",
        params![flow, version],
        |row| Ok((VersionStatus::read(row)?, row.get(6)?, row.get::<_,Option<String>>(7)?)),
    ).optional()?;
    stored
        .map(|(status, revoked, disposition)| {
            let reason = status.rejected_reason.clone();
            let mut reply = status.reply(revoked, false)?;
            if reply["state"] == "pending"
                && disposition.as_deref() == Some(crate::cards::WAITING_ON_KEYS)
            {
                reply["waiting_on"] = json!("keys");
            }
            if reply["state"] == "declined"
                && let Some(reason) = reason.as_deref().and_then(crate::cards::key_decline_reason)
            {
                reply["reason"] = json!(reason);
            }
            Ok(reply)
        })
        .transpose()
}

fn catalog_key_status(
    conn: &Connection,
    flow: &str,
    version: Option<u32>,
) -> Result<Option<Value>> {
    let card = conn.query_row(
        "SELECT a.code_hash,a.state,a.disposition,a.rejected_reason FROM catalog_copy_cards a
         JOIN catalog_copies c USING(flow_id)
         WHERE a.flow_id=?1 AND (?2 IS NULL OR a.version=?2) AND a.intent_seq=c.intent_seq AND c.intent='on'
         ORDER BY a.created_at DESC,a.version DESC,a.attempt DESC LIMIT 1",
        params![flow, version],
        |r| Ok((r.get::<_,Vec<u8>>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?)),
    ).optional()?;
    let Some((hash, state, disposition, reason)) = card else {
        return Ok(None);
    };
    let hash = crate::ids::hex(&crate::model::digest(hash)?);
    if state == "pending" && disposition.as_deref() == Some(crate::cards::WAITING_ON_KEYS) {
        return Ok(Some(
            json!({"state":"pending","waiting_on":"keys","code_hash":hash}),
        ));
    }
    if state == "declined"
        && let Some(reason) = reason.as_deref().and_then(crate::cards::key_decline_reason)
    {
        return Ok(Some(
            json!({"state":"declined","reason":reason,"code_hash":hash}),
        ));
    }
    Ok(None)
}

fn package_status(
    conn: &Connection,
    package: &str,
    version: Option<u32>,
    instance_revoked: bool,
) -> Result<Option<Value>> {
    let stored = conn
        .query_row(
            "SELECT a.code_hash,a.state,
                CASE WHEN a.approval_kind='policy' AND a.approval_rule='persona' AND EXISTS (
                    SELECT 1 FROM package_personas p WHERE p.package=a.package AND p.version=a.version
                ) THEN 'persona' ELSE a.approval_kind END,a.approval_rule,c.state,c.rejected_reason,
                a.catalog_held,a.catalog
         FROM package_approvals a LEFT JOIN package_cards c USING(package,version)
         WHERE a.package=?1 AND (?2 IS NULL OR a.version=?2)
         ORDER BY (a.state='approved') DESC,a.version DESC LIMIT 1",
            params![package, version],
            |row| {
                Ok((
                    VersionStatus::read(row)?,
                    row.get(6)?,
                    row.get::<_, Option<String>>(7)?,
                ))
            },
        )
        .optional()?;
    let Some((status, held, catalog)) = stored else {
        return Ok(None);
    };
    let mut reply = status.reply(instance_revoked, held)?;
    if let Some(catalog) = catalog {
        reply["catalog"] = parse_catalog(&catalog)?;
    }
    Ok(Some(reply))
}

fn parse_catalog(text: &str) -> Result<Value> {
    serde_json::from_str(text)
        .map_err(|error| CoreError::Corrupt(format!("catalog status: {error}")))
}

fn instance_version(
    conn: &Connection,
    flow: &str,
    version: Option<u32>,
) -> Result<Option<(u32, bool)>> {
    Ok(conn.query_row(
        "SELECT i.version,r.version IS NOT NULL FROM instance_install_ids i JOIN flows f USING(flow_id)
         LEFT JOIN instance_revocations r USING(flow_id,version)
         WHERE i.flow_id=?1 AND (?2 IS NULL OR i.version=?2)
         ORDER BY (r.version IS NULL AND i.version IS f.approved_version) DESC,i.version DESC LIMIT 1",
        params![flow, version],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?)
}

fn status(conn: &Connection, flow: &str, version: Option<u32>) -> Result<Option<Value>> {
    let package = conn
        .query_row(
            "SELECT package FROM flows WHERE flow_id=?1",
            [flow],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?;
    match package {
        Some(Some(package)) => match instance_version(conn, flow, version)? {
            Some((version, revoked)) => package_status(conn, &package, Some(version), revoked),
            None => catalog_key_status(conn, flow, version),
        },
        Some(None) => flow_status(conn, flow, version),
        None => match catalog_key_status(conn, flow, version)? {
            Some(status) => Ok(Some(status)),
            None => package_status(conn, flow, version, false),
        },
    }
}

impl Runtime {
    pub fn install_status(&self, flow: &str, version: Option<u32>) -> Result<Value> {
        let found = self.store().read(|conn| status(conn, flow, version))?;
        Ok(found.unwrap_or_else(|| json!({"state":"unknown","code_hash":null})))
    }

    pub fn install_hold(&self, flow: &str, version: u32) -> Option<InstallHold> {
        self.store()
            .read(|conn| {
                let Some(status) = status(conn, flow, Some(version))? else {
                    return Ok(None);
                };
                if status["state"] == "held" {
                    return Ok(Some(InstallHold {
                        reason: status["catalog"]["code"]
                            .as_str()
                            .unwrap_or("catalog_status_stale")
                            .to_owned(),
                        since_ms: status["catalog"]["stale_since_ms"].as_i64(),
                    }));
                }
                Ok(None)
            })
            .ok()
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_flow_status_selects_approved_then_highest_stored_and_maps_cards() {
        let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
        let rt = &fixture.rt;
        rt.store().write(|tx| {
            tx.execute("INSERT INTO flows(flow_id,created_at,approved_version) VALUES ('sample',0,3)", [])?;
            for (version, state, reference, kind) in [
                (1, "superseded", Some("legacy"), None),
                (2, "validated", None, None),
                (3, "approved", Some("policy"), Some("policy")),
                (4, "validated", None, None),
            ] {
                tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,approval_ref,approval_kind,approval_rule,installed_at)
                    VALUES ('sample',?1,?2,'{}','return 1','operator',?3,?4,?5,'self',0)",
                    params![version, [version as u8; 32].as_slice(), state, reference, kind])?;
            }
            Ok(())
        }).unwrap();
        let status = |version| rt.install_status("sample", version).unwrap();
        let hash = |version| crate::ids::hex(&[version; 32]);
        assert_eq!(
            status(None),
            json!({"state":"active","code_hash":hash(3),"approval":{"kind":"policy","rule":"self"}})
        );
        assert_eq!(
            status(Some(1)),
            json!({"state":"active","code_hash":hash(1),"approval":{"kind":"unknown"}})
        );
        assert_eq!(
            status(Some(2)),
            json!({"state":"pending","code_hash":hash(2)})
        );
        assert_eq!(status(Some(5)), json!({"state":"unknown","code_hash":null}));
        for (card, reason, expected) in [
            ("pending", None, "pending"),
            ("refused", Some("unavailable"), "pending"),
            ("stale", None, "pending"),
            ("withdrawn", None, "pending"),
            ("declined", None, "declined"),
            ("expired", None, "expired"),
            ("rejected", Some("provider_refusal"), "pending"),
            ("rejected", None, "declined"),
        ] {
            rt.store().write(|tx| {
                tx.execute("INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,rejected_reason)
                    VALUES ('card','sample',2,?1,'operator','{}',?2,?3,0,?4)
                    ON CONFLICT(card_id) DO UPDATE SET state=excluded.state,decided_by=excluded.decided_by,rejected_reason=excluded.rejected_reason",
                    params![[2u8; 32].as_slice(), card, (card != "pending").then_some("basal"), reason])?;
                Ok(())
            }).unwrap();
            assert_eq!(
                status(Some(2)),
                json!({"state":expected,"code_hash":hash(2)}),
                "{card} {reason:?}"
            );
        }
        rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "UPDATE installs SET revoked_at=0 WHERE flow_id='sample' AND version=3;
                UPDATE flows SET approved_version=NULL WHERE flow_id='sample';",
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(status(None), json!({"state":"pending","code_hash":hash(4)}));
        assert_eq!(
            status(Some(3)),
            json!({"state":"revoked","code_hash":hash(3)})
        );
    }
}
