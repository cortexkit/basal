//! Installation status is read from the local version and card records.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::{
    CoreError, Result, Runtime,
    gate::InstallHold,
    standing::{self, History, VersionStatus},
};

impl VersionStatus {
    fn reply(self, revoked: bool, held: bool) -> Result<Value> {
        // The public status shows superseded locally authored versions as active unless
        // revoked, even if approval was never granted.
        let active_or_held = match self.history {
            Some(History::Replaced | History::Unanswered | History::Legacy) => true,
            None => matches!(self.state.as_str(), "approved" | "superseded"),
        };
        let state = match (revoked, self.state.as_str(), self.card_state.as_deref()) {
            (true, _, _) | (_, "revoked", _) => "revoked",
            _ if active_or_held && held => "held",
            _ if active_or_held => "active",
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
    standing::own_status(conn, flow, version)?
        .map(|status| {
            let reason = status.version.rejected_reason.clone();
            let mut reply = status.version.reply(status.revoked, false)?;
            if reply["state"] == "pending"
                && status.disposition.as_deref() == Some(crate::cards::WAITING_ON_KEYS)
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
    let Some(status) = standing::package_status(conn, package, version)? else {
        return Ok(None);
    };
    let mut reply = status.version.reply(instance_revoked, status.held)?;
    if let Some(catalog) = status.catalog {
        reply["catalog"] = parse_catalog(&catalog)?;
    }
    Ok(Some(reply))
}

fn parse_catalog(text: &str) -> Result<Value> {
    serde_json::from_str(text)
        .map_err(|error| CoreError::Corrupt(format!("catalog status: {error}")))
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
        Some(Some(package)) => match standing::instance_version(conn, flow, version)? {
            Some(instance) => {
                package_status(conn, &package, Some(instance.version), instance.revoked)
            }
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
            .read(|conn| hold(conn, flow, version))
            .ok()
            .flatten()
    }
}

fn hold(conn: &Connection, flow: &str, version: u32) -> Result<Option<InstallHold>> {
    let status = status(conn, flow, Some(version))?;
    Ok(status
        .filter(|status| status["state"] == "held")
        .map(|status| catalog_hold(&status["catalog"])))
}

fn catalog_hold(catalog: &Value) -> InstallHold {
    InstallHold {
        reason: catalog["code"]
            .as_str()
            .unwrap_or("catalog_status_stale")
            .to_owned(),
        since_ms: catalog["stale_since_ms"].as_i64(),
    }
}

/// The holds on the approved versions of the flows in a JSON array of flow
/// ids, as [`Runtime::install_hold`] gives them. Only an instance of a package
/// version that the catalog holds has one; other flows are left out.
pub fn holds(conn: &Connection, flows: &str) -> Result<BTreeMap<String, InstallHold>> {
    let mut holds = BTreeMap::new();
    standing::visit_holds(conn, flows, |row| {
        let catalog = match row.catalog.as_deref() {
            // As for a single flow, an unreadable status shows no hold.
            Some(text) => match parse_catalog(text) {
                Ok(catalog) => catalog,
                Err(_) => return Ok(()),
            },
            None => Value::Null,
        };
        holds.insert(row.flow()?, catalog_hold(&catalog));
        Ok(())
    })?;
    Ok(holds)
}
