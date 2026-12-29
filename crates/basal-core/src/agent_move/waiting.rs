//! The flows that came with a moved agent and don't run on this computer yet:
//! why each of them waits, and what Basal itself can still do for it.
//!
//! A flow that the agent wrote needs an approval here. Basal submits its stored
//! code once, as if the agent had installed it, and the approval settings or a
//! card decide. An instance of a template goes on with the version that it ran,
//! or else with the one that this computer has, if the instance's settings fit.
//!
//! [`list`] is the only place that works out the reason. `flow.list`, the apps'
//! reads and the refusal of `flow.enable` all take it from here. Its words call
//! the agent a Fonso, as the apps do. The row in
//! `agent_move_pending` holds what the last look found, and an install card, once
//! there is one, says the rest.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{MOVE_ACTOR, UNKNOWN_HASH, held};
use crate::cards::{WAITING_ON_KEYS, key_decline_reason};
use crate::templates::{Refusal, TemplateError};
use crate::{CoreError, Result, catalog_templates};

// The codes that a `Reason` can have. More can be added, so a reader has to
// accept one that it doesn't know.

/// Nobody has looked at the flow yet.
pub const NOT_CHECKED: &str = "not_checked";
/// Its card is with the person.
pub const WAITS_FOR_CARD: &str = "waits_for_card";
/// The person approved it, but the vault hasn't confirmed its keys yet.
pub const WAITS_FOR_KEY: &str = "waits_for_key";
/// The person approved it, but its keys were not granted in time.
pub const KEY_MISSING: &str = "key_missing";
pub const DECLINED: &str = "declined";
/// Its card is over, and the person answered neither yes nor no.
pub const CARD_ENDED: &str = "card_ended";
/// Something that Basal has to ask first gave no answer. The detail names it. If
/// it is a module that isn't on this computer, or is still starting, `module` has
/// its name.
pub const NOT_READY: &str = "not_ready";
/// The code can't be installed here. The detail says why.
pub const CANT_RUN_HERE: &str = "cant_run_here";
/// The template that is installed here doesn't take the instance's settings.
pub const SETTINGS_DONT_FIT: &str = "settings_dont_fit";
/// This computer has other code under the version that the instance ran.
pub const OTHER_CODE: &str = "other_code";
/// No usable version of the package is here. The detail names the package.
pub const PACKAGE_MISSING: &str = "package_missing";

/// Why a moved flow doesn't run here yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reason {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The name of the missing module, as the apps show it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    /// Stable module ID, separate from the display label sent in public reasons.
    #[serde(skip)]
    pub module_id: Option<String>,
}

impl Reason {
    pub fn new(code: &str, detail: Option<String>) -> Self {
        Self {
            code: code.to_owned(),
            detail,
            module: None,
            module_id: None,
        }
    }

    /// The flow uses `module`, which isn't there (yet).
    pub fn without_module(module: String) -> Self {
        Self {
            module: Some(module),
            ..Self::new(NOT_READY, None)
        }
    }

    /// Why the flow waits, to complete "because …", and what to do about it, a
    /// sentence without its full stop. The flow's own Fonso reads both, and so
    /// does the person, so neither can be addressed.
    pub(crate) fn words(&self) -> (String, &'static str) {
        let with = |text: &str| match self.detail.as_deref() {
            Some(detail) => format!("{text}: {}", detail.trim_end_matches('.')),
            None => text.to_owned(),
        };
        match self.code.as_str() {
            WAITS_FOR_CARD => (
                "its approval card has no answer yet".into(),
                "The person finds the card under Approvals",
            ),
            WAITS_FOR_KEY => (
                "a key that it needs isn't confirmed yet".into(),
                "It starts by itself once the key is there",
            ),
            KEY_MISSING => (
                "a key that it needs was not granted".into(),
                "The key has to be added, and then its Fonso has to install a new version of it",
            ),
            DECLINED => (
                "the person declined its approval card".into(),
                "If they want it after all, its Fonso has to install a new version of it",
            ),
            CARD_ENDED => (
                "its approval card ended without an answer".into(),
                "If its Fonso installs it again, a new card appears",
            ),
            NOT_READY => match &self.module {
                Some(module) => (
                    format!("the module {module} isn't running on this computer"),
                    "If it isn't installed here, it has to be; then this automation starts by itself",
                ),
                None => (
                    "Automations can't ask everything that it has to know yet".into(),
                    "It tries again by itself",
                ),
            },
            CANT_RUN_HERE => (
                with("it can't be installed on this computer"),
                "Once that is put right, Automations tries again by itself within an hour; or its Fonso installs a new version of it",
            ),
            SETTINGS_DONT_FIT => (
                with("its settings don't fit on this computer"),
                "Once that is put right, Automations tries again by itself within an hour; or its Fonso starts it again with other settings",
            ),
            OTHER_CODE => (
                "its package has other code under the same version here".into(),
                "The package has to be updated from the Catalog here",
            ),
            PACKAGE_MISSING => {
                let package = self.detail.as_deref();
                let (package, advice) = match package.and_then(catalog_templates::catalog_name) {
                    Some(name) => (
                        name,
                        "It has to be installed from the Catalog here; then this automation starts by itself",
                    ),
                    None => (
                        package.unwrap_or("that it was made from").to_owned(),
                        "It has to be installed here; then this automation starts by itself",
                    ),
                };
                (
                    format!("no approved version of the package {package} is installed here"),
                    advice,
                )
            }
            _ => (
                "Automations hasn't looked at it yet".into(),
                "Look again in a moment",
            ),
        }
    }

    /// Whether the flow waits only for its approval: for the person's answer, or
    /// for a key after it.
    pub fn waits_for_approval(&self) -> bool {
        matches!(self.code.as_str(), WAITS_FOR_CARD | WAITS_FOR_KEY)
    }

    /// [`Self::words`] for a place that only the person reads.
    fn words_to_person(&self) -> (String, &'static str) {
        let (because, advice) = self.words();
        match self.code.as_str() {
            WAITS_FOR_CARD => (because, "You find the card under Approvals"),
            KEY_MISSING => (
                because,
                "Add the key, and then ask its Fonso to install a new version of it",
            ),
            DECLINED => (
                "you declined its approval".into(),
                "If you want it after all, ask its Fonso to install a new version of it",
            ),
            CARD_ENDED => (
                because,
                "If you still want it, ask its Fonso to install it again; then you get a new card",
            ),
            CANT_RUN_HERE => (
                because,
                "Once that is put right, Automations tries again by itself within an hour; or ask its Fonso to install a new version of it",
            ),
            SETTINGS_DONT_FIT => (
                because,
                "Once that is put right, Automations tries again by itself within an hour; or ask its Fonso to start it again with other settings",
            ),
            _ => (because, advice),
        }
    }

    /// The whole answer to "why doesn't it run?", for the Fonso as well as the
    /// person.
    pub fn sentence(&self) -> String {
        came_along_because(self.words())
    }

    /// The same answer, addressed to the person.
    pub fn sentence_to_person(&self) -> String {
        came_along_because(self.words_to_person())
    }
}

fn came_along_because((because, advice): (String, &str)) -> String {
    format!(
        "It came along when its Fonso moved here and doesn't run yet, because {because}. {advice}."
    )
}

/// What `agent_move_pending.last_check` holds for a flow.
#[derive(Default, Serialize, Deserialize)]
struct LastCheck {
    /// The [`Reason`] that the last look found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    module: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    module_id: Option<String>,
    /// The flow's agent was told what waits since this arrival, or isn't told any
    /// more (see [`crate::Runtime::tell_of_arrival`]). Every flow that still waits then
    /// carries this, so it is known until the last of them goes on.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    told: bool,
}

impl LastCheck {
    /// An earlier build wrote a plain sentence there, which says nothing that is
    /// of use now.
    fn read(text: Option<&str>) -> Self {
        text.and_then(|text| serde_json::from_str(text).ok())
            .unwrap_or_default()
    }

    fn write(&self, conn: &Connection, flow_id: &str) -> Result<()> {
        let text =
            serde_json::to_string(self).map_err(|error| CoreError::Invalid(error.to_string()))?;
        conn.execute(
            "UPDATE agent_move_pending SET last_check=?2 WHERE flow_id=?1",
            params![flow_id, text],
        )?;
        Ok(())
    }
}

/// Records the reason without forgetting whether the agent was already told.
pub(super) fn save_reason(conn: &Connection, flow_id: &str, reason: &Reason) -> Result<()> {
    let text: Option<String> = conn.query_row(
        "SELECT last_check FROM agent_move_pending WHERE flow_id=?1",
        [flow_id],
        |r| r.get(0),
    )?;
    LastCheck {
        code: Some(reason.code.clone()),
        detail: reason.detail.clone(),
        module: reason.module.clone(),
        module_id: reason.module_id.clone(),
        told: LastCheck::read(text.as_deref()).told,
    }
    .write(conn, flow_id)
}

/// What Basal can do for a waiting flow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Due {
    /// Something that decides about it changed: look at it now.
    Now,
    /// The last look didn't help. Try again after a pause.
    Later,
    /// It is somebody else's turn, or the agent's flows must not change now.
    Never,
}

/// A moved flow that doesn't run here yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    pub flow_id: String,
    pub agent: String,
    /// The id of the move that brought it. All flows that came together have the
    /// same one, and it never changes.
    pub arrival: String,
    pub version: u32,
    pub code_hash: [u8; 32],
    pub since_ms: i64,
    /// The flow's template or package, for an instance.
    pub package: Option<String>,
    /// Whether it is an instance of a template, not a copy that core keeps.
    from_template: bool,
    pub reason: Reason,
    pub due: Due,
    /// Its agent is moving or archived.
    pub held: bool,
    /// Whether the reason is what a finished look found, and nothing has asked
    /// for another look since.
    looked_at: bool,
    told: bool,
}

impl Waiting {
    /// Whether `code_hash` is known to be other code than the flow ran.
    pub(crate) fn differs(&self, code_hash: &[u8; 32]) -> bool {
        self.code_hash != UNKNOWN_HASH && self.code_hash != *code_hash
    }

    /// Whether the same move and version still allow the worker to look at it.
    pub(crate) fn still(&self, conn: &Connection) -> Result<bool> {
        Ok(conn.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM agent_move_pending
                   WHERE flow_id=?1 AND cut_id=?2 AND version=?3 AND code_hash=?4 AND NOT {})",
                super::copied_pending("restore")
            ),
            params![
                self.flow_id,
                self.arrival,
                self.version,
                self.code_hash.as_slice()
            ],
            |r| r.get(0),
        )?)
    }
}

/// What the install card of a flow says about its wait, if the card decides.
/// `None` also for a card that never reached the person, because Basal then
/// has to file it again. `renewed` says that the worker for expired cards already
/// does that (see `flow_card_renewal`). Two workers must not ask for one version.
fn card_reason(
    state: Option<&str>,
    disposition: Option<&str>,
    rejected: Option<&str>,
    filed: bool,
    renewed: bool,
) -> Option<&'static str> {
    match state? {
        "pending" if disposition == Some(WAITING_ON_KEYS) => Some(WAITS_FOR_KEY),
        "pending" if filed => Some(WAITS_FOR_CARD),
        "pending" | "expired" | "withdrawn" if renewed => Some(NOT_READY),
        "declined" if rejected.and_then(key_decline_reason).is_some() => Some(KEY_MISSING),
        "declined" | "rejected" => Some(DECLINED),
        "expired" => Some(CARD_ENDED),
        _ => None,
    }
}

/// The moved flows that still wait here, oldest first: all, or those in the JSON
/// array `flows`. A flow that somebody removed and an instance whose time is over
/// wait for nothing.
pub fn list(conn: &Connection, flows: Option<&str>, now_ms: i64) -> Result<Vec<Waiting>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT p.flow_id,p.agent_id,p.cut_id,p.version,p.code_hash,f.package,t.flow_id IS NOT NULL,
                p.last_check,p.checked_at IS NULL,p.retry_at IS NOT NULL,{},
                c.state,c.disposition,c.rejected_reason,COALESCE(c.sending=0 AND c.send_result='filed',0),
                EXISTS(SELECT 1 FROM install_cards n WHERE n.flow_id=p.flow_id AND n.version>p.version
                         AND n.state='pending' AND n.send_result='filed'),
                c.retry_at IS NOT NULL,p.since,
                COALESCE(c.state='refused' AND c.rejected_reason='backup_restored' AND c.provider IS NULL,0),
                 {} AS copied_pending,
                 EXISTS(SELECT 1 FROM catalog_installs i WHERE i.package=f.package
                    AND i.installed=1 AND i.revoked_at IS NULL AND i.awaiting_local_check=1) AS catalog_wait
         FROM agent_move_pending p JOIN flows f ON f.flow_id=p.flow_id
         LEFT JOIN template_instances t ON t.flow_id=p.flow_id
         LEFT JOIN install_cards c ON c.flow_id=p.flow_id AND c.version=p.version
         WHERE f.removed=0 AND (t.expires_at IS NULL OR t.expires_at>?2)
           AND (?1 IS NULL OR p.flow_id IN (SELECT value FROM json_each(?1)))
         ORDER BY p.since,p.flow_id",
        held("p.flow_id", "TRUE"),
        super::copied_pending("p.restore")
    ))?;
    let mut rows = stmt.query(params![flows, now_ms])?;
    let mut waiting = Vec::new();
    while let Some(r) = rows.next()? {
        let package: Option<String> = r.get(5)?;
        // Only a flow that the agent wrote has a card of its own. A newer version
        // that waits for its card would replace this one, so one card is enough.
        let card = if package.is_some() {
            None
        } else if r.get(18)? {
            // A restore ended this version's card. Only an explicit install
            // may submit it again, including where settings would approve it.
            Some(CARD_ENDED)
        } else if r.get(15)? {
            Some(WAITS_FOR_CARD)
        } else {
            card_reason(
                r.get::<_, Option<String>>(11)?.as_deref(),
                r.get::<_, Option<String>>(12)?.as_deref(),
                r.get::<_, Option<String>>(13)?.as_deref(),
                r.get(14)?,
                r.get(16)?,
            )
        };
        let last = LastCheck::read(r.get::<_, Option<String>>(7)?.as_deref());
        let found = last.code.map(|code| Reason {
            code,
            detail: last.detail,
            module: last.module,
            module_id: last.module_id,
        });
        let (fresh, checking, held): (bool, bool, bool) = (r.get(8)?, r.get(9)?, r.get(10)?);
        // A card says how things stand, also while the engine checks the flow.
        let looked_at = !held && (card.is_some() || (found.is_some() && !fresh && !checking));
        let reason = match card {
            Some(code) => Reason::new(code, None),
            // Somebody has begun to look at it, so "hasn't looked at it yet"
            // would be wrong.
            None => found
                .unwrap_or_else(|| Reason::new(if fresh { NOT_CHECKED } else { NOT_READY }, None)),
        };
        let copied: bool = r.get("copied_pending")?;
        // A later Catalog confirmation makes the arrival due again.
        let due =
            if copied || card.is_some() || held || checking || r.get::<_, bool>("catalog_wait")? {
                Due::Never
            } else if fresh {
                Due::Now
            } else if matches!(reason.code.as_str(), PACKAGE_MISSING | OTHER_CODE) {
                // Installing or approving a package makes its instances due again.
                Due::Never
            } else {
                Due::Later
            };
        waiting.push(Waiting {
            flow_id: r.get(0)?,
            agent: r.get(1)?,
            arrival: r.get(2)?,
            version: r.get(3)?,
            code_hash: crate::model::digest(r.get(4)?)?,
            since_ms: r.get(17)?,
            package,
            from_template: r.get(6)?,
            reason,
            due,
            held,
            looked_at,
            told: last.told,
        });
    }
    Ok(waiting)
}

/// Why each of `flows` (a JSON array, or all) that waits since a move does so.
pub fn reasons(
    conn: &Connection,
    flows: Option<&str>,
    now_ms: i64,
) -> Result<BTreeMap<String, Reason>> {
    Ok(list(conn, flows, now_ms)?
        .into_iter()
        .map(|waiting| (waiting.flow_id, waiting.reason))
        .collect())
}

/// [`reasons`] in words.
pub fn sentences(
    conn: &Connection,
    flows: Option<&str>,
    now_ms: i64,
) -> Result<BTreeMap<String, String>> {
    Ok(reasons(conn, flows, now_ms)?
        .into_iter()
        .map(|(flow_id, reason)| (flow_id, reason.sentence()))
        .collect())
}

/// Why `flow_id` is stopped by a move, if it is.
pub(crate) fn reason(conn: &Connection, flow_id: &str) -> Result<Option<Reason>> {
    let stopped: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND state='disabled' AND disabled_by=?2)",
        params![flow_id, MOVE_ACTOR],
        |r| r.get(0),
    )?;
    if !stopped {
        return Ok(None);
    }
    // No time is over before 0, so an instance that has ended is found too.
    Ok(list(conn, Some(&json!([flow_id]).to_string()), 0)?
        .pop()
        .map(|waiting| waiting.reason))
}

/// Whether this version of the flow came with a move and still waits.
pub fn came_along(conn: &Connection, flow_id: &str, version: u32) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_pending WHERE flow_id=?1 AND version=?2)",
        params![flow_id, version],
        |r| r.get(0),
    )?)
}

/// The flows that came with one move and still wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arrival {
    pub agent: String,
    /// See [`Waiting::arrival`].
    pub id: String,
    pub waiting: Vec<Waiting>,
}

impl Arrival {
    pub(crate) fn since_ms(&self) -> i64 {
        // They came in one transaction, so all have the same time.
        self.waiting
            .iter()
            .map(|flow| flow.since_ms)
            .max()
            .unwrap_or(0)
    }

    /// Whether a flow waits for something that can pass by itself within minutes.
    /// Right after a move, that is everything except what a card decides: modules
    /// are still starting, the Catalog is still installing its packages, and
    /// projects are still being registered.
    pub fn may_go_on_soon(&self) -> bool {
        self.waiting.iter().any(|flow| {
            !matches!(
                flow.reason.code.as_str(),
                WAITS_FOR_CARD | WAITS_FOR_KEY | KEY_MISSING | DECLINED | CARD_ENDED
            )
        })
    }
}

/// The arrivals that the agent hasn't been told about, each once every flow of it
/// that still waits has been looked at. A message belongs at this moment, because
/// each reason is known only then. An arrival of which nothing waits isn't here.
pub fn untold(conn: &Connection, now_ms: i64) -> Result<Vec<Arrival>> {
    let mut arrivals: Vec<Arrival> = Vec::new();
    for flow in list(conn, None, now_ms)? {
        match arrivals
            .iter_mut()
            .find(|arrival| arrival.agent == flow.agent && arrival.id == flow.arrival)
        {
            Some(arrival) => arrival.waiting.push(flow),
            None => arrivals.push(Arrival {
                agent: flow.agent.clone(),
                id: flow.arrival.clone(),
                waiting: vec![flow],
            }),
        }
    }
    arrivals.retain(|arrival| {
        arrival
            .waiting
            .iter()
            .all(|flow| flow.looked_at && !flow.told)
    });
    Ok(arrivals)
}

/// Marks every flow of `arrival`, also those that [`list`] leaves out, so that
/// [`untold`] never returns it again.
pub(crate) fn mark_told(conn: &Connection, arrival: &Arrival) -> Result<()> {
    let flows = conn
        .prepare(
            "SELECT flow_id,last_check FROM agent_move_pending WHERE agent_id=?1 AND cut_id=?2",
        )?
        .query_map([&arrival.agent, &arrival.id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (flow_id, text) in flows {
        mark_pending_told(conn, &flow_id, text.as_deref())?;
    }
    Ok(())
}

/// Suppresses an arrival notice without changing the last check's explanation.
pub(crate) fn mark_pending_told(
    conn: &Connection,
    flow_id: &str,
    text: Option<&str>,
) -> Result<()> {
    let mut last = LastCheck::read(text);
    if !last.told {
        last.told = true;
        last.write(conn, flow_id)?;
    }
    Ok(())
}

/// Whether this exact version came with a move, and no person was asked about it
/// here yet. An install then treats its bytes like new ones: it checks them
/// against this computer, and the approval settings may approve them. Returns
/// whether the operator had allowed the version to break the loop rule.
pub(crate) fn unasked(
    conn: &Connection,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
) -> Result<Option<bool>> {
    Ok(conn
        .query_row(
            "SELECT i.loop_override FROM agent_move_pending p
             JOIN installs i ON i.flow_id=p.flow_id AND i.version=p.version
             JOIN flows f ON f.flow_id=p.flow_id
             WHERE p.flow_id=?1 AND p.version=?2 AND p.code_hash=?3 AND i.code_hash=?3
               AND i.state='validated' AND i.revoked_at IS NULL AND f.package IS NULL
               AND NOT EXISTS(SELECT 1 FROM install_cards c WHERE c.flow_id=p.flow_id
                                AND c.version=p.version AND c.state NOT IN ('withdrawn','refused'))",
            params![flow_id, version, code_hash.as_slice()],
            |r| r.get(0),
        )
        .optional()?)
}

pub(super) fn lifetime_reason(refusal: Refusal) -> Reason {
    Reason::new(SETTINGS_DONT_FIT, refusal.message)
}

/// What a refused `flow.instantiate` says about an instance of `package`.
fn refused(package: &str, refusal: Refusal) -> Option<Reason> {
    let missing = || Reason::new(PACKAGE_MISSING, Some(package.to_owned()));
    Some(match refusal.code {
        // It was approved, ended or removed meanwhile.
        "not_waiting" => return None,
        "other_code" => Reason::new(OTHER_CODE, None),
        "restore_pending" => Reason::new(NOT_READY, refusal.message),
        "not_found"
        | "package_not_template"
        | "template_moved"
        | "version_not_approved"
        | "version_pending"
        | "version_revoked"
        | "secrets_require_flow_install"
        | "notice_grant_invalid" => missing(),
        "lifetime_too_long" => lifetime_reason(refusal),
        "param_unknown"
        | "param_missing"
        | "param_out_of_bounds"
        | "invalid_params"
        | "instance_id_conflict" => {
            // The list of everything that the template takes follows the problem.
            let list = format!(" {package} takes");
            let problem = refusal
                .message
                .as_deref()
                .map(|text| text.split(&list).next().unwrap_or(text).to_owned());
            Reason::new(SETTINGS_DONT_FIT, problem)
        }
        code => Reason::new(NOT_READY, Some(code.to_owned())),
    })
}

impl crate::Runtime {
    /// The moved flows that wait here (see [`list`]).
    pub fn waiting_after_move(&self) -> Result<Vec<Waiting>> {
        let now = self.config().clock.now_ms();
        self.store().read(|conn| list(conn, None, now))
    }

    /// The arrivals that their agents have yet to be told about (see [`untold`]).
    pub fn untold_arrivals(&self) -> Result<Vec<Arrival>> {
        let now = self.config().clock.now_ms();
        self.store().read(|conn| untold(conn, now))
    }

    /// Whether Basal may still ask for the approval of `moved`. The agent can
    /// have installed it, or a card can have been filed, since it was listed.
    pub fn still_to_ask(&self, moved: &Waiting) -> Result<bool> {
        let now = self.config().clock.now_ms();
        let flow = json!([moved.flow_id]).to_string();
        self.store().read(|conn| {
            Ok(moved.still(conn)?
                && list(conn, Some(&flow), now)?
                    .iter()
                    .any(|flow| flow.due != Due::Never))
        })
    }

    /// Notes that a look at `moved` begins. A change that makes the flow due
    /// again during the look clears the note, so it isn't lost. False if the
    /// engine has to check first whether the flow is approved by now.
    pub fn begin_look(&self, moved: &Waiting) -> Result<bool> {
        let now = self.config().clock.now_ms();
        self.store().write(|tx| {
            Ok(moved.still(tx)?
                && tx.execute(
                    "UPDATE agent_move_pending SET checked_at=?2 WHERE flow_id=?1 AND retry_at IS NULL",
                    params![moved.flow_id, now],
                )? == 1)
        })
    }

    /// Stores why `moved` still waits after a look.
    pub fn end_look(&self, moved: &Waiting, reason: &Reason) -> Result<()> {
        self.store().write(|tx| {
            if moved.still(tx)? {
                save_reason(tx, &moved.flow_id, reason)?;
            }
            Ok(())
        })
    }

    /// A look at `moved` ended without a result. Usually it doesn't wait any
    /// more, or a card decides. If neither is so, this stores that it waits:
    /// without a reason it would keep back the message about all the flows that
    /// came with it (see [`untold`]). Returns whether it stored that.
    pub fn end_look_without_result(&self, moved: &Waiting) -> Result<bool> {
        let now = self.config().clock.now_ms();
        let flow = json!([moved.flow_id]).to_string();
        let waits = self.store().read(|conn| {
            Ok(moved.still(conn)?
                && list(conn, Some(&flow), now)?
                    .iter()
                    .any(|flow| flow.due == Due::Later))
        })?;
        if waits {
            self.end_look(moved, &Reason::new(NOT_READY, None))?;
        }
        Ok(waits)
    }

    /// The stored script and manifest of the version that `moved` waits for.
    pub fn moved_code(&self, moved: &Waiting) -> Result<Option<(String, String)>> {
        self.store().read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT script,manifest FROM installs WHERE flow_id=?1 AND version=?2 AND code_hash=?3",
                    params![moved.flow_id, moved.version, moved.code_hash.as_slice()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?)
        })
    }

    /// Lets a moved instance go on with the version of its template that it ran,
    /// or else with the one that this computer uses for new instances, as
    /// `flow.instantiate` with the same settings would. It keeps its end, and
    /// times that passed during the move are owed under `missed`, unless it waited
    /// too long. Returns why it still waits, or `None` if it doesn't.
    pub fn resume_moved_instance(&self, moved: &Waiting) -> Result<Option<Reason>> {
        let Some(package) = &moved.package else {
            return Ok(None);
        };
        if !moved.from_template {
            // Core keeps this copy in place and says which version it runs.
            return Ok(Some(Reason::new(PACKAGE_MISSING, Some(package.clone()))));
        }
        let values: Option<String> = self.store().read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT params FROM template_instances WHERE flow_id=?1",
                    [&moved.flow_id],
                    |r| r.get(0),
                )
                .optional()?)
        })?;
        let Some(values) = values else {
            return Ok(None);
        };
        let values: Value = serde_json::from_str(&values).map_err(|error| {
            CoreError::Corrupt(format!("settings of {}: {error}", moved.flow_id))
        })?;
        let go_on = |version| match self.instantiate_moved(package, version, &values, moved) {
            Ok(()) => Ok(None),
            Err(TemplateError::Refused(refusal)) => Ok(refused(package, refusal)),
            Err(TemplateError::Store(error)) => Err(error),
        };
        match go_on(Some(moved.version))? {
            // Another version can't help with any other reason.
            Some(reason)
                if matches!(
                    reason.code.as_str(),
                    PACKAGE_MISSING | OTHER_CODE | SETTINGS_DONT_FIT
                ) =>
            {
                go_on(None)
            }
            other => Ok(other),
        }
    }
}
