//! What a person may do with a flow: pause, resume or uninstall it.
//!
//! `flow.enable` and `flow.uninstall` refuse by the rules here, and the apps'
//! `allowed_actions` list is made from the same rules and the same stored
//! facts, so a list can't offer what the operation would refuse.

use rusqlite::{Connection, OptionalExtension, Row};

use crate::install::{InstallError, is_operator};
use crate::restore_at_rest::{RESTORE_HOLD, RestoredCustomOrigin};
use crate::{Result, agent_move, persona_off, replacement_stop};

pub const PAUSE: &str = "pause";
pub const RESUME: &str = "resume";
pub const UNINSTALL: &str = "uninstall";
pub const RESTORE_SCHEDULE_UNREADABLE: &str = "This automation's saved schedule can't be read, so it stays off. Remove it and set it up again.";

/// How to display the replacement labels on a flow's visible stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacementPause {
    Unrelated,
    Ordinary,
    ComputerReplaced,
    ReturnedWithoutData,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerPause {
    Backup(RestoredCustomOrigin),
    ComputerReplaced,
}

impl OwnerPause {
    pub(crate) const ADVICE: &str = "Ask the person to press Resume under Automations";

    pub(crate) fn predicate(self) -> &'static str {
        match self {
            Self::Backup(RestoredCustomOrigin::OwnComputer) => "was brought back from a backup",
            Self::Backup(RestoredCustomOrigin::AnotherComputer) => {
                "was brought back from a backup made on another computer"
            }
            Self::ComputerReplaced => "paused because this computer was replaced",
        }
    }

    pub fn message(self) -> String {
        format!("This automation {}. {}.", self.predicate(), Self::ADVICE)
    }
}

/// Explain a restore or a confirmed replacement to the automation's owner.
pub fn owner_pause(
    conn: &Connection,
    flow_id: &str,
    actor: &str,
    replacement: ReplacementPause,
) -> Result<Option<OwnerPause>> {
    if replacement == ReplacementPause::ComputerReplaced {
        return Ok(Some(OwnerPause::ComputerReplaced));
    }
    if actor != RESTORE_HOLD {
        return Ok(None);
    }
    let origin = conn
        .prepare_cached("SELECT origin FROM restored_customs WHERE flow_id=?1")?
        .query_row([flow_id], |row| row.get(0))
        .optional()?
        .unwrap_or(RestoredCustomOrigin::OwnComputer);
    Ok(Some(OwnerPause::Backup(origin)))
}

/// The labels can arrive in copied data. Only a local stop record confirms a
/// replacement; the same labels without that fact mean an ordinary pause.
pub fn replacement_pause(
    conn: &Connection,
    flow_id: &str,
    actor: &str,
    reason: Option<&str>,
) -> Result<ReplacementPause> {
    let labels = (actor, reason);
    let returned = labels
        == (
            replacement_stop::RETURN_ACTOR,
            Some(replacement_stop::RETURN_REASON),
        );
    if !returned && labels != (replacement_stop::ACTOR, Some(replacement_stop::REASON)) {
        return Ok(ReplacementPause::Unrelated);
    }
    Ok(match replacement_stop::read(conn, flow_id)? {
        Some(stop) if stop.replacement => ReplacementPause::ComputerReplaced,
        Some(stop) if returned && stop.returned_without_data => {
            ReplacementPause::ReturnedWithoutData
        }
        _ => ReplacementPause::Ordinary,
    })
}

/// The stored facts that decide about a flow's actions.
pub struct FlowFacts {
    enabled: bool,
    approved: bool,
    pub(crate) removed: bool,
    removed_by: Option<String>,
    /// JSON evidence of the agent's retirement, while that still stands.
    retirement: Option<String>,
    disabled_by: Option<String>,
    is_copy: bool,
    is_instance: bool,
    /// The deadline of a dated template instance.
    expires_at: Option<i64>,
    persona_off: bool,
    /// The flow's agent is archived or lives on another computer.
    away: bool,
    residence_held: bool,
    catalog_waiting: bool,
    restore_home_unconfirmed: bool,
}

/// Why nobody, not even the operator, can enable a flow now.
pub(crate) enum EnableRefusal {
    PersonaOff,
    Uninstalled,
    AgentRetired(String),
}

impl EnableRefusal {
    pub(crate) fn install(self, flow_id: &str) -> InstallError {
        let flow_id = flow_id.to_owned();
        match self {
            Self::PersonaOff => InstallError::PersonaOff(flow_id),
            Self::Uninstalled => InstallError::FlowRemoved(flow_id),
            Self::AgentRetired(retirement) => InstallError::AgentRetired {
                flow_id,
                retirement,
            },
        }
    }
}

/// The columns [`FlowFacts::read`] takes, for a query whose `f` has the
/// columns of `flows`. They are part of that query, so reading many flows
/// takes no query per flow.
pub fn columns() -> String {
    let away = crate::agent_move::held("f.flow_id", "hold.kind<>'frozen'");
    let residence_held =
        crate::agent_move::held("f.flow_id", &crate::agent_move::residence::hold_sql("hold"));
    let catalog_ready = crate::standing::not_waiting_catalog("f.flow_id");
    let version_unapproved = crate::packages::FLOW_VERSION_UNAPPROVED;
    let home_unconfirmed = crate::restore_at_rest::home_wait::blocks_execution_sql("f.flow_id");
    format!(
        "f.state='enabled',f.approved_version IS NOT NULL AND NOT {version_unapproved},f.removed,f.removed_by,
         COALESCE(f.agent_retirement,CASE WHEN f.disabled_reason='agent_retired' THEN '{{}}' END),
         f.disabled_by,f.package IS NOT NULL,
         (SELECT i.expires_at FROM template_instances i WHERE i.flow_id=f.flow_id),
          {},{away},NOT ({catalog_ready}),{residence_held},{home_unconfirmed}",
        persona_off::instance_is_off_sql()
    )
}

impl FlowFacts {
    /// Reads [`columns`], the first of which is the row's column `first`.
    pub fn read(row: &Row<'_>, first: usize) -> rusqlite::Result<Self> {
        // The stored end is never NULL. Only a missing instance has no row;
        // an ongoing instance has a stored end but no deadline.
        let stored_end = row.get::<_, Option<i64>>(first + 7)?;
        Ok(Self {
            enabled: row.get(first)?,
            approved: row.get(first + 1)?,
            removed: row.get(first + 2)?,
            removed_by: row.get(first + 3)?,
            retirement: row.get(first + 4)?,
            disabled_by: row.get(first + 5)?,
            is_copy: row.get(first + 6)?,
            is_instance: stored_end.is_some(),
            expires_at: stored_end.and_then(crate::templates::instance_deadline),
            persona_off: row.get(first + 8)?,
            away: row.get(first + 9)?,
            catalog_waiting: row.get(first + 10)?,
            residence_held: row.get(first + 11)?,
            restore_home_unconfirmed: row.get(first + 12)?,
        })
    }

    pub(crate) fn load(conn: &Connection, flow_id: &str) -> Result<Option<Self>> {
        Ok(conn
            .query_row(
                &format!("SELECT {} FROM flows f WHERE f.flow_id=?1", columns()),
                [flow_id],
                |row| Self::read(row, 0),
            )
            .optional()?)
    }

    pub(crate) fn is_instance(&self) -> bool {
        self.is_instance
    }

    pub fn restore_home_unconfirmed(&self) -> bool {
        self.restore_home_unconfirmed
    }

    /// Only a live row still paused by restore needs to read the saved
    /// schedule. A flow with no schedule has nothing to check.
    pub fn restore_schedule_unreadable(&self, conn: &Connection, flow_id: &str) -> Result<bool> {
        if self.removed || self.enabled || self.disabled_by.as_deref() != Some(RESTORE_HOLD) {
            return Ok(false);
        }
        match crate::schedule::table::load(conn, flow_id)
            .and_then(|row| row.map(|row| row.compiled()).transpose())
        {
            Ok(_) => Ok(false),
            Err(crate::CoreError::Corrupt(_)) => Ok(true),
            Err(error) => Err(error),
        }
    }

    /// Prefrontal keeps this copy in place, so only it can remove the copy.
    pub(crate) fn managed_by_core(&self) -> bool {
        self.is_copy && !self.is_instance()
    }

    /// Core removal and owner-ended template instances don't count.
    pub(crate) fn removed_by_operator(&self) -> bool {
        self.removed && self.removed_by.as_deref().is_some_and(is_operator)
    }

    /// Refusals that only another event ends: a fresh approval after the
    /// operator's uninstall, or a new owner after a retirement. A copy that
    /// core removed and a template instance its owner ended keep their own
    /// enable switch, so they aren't refused here.
    pub(crate) fn standing_refusal(&self) -> Option<EnableRefusal> {
        if self.removed_by_operator() {
            return Some(EnableRefusal::Uninstalled);
        }
        self.retirement.clone().map(EnableRefusal::AgentRetired)
    }

    pub(crate) fn enable_refusal(&self) -> Option<EnableRefusal> {
        if self.persona_off {
            return Some(EnableRefusal::PersonaOff);
        }
        self.standing_refusal()
    }

    /// The actions an app may offer the operator at `now_ms`, for
    /// `allowed_actions`. Each one is accepted by its operation. The list
    /// leaves out what an operation accepts without any use for a person, such
    /// as enabling an ended copy, and a copy that moved here from another
    /// computer and still waits for approval. An agent frozen while it moves
    /// doesn't count, because that refusal ends by itself within the move.
    pub fn allowed(&self, now_ms: i64) -> Vec<&'static str> {
        let mut actions = Vec::new();
        if self.removed {
            return actions;
        }
        if self.away {
            if self.residence_held && !self.managed_by_core() {
                actions.push(UNINSTALL);
            }
            return actions;
        }
        let can_run = self.approved && self.expires_at.is_none_or(|at| at > now_ms);
        if can_run && self.enabled {
            actions.push(PAUSE);
        }
        if can_run
            && !self.enabled
            && !self.restore_home_unconfirmed
            && !self.catalog_waiting
            && self.disabled_by.as_deref() != Some(agent_move::MOVE_ACTOR)
            && self.enable_refusal().is_none()
        {
            actions.push(RESUME);
        }
        if !self.managed_by_core() {
            actions.push(UNINSTALL);
        }
        actions
    }
}
