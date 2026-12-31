use basal_host::consent::InstallKind;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::RestoredCustomOrigin;
use crate::cards::{self, CardRecord, Filing};
use crate::flow_actions::FlowFacts;
use crate::install::{
    self, ApprovalProvenance, InstallError, InstallRequest, Installed, Validation,
};
use crate::{CoreError, Manifest, Result, Runtime, agent_move, agent_retirement, replacement_stop};

type ResumeResult<T> = std::result::Result<T, InstallError>;

/// Exact saved version and pause observed by one operator press. The caller
/// cannot change the version, provenance, source bytes or pause it covers.
#[derive(Debug, PartialEq, Eq)]
pub struct RestoredResumeTarget {
    flow_id: String,
    version: u32,
    hash: [u8; 32],
    owner: Option<String>,
    move_owner: Option<String>,
    request: InstallRequest,
    pause: (Option<String>, Option<String>, Option<i64>),
    replacement: Option<replacement_stop::Stop>,
    install_id: Option<String>,
    linked_id: Option<String>,
    revision: i64,
    origin: RestoredCustomOrigin,
}

impl RestoredResumeTarget {
    pub fn flow_id(&self) -> &str {
        &self.flow_id
    }

    pub fn version(&self) -> u32 {
        self.version
    }

    pub fn request(&self) -> &InstallRequest {
        &self.request
    }

    pub fn origin(&self) -> RestoredCustomOrigin {
        self.origin
    }

    pub(crate) fn same_attempt(&self, other: &Self) -> bool {
        self.flow_id == other.flow_id
            && self.version == other.version
            && self.linked_id.is_some()
            && self.linked_id == other.linked_id
    }
}

/// Current install validation for precisely this observed target.
pub struct ValidatedRestoredResume<'a> {
    target: &'a RestoredResumeTarget,
    manifest: Manifest,
    validation: Validation,
}

impl ValidatedRestoredResume<'_> {
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn installed(&self) -> Installed {
        Installed {
            flow_id: self.target.flow_id.clone(),
            version: self.target.version,
            code_hash: self.target.hash,
            warnings: self.validation.warnings.clone(),
            new: false,
        }
    }

    pub(crate) fn target(&self) -> &RestoredResumeTarget {
        self.target
    }
}

impl Runtime {
    /// Read the pin, not the greatest version. The handler admits the operator;
    /// this read refuses a removed or revoked flow, an agent hold or retirement,
    /// or a flow still waiting for its owner's restored home to be confirmed.
    pub fn restored_resume_target(&self, flow: &str) -> ResumeResult<Option<RestoredResumeTarget>> {
        self.store().read(|conn| {
            Ok((|| {
                let target = load(conn, flow)?;
                if let Some(target) = &target {
                    check(conn, target)?;
                }
                Ok(target)
            })())
        })?
    }

    pub fn validate_restored_resume<'a>(
        &self,
        target: &'a RestoredResumeTarget,
    ) -> ResumeResult<ValidatedRestoredResume<'a>> {
        let request = &target.request;
        let cap = basal_proto::MAX_SCRIPT_BYTES;
        if request.script.len() > cap {
            return Err(InstallError::ScriptTooLarge {
                bytes: request.script.len(),
                cap,
            });
        }
        let manifest = Manifest::parse_stored(&request.manifest).map_err(InstallError::Manifest)?;
        if manifest.id != target.flow_id
            || manifest.version != target.version
            || crate::ids::code_hash(&request.script, &request.manifest) != target.hash
        {
            return Err(InstallError::HashMismatch {
                flow_id: target.flow_id.clone(),
                version: target.version,
            });
        }
        let validation = crate::install::validate_with_policies(
            &manifest,
            &request.author,
            self.catalog(),
            &self.config().shell_denylist,
            request.loop_override,
        )?;
        Ok(ValidatedRestoredResume {
            target,
            manifest,
            validation,
        })
    }

    /// A preparation that lost its revision may report current state, but
    /// cannot reserve or send on behalf of a different press.
    pub fn restored_resume_preflight(&self, target: &RestoredResumeTarget) -> ResumeResult<Filing> {
        self.store().read(|conn| Ok(preflight(conn, target)))?
    }
}

pub(crate) fn preflight(conn: &Connection, target: &RestoredResumeTarget) -> ResumeResult<Filing> {
    if load(conn, &target.flow_id)?.as_ref() != Some(target) {
        return Ok(Filing::Idle);
    }
    check(conn, target)?;
    cards::restored_resume_filing(conn, &target.flow_id, target.version)
}

pub(crate) fn may_send(conn: &Connection, flow: &str, version: u32) -> Result<bool> {
    let Some(target) = load(conn, flow)?.filter(|target| target.version == version) else {
        return Ok(false);
    };
    match check(conn, &target) {
        Ok(()) => Ok(true),
        Err(InstallError::Store(CoreError::AgentHeld(_) | CoreError::RestoreHomePending)) => {
            Ok(false)
        }
        Err(InstallError::Store(error)) => Err(error),
        Err(_) => Ok(false),
    }
}

pub(crate) fn linked_target(
    conn: &Connection,
    card: &CardRecord,
) -> Result<Option<RestoredResumeTarget>> {
    if let Some(id) = &card.install_id
        && super::is_linked(conn, &card.flow_id, card.version, id)?
    {
        return load(conn, &card.flow_id);
    }
    Ok(None)
}

/// A separate stop cannot be lifted by an answer. Reservation already cleared
/// the old replacement stop, and a new one must win over the card.
pub(crate) fn may_settle(conn: &Connection, target: &RestoredResumeTarget) -> Result<bool> {
    if target.replacement.is_some()
        || crate::ids::code_hash(&target.request.script, &target.request.manifest) != target.hash
    {
        return Ok(false);
    }
    match check(conn, target) {
        Ok(()) => Ok(true),
        Err(InstallError::Store(CoreError::AgentHeld(_) | CoreError::RestoreHomePending)) => {
            Ok(false)
        }
        Err(InstallError::Store(error)) => Err(error),
        Err(_) => Ok(false),
    }
}

/// Commits the approval against a linked target rechecked under this writer.
/// Ordinary approval refuses the saved version while its wait exists. Delete
/// that wait here so a failed approval rolls back the deletion as well.
pub(crate) fn settle(
    tx: &Transaction<'_>,
    target: &RestoredResumeTarget,
    provenance: (&str, ApprovalProvenance<'_>),
    now: i64,
    schedule: &crate::schedule::SchedulerConfig,
) -> Result<()> {
    let flow = &target.flow_id;
    let deleted = tx.execute(
        "DELETE FROM restored_customs WHERE flow_id=?1 AND version=?2 AND install_id=?3 AND revision=?4",
        params![flow, target.version, target.linked_id, target.revision],
    )?;
    if deleted != 1 {
        return Err(CoreError::Corrupt(
            "restored approval lost its linked wait".into(),
        ));
    }
    let start = super::super::event_floor::advance(tx, flow, now)?;
    install::approve_resuming(
        tx,
        (flow, target.version, &target.hash),
        provenance,
        now,
        start,
        schedule,
    )
    .map_err(|error| match error {
        InstallError::Store(error) => error,
        other => CoreError::Corrupt(other.to_string()),
    })?;
    Ok(())
}

/// Called only after the writer has re-read the exact target and found that
/// nobody can have seen an open request. Returning an error rolls this back
/// with the reservation, including rotation of any interrupted identity.
pub(crate) fn prepare_in_tx(
    tx: &Transaction<'_>,
    validated: &ValidatedRestoredResume<'_>,
    now: i64,
) -> Result<()> {
    let target = validated.target;
    let flow = &target.flow_id;
    let version = target.version;
    tx.execute(
        "UPDATE installs SET state='validated',approval_ref=NULL,approved_at=NULL,
                approval_kind=NULL,approval_rule=NULL,install_check_error=NULL,install_id=NULL
         WHERE flow_id=?1 AND version=?2",
        params![flow, version],
    )?;
    if let Some(id) = &target.linked_id {
        // A crash before storing the request may still have prepared grants.
        // Never prepare for that identity again.
        let card = cards::card_for(tx, InstallKind::Flow, flow, version)?
            .filter(|card| card.install_id.as_ref() == Some(id))
            .ok_or_else(|| CoreError::Corrupt("interrupted Resume has no install card".into()))?;
        cards::finish_attempt(tx, InstallKind::Flow, &card, "withdrawn", None, now)?;
    }
    tx.execute(
        "DELETE FROM install_tool_policies WHERE flow_id=?1 AND version=?2",
        params![flow, version],
    )?;
    crate::classify_cost::record_install(tx, flow, version, &validated.validation.tool_policies)?;
    replacement_stop::clear(tx, flow)?;
    tx.execute(
        "UPDATE flows SET disabled_by='operator:operator',disabled_reason='paused'
         WHERE flow_id=?1 AND disabled_by IN (?2,?3)",
        params![
            flow,
            replacement_stop::ACTOR,
            replacement_stop::RETURN_ACTOR
        ],
    )?;
    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    agent_move::restored_use::mark_owners_in_tx(
        tx,
        target.move_owner.as_deref(),
        Some(&target.request.author),
    )
}

fn load(conn: &Connection, flow: &str) -> Result<Option<RestoredResumeTarget>> {
    let target = conn
        .query_row(
            "SELECT w.version,w.code_hash,f.owner,i.script,i.manifest,i.author,i.loop_override,
                f.disabled_by,f.disabled_reason,f.disabled_at,i.install_id,w.install_id,w.revision,
                (SELECT agent_id FROM agent_move_flow_agents WHERE flow_id=f.flow_id),w.origin
         FROM restored_customs w JOIN installs i USING(flow_id,version) JOIN flows f USING(flow_id)
         WHERE w.flow_id=?1",
            [flow],
            |r| {
                Ok((
                    r.get::<_, Vec<u8>>(1)?,
                    RestoredResumeTarget {
                        flow_id: flow.into(),
                        version: r.get(0)?,
                        hash: [0; 32],
                        owner: r.get(2)?,
                        move_owner: r.get(13)?,
                        request: InstallRequest {
                            script: r.get(3)?,
                            manifest: r.get(4)?,
                            author: r.get(5)?,
                            loop_override: r.get(6)?,
                        },
                        pause: (r.get(7)?, r.get(8)?, r.get(9)?),
                        replacement: None,
                        install_id: r.get(10)?,
                        linked_id: r.get(11)?,
                        revision: r.get(12)?,
                        origin: r.get(14)?,
                    },
                ))
            },
        )
        .optional()?;
    let Some((hash, mut target)) = target else {
        return Ok(None);
    };
    target.hash = crate::model::digest(hash)?;
    target.replacement = replacement_stop::read(conn, flow)?;
    Ok(Some(target))
}

fn check(conn: &Connection, target: &RestoredResumeTarget) -> ResumeResult<()> {
    let flow = &target.flow_id;
    agent_move::refuse_held_flow(conn, flow)?;
    let facts =
        FlowFacts::load(conn, flow)?.ok_or_else(|| InstallError::NoSuchFlow(flow.clone()))?;
    if facts.restore_schedule_unreadable(conn, flow)? {
        return Err(InstallError::RestoreScheduleUnreadable);
    }
    if let Some(refusal) = facts.enable_refusal() {
        return Err(refusal.install(flow));
    }
    if facts.removed {
        return Err(InstallError::FlowRemoved(flow.clone()));
    }
    let (usable, revoked, hash): (bool, bool, Vec<u8>) = conn.query_row(
        "SELECT f.package IS NULL AND f.approved_version IS NULL AND f.state='disabled'
                AND i.state IN ('approved','validated')
                AND NOT EXISTS(SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
                AND NOT EXISTS(SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id),
                i.revoked_at IS NOT NULL OR EXISTS(SELECT 1 FROM revoked_install_ids r WHERE r.install_id=i.install_id),
                i.code_hash
         FROM installs i JOIN flows f USING(flow_id) WHERE i.flow_id=?1 AND i.version=?2",
        params![flow, target.version],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if revoked
        || match &target.install_id {
            Some(id) => super::super::undo::denial::is_denied(conn, id, target.version)?,
            None => false,
        }
    {
        return Err(InstallError::Revoked {
            flow_id: flow.clone(),
            version: target.version,
        });
    }
    if !usable || target.linked_id.is_some() && target.linked_id != target.install_id {
        return Err(InstallError::RestoredApprovalRequired(target.origin));
    }
    if hash.as_slice() != target.hash {
        return Err(InstallError::HashMismatch {
            flow_id: flow.clone(),
            version: target.version,
        });
    }
    if target.pause.0.as_deref() == Some(agent_move::MOVE_ACTOR)
        || agent_move::waiting::came_along(conn, flow, target.version)?
    {
        return Err(InstallError::WaitsAfterMove {
            flow_id: flow.clone(),
            reason: "The automation is still waiting for its move to finish.".into(),
        });
    }
    let author = &target.request.author;
    agent_move::refuse_held(conn, author)?;
    super::super::home_wait::refuse_flow_install(conn, flow, author)?;
    agent_retirement::check_author(conn, flow, author)?;
    if let Some(owner) = &target.move_owner
        && owner != author
    {
        agent_retirement::check_author(conn, flow, owner)?;
    }
    Ok(())
}
