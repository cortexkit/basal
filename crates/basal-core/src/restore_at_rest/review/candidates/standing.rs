//! Approval and ownership facts for the pinned flow in the caller's snapshot.

use rusqlite::{Transaction, params};

use crate::{CoreError, Result, ids, persona_off, standing as serving};

use super::decode_field;

pub enum Owner {
    Agent(String),
    Ownerless,
    Indeterminate,
}

impl Owner {
    fn agent(&self) -> Option<&str> {
        match self {
            Self::Agent(agent) => Some(agent),
            Self::Ownerless | Self::Indeterminate => None,
        }
    }
}

pub(crate) struct Approval {
    pub(crate) source: serving::Source,
    pub(crate) version: u32,
    pub(crate) hash: [u8; 32],
    pub(crate) payload_hash: [u8; 32],
}

pub(crate) struct PackageApproval {
    pub(crate) hash: [u8; 32],
    pub(crate) install_id: Option<String>,
    pub(crate) revoked: bool,
}

pub(crate) struct Facts {
    pub(crate) current: Option<serving::CurrentRow>,
    pub(crate) approval: Option<Approval>,
    pub(crate) package_approval: Option<PackageApproval>,
    // Missing row and a present row with NULL current_version mean different things.
    pub(crate) template_version: Option<Option<u32>>,
    pub(crate) owner: Owner,
    pub(crate) move_hold: bool,
    pub(crate) pending_move: bool,
    pub(crate) flow_retired: bool,
    pub(crate) owner_retired: bool,
    pub(crate) unresolved_grant_loss: bool,
    pub(crate) persona_off: bool,
}

impl Facts {
    pub(super) fn allows(&self, approved_version: Option<u32>, registered_package: bool) -> bool {
        let (Some(current), Some(approval)) = (&self.current, &self.approval) else {
            return false;
        };
        Some(current.version) == approved_version
            && current.version == approval.version
            && current.source == approval.source
            && current.hash == approval.hash
            && approval.hash == approval.payload_hash
            && !current.held
            && !current.revoked
            && current.install.is_some()
            && (!registered_package
                || self.package_approval.as_ref().is_some_and(|package| {
                    package.hash == approval.hash
                        && package.install_id.is_some()
                        && !package.revoked
                }))
            && self
                .template_version
                .is_none_or(|version| version.is_some() && version == approved_version)
            && !matches!(self.owner, Owner::Indeterminate)
            && !self.move_hold
            && !self.pending_move
            && !self.flow_retired
            && !self.owner_retired
            && !self.unresolved_grant_loss
            && !self.persona_off
    }
}

pub(super) fn read(
    tx: &Transaction<'_>,
    flow_id: &str,
    package: Option<&str>,
    approved_version: Option<u32>,
    unreadable_manifest: bool,
) -> Result<(Facts, Option<String>)> {
    let (current, payload) = if unreadable_manifest {
        (None, None)
    } else {
        (
            serving::current_for_restore_review(tx, flow_id)
                .map_err(|error| redact(error, "invalid restore candidate current approval"))?,
            serving::approval_for_restore_review(tx, flow_id)
                .map_err(|error| redact(error, "invalid restore candidate approved payload"))?,
        )
    };
    let (approval, manifest) = payload.map_or((None, None), |(source, approval)| {
        let facts = Approval {
            source,
            version: approval.version,
            hash: approval.code_hash,
            payload_hash: ids::code_hash(&approval.script, &approval.manifest),
        };
        (Some(facts), Some(approval.manifest))
    });
    let package_approval = match package.zip(approved_version) {
        Some((package, version)) => read_package_approval(tx, package, version)?,
        None => None,
    };
    let template_version = read_template_version(tx, flow_id)?;
    let owner = read_owner(tx, flow_id)?;
    let persona_off = persona_off::instance_is_off(tx, flow_id)
        .map_err(|error| redact(error, "invalid restore candidate persona switch"))?;

    let mut statement = tx.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM agent_move_holds WHERE agent_id=?2),
                EXISTS (SELECT 1 FROM agent_move_pending WHERE flow_id=?1),
                agent_retirement IS NOT NULL,
                EXISTS (SELECT 1 FROM retired_agent_confirmations WHERE agent_id=?2),
                EXISTS (SELECT 1 FROM flow_grant_losses
                        WHERE flow_id=?1 AND state NOT IN ('restored','cleared'))
         FROM flows WHERE flow_id=?1",
    )?;
    let mut query = statement.query(params![flow_id, owner.agent()])?;
    let row = query
        .next()?
        .ok_or_else(|| CoreError::Corrupt("missing restore candidate flow".into()))?;
    let flag = |index| decode_field(row, index, "invalid restore candidate restrictions");
    let facts = Facts {
        current,
        approval,
        package_approval,
        template_version,
        owner,
        move_hold: flag(0)?,
        pending_move: flag(1)?,
        flow_retired: flag(2)?,
        owner_retired: flag(3)?,
        unresolved_grant_loss: flag(4)?,
        persona_off,
    };
    Ok((facts, manifest))
}

fn read_package_approval(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
) -> Result<Option<PackageApproval>> {
    let mut statement = tx.prepare_cached(
        "SELECT a.code_hash, a.install_id,
                EXISTS (SELECT 1 FROM revoked_install_ids r WHERE r.install_id=a.install_id)
         FROM package_approvals a WHERE a.package=?1 AND a.version=?2",
    )?;
    let mut query = statement.query(params![package, version])?;
    let Some(row) = query.next()? else {
        return Ok(None);
    };
    const INVALID: &str = "invalid restore candidate package approval";
    let hash: Vec<u8> = decode_field(row, 0, INVALID)?;
    Ok(Some(PackageApproval {
        hash: hash
            .try_into()
            .map_err(|_| CoreError::Corrupt(INVALID.into()))?,
        install_id: decode_field(row, 1, INVALID)?,
        revoked: decode_field(row, 2, INVALID)?,
    }))
}

fn read_template_version(tx: &Transaction<'_>, flow_id: &str) -> Result<Option<Option<u32>>> {
    let mut statement =
        tx.prepare_cached("SELECT current_version FROM template_instances WHERE flow_id=?1")?;
    let mut query = statement.query([flow_id])?;
    let Some(row) = query.next()? else {
        return Ok(None);
    };
    const INVALID: &str = "invalid restore candidate template version";
    let version = decode_field(row, 0, INVALID)?;
    if version == Some(0) {
        return Err(CoreError::Corrupt(INVALID.into()));
    }
    Ok(Some(version))
}

fn read_owner(tx: &Transaction<'_>, flow_id: &str) -> Result<Owner> {
    let mut statement = tx.prepare_cached(
        "SELECT (SELECT agent_id FROM agent_move_flow_agents WHERE flow_id=?1),
                EXISTS (SELECT 1 FROM installs WHERE flow_id=?1)",
    )?;
    let mut query = statement.query([flow_id])?;
    let row = query
        .next()?
        .ok_or_else(|| CoreError::Corrupt("missing restore candidate owner facts".into()))?;
    const INVALID: &str = "invalid restore candidate owner";
    let agent: Option<String> = decode_field(row, 0, INVALID)?;
    Ok(match agent {
        Some(agent) if !agent.is_empty() => Owner::Agent(agent),
        None if !decode_field::<bool>(row, 1, INVALID)? => Owner::Ownerless,
        _ => Owner::Indeterminate,
    })
}

fn redact(error: CoreError, message: &'static str) -> CoreError {
    match error {
        CoreError::Corrupt(_) => CoreError::Corrupt(message.into()),
        CoreError::StoreFault { kind, .. } => CoreError::StoreFault {
            kind,
            detail: message.into(),
        },
        CoreError::Cut => CoreError::Cut,
        error if error.is_storage() => CoreError::Store(message.into()),
        other => other,
    }
}
