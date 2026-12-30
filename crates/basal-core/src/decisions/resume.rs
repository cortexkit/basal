//! A template approval covers the code, not the person's decision to put back
//! a particular watch. Only a new request that matched a removal creates this
//! question. Neither a pause reason nor the template's name can create one.

use super::{
    Answered, CardState, DecisionAnswer, DecisionContext, DecisionRecord, Result, Runtime,
    context_json,
};
use crate::{agent_move, flow_actions::FlowFacts, serving_install, templates};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

/// Take the facts from the paused instance, never from the input to the tool
/// or the answer to a card. Repeat the read in the transaction applying a yes.
fn subject(conn: &Connection, flow: &str, now: i64) -> Result<Option<(u32, DecisionContext)>> {
    let row = conn
        .query_row(
            "SELECT f.owner, f.package, f.disabled_at, t.incarnation, t.params, t.expires_at
         FROM flows f JOIN template_instances t USING(flow_id)
         WHERE f.flow_id=?1 AND f.state='disabled' AND f.removed=0
           AND f.disabled_by GLOB 'operator:*' AND f.disabled_reason=?2
           AND f.disabled_by NOT IN ('operator:restore','operator:replacement','operator:residence_return')
           AND f.owner IS NOT NULL AND f.package IS NOT NULL AND f.disabled_at IS NOT NULL
           AND t.current_version=f.approved_version AND t.expiry_notified=0 AND t.expires_at>?3
           AND NOT EXISTS (SELECT 1 FROM retired_agent_confirmations r WHERE r.agent_id=f.owner)",
            params![flow, templates::operator_stop::REASON, now],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((agent_id, template, disabled_at_ms, incarnation, values, end)) = row else {
        return Ok(None);
    };
    if agent_move::flow_held(conn, flow)?
        || !FlowFacts::load(conn, flow)?.is_some_and(|facts| facts.enable_refusal().is_none())
    {
        return Ok(None);
    }
    let Some(install) = serving_install::current(conn, flow)? else {
        return Ok(None);
    };
    if install.revoked || install.held || install.catalog_install.is_some() {
        return Ok(None);
    }
    let Some(params) = serde_json::from_str::<serde_json::Value>(&values)
        .ok()
        .filter(|v| v.is_object())
    else {
        return Ok(None);
    };
    if templates::instance_id(&template, &agent_id, &params) != flow {
        return Ok(None);
    }
    Ok(Some((
        install.version,
        DecisionContext::ResumeRemoved {
            disabled_at_ms,
            agent_id,
            template,
            incarnation: crate::model::to_u64(incarnation, "template incarnation")?,
            params,
            expires_at: templates::instance_deadline(end),
            code_hash: crate::ids::hex(&install.code_hash),
        },
    )))
}

pub(super) fn stands(conn: &Connection, card: &DecisionRecord, now: i64) -> Result<bool> {
    let Some((version, current)) = subject(conn, &card.flow_id, now)? else {
        return Ok(false);
    };
    Ok(card.version == version && card.context()? == current)
}

/// If the reply from Approvals is lost, the card has no provider id. In that
/// case only the key for this exact question can identify the answer. A flow
/// id by itself is not enough: a later request can have the same settings.
pub(super) fn identifies(card: &DecisionRecord, answer: &DecisionAnswer) -> bool {
    let known_id = card.elicitation_id.as_deref();
    let echoed_key = answer.dedup_key.as_deref();
    (known_id.is_some() || echoed_key.is_some())
        && known_id.is_none_or(|id| id == answer.elicitation_id)
        && echoed_key.is_none_or(|key| key == card.dedup_key)
}

impl Runtime {
    /// Like a manual Resume, approval queues any setup run in the same
    /// transaction, before the schedule can run. Only notify after commit.
    pub(super) fn answer_resume(
        &self,
        path: &basal_host::DecisionPath,
        answer: &DecisionAnswer,
        now: i64,
    ) -> Result<Answered> {
        let (answered, creation) = self.store().write(|tx| {
            let (answered, _) = super::answer_on(tx, path, answer, now)?;
            let creation = if answered == Answered::Now(CardState::Applied)
                && !crate::install::is_disabled(tx, &answer.flow_id)?
            {
                self.start_owed_creation(tx, &answer.flow_id, now)?
            } else {
                None
            };
            Ok((answered, creation))
        })?;
        self.creation_committed(creation.as_ref())?;
        self.shared.signal.bump();
        Ok(answered)
    }
}

fn open_question(conn: &Connection, flow: &str) -> Result<Option<DecisionRecord>> {
    super::first(
        conn,
        "WHERE kind='reenable' AND flow_id=?1 AND state='open' ORDER BY instance DESC",
        [flow],
    )
}

pub(crate) fn awaiting_resume(conn: &Connection, flow: &str) -> Result<bool> {
    Ok(open_question(conn, flow)?
        .is_some_and(|card| matches!(card.context(), Ok(DecisionContext::ResumeRemoved { .. }))))
}

/// The request is part of the same commit as the pause. A retry of the same
/// instance must not ask again after a decline. If the end date or version
/// changes while the question is open, only the new question can resume it.
pub(crate) fn request(tx: &Transaction<'_>, flow: &str, now: i64, new_request: bool) -> Result<()> {
    let open = open_question(tx, flow)?;
    let mut replace = false;
    if let Some(card) = open {
        if matches!(card.context(), Ok(DecisionContext::ResumeRemoved { .. })) {
            if stands(tx, &card, now)? {
                return Ok(());
            }
            super::withdraw(tx, &card, now)?;
            replace = true;
        } else if new_request {
            super::close_stale_reenable(tx, flow, now)?;
        }
    }
    if !new_request && !replace {
        return Ok(());
    }
    if crate::restore_at_rest::home_wait::blocks_execution(tx, flow)? {
        return Ok(());
    }
    let Some((version, context)) = subject(tx, flow, now)? else {
        return Ok(());
    };
    // A restore can put the counter back. A random key prevents a late
    // reply from naming a later request with the same instance number.
    let key = format!(
        "flow_decision:resume:{}",
        crate::cards::random_identifier()?
    );
    tx.execute(
        "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at)
         SELECT ?1,'reenable',?2,?3,COALESCE(MAX(instance),0)+1,?4,'open',?5
         FROM decision_cards WHERE kind='reenable' AND flow_id=?2",
        params![key, flow, version, context_json(&context).to_string(), now],
    )?;
    Ok(())
}
