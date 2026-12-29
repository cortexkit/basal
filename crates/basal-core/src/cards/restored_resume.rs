use super::{
    AnswerPhase, InstallAnswer, InstallChoice, InstallKind, Runtime, equal_binding, finish_attempt,
    matched_card, matched_open_attempt, older_resume_answer, secret_install_wait,
};
use crate::install::ApprovalProvenance;
use crate::restore_at_rest::{
    RestoredResumeTarget,
    customs::{self, resume},
    undo::ended_attempts,
};
use crate::{CoreError, Result};
use rusqlite::params;

impl Runtime {
    pub(super) fn answer_restored_resume(
        &self,
        provider: &str,
        answer: &InstallAnswer,
        phase: AnswerPhase<'_>,
        observed: &RestoredResumeTarget,
    ) -> Result<bool> {
        let now = self.config().clock.now_ms();
        let (changed, approved) = self.store().write(|tx| {
            let (ended, queued) = ended_attempts::answer(tx, provider, answer, phase, now)?;
            if ended {
                return Ok((queued, false));
            }
            let Some(card) = matched_card(tx, provider, answer)? else {
                return Ok((false, false));
            };
            let Some(current) = resume::linked_target(tx, &card)? else {
                return Ok((false, false));
            };
            if !observed.same_attempt(&current) {
                return Ok((false, false));
            }
            if super::retire_denied_card(tx, &card, now)? {
                ended_attempts::answer(tx, provider, answer, phase, now)?;
                return Ok((true, false));
            }
            if !phase.applies_to(&card) {
                return Ok((false, false));
            }
            let Some((binding, require_presence)) =
                matched_open_attempt(tx, provider, answer, &card)?
            else {
                return Ok((false, false));
            };
            let finish =
                |state, error| finish_attempt(tx, InstallKind::Flow, &card, state, error, now);
            if !equal_binding(&binding, &card, answer)? {
                if older_resume_answer(tx, &card, answer)? {
                    return Ok((false, false));
                }
                finish("refused", Some("binding_mismatch"))?;
                return Ok((true, false));
            }
            let before_poll = match phase {
                AnswerPhase::Person => observed,
                AnswerPhase::Keys {
                    restored: Some(poll),
                    ..
                } => poll.target,
                AnswerPhase::Keys { restored: None, .. } => return Ok((false, false)),
            };
            if &current != before_poll || !resume::may_settle(tx, &current)? {
                customs::displace_attempt(tx, &card.flow_id, now)?;
                ended_attempts::answer(tx, provider, answer, phase, now)?;
                return Ok((true, false));
            }
            if answer.choice != InstallChoice::Approved {
                let state = if answer.choice == InstallChoice::Declined {
                    "declined"
                } else {
                    "expired"
                };
                finish(state, None)?;
                return Ok((true, false));
            }
            if require_presence && !answer.presence_verified {
                finish("refused", None)?;
                return Ok((true, false));
            }
            let Some(keys) = secret_install_wait::restored_expected(tx, &current, &card)? else {
                finish("refused", None)?;
                return Ok((true, false));
            };
            if let AnswerPhase::Keys {
                restored: Some(poll),
                reason,
                ..
            } = phase
            {
                if keys.required.is_empty()
                    || Some(&keys) != poll.expected
                    || reason == Some(secret_install_wait::UNSUPPORTED)
                {
                    finish("refused", None)?;
                    return Ok((true, false));
                }
                if let Some(reason) = reason {
                    secret_install_wait::set_reason(tx, InstallKind::Flow, &card, reason)?;
                    finish("declined", None)?;
                    return Ok((true, false));
                }
            } else if !keys.required.is_empty() {
                if !secret_install_wait::enqueue(
                    tx,
                    InstallKind::Flow,
                    &card,
                    provider,
                    answer,
                    now,
                )? {
                    return Err(CoreError::Corrupt(
                        "tracked Resume keys could not be queued".into(),
                    ));
                }
                return Ok((true, false));
            }
            let provenance = if matches!(phase, AnswerPhase::Keys { .. }) {
                ApprovalProvenance::CardAfterKeys
            } else {
                ApprovalProvenance::Card
            };
            resume::settle(
                tx,
                &current,
                (&answer.elicitation_id, provenance),
                now,
                &self.config().schedule,
            )?;
            tx.execute(
                "UPDATE install_cards SET state='approved',decided_by='basal',decided_at=?2,
                sending=0,send_result='filed',request_id=?3 WHERE card_id=?1",
                params![card.card_id, now, answer.elicitation_id],
            )?;
            Ok((true, true))
        })?;
        self.finish_install_answer(InstallKind::Flow, observed.flow_id(), changed, approved)?;
        Ok(true)
    }
}
