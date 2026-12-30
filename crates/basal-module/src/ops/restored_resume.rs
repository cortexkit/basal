use basal_core::card_render::{self, AgentNames};
use basal_core::cards::{Filing, FilingOrigin};
use basal_core::restore_at_rest::RestoredCustomOrigin;
use basal_host::consent::InstallKind;
use serde_json::json;

use crate::dryrun::{DryRunRequest, DryTrigger, Mode};

use super::{InstallFiler, Module, OpError, OpResult, consent_refusal};
use crate::caller::Caller;
use crate::flow_causes::{self, Fact, Stage};

pub(super) mod read;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ResumeReply {
    Enabled,
    Disabled,
    Card(String),
    DeliveryUnknown,
    Keys,
}

impl ResumeReply {
    pub(super) fn into_op_result(self, caller: &Caller, flow: &str) -> OpResult {
        let (error, fact, stage) = match self {
            Self::Enabled => return Ok(json!({"flow_id":flow,"state":"enabled","changed":true})),
            Self::Disabled => {
                return Ok(json!({"flow_id":flow,"state":"disabled","changed":false}));
            }
            Self::Card(id) => (
                OpError::new(
                    "waiting_for_card",
                    "The automation is still paused. Open Approvals to review it.",
                )
                .with_detail(Some(json!({"card_filed":true,"elicitation_id":id}))),
                Fact::WaitingForCard,
                Stage::Read,
            ),
            Self::DeliveryUnknown => (
                OpError::new(
                    "approval_delivery_unknown",
                    "The automation is still paused. Check Approvals before trying again.",
                ),
                Fact::WaitingForCard,
                Stage::ChangeMayHaveHappened,
            ),
            Self::Keys => (
                OpError::new(
                    "waiting_for_key",
                    "The automation is still paused. It needs a saved key.",
                ),
                Fact::WaitingForKey,
                Stage::Read,
            ),
        };
        Err(flow_causes::error(caller, error, fact, stage))
    }
}

impl Module {
    pub(super) fn resume_restored(
        &self,
        caller: &Caller,
        flow: &str,
    ) -> Result<Option<ResumeReply>, OpError> {
        // Even an ordinary Resume checks for a saved version first. The app
        // needs the same error details whether this check or enabling fails.
        let change_error = |e| self.flow_change_error(caller, e);
        let Some(target) = self.rt.restored_resume_target(flow).map_err(change_error)? else {
            return Ok(None);
        };
        let filer = &self.install_filer;
        let names = match self
            .rt
            .restored_resume_preflight(&target)
            .map_err(change_error)?
        {
            Filing::New => filer
                .recipient_names(flow, target.version(), Some(&target.request().author))
                .map_err(resume_retry)?,
            _ => AgentNames::default(),
        };
        let _serial = basal_proto::util::lock(&filer.serial);
        let filing = match self
            .rt
            .restored_resume_preflight(&target)
            .map_err(change_error)?
        {
            Filing::New => filer
                .prepare_restored_resume(&target, &names)
                .map_err(resume_retry)?,
            other => other,
        };
        let failure = match &filing {
            Filing::Send(attempt) => filer
                .send_install_attempt(attempt)
                .err()
                .map(|error| (attempt, error)),
            _ => None,
        };
        // A provider answer or another stop can commit during the send. Even
        // an obsolete preparation (Idle) can observe that result, but cannot
        // reserve another attempt on the same press.
        let (enabled, card) = self
            .rt
            .store()
            .read(|c| read::outcome(c, flow))
            .map_err(|e| change_error(e.into()))?;
        if let Some((attempt, error)) = failure
            && (card.failed_send(&attempt.install_id)
                || !matches!(
                    error.code.as_str(),
                    "consent_unavailable" | "consent_refused" | super::SECRET_CARD_UNSUPPORTED
                ))
        {
            return Err(resume_retry(error));
        }
        Ok(Some(if enabled {
            ResumeReply::Enabled
        } else {
            match card.phase() {
                read::Phase::Keys => ResumeReply::Keys,
                read::Phase::Confirmed(id) => ResumeReply::Card(id.to_owned()),
                read::Phase::Unconfirmed => ResumeReply::DeliveryUnknown,
                _ => ResumeReply::Disabled,
            }
        }))
    }
}

impl InstallFiler {
    fn prepare_restored_resume(
        &self,
        target: &basal_core::restore_at_rest::RestoredResumeTarget,
        names: &AgentNames,
    ) -> Result<Filing, OpError> {
        let validated = self
            .rt
            .validate_restored_resume(target)
            .map_err(|e| self.install_error(e))?;
        let request = target.request();
        let manifest = validated.manifest();
        let agent_name;
        let author = match request.author.as_str() {
            basal_core::decisions::OPERATOR_ACTOR => card_render::Author::Operator,
            author if author.starts_with("local:") => card_render::Author::Local,
            agent_id => {
                agent_name = self.agent_name(agent_id)?;
                card_render::Author::Restored {
                    agent_id,
                    name: &agent_name,
                }
            }
        };
        let (provider, mut catalog) = self.consent.install_catalog().map_err(consent_refusal)?;
        card_render::add_dynamic_tools(&mut catalog, &request.manifest, self.catalog.as_ref());
        let dry_run = self
            .dry
            .run_stored(&DryRunRequest {
                script: request.script.clone(),
                manifest: request.manifest.clone(),
                author: request.author.clone(),
                loop_override: request.loop_override,
                mode: Mode::Capture,
                trigger: DryTrigger::Schedule { window: None },
                now_ms: self.rt.config().clock.now_ms(),
            })
            .unwrap_or_else(|e| json!({"error":e.to_string()}));
        let reason = match target.origin() {
            RestoredCustomOrigin::OwnComputer => {
                "This automation was restored from a backup. It needs your approval again to use its saved key."
            }
            RestoredCustomOrigin::AnotherComputer => {
                "This automation came from another computer. Approve it before it can run here."
            }
        };
        let fields = self.flow_card_fields(
            author,
            manifest,
            request,
            &validated.installed(),
            vec![json!({"label":"Why you're asked","value":reason})],
            dry_run,
        );
        let filing = self.begin_filing(
            InstallKind::Flow,
            target.flow_id(),
            target.version(),
            &provider,
            &fields,
            FilingOrigin::RestoredResume(&validated),
        )?;
        let Filing::Send(attempt) = &filing else {
            return Ok(filing);
        };
        let stored = match self.card_versions(InstallKind::Flow, target.flow_id(), target.version())
        {
            Ok(stored) => stored,
            Err(error) => {
                self.abandon_flow_preparation(attempt)?;
                return Err(error);
            }
        };
        if stored.manifest != request.manifest || stored.script != request.script {
            self.abandon_flow_preparation(attempt)?;
            return Ok(Filing::Idle);
        }
        let (params, mut statements) = match self
            .prepare_flow_card_from_versions(author, manifest, attempt, &catalog, names, &stored)
        {
            Ok(prepared) => prepared,
            Err(error) => {
                self.abandon_flow_preparation(attempt)?;
                return Err(error);
            }
        };
        for statement in &mut statements {
            statement.fleet_key = statement.resume_key();
        }
        if !basal_core::restore_at_rest::restored_resume_tracks_keys(manifest, &statements) {
            self.abandon_flow_preparation(attempt)?;
            return Err(super::secret_card_unsupported(
                "The vault cannot confirm every saved key. The automation is still paused.",
            ));
        }
        if !self
            .rt
            .store_install_request(attempt, &params, &statements)
            .map_err(|e| self.core_error(e))?
        {
            self.abandon_flow_preparation(attempt)?;
            return Ok(Filing::Idle);
        }
        Ok(filing)
    }
}

fn resume_retry(error: OpError) -> OpError {
    if matches!(error.code.as_str(), "consent_unavailable" | "vault_locked") {
        return OpError::new(
            "consent_unavailable",
            "The automation is still paused. Try Resume again.",
        )
        .with_detail(Some(json!({"retryable":true})));
    }
    error
}
