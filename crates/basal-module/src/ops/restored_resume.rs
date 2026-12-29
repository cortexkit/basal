use basal_core::card_render::{self, AgentNames};
use basal_core::cards::{Filing, FilingOrigin};
use basal_host::consent::InstallKind;
use serde_json::json;

use crate::dryrun::{DryRunRequest, DryTrigger, Mode};

use super::{InstallFiler, OpError, consent_refusal};

impl InstallFiler {
    pub(crate) fn resume_restored(&self, flow: &str) -> Result<Option<Filing>, OpError> {
        let Some(target) = self
            .rt
            .restored_resume_target(flow)
            .map_err(|e| self.install_error(e))?
        else {
            return Ok(None);
        };
        let names = match self
            .rt
            .restored_resume_preflight(&target)
            .map_err(|e| self.install_error(e))?
        {
            Filing::New => {
                self.recipient_names(flow, target.version(), Some(&target.request().author))?
            }
            _ => AgentNames::default(),
        };
        let _serial = basal_proto::util::lock(&self.serial);
        let filing = match self
            .rt
            .restored_resume_preflight(&target)
            .map_err(|e| self.install_error(e))?
        {
            Filing::New => self.prepare_restored_resume(&target, &names)?,
            other => other,
        };
        let Filing::Send(attempt) = &filing else {
            return Ok(Some(filing));
        };
        self.send_install_attempt(attempt)?;
        self.rt
            .recover_install_filing(InstallKind::Flow, flow, target.version())
            .map(Some)
            .map_err(|e| self.install_error(e))
    }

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
        let fields = self.flow_card_fields(author, manifest, request, &validated.installed(), vec![json!({
            "label":"Why you're asked",
            "value":"This automation came from another computer. Approve it before it can run here."
        })], dry_run);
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
