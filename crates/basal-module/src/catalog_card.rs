use super::{Caller, Module, OpError, OpResult, consent_refusal, invalid_params};
use basal_core::card_render::{self, History, Version};
use basal_core::packages::CatalogCardProof;
use basal_host::consent::InstallKind;
use serde::Deserialize;
use serde_json::{Value, json};

const MAX_FACT_BYTES: usize = 4 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    package: String,
    version: u32,
    manifest: String,
    script: String,
    agent_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CatalogCardSource {
    card_id: String,
}

#[derive(Deserialize)]
struct Status {
    state: String,
    #[serde(rename = "subject")]
    _subject: Subject,
    #[serde(rename = "answered_at_ms")]
    _answered_at_ms: Option<i64>,
    facts: serde_json::Map<String, Value>,
}

#[derive(Deserialize)]
struct Subject {
    #[serde(rename = "name")]
    _name: String,
    #[serde(rename = "version")]
    _version: String,
}

impl Module {
    pub(super) fn read_catalog_card(
        &self,
        source: CatalogCardSource,
        agent_id: Option<String>,
    ) -> Option<CatalogCardProof> {
        if source.card_id.is_empty() {
            return None;
        }
        let reply = self
            .flow_transport
            .management(
                "entorhinal",
                "catalog.card_status",
                json!({"card_id":source.card_id}),
            )
            .ok()?;
        let mut status: Status = serde_json::from_value(reply).ok()?;
        if status.state != "approved" {
            return None;
        }
        let facts = status.facts.remove("prefrontal")?;
        if !facts.is_object() || facts.to_string().len() > MAX_FACT_BYTES {
            return None;
        }
        Some(CatalogCardProof {
            card_id: source.card_id,
            agent_id,
            facts,
        })
    }

    pub(super) fn op_card_preview(&self, caller: &Caller, params: Value) -> OpResult {
        if *caller != Caller::Core {
            return Err(OpError::not_permitted("flow.card_preview", caller));
        }
        let p: Preview = serde_json::from_value(params).map_err(invalid_params)?;
        if p.agent_id.as_deref() == Some("") {
            return Err(invalid_params("agent_id must not be empty"));
        }
        let facts = self
            .rt
            .preview_package_card_facts(
                &p.package,
                p.version,
                &p.script,
                &p.manifest,
                p.agent_id.as_deref(),
            )
            .map_err(|error| self.package_error(error))?;
        if facts.to_string().len() > MAX_FACT_BYTES {
            return Err(invalid_params("card_facts exceeds 4 KiB"));
        }
        let versions = self.install_filer.card_versions_with_input(
            InstallKind::Package,
            &p.package,
            p.version,
            Some((&p.manifest, &p.script)),
        )?;
        let (_, catalog) = self.consent.install_catalog().map_err(consent_refusal)?;
        let section = card_render::package_section(
            Version {
                manifest_json: &versions.manifest,
                script: &versions.script,
            },
            History {
                has_earlier_version: versions.earlier,
                approved: versions
                    .approved
                    .as_ref()
                    .map(|(manifest, script)| Version {
                        manifest_json: manifest,
                        script,
                    }),
            },
            &catalog,
        )
        .map_err(|error| OpError::new(error.code, error.message))?;
        Ok(json!({"card_section":section,"card_facts":facts}))
    }
}
