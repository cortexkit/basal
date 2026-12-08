use super::{Caller, CardVersions, Module, OpError, OpResult, consent_refusal, invalid_params};
use basal_core::card_render::{self, History, Version};
use basal_core::packages::{
    instance_id, provider_instance_install_id, provider_package_install_id,
    valid_catalog_install_id,
};
use basal_host::consent::InstallKind;
use basal_host::core_consent::prepare_provider_install_statement;
use basal_host::secrets::Secret;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashSet};

const MAX_FACT_BYTES: usize = 16_384;
const MAX_PREVIEW_FLOWS: usize = 64;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    package: String,
    version: u32,
    manifest: String,
    script: String,
    agent_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_install_id")]
    install_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchPreview {
    flows: Vec<Preview>,
}

fn deserialize_install_id<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    match Value::deserialize(d)? {
        Value::String(id) if valid_catalog_install_id(&id) => Ok(Some(id)),
        _ => Err(serde::de::Error::custom("invalid install_id")),
    }
}

fn require_provider_connect(
    p: &Preview,
    connect_ref: Option<&str>,
    batch: bool,
) -> Result<(), OpError> {
    if connect_ref.is_some() && p.install_id.is_some() {
        return Ok(());
    }
    let message = if batch {
        format!(
            "flow {} (version {}) has provider-form secrets and requires connect_ref and flows[].install_id",
            p.package, p.version
        )
    } else {
        "provider-form secrets require connect_ref and install_id".into()
    };
    Err(OpError::new("connect_ref_required", message))
}

fn optional_preview_string(
    params: &mut Value,
    field: &str,
    valid: impl FnOnce(&str) -> bool,
) -> Result<Option<String>, OpError> {
    let value = params
        .as_object_mut()
        .and_then(|params| params.remove(field));
    match value {
        None => Ok(None),
        Some(Value::String(value)) if valid(&value) => Ok(Some(value)),
        Some(_) => Err(invalid_params(format!("invalid {field}"))),
    }
}

fn check_fact_size(facts: &Value) -> Result<(), OpError> {
    if facts.to_string().len() > MAX_FACT_BYTES {
        return Err(OpError::new(
            "card_facts_too_large",
            "card_facts exceeds 16,384 bytes",
        ));
    }
    Ok(())
}

fn is_self_audience(facts: &Value) -> bool {
    facts["audience"]["kind"] == "agent" && facts["audience"]["id"] == "$self"
}

fn render_section(
    versions: &CardVersions,
    catalog: &[Value],
    self_audience_name: Option<&str>,
) -> Result<String, OpError> {
    card_render::package_section(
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
        catalog,
        self_audience_name,
    )
    .map_err(|error| OpError::new(error.code, error.message))
}

impl Module {
    pub(super) fn op_card_preview(&self, caller: &Caller, mut params: Value) -> OpResult {
        if *caller != Caller::Core {
            return Err(OpError::not_permitted("flow.card_preview", caller));
        }
        let connect_ref =
            optional_preview_string(&mut params, "connect_ref", |s| (1..=128).contains(&s.len()))?;
        let connect_ref = connect_ref.as_deref();
        if params.get("flows").is_some() {
            if params.get("install_id").is_some() {
                return Err(invalid_params(
                    "flows[].install_id replaces top-level install_id in batch previews",
                ));
            }
            let batch: BatchPreview = serde_json::from_value(params).map_err(invalid_params)?;
            return self.preview_batch(&batch.flows, connect_ref);
        }
        let p: Preview = serde_json::from_value(params).map_err(invalid_params)?;
        let (facts, secrets) = self.preview_facts(&p, false)?;
        check_fact_size(&facts)?;
        if !secrets.is_empty() {
            require_provider_connect(&p, connect_ref, false)?;
        }
        let versions = self.preview_versions(&p)?;
        let (_, catalog) = self.consent.install_catalog().map_err(consent_refusal)?;
        let self_audience_name =
            self.preview_agent_name(p.agent_id.as_deref().filter(|_| is_self_audience(&facts)));
        let section = render_section(&versions, &catalog, self_audience_name.as_deref())?;
        let mut reply = json!({"card_section":section,"card_facts":facts});
        if let Some(connect_ref) = connect_ref {
            self.add_provider_approvals(
                &mut reply,
                [(&p, secrets.as_slice())],
                connect_ref,
                false,
            )?;
        }
        Ok(reply)
    }

    fn preview_batch(&self, flows: &[Preview], connect_ref: Option<&str>) -> OpResult {
        if !(1..=MAX_PREVIEW_FLOWS).contains(&flows.len()) {
            return Err(invalid_params("flows must contain 1 to 64 entries"));
        }
        let agent = &flows[0].agent_id;
        if flows.iter().any(|entry| &entry.agent_id != agent) {
            return Err(OpError::new(
                "mixed_agent_ids",
                "all flows must name the same agent_id or omit it",
            ));
        }
        let mut keys = HashSet::with_capacity(flows.len());
        for entry in flows {
            if !keys.insert((&entry.package, entry.version)) {
                return Err(OpError::new(
                    "duplicate_flow",
                    "flows must not repeat a package and version",
                ));
            }
        }

        let (entries, secrets): (Vec<_>, Vec<_>) = flows
            .iter()
            .map(|entry| self.preview_facts(entry, true))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .unzip();
        let self_audience_agent = agent
            .as_deref()
            .filter(|_| entries.iter().any(is_self_audience));
        let facts = json!({"flows":entries});
        check_fact_size(&facts)?;
        for (entry, secrets) in flows.iter().zip(&secrets) {
            if !secrets.is_empty() {
                require_provider_connect(entry, connect_ref, true)?;
            }
        }

        let (_, catalog) = self.consent.install_catalog().map_err(consent_refusal)?;
        let self_audience_name = self.preview_agent_name(self_audience_agent);
        let mut parts = Vec::with_capacity(flows.len());
        for (i, entry) in flows.iter().enumerate() {
            let mut part = render_section(
                &self.preview_versions(entry)?,
                &catalog,
                self_audience_name.as_deref(),
            )?;
            if facts["flows"][i]["requires_basal_approval"] == true {
                part.push_str("\nNeeds separate Basal approval.");
            }
            parts.push(part);
        }
        let mut reply = json!({"card_section":parts.join("\n\n"),"card_facts":facts});
        if let Some(connect_ref) = connect_ref {
            self.add_provider_approvals(
                &mut reply,
                flows.iter().zip(secrets.iter().map(Vec::as_slice)),
                connect_ref,
                true,
            )?;
        }
        Ok(reply)
    }

    fn preview_agent_name(&self, agent_id: Option<&str>) -> Option<String> {
        agent_id.and_then(|id| self.agent_display_profile(id)?.name)
    }

    fn add_provider_approvals<'a>(
        &self,
        reply: &mut Value,
        flows: impl IntoIterator<Item = (&'a Preview, &'a [Secret])>,
        connect_ref: &str,
        batch: bool,
    ) -> Result<(), OpError> {
        let mut needs = BTreeSet::new();
        let mut vault = Vec::new();
        // The store reads used to validate and render the preview have returned.
        for (i, (preview, secrets)) in flows.into_iter().enumerate() {
            if secrets.is_empty() {
                continue;
            }
            let agent = preview
                .agent_id
                .as_deref()
                .expect("provider preview requires an agent");
            let install_id = preview
                .install_id
                .as_deref()
                .expect("provider preview requires an install_id");
            let digest = provider_package_install_id(install_id, &preview.package, preview.version);
            let facts = if batch {
                &reply["card_facts"]["flows"][i]
            } else {
                &reply["card_facts"]
            };
            let flow = json!({
                "flow_id":instance_id(&preview.package, agent), "version":preview.version,
                "code_hash":facts["code_hash"], "install_id":provider_instance_install_id(&digest, agent),
            });
            for secret in secrets {
                let provider = secret.provider().expect("catalog secrets name a provider");
                needs.insert(provider);
                vault.push(
                    prepare_provider_install_statement(
                        self.flow_transport.as_ref(),
                        &flow,
                        provider,
                        secret,
                        connect_ref,
                    )
                    .map_err(consent_refusal)?,
                );
            }
        }
        if !vault.is_empty() {
            reply["needs"] = json!(
                needs
                    .into_iter()
                    .map(|provider| json!({"provider":provider}))
                    .collect::<Vec<_>>()
            );
            reply["vault"] = json!(vault);
        }
        Ok(())
    }

    fn preview_facts(
        &self,
        p: &Preview,
        include_approval_requirement: bool,
    ) -> Result<(Value, Vec<Secret>), OpError> {
        if p.agent_id.as_deref() == Some("") {
            return Err(invalid_params("agent_id must not be empty"));
        }
        self.rt
            .preview_package_card_facts(
                &p.package,
                p.version,
                &p.script,
                &p.manifest,
                p.agent_id.as_deref(),
                include_approval_requirement,
            )
            .map_err(|error| self.package_error(error))
    }

    fn preview_versions(&self, p: &Preview) -> Result<CardVersions, OpError> {
        self.install_filer.card_versions_with_input(
            InstallKind::Package,
            &p.package,
            p.version,
            Some((&p.manifest, &p.script)),
        )
    }
}
