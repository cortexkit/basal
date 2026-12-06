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
#[serde(tag = "state", rename_all = "snake_case")]
enum Status {
    Approved {
        #[serde(rename = "subject")]
        _subject: Subject,
        #[serde(rename = "answered_at_ms")]
        _answered_at_ms: i64,
        facts: serde_json::Map<String, Value>,
    },
    Declined,
    Pending,
    Expired,
    Unknown,
}

#[derive(Deserialize)]
struct Subject {
    #[serde(rename = "name")]
    _name: String,
    #[serde(rename = "version")]
    _version: String,
}

fn decode_catalog_card(
    source: CatalogCardSource,
    agent_id: Option<String>,
    reply: Value,
) -> Option<CatalogCardProof> {
    let Status::Approved { mut facts, .. } = serde_json::from_value(reply).ok()? else {
        return None;
    };
    let facts = facts.remove("prefrontal")?;
    if !facts.is_object() || facts.to_string().len() > MAX_FACT_BYTES {
        return None;
    }
    Some(CatalogCardProof {
        card_id: source.card_id,
        agent_id,
        facts,
    })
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
        decode_catalog_card(source, agent_id, reply)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_card_decoder_reads_all_tagged_status_vectors() {
        // Copy of test-vectors/ck-catalog-v1/card-proof.json from the Prefrontal
        // repository at commit 7f78c8bd27 (tag ck-catalog-v1-plugin-r2).
        // SHA-256: 94f2034b45fb2adf7c33f59390e439ce1ff836218e8e38ba661430a653527cc3.
        let vectors: Value = serde_json::from_str(include_str!(
            "../tests/vectors/ck-catalog-v1/card-proof.json"
        ))
        .unwrap();
        let replies: Vec<_> = vectors["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["method"] == "catalog.card_status")
            .map(|case| &case["reply"])
            .collect();
        assert_eq!(replies.len(), 5);
        for state in ["approved", "declined", "pending", "expired", "unknown"] {
            let reply = replies
                .iter()
                .find(|reply| reply["state"] == state)
                .unwrap();
            let status: Status = serde_json::from_value((*reply).clone()).unwrap();
            assert!(matches!(
                (state, status),
                ("approved", Status::Approved { .. })
                    | ("declined", Status::Declined)
                    | ("pending", Status::Pending)
                    | ("expired", Status::Expired)
                    | ("unknown", Status::Unknown)
            ));
            let proof = decode_catalog_card(
                CatalogCardSource {
                    card_id: "vector".into(),
                },
                Some("test-agent".into()),
                (*reply).clone(),
            );
            if state == "approved" {
                let proof = proof.unwrap();
                assert_eq!(proof.card_id, "vector");
                assert_eq!(proof.agent_id.as_deref(), Some("test-agent"));
                assert_eq!(proof.facts, reply["facts"]["prefrontal"]);
            } else {
                assert!(proof.is_none(), "{state}");
            }
        }
    }
}
