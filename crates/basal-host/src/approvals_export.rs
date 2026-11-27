//! Reads the frozen prefrontal approval snapshot. The transport and decoding
//! finish before the caller opens a Basal write transaction.

use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::HashSet;

use crate::core_identity::CORE_MODULE;
use crate::install_settings::{InstallMode, InstallSettings};
use crate::transport::{Transport, WireError};

pub const OP: &str = "flow.approvals_export";
const PAGE_SIZE: usize = 200;

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Active,
    Held,
    Revoked,
    Pending,
    Declined,
}

impl State {
    pub fn approved(self) -> bool {
        matches!(self, Self::Active | Self::Held)
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Approval {
    Card,
    Policy { rule: Option<String> },
}

#[derive(Debug, Deserialize)]
pub struct Version {
    pub version: u32,
    #[serde(deserialize_with = "decode_hash")]
    pub code_hash: [u8; 32],
    pub install_id: Option<String>,
    pub state: State,
    pub approval: Option<Approval>,
    pub attempt: Option<u32>,
}

fn decode_hash<'de, D: serde::Deserializer<'de>>(data: D) -> Result<[u8; 32], D::Error> {
    let s = String::deserialize(data)?;
    let invalid = || serde::de::Error::custom("expected a 32-byte hex code_hash");
    if s.len() != 64 || !s.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid());
    }
    let mut hash = [0; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| invalid())?;
    }
    Ok(hash)
}

#[derive(Debug, Deserialize)]
pub struct CatalogValues {
    name: String,
    version: String,
    #[serde(default)]
    abilities: Vec<String>,
}

impl CatalogValues {
    pub fn stored(&self) -> String {
        json!({"name":self.name,"version":self.version,"abilities":self.abilities}).to_string()
    }
}

#[derive(Debug, Deserialize)]
pub struct Package {
    pub package_id: String,
    #[serde(flatten)]
    pub version: Version,
    pub catalog_values: Option<CatalogValues>,
    pub hold: Option<bool>,
    pub catalog: Option<Map<String, Value>>,
    pub catalog_observed_at_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    Flow {
        flow_id: String,
        #[serde(flatten)]
        version: Version,
    },
    Template(Package),
    Package(Package),
    TemplateInstance {
        instance_id: String,
        template: String,
        version: u32,
        agent_id: String,
    },
    InstallPolicy {
        #[serde(rename = "self")]
        self_install: InstallMode,
        workspace: InstallMode,
        net_hosts: Vec<String>,
    },
}

#[derive(Debug, Deserialize)]
pub struct Page {
    pub records: Vec<Record>,
    pub next: Value,
}

#[derive(Debug)]
pub struct Snapshot {
    pub records: Vec<Record>,
    pub policy: InstallSettings,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportError {
    Unavailable,
    UnknownMethod,
    Refused,
    InvalidPage,
    MissingHold,
    PackageAbilities,
    CursorCycle,
    DuplicateVersion,
    MissingPolicy,
    DuplicatePolicy,
}

impl ExportError {
    pub fn code(self) -> &'static str {
        match self {
            Self::Unavailable => "export_unavailable",
            Self::UnknownMethod => "unknown_method",
            Self::Refused => "export_refused",
            Self::InvalidPage => "invalid_export_page",
            Self::MissingHold => "export_watermark_without_hold",
            Self::PackageAbilities => "export_package_abilities",
            Self::CursorCycle => "export_cursor_cycle",
            Self::DuplicateVersion => "duplicate_export_version",
            Self::MissingPolicy => "missing_install_policy",
            Self::DuplicatePolicy => "duplicate_install_policy",
        }
    }
}

fn valid_version(version: &Version) -> bool {
    version.version > 0
        && version.attempt.is_none_or(|n| n > 0)
        && version.install_id.as_ref().is_none_or(|id| {
            (1..=64).contains(&id.len())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
}

/// Pages are opaque and a partial snapshot is never usable. The flow and
/// instance namespaces are distinct; a template version is stored as a package.
pub fn read(transport: &dyn Transport) -> Result<Snapshot, ExportError> {
    let mut records = Vec::new();
    let mut policy = None;
    let mut after: Option<String> = None;
    let mut cursors = HashSet::new();
    let mut versions = HashSet::new();
    let mut duplicate_policy = false;
    loop {
        let params = match &after {
            Some(after) => json!({"limit":PAGE_SIZE, "after":after}),
            None => json!({"limit":PAGE_SIZE}),
        };
        let reply = transport
            .management(CORE_MODULE, OP, params)
            .map_err(|err| match err.refusal_code() {
                Some("unknown_method" | "unknown_op") => ExportError::UnknownMethod,
                Some(_) => ExportError::Refused,
                None => match err {
                    WireError::Unreadable(_) => ExportError::InvalidPage,
                    _ => ExportError::Unavailable,
                },
            })?;
        let page: Page = serde_json::from_value(reply).map_err(|_| ExportError::InvalidPage)?;
        if page.records.len() > PAGE_SIZE {
            return Err(ExportError::InvalidPage);
        }
        for record in page.records {
            let key = match &record {
                Record::Flow { flow_id, version }
                    if !flow_id.is_empty() && valid_version(version) =>
                {
                    ("flow", flow_id.clone(), version.version)
                }
                Record::Package(package) | Record::Template(package)
                    if !package.package_id.is_empty() && valid_version(&package.version) =>
                {
                    if package.catalog_observed_at_ms.is_some() && package.hold.is_none() {
                        return Err(ExportError::MissingHold);
                    }
                    if package
                        .catalog_values
                        .as_ref()
                        .is_some_and(|values| !values.abilities.is_empty())
                    {
                        return Err(ExportError::PackageAbilities);
                    }
                    (
                        "package",
                        package.package_id.clone(),
                        package.version.version,
                    )
                }
                Record::TemplateInstance {
                    instance_id,
                    template,
                    version,
                    agent_id,
                } if !instance_id.is_empty()
                    && !template.is_empty()
                    && !agent_id.is_empty()
                    && *version > 0 =>
                {
                    ("instance", instance_id.clone(), *version)
                }
                Record::InstallPolicy {
                    self_install,
                    workspace,
                    net_hosts,
                } => {
                    duplicate_policy |= policy
                        .replace(InstallSettings {
                            self_install: Some(*self_install),
                            workspace: Some(*workspace),
                            net_hosts: Some(net_hosts.clone()),
                        })
                        .is_some();
                    continue;
                }
                _ => return Err(ExportError::InvalidPage),
            };
            if !versions.insert(key) {
                return Err(ExportError::DuplicateVersion);
            }
            records.push(record);
        }
        match page.next {
            Value::Null => break,
            Value::String(next) if !next.is_empty() => {
                if !cursors.insert(next.clone()) {
                    return Err(ExportError::CursorCycle);
                }
                after = Some(next);
            }
            _ => return Err(ExportError::InvalidPage),
        }
    }
    if duplicate_policy {
        return Err(ExportError::DuplicatePolicy);
    }
    Ok(Snapshot {
        records,
        policy: policy.ok_or(ExportError::MissingPolicy)?,
    })
}
