//! The flow manifest: what a flow may do, decoded and checked on its own.
//!
//! A manifest is JSON. Decoding refuses unknown fields everywhere, so a
//! misspelt grant is an error rather than a silently missing permission,
//! and refuses duplicate keys. [`Manifest::parse`] then checks everything
//! that needs no outside knowledge (identifier shapes, limits, exactly one
//! trigger kind, no duplicate entries). Whether the events, ops and agents
//! it names exist is checked against the catalog at install
//! (`crate::install`). `docs/manifest.md` documents every field.

use serde::{Deserialize, Serialize};

use crate::schedule::ScheduleSpec;

/// The manifest format this build reads.
pub const MANIFEST_FORMAT: u32 = 1;
/// The largest manifest accepted, checked before it is parsed.
pub const MAX_MANIFEST_BYTES: usize = 64 * 1024;
/// The most entries in any list of a manifest.
pub const MAX_ENTRIES: usize = 64;
/// The longest flow id.
pub const MAX_FLOW_ID_BYTES: usize = 63;
/// The longest module, op, event, agent or source-kind name.
pub const MAX_NAME_BYTES: usize = basal_proto::MAX_NAME_BYTES;
/// The longest purpose.
pub const MAX_PURPOSE_BYTES: usize = 1024;
/// The longest display title, in Unicode scalar values.
pub const MAX_TITLE_CHARS: usize = 80;
/// The longest approval explanation, in Unicode scalar values.
pub const MAX_EXPLANATION_CHARS: usize = 1500;
/// The longest version-change explanation, in Unicode scalar values.
pub const MAX_CHANGES_CHARS: usize = 600;
/// The wire limit for the author's change note on an approval card.
pub const MAX_CHANGES_BYTES: usize = 1200;
/// Bounds of the per-run wall-clock deadline.
pub const MIN_DEADLINE_MS: i64 = 1_000;
pub const MAX_DEADLINE_MS: i64 = 24 * 3_600_000;
/// Bounds of the rolling model cost window.
const MIN_COST_WINDOW_MS: i64 = 60_000;
const MAX_COST_WINDOW_MS: i64 = 31 * 86_400_000;

fn format_v1() -> u32 {
    MANIFEST_FORMAT
}

fn one() -> u32 {
    1
}

/// A flow's manifest, as approved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Ops whose stored grant names `prefrontal-core`, so the original
    /// approved script can still call them with that spelling.
    #[serde(skip)]
    pub(crate) legacy_prefrontal_ops: std::collections::BTreeSet<String>,
    /// The manifest format; only [`MANIFEST_FORMAT`] is read.
    #[serde(default = "format_v1")]
    pub format: u32,
    pub id: String,
    pub version: u32,
    /// Compatibility of this version with the flow's stored values.
    #[serde(default = "one")]
    pub state_epoch: u32,
    /// A short, literal name for the install card.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_string"
    )]
    pub title: Option<String>,
    pub purpose: String,
    /// The author's plain-language explanation shown on the approval card.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_string"
    )]
    pub explanation: Option<String>,
    /// What changed from an earlier stored version, and why.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_string"
    )]
    pub changes: Option<String>,
    pub trigger: Trigger,
    /// Bounded values supplied by a template instance's creator.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::templates::decode_params"
    )]
    pub params: Option<std::collections::BTreeMap<String, serde_json::Value>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::templates::decode_template"
    )]
    pub template: Option<serde_json::Value>,
    // Keep the declared value, including null, so only intake enforces the
    // vocabulary. Stored manifests must remain readable regardless of it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_ends"
    )]
    pub(crate) ends: Option<serde_json::Value>,
    /// How the apps word a template or package and its copies. It grants
    /// nothing; see [`crate::display`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<crate::display::Display>,
    /// Admission-time path boundaries, attached only to an effective instance
    /// manifest. They are not caller-supplied manifest fields or hashed bytes.
    #[serde(skip)]
    pub(crate) template_grants:
        std::collections::BTreeMap<u8, Vec<basal_host::builtins::TemplateRoot>>,
    /// Who the flow may deliver to and act for: every agent, one workspace's
    /// agents, or one agent. It lives in the manifest so the approval covers it,
    /// and widening it needs a new version and a new approval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<Audience>,
    /// Extra model providers approved to receive private content, in manifest order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub private_content_providers: Vec<String>,
    /// Distinct target agents a run may call for.
    #[serde(default = "default_max_targets")]
    pub max_targets: u32,
    #[serde(default)]
    pub sinks: Vec<SinkGrant>,
    /// Agents whose status line the flow may set.
    #[serde(default)]
    pub status: Vec<String>,
    /// Agents whose boards the flow may read with prefrontal's `board.read`.
    #[serde(default)]
    pub board_read: Vec<String>,
    /// Boards where the flow may add and update its own items. Each grant also
    /// names the approved title for the lane grouping that flow's items.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub board: Vec<BoardGrant>,
    #[serde(default)]
    pub claims: Vec<Claim>,
    #[serde(default)]
    pub ops: Vec<OpRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facts: Option<FactsGrant>,
    // Recognize the member without decoding it so stored approvals can load.
    // Decoding the original JSON still catches duplicate members.
    #[serde(
        default,
        rename = "llm",
        skip_serializing,
        deserialize_with = "retired_llm"
    )]
    pub(crate) retired_llm: bool,
    /// Shared dollar caps for ops whose catalog advertises a model tool tag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_cost_usd: Option<ModelCostCap>,
    /// Roots the `fs` built-ins may read and write under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs: Option<FsGrant>,
    /// Repositories the git built-ins may read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<GitGrant>,
    /// Hosts `net.fetch` may reach.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net: Option<NetGrant>,
    /// Vault references approved together with this exact manifest version.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_secrets"
    )]
    pub secrets: Option<Vec<basal_host::secrets::Secret>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<String>,
    /// Runs of one flow run one at a time; only 1 is accepted.
    #[serde(default = "one")]
    pub concurrency: u32,
    /// The per-run wall-clock deadline, such as `"10m"`; the runtime's
    /// default when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<String>,
}

fn decode_string<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

fn decode_ends<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(deserializer).map(Some)
}

const FIRST_MATCH: &str = "first_match";

/// What starts a run: module events, a schedule, or creating a template instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Trigger {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events: Option<Vec<EventRef>>,
    /// The schedule: cron in a named zone or an interval, and the missed
    /// policy. Decoded with unknown fields refused and compiled by
    /// [`crate::schedule::validate`] when the manifest is checked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleSpec>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_on_create"
    )]
    pub on_create: Option<bool>,
}

fn decode_on_create<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<bool>, D::Error> {
    bool::deserialize(decoder).map(Some)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventRef {
    pub module: String,
    pub name: String,
    pub version: u32,
    /// Compare publisher labels before starting a run, avoiding work for
    /// unrelated notices. Labels are unverified; scripts must check the body.
    #[serde(
        default,
        rename = "match",
        skip_serializing_if = "std::collections::BTreeMap::is_empty",
        deserialize_with = "crate::templates::decode_header_match"
    )]
    pub header_match: std::collections::BTreeMap<String, String>,
    /// A literal age limit on the transport's stored publish time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age: Option<String>,
}

/// Patterns have only one operator: `*` consumes any run, including `/`.
pub(crate) fn valid_header_pattern(pattern: &str) -> bool {
    (1..=256).contains(&pattern.len())
}

/// A digest delivery action. Ordered from least to most intrusive, so the
/// cap comparison is an ordinary comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DigestAction {
    Silent,
    Piggyback,
    Wake,
}

impl DigestAction {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "silent" => Some(Self::Silent),
            "piggyback" => Some(Self::Piggyback),
            "wake" => Some(Self::Wake),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum SinkGrant {
    Digest(DigestGrant),
    Wait(WaitGrant),
    Room(RoomGrant),
    Notice(NoticeGrant),
}

// Choose the variant by the presence of `kind` rather than trying each in
// turn: an untagged attempt would replace a precise "unknown field" error in a
// digest grant with serde's generic "did not match any variant". A room grant
// is picked by its kind so another kind never loses its own refusal to a room
// field error.
impl<'de> Deserialize<'de> for SinkGrant {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = serde_json::Value::deserialize(deserializer)?;
        if value["kind"] == "room" {
            RoomGrant::deserialize(value)
                .map(Self::Room)
                .map_err(D::Error::custom)
        } else if value["kind"] == "notice" {
            NoticeGrant::deserialize(value)
                .map(Self::Notice)
                .map_err(D::Error::custom)
        } else if value.get("kind").is_some() {
            WaitGrant::deserialize(value)
                .map(Self::Wait)
                .map_err(D::Error::custom)
        } else {
            DigestGrant::deserialize(value)
                .map(Self::Digest)
                .map_err(D::Error::custom)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WaitGrant {
    Wait {},
}

/// One room the flow may post to, and the agent ids it may mention there.
/// The room is named by its core room id and mentions by stable agent ids,
/// never by a title or display name: the grant is approved as written, so it
/// cannot depend on a name that may later belong to someone else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomGrant {
    /// Always `"room"`. It chooses this grant when the manifest is read and
    /// is written back, so the stored manifest is the one that was approved.
    pub kind: RoomTag,
    pub room_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<String>,
}

/// The only `kind` a room grant may carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomTag {
    Room,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoticeGrant {
    pub kind: NoticeTag,
    // Keep the written cap decodable for stored versions; apply the current
    // info/attention policy before a grant can reach approval.
    pub severity_max: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoticeTag {
    Notice,
}

/// An agent whose digest the flow may write, and the most intrusive action
/// it may ask for there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DigestGrant {
    pub agent: String,
    pub digest_max: DigestAction,
    /// Groups undelivered tagged items in the agent's status segment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_group: Option<String>,
    /// Shown on the card as requested; only the operator grants it, through
    /// policy.
    #[serde(default)]
    pub break_through: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoardGrant {
    pub agent: String,
    #[serde(default)]
    pub title: String,
}

/// Core checks membership in this reach when it delivers a sink write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Audience {
    Global {},
    Workspace { id: String },
    Agent { id: String },
}

/// A targetless sink declaration, valid only with an audience.
pub const AUDIENCE_TARGET: &str = "$audience";

/// A source kind the flow takes over from core for an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub agent: String,
    pub source_kind: String,
}

/// A module op, as a structured pair: never a dotted string, so no check
/// depends on splitting a name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpRef {
    pub module: String,
    pub op: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub for_target: Option<TargetAuthority>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetAuthority {
    Delegate,
}

pub(crate) fn default_max_targets() -> u32 {
    64
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactsGrant {
    pub targets: Vec<String>,
    /// Whether `private-text` fields may be read.
    #[serde(default)]
    pub text: bool,
}

fn retired_llm<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(decoder).map(|_| true)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCostCap {
    pub per_run: f64,
    pub usd: f64,
    pub window: String,
}

/// The `fs` line: absolute roots (a leading `~` is the user's home), each
/// granting `fs.read`, `fs.list` and `fs.stat` (`read`) or `fs.write`
/// (`write`) on itself and everything under it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FsGrant {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub write: Vec<String>,
}

/// The `git` line: repositories the git reads may run in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitGrant {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read: Vec<String>,
}

/// The `net` line: hosts `net.fetch` may reach.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetGrant {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fetch: Vec<FetchGrant>,
}

/// One host `net.fetch` may reach, and the methods it may use there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FetchGrant {
    pub host: String,
    /// `GET` and `HEAD` when absent; any other method must be listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub methods: Option<Vec<String>>,
}

impl FetchGrant {
    /// The methods approved for the host.
    pub fn effective_methods(&self) -> Vec<String> {
        match &self.methods {
            Some(m) => m.clone(),
            None => basal_host::builtins::net::DEFAULT_METHODS
                .iter()
                .map(|m| (*m).to_owned())
                .collect(),
        }
    }
}

/// The longest root path.
pub const MAX_ROOT_BYTES: usize = 4096;

/// A root as written in a manifest: absolute, or under `~`, with no `.` or
/// `..` component and no control character. Whether it exists is checked at
/// install.
pub(crate) fn check_root(field: &str, root: &str) -> Result<(), ManifestError> {
    if root.is_empty() || root.len() > MAX_ROOT_BYTES {
        return Err(invalid(
            field,
            format!("a root is 1 to {MAX_ROOT_BYTES} bytes"),
        ));
    }
    if root.chars().any(char::is_control) {
        return Err(invalid(field, format!("{root:?} has a control character")));
    }
    if cfg!(windows) {
        check_windows_root(field, root)
    } else {
        check_unix_root(field, root)
    }
}

/// A Windows root is spelt exactly as the Windows `fs` built-in accepts a
/// path: an absolute drive path (`C:\dir`), never a UNC, device,
/// extended-length or drive-relative path, an alternate data stream, a `.`
/// or `..` component, or a reserved device name. `~` and `~/...` (the
/// user's profile folder) stay accepted as on Unix, with each component
/// under `~/` held to the same rules.
fn check_windows_root(field: &str, root: &str) -> Result<(), ManifestError> {
    let spelling = if root == "~" {
        return Ok(());
    } else if let Some(rest) = root.strip_prefix("~/") {
        // The components are checked as if under a drive root; the drive
        // letter itself is never used.
        format!("C:\\{}", rest.replace('/', "\\"))
    } else {
        root.to_owned()
    };
    basal_host::builtins::fs::windows::validate_raw_spelling(&spelling)
        .map_err(|denial| invalid(field, format!("{root:?}: {}", denial.message)))
}

/// A Unix root starts with `/` or `~/` (or is `~`).
fn check_unix_root(field: &str, root: &str) -> Result<(), ManifestError> {
    let rest = if root == "~" {
        ""
    } else if let Some(rest) = root.strip_prefix("~/") {
        rest
    } else if let Some(rest) = root.strip_prefix('/') {
        rest
    } else {
        return Err(invalid(
            field,
            format!("{root:?} is not absolute (start it with / or ~/)"),
        ));
    };
    if rest.split('/').any(|c| c == "." || c == "..") {
        return Err(invalid(field, format!("{root:?} has a . or .. component")));
    }
    Ok(())
}

/// Why a manifest was refused by structural or intake policy checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestError {
    ExplanationRequired,
    ChangesRequired,
    ApprovalTextTooLong {
        field: &'static str,
        bytes: usize,
        cap: usize,
    },
    SecretsRequireFlowInstall,
    SecretIntake {
        code: &'static str,
        reason: &'static str,
    },
    LlmGrantRemoved,
    Notice {
        code: &'static str,
        reason: String,
    },
    TooLarge {
        bytes: usize,
        cap: usize,
    },
    /// Not valid JSON for the manifest type: a syntax error, a missing
    /// field, a wrong type, an unknown field or a duplicate key.
    Decode(String),
    UnsupportedFormat(u32),
    /// Neither trigger kind is present.
    TriggerKinds {
        events: bool,
        schedule: bool,
    },
    CombinedTriggerAt,
    OnCreateRequiresTemplate,
    InvalidEnds,
    EndsRequiresTemplate,
    Schedule(String),
    ParamsRequirePackage {
        field: String,
    },
    TemplatePlaceholderInvalid {
        field: String,
    },
    TemplateBoundInvalid {
        field: String,
        reason: String,
    },
    AudienceSinkNamed,
    AudienceFactsRequiresGlobal,
    AudienceFactsPrivateText,
    AudienceFactsMixedTargets,
    AudiencePlaceholderWithoutAudience,
    ForTargetRequiresAudience,
    RunBoundExceedsAudienceLimit,
    Invalid {
        field: String,
        reason: String,
    },
    Duplicate {
        field: String,
        value: String,
    },
}

impl std::fmt::Display for ManifestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ExplanationRequired => write!(
                f,
                "add `explanation` to the manifest: one to a few sentences, in plain words, saying what this flow watches, who it wakes and when, what it reads or writes, and why it exists. The operator reads it on the approval card."
            ),
            Self::ChangesRequired => write!(
                f,
                "add `changes` to the manifest: in plain words, say what this version changes from the previous one, and why. The operator reads it as What changed on the approval card."
            ),
            Self::ApprovalTextTooLong { field, bytes, cap } => {
                write!(f, "{field}: {bytes} bytes exceeds the approval card limit of {cap}")
            }
            Self::Notice { reason, .. } => write!(f, "sinks.notice: {reason}"),
            Self::SecretsRequireFlowInstall => write!(
                f,
                "secrets are supported only on ordinary flow installs for now"
            ),
            Self::SecretIntake { reason, .. } => f.write_str(reason),
            Self::LlmGrantRemoved => f.write_str(
                "Grant Broca's `llm_complete` or `llm_classify` op and declare a `model_cost_usd` dollar cap instead of `llm`.",
            ),
            Self::TooLarge { bytes, cap } => {
                write!(f, "manifest of {bytes} bytes exceeds the cap of {cap}")
            }
            Self::Decode(e) => write!(f, "manifest does not decode: {e}"),
            Self::UnsupportedFormat(v) => write!(f, "manifest format {v} is not supported"),
            Self::TriggerKinds { events, schedule } => write!(
                f,
                "a trigger needs at least one of events and schedule (events: {events}, schedule: {schedule})"
            ),
            Self::CombinedTriggerAt => write!(
                f,
                "a trigger with events cannot use the one-shot schedule.at"
            ),
            Self::OnCreateRequiresTemplate => {
                f.write_str("trigger.on_create is available only on templates")
            }
            Self::InvalidEnds => f.write_str("ends must be the string \"first_match\""),
            Self::EndsRequiresTemplate => f.write_str("ends is available only on templates"),
            Self::Schedule(e) => write!(f, "schedule: {e}"),
            Self::ParamsRequirePackage { field } => {
                write!(f, "{field} is available only in package manifests")
            }
            Self::TemplatePlaceholderInvalid { field } => {
                write!(f, "invalid template placeholder in {field}")
            }
            Self::TemplateBoundInvalid { field, reason } => write!(f, "{field}: {reason}"),
            Self::AudienceSinkNamed => {
                write!(
                    f,
                    "With an audience, write \"agent\": \"$audience\" in digest sinks and board grants, and \"$audience\" in status and board_read. In the script, pass the recipient's agent id (for yourself, self.agent_id)."
                )
            }
            Self::AudienceFactsRequiresGlobal => {
                write!(f, "$audience facts require a global audience")
            }
            Self::AudienceFactsPrivateText => {
                write!(f, "$audience facts cannot grant private text")
            }
            Self::AudienceFactsMixedTargets => {
                write!(f, "$audience facts cannot mix with named targets")
            }
            Self::ForTargetRequiresAudience => write!(f, "for_target requires an audience"),
            Self::RunBoundExceedsAudienceLimit => {
                write!(f, "audience run deadlines may not exceed 12h")
            }
            Self::AudiencePlaceholderWithoutAudience => {
                write!(f, "$audience requires an audience in the manifest")
            }
            Self::Invalid { field, reason } => write!(f, "{field}: {reason}"),
            Self::Duplicate { field, value } => write!(f, "{field}: {value} is listed twice"),
        }
    }
}

impl std::error::Error for ManifestError {}

/// Parses a duration such as `"90s"`, `"10m"`, `"6h"` or `"1d"` into
/// milliseconds. A positive whole number and one unit, nothing else.
pub fn duration_ms(text: &str) -> Option<i64> {
    let (unit_at, _) = text.char_indices().last()?;
    let (digits, unit) = text.split_at(unit_at);
    if digits.is_empty() || digits.len() > 9 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: i64 = digits.parse().ok()?;
    let scale = match unit {
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    let ms = n.checked_mul(scale)?;
    (ms > 0).then_some(ms)
}

/// Interprets the signed `template.max_lifetime` string without changing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TemplateLifetime {
    Dated(i64),
    UntilStopped,
}

impl TemplateLifetime {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        match text {
            "until_stopped" => Some(Self::UntilStopped),
            _ => duration_ms(text).map(Self::Dated),
        }
    }
}

fn invalid(field: impl Into<String>, reason: impl Into<String>) -> ManifestError {
    ManifestError::Invalid {
        field: field.into(),
        reason: reason.into(),
    }
}

fn check_approval_text(field: &str, text: &str, max_chars: usize) -> Result<(), ManifestError> {
    if text.trim().is_empty() {
        return Err(invalid(field, "must not be empty or only whitespace"));
    }
    if text.chars().count() > max_chars {
        return Err(invalid(
            field,
            format!("longer than {max_chars} Unicode scalar values"),
        ));
    }
    if text.chars().any(|c| c.is_control() && c != '\n') {
        return Err(invalid(field, "contains a control character"));
    }
    Ok(())
}

fn check_name(
    field: &str,
    value: &str,
    max: usize,
    allowed: fn(u8) -> bool,
) -> Result<(), ManifestError> {
    if value.is_empty() {
        return Err(invalid(field, "must not be empty"));
    }
    if value.len() > max {
        return Err(invalid(field, format!("longer than {max} bytes")));
    }
    if !value.bytes().all(allowed) {
        return Err(invalid(
            field,
            format!("{value:?} has a character not allowed here"),
        ));
    }
    Ok(())
}

pub(crate) fn check_module_name(field: &str, module: &str) -> Result<(), ManifestError> {
    check_name(field, module, MAX_NAME_BYTES, id_byte)
}

/// Flow ids and module ids: lower-case letters, digits, `-` and `_`.
fn id_byte(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'
}

/// One NATS subject token: an event-name component or a source kind.
fn token_byte(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
}

/// Op names may be dotted (`browser.read_page`); the pair, not the dots,
/// identifies the op.
fn op_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
}

fn agent_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')
}

/// A core room id: `rm_` followed by 1 to 67 characters of the shape core
/// issues.
pub(crate) fn check_room_id(field: &str, value: &str) -> Result<(), ManifestError> {
    let Some(rest) = value.strip_prefix("rm_") else {
        return Err(invalid(
            field,
            format!("{value:?} is not a room id (a room id starts with rm_)"),
        ));
    };
    if rest.is_empty() || value.len() > 70 {
        return Err(invalid(field, "a room id is rm_ and 1 to 67 characters"));
    }
    check_name(field, value, 70, agent_byte)
}

pub(crate) fn valid_status_label(value: &str) -> bool {
    (1..=4).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_uppercase())
}

fn check_list<T: Ord + Clone + std::fmt::Debug>(
    field: &str,
    items: impl Iterator<Item = T>,
) -> Result<(), ManifestError> {
    let mut seen = std::collections::BTreeSet::new();
    for item in items {
        if seen.len() >= MAX_ENTRIES {
            return Err(invalid(field, format!("more than {MAX_ENTRIES} entries")));
        }
        if !seen.insert(item.clone()) {
            return Err(ManifestError::Duplicate {
                field: field.into(),
                value: format!("{item:?}"),
            });
        }
    }
    Ok(())
}

fn check_agent(field: &'static str, agent: &str) -> Result<(), ManifestError> {
    if agent == AUDIENCE_TARGET {
        return Err(ManifestError::AudiencePlaceholderWithoutAudience);
    }
    if agent == "$self" {
        return Ok(());
    }
    check_name(field, agent, MAX_NAME_BYTES, agent_byte)
}

// Preserve explicit null as an empty declaration so intake can refuse it
// without making stored reads apply the nonempty-list policy.
fn decode_secrets<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<basal_host::secrets::Secret>>, D::Error> {
    Option::<Vec<basal_host::secrets::Secret>>::deserialize(deserializer)
        .map(|value| Some(value.unwrap_or_default()))
}

#[derive(Clone, Copy)]
pub(crate) enum IntakeKind {
    OrdinaryFlow,
    Package,
    CatalogPackage,
}

pub(crate) const LEGACY_PREFRONTAL: &str = "prefrontal-core";
const PREFRONTAL_NAME_ERROR: &str = "the module is now `prefrontal`";

pub(crate) fn is_prefrontal_name_error(error: &ManifestError) -> bool {
    matches!(error, ManifestError::Invalid { reason, .. } if reason == PREFRONTAL_NAME_ERROR)
}

impl Manifest {
    pub(crate) fn event_match_patterns(&self) -> impl Iterator<Item = &String> {
        self.trigger
            .events
            .iter()
            .flatten()
            .flat_map(|event| event.header_match.values())
    }

    /// Every module install validation reads for this flow, in the order it
    /// reads them: trigger event modules first, then the modules of granted
    /// ops. A module slot filled from a parameter contributes each of its
    /// approved alternatives, since validation checks every one. An event
    /// whose body is fetched with an op reads that op from the event's own
    /// module, so it adds nothing. Each module appears once, at its first
    /// position.
    pub fn reached_modules(&self) -> Result<Vec<String>, ManifestError> {
        let mut modules: Vec<String> = Vec::new();
        let slots = self
            .trigger
            .events
            .iter()
            .flatten()
            .map(|event| &event.module)
            .chain(self.ops.iter().map(|grant| &grant.module));
        for slot in slots {
            for module in crate::templates::module_choices(self, slot)? {
                if !modules.contains(&module) {
                    modules.push(module);
                }
            }
        }
        Ok(modules)
    }

    /// Decodes and validates new manifest bytes for intake.
    pub fn parse(text: &str) -> Result<Self, ManifestError> {
        let manifest = Self::decode(text)?;
        manifest.check()?;
        Ok(manifest)
    }

    /// Decodes a stored manifest without reapplying current intake policy.
    pub fn parse_stored(text: &str) -> Result<Self, ManifestError> {
        let mut manifest = Self::decode_with_legacy_grants(text, true)?;
        manifest.check_stored()?;
        manifest.normalize_stored_modules();
        Ok(manifest)
    }

    pub(crate) fn normalize_stored_modules(&mut self) {
        for grant in &mut self.ops {
            if grant.module == LEGACY_PREFRONTAL {
                self.legacy_prefrontal_ops.insert(grant.op.clone());
                grant.module = basal_host::core_identity::CORE_MODULE.into();
            }
        }
        for event in self.trigger.events.iter_mut().flatten() {
            if event.module == LEGACY_PREFRONTAL {
                event.module = basal_host::core_identity::CORE_MODULE.into();
            }
        }
        for provider in &mut self.private_content_providers {
            if provider == LEGACY_PREFRONTAL {
                *provider = basal_host::core_identity::CORE_MODULE.into();
            }
        }
    }

    pub(crate) fn check_prefrontal_name(&self) -> Result<(), ManifestError> {
        let check = |field: &str, value: &str| {
            if value == LEGACY_PREFRONTAL {
                Err(invalid(field, PREFRONTAL_NAME_ERROR))
            } else {
                Ok(())
            }
        };
        for (field, module) in self
            .ops
            .iter()
            .enumerate()
            .map(|(i, op)| (format!("ops[{i}].module"), &op.module))
            .chain(
                self.trigger
                    .events
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(|(i, event)| (format!("trigger.events[{i}].module"), &event.module)),
            )
        {
            check(&field, module)?;
            if crate::templates::is_placeholder(module) {
                for choice in crate::templates::module_choices(self, module)? {
                    check(&field, &choice)?;
                }
            }
        }
        for (field, agent) in self.agents() {
            check(field, agent)?;
        }
        if let Some(Audience::Workspace { id }) = &self.audience {
            check("audience.id", id)?;
        }
        for provider in &self.private_content_providers {
            check("private_content_providers", provider)?;
        }
        Ok(())
    }

    /// Refuse package-only fields before checking their shape, so malformed
    /// parameter declarations cannot enter the ordinary install path either.
    pub fn parse_ordinary(text: &str) -> Result<Self, ManifestError> {
        if text.len() > MAX_MANIFEST_BYTES {
            return Err(ManifestError::TooLarge {
                bytes: text.len(),
                cap: MAX_MANIFEST_BYTES,
            });
        }
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|error| ManifestError::Decode(error.to_string()))?;
        for field in ["params", "template", "display"] {
            if value.get(field).is_some() {
                return Err(ManifestError::ParamsRequirePackage {
                    field: field.into(),
                });
            }
        }
        let manifest = Self::decode(text)?;
        manifest.check_ordinary()?;
        manifest.check()?;
        Ok(manifest)
    }

    pub(crate) fn check_ordinary(&self) -> Result<(), ManifestError> {
        let field = if self.params.is_some() {
            "params"
        } else if self.template.is_some() {
            "template"
        } else if self.display.is_some() {
            "display"
        } else {
            return Ok(());
        };
        Err(ManifestError::ParamsRequirePackage {
            field: field.into(),
        })
    }

    /// Decodes a manifest's exact bytes without checking it. Package
    /// registration decodes first so it can refuse an over-long package id
    /// with its own code before `check` applies the general flow-id limit.
    pub(crate) fn decode(text: &str) -> Result<Self, ManifestError> {
        Self::decode_with_legacy_grants(text, false)
    }

    fn decode_with_legacy_grants(text: &str, stored: bool) -> Result<Self, ManifestError> {
        if text.len() > MAX_MANIFEST_BYTES {
            return Err(ManifestError::TooLarge {
                bytes: text.len(),
                cap: MAX_MANIFEST_BYTES,
            });
        }
        // Check the provider list's shape separately so malformed grants use the
        // same field-specific refusal as invalid provider identifiers. Decode
        // the original bytes afterwards to retain duplicate-key refusals.
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|e| ManifestError::Decode(e.to_string()))?;
        if !stored && value.get("llm").is_some() {
            return Err(ManifestError::LlmGrantRemoved);
        }
        for sink in value["sinks"].as_array().into_iter().flatten() {
            if sink["kind"] == "notice" {
                serde_json::from_value::<NoticeGrant>(sink.clone()).map_err(|e| {
                    ManifestError::Notice {
                        code: "notice_grant_invalid",
                        reason: e.to_string(),
                    }
                })?;
            }
        }
        if let Some(providers) = value.get("private_content_providers") {
            let providers = providers.as_array().ok_or_else(|| {
                invalid("private_content_providers", "must be an array of strings")
            })?;
            if providers.iter().any(|provider| !provider.is_string()) {
                return Err(invalid(
                    "private_content_providers",
                    "must be an array of strings",
                ));
            }
        }
        serde_json::from_str(text).map_err(|e| ManifestError::Decode(e.to_string()))
    }

    /// Validates a new manifest without the catalog, including intake policy.
    pub fn check(&self) -> Result<(), ManifestError> {
        self.check_for_intake(IntakeKind::OrdinaryFlow)
    }

    pub(crate) fn check_for_intake(&self, kind: IntakeKind) -> Result<(), ManifestError> {
        if self.retired_llm {
            return Err(ManifestError::LlmGrantRemoved);
        }
        if let Some(ends) = &self.ends {
            if ends.as_str() != Some(FIRST_MATCH) {
                return Err(ManifestError::InvalidEnds);
            }
            if self.params.is_none() {
                return Err(ManifestError::EndsRequiresTemplate);
            }
        }
        // Validate literal provider ids before the template placeholder scan so
        // even template grants get the field-specific invalid-id refusal.
        self.check_private_content_providers()?;
        self.check_stored()?;
        crate::templates::check_defaults(self, jiff::Timestamp::now().as_millisecond())?;
        if self
            .event_match_patterns()
            .any(|pattern| pattern != "$self" && pattern.contains("$self"))
        {
            return Err(invalid(
                "trigger.events.match",
                "$self must be the whole value",
            ));
        }
        self.check_prefrontal_name()?;
        self.check_intake(kind)
    }

    /// The template author's declaration, not a runtime guarantee.
    pub fn ends(&self) -> Option<&'static str> {
        (self.params.is_some()
            && self.ends.as_ref().and_then(serde_json::Value::as_str) == Some(FIRST_MATCH))
        .then_some(FIRST_MATCH)
    }

    fn check_private_content_providers(&self) -> Result<(), ManifestError> {
        if self.private_content_providers.len() > 16 {
            return Err(invalid("private_content_providers", "at most 16 entries"));
        }
        let mut providers = std::collections::HashSet::new();
        for provider in &self.private_content_providers {
            if provider.is_empty()
                || provider.len() > 64
                || !provider.as_bytes()[0].is_ascii_lowercase()
                || !provider
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(invalid(
                    "private_content_providers",
                    "ids must be 1 to 64 bytes of a-z, 0-9 or -, starting with a letter",
                ));
            }
            if !providers.insert(provider) {
                return Err(invalid(
                    "private_content_providers",
                    "duplicate provider id",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn check_package_secret_eligibility(&self) -> Result<(), ManifestError> {
        if self.secrets.is_some() {
            return Err(ManifestError::SecretsRequireFlowInstall);
        }
        Ok(())
    }

    pub fn has_provider_secrets(&self) -> bool {
        self.secrets
            .iter()
            .flatten()
            .any(|secret| secret.provider().is_some())
    }

    pub(crate) fn check_package_notice_eligibility(&self) -> Result<(), ManifestError> {
        if self.notice_sink().is_some() {
            return Err(ManifestError::Notice {
                code: "notice_grant_invalid",
                reason: "notices require an ordinary flow install with per-instance approval"
                    .into(),
            });
        }
        Ok(())
    }

    fn check_intake(&self, kind: IntakeKind) -> Result<(), ManifestError> {
        let explanation = self
            .explanation
            .as_deref()
            .ok_or(ManifestError::ExplanationRequired)?;
        check_approval_text("explanation", explanation, MAX_EXPLANATION_CHARS)?;
        if let Some(changes) = &self.changes {
            check_approval_text("changes", changes, MAX_CHANGES_CHARS)?;
            if changes.len() > MAX_CHANGES_BYTES {
                return Err(ManifestError::ApprovalTextTooLong {
                    field: "changes",
                    bytes: changes.len(),
                    cap: MAX_CHANGES_BYTES,
                });
            }
        }
        if matches!(kind, IntakeKind::CatalogPackage) {
            if self
                .secrets
                .iter()
                .flatten()
                .any(|secret| secret.credential().is_some())
            {
                return Err(ManifestError::SecretIntake {
                    code: "secret_credential_not_allowed_in_catalog",
                    reason: "catalog manifests must declare secrets by provider, not by credential id",
                });
            }
            if self
                .secrets
                .iter()
                .flatten()
                .any(|secret| secret.provider().is_none())
            {
                return Err(ManifestError::SecretIntake {
                    code: "secret_name_not_allowed_in_catalog",
                    reason: "catalog manifests must declare secrets by provider, not by vault name",
                });
            }
        }
        if matches!(kind, IntakeKind::OrdinaryFlow)
            && self
                .secrets
                .iter()
                .flatten()
                .any(|secret| secret.credential().is_some() && secret.name().is_none())
        {
            return Err(ManifestError::SecretIntake {
                code: "secret_credential_name_required",
                reason: "a credential entry needs a `name`: the name your script passes as `secret`",
            });
        }
        if matches!(kind, IntakeKind::Package)
            || (matches!(kind, IntakeKind::CatalogPackage)
                && (!self.has_provider_secrets() || self.params.is_some()))
        {
            self.check_package_secret_eligibility()?;
        }
        let notices: Vec<_> = self
            .sinks
            .iter()
            .filter_map(|sink| match sink {
                SinkGrant::Notice(grant) => Some(grant),
                _ => None,
            })
            .collect();
        if notices.len() > 1 {
            return Err(ManifestError::Notice {
                code: "notice_grant_invalid",
                reason: "duplicate notice grant".into(),
            });
        }
        if let Some(grant) = notices.first() {
            match grant.severity_max.as_str() {
                "info" | "attention" => {}
                "urgent" => {
                    return Err(ManifestError::Notice {
                        code: "notice_urgent_refused",
                        reason: "flows cannot send urgent notices".into(),
                    });
                }
                _ => {
                    return Err(ManifestError::Notice {
                        code: "notice_grant_invalid",
                        reason: "severity_max must be info or attention".into(),
                    });
                }
            }
            if matches!(kind, IntakeKind::Package | IntakeKind::CatalogPackage) {
                self.check_package_notice_eligibility()?;
            }
            if !matches!(self.audience, Some(Audience::Agent { .. })) {
                return Err(ManifestError::Notice {
                    code: "notice_requires_agent_flow",
                    reason: "its audience must be its author agent".into(),
                });
            }
        }
        if self
            .ops
            .iter()
            .any(|op| op.module == "claustrum" && op.op.starts_with("secret."))
        {
            return Err(invalid(
                "ops",
                "vault secret management is parent-only; use net.fetch with a declared secret",
            ));
        }
        if let Some(secrets) = &self.secrets {
            if !(1..=16).contains(&secrets.len()) {
                return Err(invalid("secrets", "requires 1 to 16 entries"));
            }
            let mut names = std::collections::BTreeSet::new();
            if secrets
                .iter()
                .any(|secret| !secret.valid() || !names.insert(secret.key()))
            {
                return Err(invalid(
                    "secrets",
                    "invalid or duplicate secret declaration",
                ));
            }
        }
        // Never apply intake policy to stored rows: older approved manifests
        // may predate a required grant and must remain readable.
        for event in self.trigger.events.iter().flatten() {
            if let Some(age) = &event.max_age
                && !duration_ms(age).is_some_and(|ms| (60_000..=604_800_000).contains(&ms))
            {
                return Err(invalid(
                    "trigger.events.max_age",
                    "must be a literal duration from 1m to 7d",
                ));
            }
        }
        let reads_boards = self.lists_op(basal_host::core_identity::CORE_MODULE, "board.read");
        if reads_boards && self.board_read.is_empty() {
            return Err(invalid("board_read", "required by prefrontal board.read"));
        }
        if !reads_boards && !self.board_read.is_empty() {
            return Err(invalid(
                "board_read",
                "requires prefrontal board.read in ops",
            ));
        }
        crate::display::check_intake(self)
    }

    /// Require `changes` on intake when an earlier version is stored. A
    /// computer can first see a package at any version, so `changes` is also
    /// allowed without stored history. Decoding a stored manifest skips this check.
    pub(crate) fn check_version_text(
        &self,
        has_earlier_version: bool,
    ) -> Result<(), ManifestError> {
        if has_earlier_version && self.changes.is_none() {
            Err(ManifestError::ChangesRequired)
        } else {
            Ok(())
        }
    }

    fn check_stored(&self) -> Result<(), ManifestError> {
        if self.trigger.on_create.is_some() && self.params.is_none() {
            return Err(ManifestError::OnCreateRequiresTemplate);
        }
        if self.trigger.events.is_some()
            && self
                .trigger
                .schedule
                .as_ref()
                .is_some_and(|s| s.at.is_some())
        {
            return Err(ManifestError::CombinedTriggerAt);
        }
        crate::templates::check(self)?;
        if self.format != MANIFEST_FORMAT {
            return Err(ManifestError::UnsupportedFormat(self.format));
        }
        check_name("id", &self.id, MAX_FLOW_ID_BYTES, id_byte)?;
        if self.version == 0 {
            return Err(invalid("version", "must be at least 1"));
        }
        if self.state_epoch == 0 || self.state_epoch > i32::MAX as u32 {
            return Err(invalid("state_epoch", "must be from 1 to 2147483647"));
        }
        if let Some(title) = &self.title {
            if title.trim().is_empty() {
                return Err(invalid("title", "must not be empty or only whitespace"));
            }
            if title.chars().count() > MAX_TITLE_CHARS {
                return Err(invalid(
                    "title",
                    format!("longer than {MAX_TITLE_CHARS} Unicode scalar values"),
                ));
            }
            if title.chars().any(char::is_control) {
                return Err(invalid("title", "contains a control character"));
            }
            if title.trim() != title {
                return Err(invalid(
                    "title",
                    "must not have leading or trailing whitespace",
                ));
            }
        }
        if self.purpose.trim().is_empty() {
            return Err(invalid("purpose", "must not be empty"));
        }
        if self.purpose.len() > MAX_PURPOSE_BYTES {
            return Err(invalid(
                "purpose",
                format!("longer than {MAX_PURPOSE_BYTES} bytes"),
            ));
        }
        if self.purpose.chars().any(|c| c.is_control() && c != '\n') {
            return Err(invalid("purpose", "contains a control character"));
        }
        if self.trigger.events.is_none() && self.trigger.schedule.is_none() {
            return Err(ManifestError::TriggerKinds {
                events: false,
                schedule: false,
            });
        }
        if let Some(events) = &self.trigger.events {
            if events.is_empty() {
                return Err(invalid("trigger.events", "must name at least one event"));
            }
            for e in events {
                if !crate::templates::is_placeholder(&e.module) {
                    check_module_name("trigger.events.module", &e.module)?;
                }
                check_name("trigger.events.name", &e.name, MAX_NAME_BYTES, |b| {
                    token_byte(b) || b == b'.'
                })?;
                if e.name.split('.').count() > 4 || e.name.split('.').any(str::is_empty) {
                    return Err(invalid(
                        "trigger.events.name",
                        "must have 1 to 4 nonempty dot-separated tokens",
                    ));
                }
                if e.name.split('.').any(|p| {
                    p.strip_prefix('v')
                        .is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
                }) {
                    return Err(invalid(
                        "trigger.events.name",
                        "tokens must not be v followed only by digits",
                    ));
                }
                if e.version == 0 {
                    return Err(invalid("trigger.events.version", "must be at least 1"));
                }
                if e.header_match.len() > 8 {
                    return Err(invalid("trigger.events.match", "at most 8 keys"));
                }
                for (key, pattern) in &e.header_match {
                    check_name("trigger.events.match", key, 64, |b| {
                        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
                    })?;
                    if !crate::templates::is_placeholder(pattern) && !valid_header_pattern(pattern)
                    {
                        return Err(invalid(
                            "trigger.events.match",
                            format!("{key}: pattern must be 1 to 256 bytes"),
                        ));
                    }
                }
            }
            check_list(
                "trigger.events",
                events
                    .iter()
                    .map(|e| (e.module.clone(), e.name.clone(), e.version)),
            )?;
        }
        if let Some(schedule) = &self.trigger.schedule {
            crate::schedule::validate(&crate::templates::validation_schedule(self, schedule)?)
                .map_err(|e| ManifestError::Schedule(e.to_string()))?;
        }
        self.check_targets()
    }

    fn check_targets(&self) -> Result<(), ManifestError> {
        if let Some(audience) = &self.audience {
            match audience {
                Audience::Global {} => {}
                Audience::Agent { id } => check_agent("audience.id", id)?,
                Audience::Workspace { id } => {
                    if id.trim().is_empty() || id.len() > 512 {
                        return Err(invalid(
                            "audience.id",
                            "workspace id must be nonblank and at most 512 bytes",
                        ));
                    }
                }
            }
        }
        let check_sink = |field, agent: &str| {
            if self.audience.is_some() {
                if agent != AUDIENCE_TARGET {
                    return Err(ManifestError::AudienceSinkNamed);
                }
                Ok(())
            } else if agent == AUDIENCE_TARGET {
                Err(ManifestError::AudiencePlaceholderWithoutAudience)
            } else {
                check_agent(field, agent)
            }
        };
        for s in self.digest_sinks() {
            check_sink("sinks.agent", &s.agent)?;
            if let Some(group) = &s.status_group
                && !valid_status_label(group)
            {
                return Err(invalid("sinks.status_group", "must match [A-Z]{1,4}"));
            }
        }
        check_list("sinks", self.digest_sinks().map(|s| s.agent.clone()))?;
        if self
            .sinks
            .iter()
            .filter(|s| matches!(s, SinkGrant::Wait(_)))
            .count()
            > 1
        {
            return Err(invalid("sinks", "duplicate wait grant"));
        }
        if self.lists_op(basal_host::subc_catalog::CORE, "sink.wait_resolve") && !self.wait_sink() {
            return Err(invalid("sinks", "sink.wait_resolve requires a wait grant"));
        }
        self.check_room_grants()?;
        for a in &self.status {
            check_sink("status", a)?;
        }
        check_list("status", self.status.iter().cloned())?;
        for agent in &self.board_read {
            check_sink("board_read", agent)?;
        }
        check_list("board_read", self.board_read.iter().cloned())?;
        for grant in &self.board {
            check_sink("board.agent", &grant.agent)?;
            if grant.title.trim().is_empty() {
                return Err(invalid("board.title", "missing board lane title"));
            }
            if grant.title.chars().count() > 56 {
                return Err(invalid("board.title", "longer than 56 characters"));
            }
            if grant.title.chars().any(char::is_control) {
                return Err(invalid("board.title", "contains a control character"));
            }
        }
        check_list("board", self.board.iter().map(|g| g.agent.clone()))?;
        for c in &self.claims {
            check_agent("claims.agent", &c.agent)?;
            check_name(
                "claims.source_kind",
                &c.source_kind,
                MAX_NAME_BYTES,
                token_byte,
            )?;
        }
        check_list(
            "claims",
            self.claims
                .iter()
                .map(|c| (c.agent.clone(), c.source_kind.clone())),
        )?;
        for o in &self.ops {
            if !crate::templates::is_placeholder(&o.module) {
                check_module_name("ops.module", &o.module)?;
            }
            check_name("ops.op", &o.op, MAX_NAME_BYTES, op_byte)?;
            if o.for_target.is_some() && self.audience.is_none() {
                return Err(ManifestError::ForTargetRequiresAudience);
            }
        }
        check_list("ops", self.ops.iter().map(|o| (&o.module, &o.op)))?;
        if !(1..=1024).contains(&self.max_targets) {
            return Err(invalid("max_targets", "must be between 1 and 1024"));
        }
        if let Some(facts) = &self.facts {
            let audience_facts = facts.targets.iter().any(|a| a == AUDIENCE_TARGET);
            if audience_facts {
                if self.audience.is_none() {
                    return Err(ManifestError::AudiencePlaceholderWithoutAudience);
                }
                if !matches!(self.audience, Some(Audience::Global {})) {
                    return Err(ManifestError::AudienceFactsRequiresGlobal);
                }
                if facts.text {
                    return Err(ManifestError::AudienceFactsPrivateText);
                }
                if facts.targets.len() != 1 {
                    return Err(ManifestError::AudienceFactsMixedTargets);
                }
            }
            for a in &facts.targets {
                if a != AUDIENCE_TARGET {
                    check_agent("facts.targets", a)?;
                }
            }
            check_list("facts.targets", facts.targets.iter().cloned())?;
        }
        self.check_host_grants()
    }

    /// A room post is authored by the flow's one agent, so the grant needs an
    /// agent audience; core posts as that agent and refuses a flow with any
    /// other audience. Rooms and mentions are stable ids, the same rule as
    /// `audience.id`.
    fn check_room_grants(&self) -> Result<(), ManifestError> {
        let rooms: Vec<&RoomGrant> = self.room_sinks().collect();
        if rooms.is_empty() {
            if self.lists_op(basal_host::subc_catalog::CORE, "sink.room.post") {
                return Err(invalid("sinks", "sink.room.post requires a room grant"));
            }
            return Ok(());
        }
        if !matches!(self.audience, Some(Audience::Agent { .. })) {
            return Err(invalid(
                "sinks.room_id",
                "a room post needs the flow's own agent as its audience",
            ));
        }
        let mut room_ids = Vec::new();
        for room in rooms {
            check_room_id("sinks.room_id", &room.room_id)?;
            room_ids.push(room.room_id.clone());
            check_list("sinks.mentions", room.mentions.iter().cloned())?;
            for mention in &room.mentions {
                if mention.starts_with('$') {
                    return Err(invalid(
                        "sinks.mentions",
                        format!(
                            "{mention:?} is a manifest placeholder; name the agent id to mention"
                        ),
                    ));
                }
                check_name("sinks.mentions", mention, MAX_NAME_BYTES, agent_byte)?;
            }
        }
        check_list("sinks.room_id", room_ids.into_iter())?;
        Ok(())
    }

    fn check_host_grants(&self) -> Result<(), ManifestError> {
        if let Some(cap) = &self.model_cost_usd {
            if !cap.per_run.is_finite()
                || cap.per_run < 0.0
                || !cap.usd.is_finite()
                || cap.usd < 0.0
            {
                return Err(invalid(
                    "model_cost_usd",
                    "dollar caps must be finite and non-negative",
                ));
            }
            if !duration_ms(&cap.window)
                .is_some_and(|ms| (MIN_COST_WINDOW_MS..=MAX_COST_WINDOW_MS).contains(&ms))
            {
                return Err(invalid(
                    "model_cost_usd.window",
                    "must be a duration from 1m to 31d",
                ));
            }
        }
        if let Some(fs) = &self.fs {
            for r in &fs.read {
                if !crate::templates::is_placeholder(r) {
                    check_root("fs.read", r)?;
                }
            }
            check_list("fs.read", fs.read.iter().cloned())?;
            for r in &fs.write {
                if !crate::templates::is_placeholder(r) {
                    check_root("fs.write", r)?;
                }
            }
            check_list("fs.write", fs.write.iter().cloned())?;
        }
        if let Some(git) = &self.git {
            for r in &git.read {
                if !crate::templates::is_placeholder(r) {
                    check_root("git.read", r)?;
                }
            }
            check_list("git.read", git.read.iter().cloned())?;
        }
        if let Some(net) = &self.net {
            for f in &net.fetch {
                if !crate::templates::is_placeholder(&f.host)
                    && let Some(problem) = basal_host::builtins::net::host_problem(&f.host)
                {
                    return Err(invalid(
                        "net.fetch.host",
                        format!("{:?}: {problem}", f.host),
                    ));
                }
                if let Some(methods) = &f.methods {
                    if methods.is_empty() {
                        return Err(invalid(
                            "net.fetch.methods",
                            format!(
                                "{} lists no method; leave methods out for GET and HEAD",
                                f.host
                            ),
                        ));
                    }
                    for m in methods {
                        if !basal_host::builtins::net::METHODS.contains(&m.as_str()) {
                            return Err(invalid(
                                "net.fetch.methods",
                                format!(
                                    "{m:?} is not one of {}",
                                    basal_host::builtins::net::METHODS.join(", ")
                                ),
                            ));
                        }
                    }
                    check_list("net.fetch.methods", methods.iter().cloned())?;
                }
            }
            check_list("net.fetch", net.fetch.iter().map(|f| f.host.clone()))?;
        }
        self.check_runtime_limits()
    }

    fn check_runtime_limits(&self) -> Result<(), ManifestError> {
        if let Some(p) = &self.placement
            && (p.is_empty() || p.len() > MAX_NAME_BYTES || p.chars().any(char::is_control))
        {
            return Err(invalid(
                "placement",
                format!("must be 1 to {MAX_NAME_BYTES} bytes with no control characters"),
            ));
        }
        if self.concurrency != 1 {
            return Err(invalid(
                "concurrency",
                "only 1 is supported: runs of a flow are serialised",
            ));
        }
        if let Some(d) = &self.deadline {
            match duration_ms(d) {
                Some(ms) if (MIN_DEADLINE_MS..=MAX_DEADLINE_MS).contains(&ms) => {}
                _ => {
                    return Err(invalid(
                        "deadline",
                        "must be a duration from 1s to 24h, such as \"10m\"",
                    ));
                }
            }
        }
        if self.audience.is_some() && self.deadline_ms(600_000) > 12 * 60 * 60 * 1000 {
            return Err(ManifestError::RunBoundExceedsAudienceLimit);
        }
        Ok(())
    }

    pub fn lists_op(&self, module: &str, op: &str) -> bool {
        self.ops.iter().any(|o| o.module == module && o.op == op)
    }

    /// The most intrusive digest action allowed for `agent`, if any.
    pub fn digest_cap(&self, agent: &str) -> Option<DigestAction> {
        self.digest_sinks()
            .find(|s| s.agent == agent || (self.audience.is_some() && s.agent == AUDIENCE_TARGET))
            .map(|s| s.digest_max)
    }

    pub fn digest_sinks(&self) -> impl Iterator<Item = &DigestGrant> {
        self.sinks.iter().filter_map(|sink| match sink {
            SinkGrant::Digest(grant) => Some(grant),
            SinkGrant::Wait(_) | SinkGrant::Room(_) | SinkGrant::Notice(_) => None,
        })
    }

    pub fn wait_sink(&self) -> bool {
        self.sinks
            .iter()
            .any(|sink| matches!(sink, SinkGrant::Wait(_)))
    }

    pub fn fire_is_due(&self) -> bool {
        self.template
            .as_ref()
            .and_then(|template| template.get("fire_is_due"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    }

    pub fn room_sinks(&self) -> impl Iterator<Item = &RoomGrant> {
        self.sinks.iter().filter_map(|sink| match sink {
            SinkGrant::Room(grant) => Some(grant),
            SinkGrant::Digest(_) | SinkGrant::Wait(_) | SinkGrant::Notice(_) => None,
        })
    }

    /// The agent ids the flow may mention in `room_id`, or `None` when it has
    /// no grant for that room. Widening mentions needs a new approved
    /// version, so a call can never ask for more than this.
    pub fn room_mentions(&self, room_id: &str) -> Option<&[String]> {
        self.room_sinks()
            .find(|room| room.room_id == room_id)
            .map(|room| room.mentions.as_slice())
    }

    pub fn notice_sink(&self) -> Option<&NoticeGrant> {
        self.sinks.iter().find_map(|sink| match sink {
            SinkGrant::Notice(grant) => Some(grant),
            _ => None,
        })
    }

    /// The scope the manifest grants a built-in call, or `None` when the
    /// line it needs is absent or empty. Roots keep their manifest
    /// spelling; the host expands `~` and resolves them each time it acts.
    pub fn builtin_grant(
        &self,
        primitive: basal_proto::Primitive,
    ) -> Option<basal_host::builtins::Grant> {
        use basal_proto::Primitive as P;
        let roots = |r: &[String]| {
            (!r.is_empty()).then(|| basal_host::builtins::Grant {
                roots: r.to_vec(),
                hosts: Vec::new(),
                secrets: Vec::new(),
                template_roots: self
                    .template_grants
                    .get(&primitive.code())
                    .cloned()
                    .unwrap_or_default(),
            })
        };
        match primitive {
            P::FsRead | P::FsList | P::FsStat => roots(&self.fs.as_ref()?.read),
            P::FsWrite => roots(&self.fs.as_ref()?.write),
            P::GitLog | P::GitRevParse | P::GitDescribeTags | P::GitShow | P::GitDiff => {
                roots(&self.git.as_ref()?.read)
            }
            P::NetFetch => {
                let fetch = &self.net.as_ref()?.fetch;
                (!fetch.is_empty()).then(|| basal_host::builtins::Grant {
                    roots: Vec::new(),
                    hosts: fetch
                        .iter()
                        .map(|f| basal_host::builtins::HostRule {
                            host: f.host.clone(),
                            methods: f.effective_methods(),
                        })
                        .collect(),
                    template_roots: Vec::new(),
                    secrets: self.secrets.clone().unwrap_or_default(),
                })
            }
            _ => None,
        }
    }

    /// Every root the manifest names, with the field naming it.
    pub fn roots(&self) -> Vec<(&'static str, &str)> {
        let mut out: Vec<(&'static str, &str)> = Vec::new();
        if let Some(fs) = &self.fs {
            out.extend(fs.read.iter().map(|r| ("fs.read", r.as_str())));
            out.extend(fs.write.iter().map(|r| ("fs.write", r.as_str())));
        }
        if let Some(git) = &self.git {
            out.extend(git.read.iter().map(|r| ("git.read", r.as_str())));
        }
        out
    }

    /// The per-run deadline, or `default_ms` when the manifest sets none.
    pub fn deadline_ms(&self, default_ms: i64) -> i64 {
        self.deadline
            .as_deref()
            .and_then(duration_ms)
            .unwrap_or(default_ms)
    }

    pub(crate) fn uses_self(&self) -> bool {
        self.agents().iter().any(|(_, agent)| *agent == "$self")
            || self
                .event_match_patterns()
                .any(|pattern| pattern == "$self")
    }

    /// Every agent the manifest names, with the field naming it.
    pub fn agents(&self) -> Vec<(&'static str, &str)> {
        let mut out: Vec<(&'static str, &str)> = Vec::new();
        if let Some(Audience::Agent { id }) = &self.audience {
            out.push(("audience.id", id));
        }
        out.extend(
            self.digest_sinks()
                .filter(|s| s.agent != AUDIENCE_TARGET)
                .map(|s| ("sinks", s.agent.as_str())),
        );
        out.extend(
            self.status
                .iter()
                .filter(|a| a.as_str() != AUDIENCE_TARGET)
                .map(|a| ("status", a.as_str())),
        );
        out.extend(self.claims.iter().map(|c| ("claims", c.agent.as_str())));
        out.extend(
            self.board
                .iter()
                .filter(|g| g.agent != AUDIENCE_TARGET)
                .map(|g| ("board", g.agent.as_str())),
        );
        out.extend(
            self.board_read
                .iter()
                .filter(|a| a.as_str() != AUDIENCE_TARGET)
                .map(|a| ("board_read", a.as_str())),
        );
        if let Some(f) = &self.facts {
            out.extend(
                f.targets
                    .iter()
                    .filter(|a| a.as_str() != AUDIENCE_TARGET)
                    .map(|a| ("facts.targets", a.as_str())),
            );
        }
        out
    }
}

#[cfg(test)]
#[path = "approval_text_manifest_tests.rs"]
mod approval_text_tests;

#[cfg(test)]
#[path = "private_content_providers_tests.rs"]
mod private_content_providers_tests;

#[cfg(test)]
#[path = "board_read_tests.rs"]
mod board_read_tests;

#[cfg(test)]
#[path = "board_sink_tests.rs"]
mod board_sink_tests;

#[cfg(test)]
#[path = "flow_secrets_manifest_tests.rs"]
mod flow_secrets_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn title_manifest() -> serde_json::Value {
        serde_json::json!({
            "id":"health", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Check the build server's health",
            "trigger":{"events":[{"module":"broca","name":"run.started","version":1}]}
        })
    }

    #[test]
    fn template_lifetime_requires_a_duration_or_explicit_opt_in() {
        use serde_json::{Value, json};

        let mut manifest = title_manifest();
        manifest["params"] = json!({});
        manifest["template"] = json!({"max_per_agent":2});
        assert!(Manifest::parse(&manifest.to_string()).is_err());
        for invalid in [Value::Null, json!(1), json!("0d"), json!("Until stopped")] {
            manifest["template"]["max_lifetime"] = invalid;
            assert!(
                Manifest::parse(&manifest.to_string()).is_err(),
                "{manifest}"
            );
        }
        for lifetime in ["007d", "until_stopped"] {
            manifest["template"]["max_lifetime"] = json!(lifetime);
            let parsed = Manifest::parse(&manifest.to_string()).unwrap();
            assert_eq!(parsed.template.as_ref(), manifest.get("template"));
        }
    }

    #[test]
    fn template_lifetime_opt_in_refuses_deadline_dependent_triggers() {
        use serde_json::json;

        let mut manifest = title_manifest();
        manifest["params"] = json!({"at":{"type":"timestamp","max_ahead":"7d"}});
        manifest["template"] = json!({"max_per_agent":2,"max_lifetime":"until_stopped"});
        for (trigger, fire_is_due, accepts_opt_in) in [
            (
                json!({"schedule":{"at":"$params.at","missed":"once"}}),
                None,
                false,
            ),
            (json!({"schedule":{"interval":"1h"}}), Some(true), false),
            (
                json!({"on_create":true,"schedule":{"interval":"1h"}}),
                None,
                true,
            ),
            (
                json!({"on_create":true,"schedule":{"interval":"1h"}}),
                Some(true),
                false,
            ),
            (
                json!({"on_create":false,"schedule":{"interval":"1h"}}),
                Some(false),
                true,
            ),
        ] {
            manifest["trigger"] = trigger;
            let template = manifest["template"].as_object_mut().unwrap();
            if let Some(flag) = fire_is_due {
                template.insert("fire_is_due".into(), json!(flag));
            } else {
                template.remove("fire_is_due");
            }
            manifest["template"]["max_lifetime"] = json!("until_stopped");
            let parsed = Manifest::parse(&manifest.to_string());
            if accepts_opt_in {
                assert!(parsed.is_ok(), "{parsed:?}");
            } else {
                assert!(
                    matches!(parsed, Err(ManifestError::TemplateBoundInvalid { ref field, .. }) if field == "template.max_lifetime"),
                    "{parsed:?}"
                );
            }
            manifest["template"]["max_lifetime"] = json!("30d");
            assert!(Manifest::parse(&manifest.to_string()).is_ok(), "{manifest}");
        }
    }

    #[test]
    fn ends_is_intake_policy() {
        use serde_json::{Value, json};

        let mut manifest = title_manifest();
        manifest["ends"] = json!("first_match");
        let ordinary = manifest.to_string();
        assert!(Manifest::parse_stored(&ordinary).is_ok());
        assert!(Manifest::parse_ordinary(&ordinary).is_err());

        manifest["params"] = json!({"limit":{"type":"integer","min":1,"max":5}});
        manifest["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
        let parsed = Manifest::parse(&manifest.to_string()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap()["ends"], "first_match");
        for invalid in [
            Value::Null,
            json!(true),
            json!("first_success"),
            json!({"nested":"$params.limit"}),
        ] {
            manifest["ends"] = invalid;
            let text = manifest.to_string();
            assert!(Manifest::parse(&text).is_err());
            assert!(Manifest::parse_stored(&text).is_ok());
        }
        let duplicate = format!("{{\"ends\":\"first_match\",{}", &ordinary[1..]);
        assert!(Manifest::parse_stored(&duplicate).is_err());
    }

    #[test]
    fn reached_modules_list_triggers_then_ops_with_every_template_choice_once() {
        let mut manifest = title_manifest();
        manifest["ops"] = serde_json::json!([
            {"module":"$params.source","op":"pr.get"},
            {"module":"broca","op":"run.get"},
            {"module":"aft","op":"read"}
        ]);
        manifest["params"] =
            serde_json::json!({"source":{"type":"enum","values":["plexus","broca","github"]}});
        manifest["template"] = serde_json::json!({"max_per_agent":2,"max_lifetime":"1d"});
        let parsed = Manifest::parse(&manifest.to_string()).unwrap();
        assert_eq!(
            parsed.reached_modules().unwrap(),
            ["broca", "plexus", "github", "aft"]
        );
    }

    #[test]
    fn retired_manifest_fields_are_unknown_at_decode() {
        let ordinary = title_manifest();
        assert!(Manifest::parse_stored(&ordinary.to_string()).is_ok());
        assert!(Manifest::parse_ordinary(&ordinary.to_string()).is_ok());
        for field in ["abilities", "destinations"] {
            for value in [serde_json::json!([]), serde_json::Value::Null] {
                let mut manifest = ordinary.clone();
                manifest[field] = value;
                let text = manifest.to_string();
                for error in [
                    Manifest::parse_ordinary(&text).unwrap_err(),
                    Manifest::decode(&text).unwrap_err(),
                ] {
                    assert!(matches!(error, ManifestError::Decode(reason)
                        if reason.contains(&format!("unknown field `{field}`"))));
                }
            }
        }
    }

    #[test]
    fn titles_accept_one_to_eighty_unicode_scalars() {
        let mut value = title_manifest();
        for title in [
            "A".to_string(),
            "a".repeat(80),
            "健".to_string(),
            "🔧".repeat(80),
            "e\u{301}".repeat(40),
            "Build server health check".to_string(),
        ] {
            value["title"] = serde_json::json!(title);
            let manifest = Manifest::parse(&value.to_string()).unwrap();
            assert_eq!(manifest.title.as_deref(), Some(title.as_str()));
        }
    }

    #[test]
    fn titles_refuse_more_than_eighty_unicode_scalars() {
        let mut value = title_manifest();
        for title in ["a".repeat(81), "🔧".repeat(81)] {
            value["title"] = serde_json::json!(title);
            assert!(
                matches!(
                    Manifest::parse(&value.to_string()),
                    Err(ManifestError::Invalid { ref field, .. }) if field == "title"
                ),
                "{title:?}"
            );
        }
    }

    #[test]
    fn titles_refuse_empty_whitespace_padded_and_control_text() {
        let mut value = title_manifest();
        for title in [
            "",
            " ",
            "\u{2003}",
            " \u{2003} ",
            " health",
            "health ",
            "\u{2003}health",
            "health\u{2003}",
            "health\ncheck",
            "health\tcheck",
            "health\rcheck",
            "health\0check",
            "health\u{7f}check",
            "health\u{85}check",
        ] {
            value["title"] = serde_json::json!(title);
            assert!(
                matches!(
                    Manifest::parse(&value.to_string()),
                    Err(ManifestError::Invalid { ref field, .. }) if field == "title"
                ),
                "{title:?}"
            );
        }
    }

    #[test]
    fn titles_refuse_non_strings() {
        let mut value = title_manifest();
        for title in [
            serde_json::json!(null),
            serde_json::json!(12),
            serde_json::json!(true),
            serde_json::json!([]),
            serde_json::json!({}),
        ] {
            value["title"] = title;
            assert!(matches!(
                Manifest::parse(&value.to_string()),
                Err(ManifestError::Decode(_))
            ));
        }
    }

    #[test]
    fn stored_manifests_decode_with_or_without_a_title() {
        let mut value = title_manifest();
        let manifest = Manifest::parse_stored(&value.to_string()).unwrap();
        assert_eq!(manifest.title, None);
        assert!(
            serde_json::to_value(&manifest)
                .unwrap()
                .get("title")
                .is_none()
        );

        value["title"] = serde_json::json!("Build server health check");
        let manifest = Manifest::parse_stored(&value.to_string()).unwrap();
        assert_eq!(manifest.title.as_deref(), Some("Build server health check"));
        assert_eq!(
            serde_json::to_value(&manifest).unwrap()["title"],
            value["title"]
        );
    }

    #[test]
    fn event_names_accept_one_to_four_tokens_within_total_byte_limit() {
        let mut value = serde_json::json!({
            "id":"names", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Receive hierarchical events",
            "trigger":{"events":[{"module":"broca","name":"run.started","version":1}]}
        });
        for name in [
            "run",
            "run.started",
            "run.task.started",
            "run.task.step.started",
        ] {
            value["trigger"]["events"][0]["name"] = serde_json::json!(name);
            assert!(Manifest::parse(&value.to_string()).is_ok(), "{name}");
        }
        value["trigger"]["events"][0]["name"] = serde_json::json!(format!("a.{}", "b".repeat(126)));
        assert!(Manifest::parse(&value.to_string()).is_ok());
        for name in [
            "".to_string(),
            ".run".into(),
            "run.".into(),
            "run..started".into(),
            "run.*".into(),
            "run.>".into(),
            "run.Started".into(),
            "run.task-started".into(),
            "run.é".into(),
            format!("a.{}", "b".repeat(127)),
        ] {
            value["trigger"]["events"][0]["name"] = serde_json::json!(name);
            assert!(
                matches!(
                    Manifest::parse(&value.to_string()),
                    Err(ManifestError::Invalid { ref field, .. }) if field == "trigger.events.name"
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn event_names_refuse_five_tokens() {
        let value = serde_json::json!({
            "id":"names", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Bound hierarchical event names",
            "trigger":{"events":[{"module":"broca","name":"run.task.step.work.started","version":1}]}
        });
        assert!(matches!(
            Manifest::parse(&value.to_string()),
            Err(ManifestError::Invalid { ref field, .. }) if field == "trigger.events.name"
        ));
    }

    #[test]
    fn event_names_refuse_version_shaped_tokens() {
        let mut value = serde_json::json!({
            "id":"names", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Unambiguous event names",
            "trigger":{"events":[{"module":"broca","name":"run.started","version":1}]}
        });
        for name in [
            "v2",
            "v2.started",
            "run.v0",
            "run.v01.started",
            "run.v999999999999999999999",
        ] {
            value["trigger"]["events"][0]["name"] = serde_json::json!(name);
            assert!(
                matches!(
                    Manifest::parse(&value.to_string()),
                    Err(ManifestError::Invalid { ref field, .. }) if field == "trigger.events.name"
                ),
                "{name}"
            );
        }
        for name in ["v", "v.started", "run.v2_started", "run.v2a"] {
            value["trigger"]["events"][0]["name"] = serde_json::json!(name);
            assert!(Manifest::parse(&value.to_string()).is_ok(), "{name}");
        }
    }

    #[test]
    fn windows_roots_are_the_fs_built_ins_drive_paths_or_under_the_profile() {
        for root in [
            r"C:\x",
            r"C:\",
            r"d:\Users\me\notes",
            "~",
            "~/",
            "~/notes",
            "~/notes/2026",
        ] {
            assert_eq!(check_windows_root("fs.read", root), Ok(()), "{root}");
        }
        for root in [
            r"\\server\share\x",
            "//server/share/x",
            r"\\?\C:\x",
            r"\\.\C:\x",
            r"\??\C:\x",
            r"C:x",
            "C:",
            r"C:\x\file.txt:stream",
            r"C:\x::$DATA",
            r"C:\x\..\y",
            r"C:\x\.",
            r"C:\x\CON",
            "C:/x",
            "/x",
            "x",
            "~/../x",
            "~/a:b",
            r"~\x",
        ] {
            assert!(
                matches!(
                    check_windows_root("fs.write", root),
                    Err(ManifestError::Invalid { ref field, .. }) if field == "fs.write"
                ),
                "{root} was accepted"
            );
        }
    }

    #[test]
    fn event_max_age_is_a_bounded_literal_duration_including_in_templates() {
        let mut value = serde_json::json!({
            "id":"ages", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Ignore stale notices",
            "trigger":{"events":[{"module":"plexus","name":"changed","version":1}]}
        });
        let no_limit = Manifest::parse(&value.to_string()).unwrap();
        assert_eq!(no_limit.trigger.events.as_ref().unwrap()[0].max_age, None);
        assert!(
            serde_json::to_value(&no_limit).unwrap()["trigger"]["events"][0]
                .get("max_age")
                .is_none()
        );
        for template in [false, true] {
            if template {
                value["params"] =
                    serde_json::json!({"age":{"type":"duration","min":"1m","max":"7d"}});
                value["template"] = serde_json::json!({"max_per_agent":10,"max_lifetime":"1d"});
            }
            for age in ["60s", "1m", "6h", "7d", "604800s"] {
                value["trigger"]["events"][0]["max_age"] = age.into();
                let parsed = Manifest::parse(&value.to_string()).unwrap();
                assert_eq!(
                    parsed.trigger.events.as_ref().unwrap()[0]
                        .max_age
                        .as_deref(),
                    Some(age)
                );
                assert_eq!(
                    serde_json::to_value(parsed).unwrap()["trigger"]["events"][0]["max_age"],
                    age
                );
            }
            for age in [
                "59s",
                "0m",
                "8d",
                "604801s",
                "",
                "6 hours",
                "1.5h",
                "-1m",
                "1w",
                "6H",
                "1é",
                "9999999999d",
                "$params.age",
                "prefix-$params.age",
            ] {
                value["trigger"]["events"][0]["max_age"] = age.into();
                assert!(
                    Manifest::parse(&value.to_string()).is_err(),
                    "{age}, template={template}"
                );
                if !age.contains("$params.") {
                    assert!(
                        Manifest::parse_stored(&value.to_string()).is_ok(),
                        "stored {age}"
                    );
                }
            }
            for age in [
                serde_json::json!(1),
                serde_json::json!({"duration":"6h"}),
                serde_json::json!(["6h"]),
            ] {
                value["trigger"]["events"][0]["max_age"] = age;
                assert!(Manifest::parse(&value.to_string()).is_err());
            }
        }
    }

    #[test]
    fn event_header_filters_validate_keys_patterns_and_placeholder_types() {
        let mut value = serde_json::json!({
            "id":"filters", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Skip unrelated events",
            "trigger":{"events":[{"module":"plexus","name":"changed","version":1}]}
        });
        for filters in [
            serde_json::json!({"repo":"cortexkit/*","branch":"main"}),
            serde_json::json!({"a_0":"*", "b":"x".repeat(256)}),
            serde_json::json!({"a".repeat(64):"x"}),
        ] {
            value["trigger"]["events"][0]["match"] = filters.clone();
            let parsed = Manifest::parse(&value.to_string()).unwrap();
            assert_eq!(
                serde_json::to_value(parsed).unwrap()["trigger"]["events"][0]["match"],
                filters
            );
        }
        for filters in [
            serde_json::json!({"repo":""}),
            serde_json::json!({"repo":"é".repeat(129)}),
            serde_json::json!({"repo":1}),
            serde_json::json!({"":"x"}),
            serde_json::json!({"Repo":"x"}),
            serde_json::json!({"bad-key":"x"}),
            serde_json::json!({"é":"x"}),
            serde_json::json!({"a".repeat(65):"x"}),
            serde_json::json!({"a":"*","b":"*","c":"*","d":"*","e":"*","f":"*","g":"*","h":"*","i":"*"}),
        ] {
            value["trigger"]["events"][0]["match"] = filters;
            assert!(Manifest::parse(&value.to_string()).is_err(), "{value}");
        }
        value["trigger"]["events"][0]["match"] = serde_json::json!({"repo":"$params.repo"});
        assert!(Manifest::parse(&value.to_string()).is_err());
        assert!(Manifest::parse(r#"{"id":"filters","version":1,"explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"test","trigger":{"events":[{"module":"plexus","name":"changed","version":1,"match":{"repo":"a","repo":"b"}}]}}"#).is_err());
        value["template"] = serde_json::json!({"max_per_agent":10,"max_lifetime":"1d"});
        for decl in [
            serde_json::json!({"type":"string","max_bytes":4096}),
            serde_json::json!({"type":"enum","values":["cortexkit/*"]}),
        ] {
            value["params"] = serde_json::json!({"repo":decl});
            let manifest = Manifest::parse(&value.to_string()).unwrap();
            let params = serde_json::json!({"repo":"cortexkit/*"});
            assert!(crate::templates::validate_values(&manifest, &params, 0).is_ok());
        }
        value["params"]["repo"] = serde_json::json!({"type":"integer","min":0,"max":1});
        assert!(matches!(
            Manifest::parse(&value.to_string()),
            Err(ManifestError::TemplatePlaceholderInvalid { .. })
        ));
        value["params"]["repo"] = serde_json::json!({"type":"string","max_bytes":4096});
        let manifest = Manifest::parse(&value.to_string()).unwrap();
        for pattern in ["".to_owned(), "x".repeat(257)] {
            let error = crate::templates::validate_values(
                &manifest,
                &serde_json::json!({"repo":pattern}),
                0,
            )
            .unwrap_err();
            assert_eq!(error.code, "param_out_of_bounds");
            assert_eq!(error.detail["param"], "repo");
        }
        value["params"]["repo"] = serde_json::json!({"type":"enum","values":["", "x".repeat(257)]});
        let manifest = Manifest::parse(&value.to_string()).unwrap();
        for pattern in ["".to_owned(), "x".repeat(257)] {
            assert_eq!(
                crate::templates::validate_values(
                    &manifest,
                    &serde_json::json!({"repo":pattern}),
                    0
                )
                .unwrap_err()
                .code,
                "param_out_of_bounds"
            );
        }
    }

    #[test]
    fn status_group_is_one_to_four_uppercase_ascii_letters() {
        let mut value = serde_json::json!({
            "id":"counts", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"Report counts",
            "trigger":{"schedule":{"interval":"1h"}},
            "sinks":[{"agent":"SYNAPSE","digest_max":"silent"}]
        });
        assert!(Manifest::parse(&value.to_string()).is_ok());
        for group in ["A", "GH", "ABCD"] {
            value["sinks"][0]["status_group"] = group.into();
            let manifest = Manifest::parse(&value.to_string()).unwrap();
            assert_eq!(
                manifest
                    .digest_sinks()
                    .next()
                    .unwrap()
                    .status_group
                    .as_deref(),
                Some(group)
            );
            assert_eq!(
                serde_json::to_value(manifest).unwrap()["sinks"][0]["status_group"],
                group
            );
        }
        for group in ["", "ABCDE", "gh", "Gh", "G1", "G_", "É", " GH", "GH\n"] {
            value["sinks"][0]["status_group"] = group.into();
            assert!(
                matches!(Manifest::parse(&value.to_string()),
                Err(ManifestError::Invalid { field, .. }) if field == "sinks.status_group"),
                "{group:?}"
            );
        }
    }

    /// The platform's own grammar is the one a manifest is parsed with.
    #[test]
    fn manifest_roots_follow_this_platforms_spelling() {
        let parse = |root: &str| {
            Manifest::parse(
                &serde_json::json!({
                    "id":"roots", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"test",
                    "trigger":{"events":[{"module":"echo","name":"tick","version":1}]},
                    "fs": {"read": [root]}
                })
                .to_string(),
            )
            .map(|_| ())
        };
        assert!(parse("~/notes").is_ok());
        assert_eq!(parse(r"C:\x").is_ok(), cfg!(windows));
        assert_eq!(parse("/x").is_ok(), !cfg!(windows));
        assert!(parse(r"\\server\share").is_err());
    }

    #[test]
    fn multibyte_durations_are_refused_without_panicking() {
        for text in ["é", "10é", "10中", "10🦀", "é1s", "١s", "1sé"] {
            // `flow.dry_run` parses its `window` parameter (how far back to
            // replay the flow's schedule fires) with this same parser.
            assert_eq!(duration_ms(text), None, "window {text:?}");
            for field in ["deadline", "cost_window", "schedule_interval"] {
                let mut value = serde_json::json!({
                    "id":"unicode", "version":1, "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose":"test",
                    "trigger":{"events":[{"module":"echo","name":"tick","version":1}]}
                });
                match field {
                    "deadline" => value["deadline"] = text.into(),
                    "cost_window" => {
                        value["model_cost_usd"] =
                            serde_json::json!({"per_run":1,"usd":10,"window":text})
                    }
                    _ => value["trigger"] = serde_json::json!({"schedule":{"interval":text}}),
                }
                let error = Manifest::parse(&value.to_string()).unwrap_err();
                match field {
                    "deadline" => assert!(
                        matches!(error, ManifestError::Invalid { field, .. } if field == "deadline")
                    ),
                    "cost_window" => assert!(
                        matches!(error, ManifestError::Invalid { field, .. } if field == "model_cost_usd.window")
                    ),
                    _ => assert!(matches!(error, ManifestError::Schedule(_))),
                }
            }
        }
    }

    #[test]
    fn durations_parse_only_whole_positive_numbers_with_one_unit() {
        assert_eq!(duration_ms("90s"), Some(90_000));
        assert_eq!(duration_ms("10m"), Some(600_000));
        assert_eq!(duration_ms("1d"), Some(86_400_000));
        for bad in [
            "",
            "d",
            "0m",
            "-1m",
            "1.5h",
            "1w",
            "1 d",
            "1dd",
            "9999999999d",
        ] {
            assert_eq!(duration_ms(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn digest_actions_order_from_silent_to_wake() {
        assert!(DigestAction::Silent < DigestAction::Piggyback);
        assert!(DigestAction::Piggyback < DigestAction::Wake);
    }
}
