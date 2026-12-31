use super::words;
use super::{AgentNames, Capabilities, Comparison, ComparisonRow, Fact, Presentation, Preview};
use crate::manifest::MAX_CHANGES_BYTES;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Schedule {
    pub interval: Option<String>,
    pub cron: Option<String>,
    pub at: Option<String>,
    pub timezone: String,
    pub missed: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Event {
    pub module: String,
    pub name: String,
    pub version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Runs {
    pub schedule: Option<Schedule>,
    pub events: BTreeSet<Event>,
    pub manual: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Op {
    pub module: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Fetch {
    pub host: String,
    pub methods: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SecretSelector {
    Name(String),
    Provider(String),
    Credential { id: String, name: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Secret {
    pub selector: SecretSelector,
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Sink {
    pub kind: Option<String>,
    pub agent: Option<String>,
    /// A change of audience can change the recipient even when both versions
    /// say `$audience`. Compare the id, never the displayed name.
    pub audience_recipient: Option<String>,
    pub room: Option<String>,
    pub delivery: Option<String>,
    pub break_through: bool,
    /// The highest severity of a notice to the person.
    pub severity: Option<String>,
}

impl Sink {
    /// A wait grant resolves the board's waits and notifies nobody.
    fn is_wait(&self) -> bool {
        self.kind.as_deref() == Some("wait")
    }
}

/// An agent that a room post may mention.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Mention {
    pub agent: String,
    pub room: String,
}

/// Approval facts contain no display text. Catalog declarations determine module-op
/// effects, while built-in grants come directly from the manifest. Missing catalog
/// declarations remain unknown rather than being inferred from names.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct FlowCardFacts {
    pub runs: Runs,
    pub reads: BTreeSet<Op>,
    pub changes_data: BTreeSet<Op>,
    pub undeclared: BTreeSet<Op>,
    pub file_reads: BTreeSet<String>,
    pub file_writes: BTreeSet<String>,
    pub git_reads: BTreeSet<String>,
    pub git_writes: BTreeSet<String>,
    pub fetches: BTreeSet<Fetch>,
    pub web_changes: BTreeSet<Fetch>,
    pub secrets: BTreeSet<Secret>,
    pub setup_modules: BTreeMap<String, BTreeSet<String>>,
    pub sinks: BTreeSet<Sink>,
    pub mentions: BTreeSet<Mention>,
    pub script_hash: Option<String>,
    pub missing_events: BTreeSet<Event>,
}

const ROW_LABEL_MAX_BYTES: usize = 64;
pub(super) const ROW_TEXT_MAX_BYTES: usize = 1200;
const WARNING_MAX_BYTES: usize = 300;
const COMPARISON_AGAINST_MAX_BYTES: usize = 120;
const MAX_ROWS: usize = 24;
const INDIVIDUAL_WARNINGS: usize = 3;

fn string(value: &Value, key: &str) -> Option<String> {
    value[key].as_str().map(str::to_owned)
}

fn string_set(value: Option<&Value>) -> BTreeSet<String> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn secret_host(secret: &Value) -> Option<String> {
    if let Some(host) = string(&secret["target"], "host") {
        return Some(host);
    }
    let origin = string(&secret["target"], "origin")?;
    let host = origin.strip_prefix("https://").unwrap_or(&origin);
    Some(host.strip_suffix(":443").unwrap_or(host).to_owned())
}

pub(super) fn catalog_module<'a>(catalog: &'a [Value], module: &str) -> Option<&'a Value> {
    catalog.iter().find(|entry| {
        ["module_id", "id"].iter().any(|key| {
            entry[*key]
                .as_str()
                .is_some_and(|id| canonical_module(id) == canonical_module(module))
        })
    })
}

pub(super) fn catalog_event<'a>(
    catalog: &'a [Value],
    module: &str,
    event: &Event,
) -> Option<&'a Value> {
    catalog_module(catalog, module)?["events"]
        .as_array()?
        .iter()
        .find(|declaration| {
            declaration["name"].as_str() == Some(&event.name)
                && declaration["version"].as_i64() == Some(event.version)
        })
}

fn canonical_module(id: &str) -> &str {
    if id == "prefrontal-core" {
        basal_host::core_identity::CORE_MODULE
    } else {
        id
    }
}

pub(super) struct CatalogOperation<'a> {
    pub declaration: &'a Value,
    pub kind: Option<&'a str>,
    /// A plugin tool its provider serves without declaring it in its daemon
    /// manifest; `declaration` is the provider's `flow`-preset row for it.
    pub dynamic: bool,
}

fn catalog_operation<'a>(
    catalog: &'a [Value],
    module: &str,
    op: &str,
) -> Option<CatalogOperation<'a>> {
    let entry = catalog_module(catalog, module)?;
    let declared = entry["roles"].as_array().and_then(|roles| {
        roles.iter().find_map(|role| match role["role"].as_str() {
            Some("management_surface") => role["operations"]
                .as_array()?
                .iter()
                .find(|operation| operation["name"].as_str() == Some(op))
                .map(|declaration| CatalogOperation {
                    kind: declaration["kind"].as_str(),
                    declaration,
                    dynamic: false,
                }),
            Some("tool_provider") => role["tools"]
                .as_array()?
                .iter()
                .find(|tool| tool["name"].as_str() == Some(op))
                .map(|declaration| CatalogOperation {
                    kind: match declaration["execution_mode"].as_str() {
                        Some("pure") => Some("query"),
                        Some(_) => Some("mutate"),
                        None => None,
                    },
                    declaration,
                    dynamic: false,
                }),
            _ => None,
        })
    });
    // A name the daemon manifest declares always takes the declared path.
    declared.or_else(|| {
        entry[super::DYNAMIC_TOOLS]
            .as_array()?
            .iter()
            .find(|row| row["name"].as_str() == Some(op))
            .map(|declaration| CatalogOperation {
                kind: basal_host::catalog::flow_preset_row_is_read(declaration).then_some("query"),
                declaration,
                dynamic: true,
            })
    })
}

/// The provider's `flow`-preset row when `op` is a plugin tool its provider
/// serves undeclared, so its card line is the row's own access line.
pub(super) fn dynamic_operation<'a>(
    catalog: &'a [Value],
    module: &str,
    op: &str,
) -> Option<&'a Value> {
    catalog_operation(catalog, module, op)
        .filter(|operation| operation.dynamic)
        .map(|operation| operation.declaration)
}

pub(super) fn operation_description(catalog: &[Value], module: &str, op: &str) -> Option<String> {
    catalog_operation(catalog, module, op)?.declaration["description"]
        .as_str()
        .map(str::to_owned)
}

fn op_kind<'a>(catalog: &'a [Value], module: &str, op: &str) -> Option<&'a str> {
    catalog_operation(catalog, module, op)?.kind
}

fn represented_by_read_grant(manifest: &Value, op: &Op) -> bool {
    if !basal_host::core_host::is_core_carrier_op(canonical_module(&op.module), &op.name) {
        return false;
    }
    let boards = manifest["board_read"].as_array();
    let audience = &manifest["audience"];
    match op.name.as_str() {
        "board.read" => boards.is_some_and(|targets| !targets.is_empty()),
        "board.waits_on_me" => {
            // This query follows waits on the stamped agent, not a target
            // from an arbitrary board grant.
            audience["kind"] == "agent"
                && audience["id"].is_string()
                && boards.is_some_and(|targets| targets.iter().any(|target| target == "$audience"))
        }
        "work.unsettled" => manifest["facts"]["targets"]
            .as_array()
            .is_some_and(|targets| {
                // Delivered work is filtered by the stamped agent. Without an
                // agent stamp the query can list deliveries from every head.
                match audience["kind"].as_str() {
                    Some("agent") => audience["id"]
                        .as_str()
                        .is_some_and(|id| targets.iter().any(|target| target == id)),
                    Some("global") => targets.iter().any(|target| target == "$audience"),
                    _ => false,
                }
            }),
        _ => false,
    }
}

impl FlowCardFacts {
    pub(super) fn extract(manifest: &Value, script: Option<&str>, catalog: &[Value]) -> Self {
        Self::from_manifest(manifest, script, catalog, false)
    }

    fn from_manifest(
        manifest: &Value,
        script: Option<&str>,
        catalog: &[Value],
        ordinary_flow: bool,
    ) -> Self {
        let mut facts = Self {
            script_hash: script.map(|script| blake3::hash(script.as_bytes()).to_hex().to_string()),
            file_reads: string_set(manifest.pointer("/fs/read")),
            file_writes: string_set(manifest.pointer("/fs/write")),
            git_reads: string_set(manifest.pointer("/git/read")),
            git_writes: string_set(manifest.pointer("/git/write")),
            ..Self::default()
        };
        // Older templates select a module in the script and list literal modules
        // in `ops`. Show the allowed choices even when no op uses `$params.module`.
        if manifest["params"]["module"]["type"] == "enum" {
            facts.module_choices(manifest, "$params.module");
        }
        let trigger = &manifest["trigger"];
        facts.runs.schedule = trigger.get("schedule").map(|schedule| Schedule {
            interval: string(schedule, "interval"),
            cron: string(schedule, "cron"),
            at: string(schedule, "at"),
            timezone: string(schedule, "tz").unwrap_or_else(|| "UTC".into()),
            missed: string(schedule, "missed").unwrap_or_else(|| "once".into()),
        });
        facts.runs.manual = trigger["manual"].as_bool() == Some(true);
        for event in trigger["events"].as_array().into_iter().flatten() {
            let event = Event {
                module: string(event, "module").unwrap_or_default(),
                name: string(event, "name").unwrap_or_default(),
                version: event["version"].as_i64().unwrap_or_default(),
            };
            for module in facts.module_choices(manifest, &event.module) {
                if catalog_event(catalog, &module, &event).is_none() {
                    facts.missing_events.insert(Event {
                        module,
                        ..event.clone()
                    });
                }
            }
            facts.runs.events.insert(event);
        }
        for op in manifest["ops"].as_array().into_iter().flatten() {
            let op = Op {
                module: string(op, "module").unwrap_or_default(),
                name: string(op, "op").unwrap_or_default(),
            };
            // These core reads already appear under their target grants even
            // if the connected catalog does not describe the operations.
            if represented_by_read_grant(manifest, &op) {
                continue;
            }
            let choices = facts.module_choices(manifest, &op.module);
            let mut kinds = choices
                .iter()
                .map(|module| op_kind(catalog, module, &op.name));
            let kind = kinds
                .next()
                .flatten()
                .filter(|kind| kinds.all(|other| other == Some(*kind)));
            match kind {
                Some("query") => &mut facts.reads,
                Some("mutate") => &mut facts.changes_data,
                _ => &mut facts.undeclared,
            }
            .insert(op);
        }
        for fetch in manifest
            .pointer("/net/fetch")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(host) = string(fetch, "host") else {
                continue;
            };
            let methods = fetch["methods"].as_array().map_or_else(
                || {
                    basal_host::builtins::net::DEFAULT_METHODS
                        .iter()
                        .map(|method| (*method).to_owned())
                        .collect()
                },
                |methods| {
                    methods
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                },
            );
            let fetch = Fetch { host, methods };
            let changes: BTreeSet<String> = fetch
                .methods
                .iter()
                .filter(|method| !matches!(method.as_str(), "GET" | "HEAD"))
                .cloned()
                .collect();
            if !changes.is_empty() {
                facts.web_changes.insert(Fetch {
                    host: fetch.host.clone(),
                    methods: changes,
                });
            }
            facts.fetches.insert(fetch);
        }
        for secret in manifest["secrets"].as_array().into_iter().flatten() {
            let selector = if let Some(id) = string(secret, "credential") {
                SecretSelector::Credential {
                    id,
                    name: string(secret, "name"),
                }
            } else if let Some(name) = string(secret, "name") {
                SecretSelector::Name(name)
            } else if let Some(provider) = string(secret, "provider") {
                SecretSelector::Provider(provider)
            } else {
                continue;
            };
            if let Some(host) = secret_host(secret) {
                facts.secrets.insert(Secret { selector, host });
            }
        }
        for sink in manifest["sinks"].as_array().into_iter().flatten() {
            if let Some(room) = string(sink, "room_id") {
                facts
                    .mentions
                    .extend(
                        string_set(sink.get("mentions"))
                            .into_iter()
                            .map(|agent| Mention {
                                agent,
                                room: room.clone(),
                            }),
                    );
            }
            let audience = &manifest["audience"];
            // Only an ordinary install card names the recipient. Catalog
            // reviews compare the declared audience and delivery separately.
            let audience_recipient =
                if ordinary_flow && sink["agent"] == "$audience" && audience["kind"] == "agent" {
                    string(audience, "id").filter(|id| !id.starts_with('$'))
                } else {
                    None
                };
            facts.sinks.insert(Sink {
                kind: string(sink, "kind"),
                agent: string(sink, "agent"),
                audience_recipient,
                room: string(sink, "room_id"),
                delivery: string(sink, "digest_max"),
                break_through: sink["break_through"].as_bool() == Some(true),
                severity: string(sink, "severity_max"),
            });
        }
        facts
    }

    fn module_choices(&mut self, manifest: &Value, module: &str) -> BTreeSet<String> {
        if let Some(parameter) = module.strip_prefix("$params.") {
            let declaration = &manifest["params"][parameter];
            if declaration["type"] == "enum" {
                let choices: BTreeSet<_> = declaration["values"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect();
                self.setup_modules.insert(parameter.into(), choices.clone());
                return choices;
            }
            return BTreeSet::new();
        }
        BTreeSet::from([module.into()])
    }

    pub(super) fn modules_for<'a>(&'a self, module: &'a str) -> Vec<&'a str> {
        if let Some(parameter) = module.strip_prefix("$params.") {
            return self
                .setup_modules
                .get(parameter)
                .into_iter()
                .flatten()
                .map(String::as_str)
                .collect();
        }
        vec![module]
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Key {
    Runs,
    Reads,
    ChangesData,
    Web,
    Secrets,
    Undeclared,
    Sinks,
    Setup(String),
    Script,
}

#[derive(PartialEq, Eq)]
enum Scalar {
    Runs(Runs),
    Modules(BTreeSet<String>),
}

impl Scalar {
    fn words(&self, facts: &FlowCardFacts, catalog: &[Value]) -> Vec<String> {
        match self {
            Self::Runs(runs) => words::runs(runs, facts, catalog, None),
            Self::Modules(modules) => modules.iter().cloned().collect(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Member {
    Op(Op),
    UnclassifiedOp(Op),
    File(String),
    Git(String),
    Fetch(Fetch),
    WebChange(Fetch),
    Secret(Secret),
    Sink(Sink),
    Mention(Mention),
}

impl Member {
    fn words(&self, facts: &FlowCardFacts, catalog: &[Value], names: &AgentNames) -> Vec<String> {
        vec![match self {
            Self::Op(op) | Self::UnclassifiedOp(op) => {
                return words::operation_lines(facts, catalog, [op]);
            }
            Self::File(root) => words::file(root),
            Self::Git(root) => words::git(root),
            Self::Fetch(fetch) => words::fetch(fetch),
            Self::WebChange(fetch) => words::web_change(fetch),
            Self::Secret(secret) => words::secret(secret),
            Self::Sink(sink) => words::sink(sink, names),
            Self::Mention(mention) => words::mention(mention, names),
        }]
    }
}

enum Content {
    Scalar(Scalar),
    Set(BTreeSet<Member>),
    Script(Option<String>),
}

impl FlowCardFacts {
    fn content(&self) -> BTreeMap<Key, Content> {
        let mut content = BTreeMap::from([
            (Key::Runs, Content::Scalar(Scalar::Runs(self.runs.clone()))),
            (
                Key::Reads,
                Content::Set(
                    self.reads
                        .iter()
                        .cloned()
                        .map(Member::Op)
                        .chain(self.file_reads.iter().cloned().map(Member::File))
                        .chain(self.git_reads.iter().cloned().map(Member::Git))
                        .collect(),
                ),
            ),
            (
                Key::ChangesData,
                Content::Set(
                    self.changes_data
                        .iter()
                        .cloned()
                        .map(Member::Op)
                        .chain(self.file_writes.iter().cloned().map(Member::File))
                        .chain(self.git_writes.iter().cloned().map(Member::Git))
                        .chain(self.web_changes.iter().cloned().map(Member::WebChange))
                        .chain(
                            self.sinks
                                .iter()
                                .filter(|sink| sink.is_wait())
                                .cloned()
                                .map(Member::Sink),
                        )
                        .collect(),
                ),
            ),
            (
                Key::Sinks,
                Content::Set(
                    self.sinks
                        .iter()
                        .filter(|sink| !sink.is_wait())
                        .cloned()
                        .map(Member::Sink)
                        .chain(self.mentions.iter().cloned().map(Member::Mention))
                        .collect(),
                ),
            ),
            (Key::Script, Content::Script(self.script_hash.clone())),
        ]);
        if !self.fetches.is_empty() {
            content.insert(
                Key::Web,
                Content::Set(self.fetches.iter().cloned().map(Member::Fetch).collect()),
            );
        }
        if !self.secrets.is_empty() {
            content.insert(
                Key::Secrets,
                Content::Set(self.secrets.iter().cloned().map(Member::Secret).collect()),
            );
        }
        if !self.undeclared.is_empty() {
            content.insert(
                Key::Undeclared,
                Content::Set(
                    self.undeclared
                        .iter()
                        .cloned()
                        .map(Member::UnclassifiedOp)
                        .collect(),
                ),
            );
        }
        for (parameter, modules) in &self.setup_modules {
            content.insert(
                Key::Setup(parameter.clone()),
                Content::Scalar(Scalar::Modules(modules.clone())),
            );
        }
        content
    }
}

/// Text from a provider or publisher, safe to show on a card: control
/// characters become spaces, and characters that change the writing direction go,
/// because they could make a line read as something else than it says.
pub(super) fn clean(text: &str, newline: bool) -> String {
    let turns_direction = |c: &char| matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
    text.chars()
        .filter(|c| !turns_direction(c))
        .map(|c| {
            if c.is_control() && !(newline && c == '\n') {
                ' '
            } else {
                c
            }
        })
        .collect()
}

// Each item is a sentence or a list member. Drop whole items, including an
// individually oversized item, so truncation never leaves half a claim behind.
fn bounded(items: &[String], max: usize, newline: bool) -> String {
    let items: Vec<_> = items
        .iter()
        .map(|item| clean(item, newline))
        .filter(|item| !item.is_empty())
        .collect();
    if items.is_empty() {
        return words::none();
    }
    let separator = if newline { "\n" } else { "; " };
    let joined = items.join(separator);
    if joined.len() <= max {
        return joined;
    }
    let mut kept = Vec::new();
    for item in &items {
        let remaining = items.len() - kept.len() - 1;
        let mut candidate = kept.clone();
        candidate.push(item.as_str());
        let mut value = candidate.join(separator);
        if remaining > 0 {
            value.push_str(separator);
            value.push_str(&words::and_more(remaining));
        }
        if value.len() > max {
            break;
        }
        kept.push(item.as_str());
    }
    let remaining = items.len() - kept.len();
    let mut result = kept.join(separator);
    if !result.is_empty() {
        result.push_str(separator);
    }
    result.push_str(&words::and_more(remaining));
    result
}

fn row(
    key: &Key,
    change: &str,
    before: Option<Vec<String>>,
    after: Option<Vec<String>>,
) -> ComparisonRow {
    ComparisonRow {
        label: bounded(&[words::label(key)], ROW_LABEL_MAX_BYTES, false),
        change: change.into(),
        before: before.map(|items| bounded(&items, ROW_TEXT_MAX_BYTES, true)),
        after: after.map(|items| bounded(&items, ROW_TEXT_MAX_BYTES, true)),
    }
}

fn compare(
    prior: &FlowCardFacts,
    current: &FlowCardFacts,
    catalog: &[Value],
    names: &AgentNames,
) -> Vec<ComparisonRow> {
    let before_words = |member: &Member| member.words(prior, catalog, names);
    let after_words = |member: &Member| member.words(current, catalog, names);
    let before_scalar = |scalar: &Scalar| scalar.words(prior, catalog);
    let after_scalar = |scalar: &Scalar| scalar.words(current, catalog);
    let prior = prior.content();
    let current = current.content();
    let keys: BTreeSet<_> = prior.keys().chain(current.keys()).collect();
    let mut rows = Vec::new();
    for key in keys {
        match (prior.get(key), current.get(key)) {
            (Some(Content::Scalar(before)), Some(Content::Scalar(after))) if before != after => {
                rows.push(row(
                    key,
                    "changed",
                    Some(before_scalar(before)),
                    Some(after_scalar(after)),
                ));
            }
            (None, Some(Content::Scalar(after))) => {
                rows.push(row(key, "added", None, Some(after_scalar(after))))
            }
            (Some(Content::Scalar(before)), None) => {
                rows.push(row(key, "removed", Some(before_scalar(before)), None))
            }
            (None, Some(Content::Set(after))) => rows.push(row(
                key,
                "added",
                None,
                Some(after.iter().flat_map(after_words).collect()),
            )),
            (Some(Content::Set(before)), None) => rows.push(row(
                key,
                "removed",
                Some(before.iter().flat_map(before_words).collect()),
                None,
            )),
            (Some(Content::Set(before)), Some(Content::Set(after))) => {
                let removed: Vec<_> = before.difference(after).flat_map(before_words).collect();
                let added: Vec<_> = after.difference(before).flat_map(after_words).collect();
                if !removed.is_empty() {
                    rows.push(row(key, "removed", Some(removed), None));
                }
                if !added.is_empty() {
                    rows.push(row(key, "added", None, Some(added)));
                }
            }
            (Some(Content::Script(Some(before))), Some(Content::Script(Some(after))))
                if before != after =>
            {
                rows.push(row(
                    key,
                    "changed",
                    None,
                    Some(vec![words::script_changed()]),
                ));
            }
            // The approved script couldn't be read back, so the card can't claim
            // the script is the same.
            (Some(Content::Script(None)), Some(Content::Script(Some(_)))) => {
                rows.push(row(
                    key,
                    "changed",
                    None,
                    Some(vec![words::script_unverified()]),
                ));
            }
            _ => {}
        }
    }
    rows.truncate(MAX_ROWS);
    rows
}

/// Consent takes four warnings, so the last one holds everything after the third.
fn merge_extra_warnings(warnings: &mut Vec<String>) {
    if warnings.len() > INDIVIDUAL_WARNINGS + 1 {
        let rest = warnings.split_off(INDIVIDUAL_WARNINGS);
        warnings.push(bounded(&rest, WARNING_MAX_BYTES, false));
    }
}

/// Puts a reason to hesitate before the warnings about the automation itself.
/// The apps show warnings openly, while the person may never open the facts.
pub(super) fn lead_warnings(warnings: &mut Vec<String>, first: String) {
    warnings.insert(0, first);
    merge_extra_warnings(warnings);
}

/// Why the approval settings didn't waive the card, in one warning. A reason
/// that no longer fits is left out: the permissions list shows it anyway.
pub(super) fn asked_because(reasons: &[&str]) -> Option<String> {
    const LABEL: &str = "Why you're asked:";
    if reasons.is_empty() {
        return None;
    }
    let mut text = LABEL.to_owned();
    for reason in reasons {
        let reason = clean(reason, false);
        if text.len() + 1 + reason.len() <= WARNING_MAX_BYTES {
            text.push(' ');
            text.push_str(&reason);
        }
    }
    if text == LABEL {
        text.push_str(" It can do more than your settings allow without a card.");
    }
    Some(text)
}

/// Adds what the flow may do, or what an update changes in that. Both come from
/// the manifests' own ids; `names` only words the finished rows.
pub(super) fn attach(
    card: &mut Presentation,
    manifest: &Value,
    script: &str,
    update: bool,
    prior: Option<(&Value, &str)>,
    catalog: &[Value],
    agent: Option<(&AgentNames, Option<&str>)>,
) {
    let names = agent.map(|(names, _)| names);
    let owner = agent.and_then(|(_, owner)| owner);
    let extract = |raw: &Value, source: &str| {
        FlowCardFacts::from_manifest(raw, Some(source), catalog, names.is_some())
    };
    let ids_only = AgentNames::default();
    let names = names.unwrap_or(&ids_only);
    let facts = extract(manifest, script);
    let mut warnings: Vec<_> = facts
        .missing_events
        .iter()
        .map(|event| {
            bounded(
                &[words::missing_event(event, facts.runs.schedule.as_ref())],
                WARNING_MAX_BYTES,
                false,
            )
        })
        .collect();
    merge_extra_warnings(&mut warnings);
    card.warnings = (!warnings.is_empty()).then_some(warnings);
    let note = manifest["changes"]
        .as_str()
        .filter(|note| {
            !note.is_empty()
                && note.len() <= MAX_CHANGES_BYTES
                && note.chars().all(|c| !c.is_control() || c == '\n')
        })
        .map(str::to_owned);
    if let Some((prior, prior_script)) = prior {
        // Compare effective grants for an ordinary flow without changing the
        // approved bytes or the labels on a first install.
        let bound = || {
            let owner = owner?;
            let mut before: crate::Manifest = serde_json::from_value(prior.clone()).ok()?;
            let mut after: crate::Manifest = serde_json::from_value(manifest.clone()).ok()?;
            if !before.uses_self() && !after.uses_self() {
                return None;
            }
            crate::authorize::resolve_self(&mut before, owner);
            crate::authorize::resolve_self(&mut after, owner);
            serde_json::to_value(before)
                .ok()
                .zip(serde_json::to_value(after).ok())
        };
        let rows = match bound() {
            Some((before, after)) => compare(
                &extract(&before, prior_script),
                &extract(&after, script),
                catalog,
                names,
            ),
            _ => compare(&extract(prior, prior_script), &facts, catalog, names),
        };
        if !rows.is_empty() {
            card.comparison = Some(Comparison {
                against: bounded(
                    &[words::against(prior["version"].as_i64())],
                    COMPARISON_AGAINST_MAX_BYTES,
                    false,
                ),
                note: note.clone(),
                rows,
            });
        }
    } else {
        let rows = facts
            .content()
            .into_iter()
            .filter_map(|(key, content)| {
                let items = match content {
                    Content::Scalar(value) => value.words(&facts, catalog),
                    Content::Set(items) => items
                        .iter()
                        .flat_map(|member| member.words(&facts, catalog, names))
                        .collect(),
                    Content::Script(_) => return None,
                };
                Some(Fact {
                    label: bounded(&[words::label(&key)], ROW_LABEL_MAX_BYTES, false),
                    value: bounded(&items, ROW_TEXT_MAX_BYTES, true),
                })
            })
            .take(MAX_ROWS)
            .collect();
        card.capabilities = Some(Capabilities { rows });
    }
    let name = manifest["title"]
        .as_str()
        .filter(|title| {
            (1..=crate::manifest::MAX_TITLE_CHARS).contains(&title.chars().count())
                && !title.chars().any(char::is_control)
                && title.trim() == *title
        })
        .map_or_else(
            || {
                manifest["id"]
                    .as_str()
                    .unwrap_or_default()
                    .replace(['-', '_'], " ")
            },
            |title| format!("“{title}”"),
        );
    let (new_title, update_title) = if manifest["template"].is_object() {
        ("New template", "Template update")
    } else {
        ("New automation", "Automation update")
    };
    (card.title, card.prompt) = if update {
        (
            update_title.into(),
            format!("Update {name} to version {}?", manifest["version"]),
        )
    } else {
        (new_title.into(), format!("Install {name}?"))
    };
    card.changes = note.filter(|_| update).map(|text| Preview {
        label: "What changed",
        text,
    });
}
