//! Bounded template parameters and the effective authority of an instance.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use basal_host::project_folders::ProjectFolders;

use crate::manifest::{Manifest, ManifestError, TemplateLifetime, duration_ms};
use crate::project_folders::{PROJECTS, uses_projects};
use crate::schedule::{ScheduleSpec, spec as schedule_spec};

pub(crate) mod operator_stop;

// Activation input is parsed by JavaScript, so every accepted integer must
// remain exact when represented as a script number.
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

/// SQLite stores an ongoing instance in the same integer column as a deadline.
/// The bound lies outside the range of real instance deadlines.
pub(crate) const NO_INSTANCE_END: i64 = i64::MAX;

/// Decodes the stored end of an existing instance. An ongoing instance has no deadline.
pub fn instance_deadline(stored_end: i64) -> Option<i64> {
    (stored_end != NO_INSTANCE_END).then_some(stored_end)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum Parameter {
    Path {
        under: Vec<String>,
    },
    Repo {
        under: Vec<String>,
    },
    Url {
        hosts: Vec<String>,
    },
    Duration {
        min: String,
        max: String,
    },
    Integer {
        min: i64,
        max: i64,
    },
    String {
        max_bytes: usize,
    },
    Enum {
        values: Vec<String>,
    },
    Timestamp {
        max_ahead: String,
    },
    Cron {
        max_per_day: u32,
    },
    Tz {
        #[serde(
            default,
            deserialize_with = "zone_values",
            skip_serializing_if = "Option::is_none"
        )]
        values: Option<Vec<String>>,
    },
}

fn zone_values<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    Vec::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    pub max_per_agent: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_live: Option<u32>,
    pub max_lifetime: String,
    #[serde(default)]
    pub fire_is_due: bool,
}

impl Template {
    pub(crate) fn lifetime(&self) -> Result<TemplateLifetime, ManifestError> {
        TemplateLifetime::parse(&self.max_lifetime).ok_or_else(|| {
            bound(
                "template.max_lifetime",
                "must be a positive duration or until_stopped",
            )
        })
    }
}

fn bound(field: impl Into<String>, reason: impl Into<String>) -> ManifestError {
    ManifestError::TemplateBoundInvalid {
        field: field.into(),
        reason: reason.into(),
    }
}
fn placeholder(field: &str) -> ManifestError {
    ManifestError::TemplatePlaceholderInvalid {
        field: field.into(),
    }
}
fn module_field(field: &str) -> bool {
    (field.starts_with("trigger.events[") || field.starts_with("ops["))
        && field.ends_with("].module")
}

pub(crate) fn module_choice_error(field: &str, value: &str) -> ManifestError {
    placeholder(&format!("{field} (value {value:?})"))
}

/// The approved alternatives for a module slot, or its single literal module.
pub(crate) fn module_choices(
    manifest: &Manifest,
    module: &str,
) -> Result<Vec<String>, ManifestError> {
    let Some(name) = module.strip_prefix("$params.") else {
        return Ok(vec![module.into()]);
    };
    match declarations(manifest)?.remove(name) {
        Some(Parameter::Enum { values }) => Ok(values),
        _ => Err(placeholder(module)),
    }
}

pub(crate) fn is_placeholder(text: &str) -> bool {
    text.starts_with("$params.")
}

pub fn declarations(manifest: &Manifest) -> Result<BTreeMap<String, Parameter>, ManifestError> {
    manifest
        .params
        .as_ref()
        .into_iter()
        .flatten()
        .map(|(name, value)| {
            let field = format!("params.{name}");
            // A declaration's title and labels are wording, not bounds.
            let (mut bounds, _) =
                crate::display::split_declaration(value).map_err(|reason| bound(&field, reason))?;
            if let Some(bounds) = bounds.as_object_mut() {
                bounds.remove("default");
            }
            serde_json::from_value(bounds)
                .map(|p| (name.clone(), p))
                .map_err(|e| bound(field, e.to_string()))
        })
        .collect()
}

/// Whether an agent may instantiate this approved package, independent of
/// instance limits and the concrete parameter values it supplies.
pub fn agent_instantiable(manifest: &Manifest) -> bool {
    manifest.params.is_some()
        && manifest.check_package_secret_eligibility().is_ok()
        && manifest.check_package_notice_eligibility().is_ok()
}
pub fn policy(manifest: &Manifest) -> Result<Template, ManifestError> {
    serde_json::from_value(
        manifest
            .template
            .clone()
            .ok_or_else(|| bound("template", "required with params"))?,
    )
    .map_err(|e| bound("template", e.to_string()))
}

/// Checks bounds and all placeholder positions before ordinary manifest checks.
pub(crate) fn check(manifest: &Manifest) -> Result<(), ManifestError> {
    if manifest.params.is_none() && manifest.template.is_some() {
        return Err(bound("template", "requires params"));
    }
    let decls = declarations(manifest)?;
    if manifest.params.is_some() {
        let limits = policy(manifest)?;
        if !(1..=100).contains(&limits.max_per_agent) {
            return Err(bound("template.max_per_agent", "must be 1 to 100"));
        }
        if limits.max_live.is_some_and(|n| !(1..=10_000).contains(&n)) {
            return Err(bound("template.max_live", "must be 1 to 10000"));
        }
        // One-shot schedules and `fire_is_due` need an actual deadline.
        // A startup check can run without one if its template opts in.
        if limits.lifetime()? == TemplateLifetime::UntilStopped
            && (manifest
                .trigger
                .schedule
                .as_ref()
                .is_some_and(|s| s.at.is_some())
                || limits.fire_is_due)
        {
            return Err(bound(
                "template.max_lifetime",
                "until_stopped cannot be used with a one-shot schedule or fire_is_due",
            ));
        }
        if decls.len() > 16 {
            return Err(bound("params", "at most 16 parameters"));
        }
        for (name, decl) in &decls {
            let field = format!("params.{name}");
            if name.is_empty()
                || name.len() > 32
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(bound(
                    &field,
                    "names must be 1 to 32 bytes of a-z, 0-9 or _",
                ));
            }
            let valid = match decl {
                Parameter::Path { under } | Parameter::Repo { under } => {
                    !under.is_empty()
                        && under.len() <= 64
                        && under.iter().collect::<BTreeSet<_>>().len() == under.len()
                        && under.iter().all(|root| {
                            root == PROJECTS || crate::manifest::check_root(&field, root).is_ok()
                        })
                }
                Parameter::Url { hosts } => {
                    !hosts.is_empty()
                        && hosts.len() <= 64
                        && hosts.iter().collect::<BTreeSet<_>>().len() == hosts.len()
                        && hosts
                            .iter()
                            .all(|h| basal_host::builtins::net::host_problem(h).is_none())
                }
                Parameter::Duration { min, max } => match (duration_ms(min), duration_ms(max)) {
                    (Some(min), Some(max)) => {
                        min >= crate::schedule::MIN_INTERVAL_SECS as i64 * 1000 && min <= max
                    }
                    _ => false,
                },
                Parameter::Integer { min, max } => {
                    min <= max && *min >= -MAX_SAFE_INTEGER && *max <= MAX_SAFE_INTEGER
                }
                Parameter::String { max_bytes } => (1..=4096).contains(max_bytes),
                Parameter::Enum { values } => {
                    (1..=32).contains(&values.len())
                        // Only a path or repo bound can name the projects. As
                        // a choice it would look like that access without being it.
                        && !values.iter().any(|value| value == PROJECTS)
                        && values.iter().collect::<BTreeSet<_>>().len() == values.len()
                }
                Parameter::Timestamp { max_ahead } => duration_ms(max_ahead).is_some(),
                Parameter::Cron { max_per_day } => (1..=24).contains(max_per_day),
                Parameter::Tz { values } => values
                    .as_ref()
                    .is_none_or(|zones| zones.iter().all(|zone| schedule_spec::zone(zone).is_ok())),
            };
            if !valid {
                return Err(bound(field, "invalid bounds"));
            }
        }
    }
    fn literal_text(field: &str) -> bool {
        if matches!(field, "explanation" | "changes") || field.starts_with("display.") {
            return true;
        }
        // A default is a literal value, not another substitution site.
        field.strip_prefix("params.").is_some_and(|rest| {
            rest.split_once('.').is_some_and(|(_, member)| {
                matches!(member, "title" | "default") || member.starts_with("labels.")
            })
        })
    }
    fn visit(
        value: &Value,
        field: &str,
        decls: &BTreeMap<String, Parameter>,
    ) -> Result<(), ManifestError> {
        // Literal author fields can contain parameter names as text. Default
        // values, including malformed ones, are checked by their declaration.
        if literal_text(field) {
            return Ok(());
        }
        match value {
            Value::String(text) if text.contains("$params.") => {
                let name = text
                    .strip_prefix("$params.")
                    .ok_or_else(|| placeholder(field))?;
                let decl = decls.get(name).ok_or_else(|| placeholder(field))?;
                let fits = match decl {
                    Parameter::Path { .. } => {
                        field.starts_with("fs.read[") || field.starts_with("fs.write[")
                    }
                    Parameter::Repo { .. } => field.starts_with("git.read["),
                    Parameter::Url { .. } => {
                        field.starts_with("net.fetch[") && field.ends_with("].host")
                    }
                    Parameter::Duration { max, .. } => {
                        if field == "trigger.schedule.interval"
                            && duration_ms(max).unwrap()
                                > crate::schedule::MAX_INTERVAL_SECS as i64 * 1000
                        {
                            return Err(bound(
                                format!("params.{name}.max"),
                                "interval maximum exceeds 365d",
                            ));
                        }
                        field == "trigger.schedule.interval"
                    }
                    Parameter::Timestamp { .. } => field == "trigger.schedule.at",
                    Parameter::Cron { .. } => field == "trigger.schedule.cron",
                    Parameter::Tz { .. } => field == "trigger.schedule.tz",
                    Parameter::Enum { values } if module_field(field) => {
                        for value in values {
                            crate::manifest::check_module_name(field, value)
                                .map_err(|_| module_choice_error(field, value))?;
                        }
                        true
                    }
                    Parameter::String { .. } | Parameter::Enum { .. } => {
                        field.starts_with("trigger.events[") && field.contains("].match.")
                    }
                    _ => false,
                };
                if !fits {
                    return Err(placeholder(field));
                }
            }
            Value::Object(object) => {
                for (name, value) in object {
                    // The author declaration is checked at intake, not interpreted
                    // as a placeholder even when reading an older stored value.
                    if field.is_empty() && name == "ends" {
                        continue;
                    }
                    let child = if field.is_empty() {
                        name.clone()
                    } else {
                        format!("{field}.{name}")
                    };
                    visit(value, &child, decls)?;
                }
            }
            Value::Array(items) => {
                for (index, value) in items.iter().enumerate() {
                    visit(value, &format!("{field}[{index}]"), decls)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    visit(
        &serde_json::to_value(manifest).expect("manifest serializes"),
        "",
        &decls,
    )?;
    if let Some(spec) = &manifest.trigger.schedule
        && spec.cron.is_none()
        && spec.tz.as_deref().is_some_and(is_placeholder)
    {
        return Err(placeholder("trigger.schedule.tz"));
    }
    if let Some(spec) = &manifest.trigger.schedule
        && let Some(at) = &spec.at
    {
        if !is_placeholder(at) {
            return Err(placeholder("trigger.schedule.at"));
        }
        if spec.tz.is_some() {
            return Err(placeholder("trigger.schedule.tz"));
        }
        if spec.each_cap.is_some() {
            return Err(placeholder("trigger.schedule.each_cap"));
        }
        if spec.missed != crate::schedule::Missed::Once {
            return Err(placeholder("trigger.schedule.missed"));
        }
    }
    Ok(())
}

fn declared_default<'a>(manifest: &'a Manifest, name: &str) -> Option<&'a Value> {
    manifest.params.as_ref()?.get(name)?.get("default")
}

fn is_local_default(decl: &Parameter, value: &Value) -> bool {
    matches!(decl, Parameter::Tz { .. }) && value.as_str() == Some("local")
}

/// An ensured copy cannot use parameters to change grants or event filters.
/// Its settings can only affect timing or be unused by the manifest.
pub fn ensure_template_eligible(manifest: &Manifest) -> bool {
    let Some(params) = &manifest.params else {
        return false;
    };
    params.values().all(|decl| decl.get("default").is_some())
        && !manifest
            .fs
            .iter()
            .any(|fs| fs.read.iter().chain(&fs.write).any(|p| is_placeholder(p)))
        && !manifest
            .git
            .iter()
            .any(|git| git.read.iter().any(|p| is_placeholder(p)))
        && !manifest
            .net
            .iter()
            .any(|net| net.fetch.iter().any(|g| is_placeholder(&g.host)))
        && !manifest.ops.iter().any(|op| is_placeholder(&op.module))
        && !manifest.trigger.events.iter().flatten().any(|event| {
            is_placeholder(&event.module)
                || event
                    .header_match
                    .values()
                    .any(|pattern| is_placeholder(pattern))
        })
}

/// The values that the ensured copy `flow` runs with at the version of
/// `manifest`. On a change of the version it keeps each stored value that the
/// new version still takes. Every other setting gets the new version's default.
pub(crate) fn ensured_values(
    flow: &str,
    manifest: &Manifest,
    stored: Option<&str>,
    same_version: bool,
    now: i64,
) -> Result<Option<Value>, crate::packages::PackageError> {
    use crate::packages::refused;

    if manifest.params.is_none() {
        return Ok(None);
    }
    if !ensure_template_eligible(manifest) {
        return Err(refused("package_has_params"));
    }
    let mut kept = serde_json::Map::new();
    if let Some(stored) = stored {
        let values: Value = serde_json::from_str(stored)
            .map_err(|error| crate::CoreError::Corrupt(format!("ensure copy params: {error}")))?;
        if same_version {
            return Ok(Some(values));
        }
        let decls = declarations(manifest).map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
        let projects = ProjectFolders::default();
        for (name, value) in values.as_object().into_iter().flatten() {
            let fits = decls.get(name).is_some_and(|decl| {
                canonical_value(manifest, name, decl, value, now, false, &projects).as_ref()
                    == Some(value)
            });
            if fits {
                kept.insert(name.clone(), value.clone());
            } else {
                tracing::warn!(target: "templates", flow_id = flow, version = manifest.version, param = %name, "a new version of an automation doesn't take a setting of its copy; the copy goes on with the new version's default");
            }
        }
    }
    // The computer's time zone is read again only for a zone that isn't kept.
    validate_values(manifest, &Value::Object(kept), now)
        .map(Some)
        .map_err(|error| refused(error.code))
}

pub(crate) fn ensured_live_for(
    conn: &rusqlite::Connection,
    package: &str,
    agent: &str,
) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flows f
         LEFT JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package
           AND c.agent_id=f.owner AND c.version=f.approved_version AND c.intent='on'
         WHERE f.package=?1 AND f.owner=?2 AND f.approved_version IS NOT NULL AND f.removed=0
           AND COALESCE(f.params,c.params) IS NOT NULL)",
        rusqlite::params![package, agent],
        |r| r.get(0),
    )?)
}

/// The copy of a template that Agent Coordination keeps for an agent, as
/// `flow.instantiate` finds it.
enum EnsuredCopy {
    Missing,
    /// It is set up, but something has to happen before it can run.
    Waits,
    /// It has this approved version. It can still be switched off.
    Serves(Box<Manifest>),
}

fn ensured_copy(
    conn: &rusqlite::Connection,
    package: &str,
    agent: &str,
) -> crate::Result<EnsuredCopy> {
    let flow = crate::packages::instance_id(package, agent);
    // A copy that came with a move keeps its schedule until it is approved here.
    // Then the schedule decides which of the runs missed since the move are made
    // up for. A copy from the Catalog comes switched off and without a version,
    // but with its values, until Agent Coordination asks for it here. That request
    // stores the first reply on this computer.
    let moved: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_pending WHERE flow_id=?1)
             OR EXISTS(SELECT 1 FROM catalog_copies c
                 JOIN catalog_ensure_generations g USING(package,agent_id)
                 WHERE c.flow_id=?1 AND c.intent='off' AND c.version IS NULL
                   AND c.params IS NOT NULL AND c.removed_by IS NULL
                   AND g.operation='ensure' AND g.reply IS NULL)",
        [&flow],
        |r| r.get(0),
    )?;
    if moved {
        return Ok(EnsuredCopy::Waits);
    }
    if !ensured_live_for(conn, package, agent)? {
        let asked: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_copies c JOIN catalog_copy_cards a USING(flow_id)
             WHERE c.package=?1 AND c.agent_id=?2 AND c.intent='on'
               AND a.state='pending' AND a.origin<>'update')",
            [package, agent],
            |r| r.get(0),
        )?;
        return Ok(if asked {
            EnsuredCopy::Waits
        } else {
            EnsuredCopy::Missing
        });
    }
    let Some(approved) = crate::install::approved(conn, &flow)? else {
        return Ok(EnsuredCopy::Missing);
    };
    let manifest = Manifest::parse_stored(&approved.manifest)
        .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
    Ok(if ensure_template_eligible(&manifest) {
        EnsuredCopy::Serves(Box::new(manifest))
    } else {
        EnsuredCopy::Missing
    })
}

/// Whether `flow`, or any if it is `None`, is a live instance of `package` that
/// `agent` has besides an ensured copy.
fn has_instance(
    conn: &rusqlite::Connection,
    package: &str,
    agent: &str,
    flow: Option<&str>,
    now: i64,
) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM template_instances t JOIN flows f USING(flow_id)
         WHERE f.package=?1 AND f.owner=?2 AND f.removed=0 AND t.expires_at>?3
           AND (?4 IS NULL OR f.flow_id=?4))",
        rusqlite::params![package, agent, now, flow],
        |r| r.get(0),
    )?)
}

/// Whether an instantiation of the template with `manifest` by its agent sets
/// the values of the copy that Agent Coordination keeps for it: a second copy
/// can't exist, and the values affect nothing but the timing.
pub fn sets_ensured_copy(manifest: &Manifest) -> bool {
    policy(manifest).is_ok_and(|limits| limits.max_per_agent == 1)
        && agent_instantiable(manifest)
        && ensure_template_eligible(manifest)
}

/// Check defaults only on intake: today's time and filesystem must not make
/// a previously approved manifest unreadable. Copies recheck their values.
/// A path default must be under a literal root: which projects a computer has
/// is no property of the manifest, so `$projects` never admits a default.
pub(crate) fn check_defaults(manifest: &Manifest, now: i64) -> Result<(), ManifestError> {
    for (name, decl) in declarations(manifest)? {
        if let Some(value) = declared_default(manifest, &name)
            && !is_local_default(&decl, value)
            && (value.as_str() == Some("local")
                || canonical_value(
                    manifest,
                    &name,
                    &decl,
                    value,
                    now,
                    false,
                    &ProjectFolders::default(),
                )
                .is_none())
        {
            return Err(bound(
                format!("params.{name}"),
                "default is outside its bounds",
            ));
        }
    }
    Ok(())
}

pub(crate) fn default_words(kind: Option<&str>, value: &Value) -> String {
    match (kind, value.as_str()) {
        (Some("tz"), Some("local")) => "this computer's time zone".into(),
        (_, Some("")) => "empty text".into(),
        (_, Some(text)) => text.into(),
        _ => value.to_string(),
    }
}

pub(crate) fn timestamp(text: &str) -> Option<jiff::Timestamp> {
    let bytes = text.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
        || ![0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18]
            .iter()
            .all(|&index| bytes[index].is_ascii_digit())
    {
        return None;
    }
    let mut suffix = &text[19..];
    if let Some(fraction) = suffix.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=3).contains(&digits) {
            return None;
        }
        suffix = &fraction[digits..];
    }
    let offset = suffix.as_bytes();
    let numeric_offset = offset.len() == 6
        && matches!(offset[0], b'+' | b'-')
        && offset[1..3].iter().all(u8::is_ascii_digit)
        && offset[3] == b':'
        && offset[4..6].iter().all(u8::is_ascii_digit)
        && &offset[1..3] <= b"23".as_slice()
        && &offset[4..6] <= b"59".as_slice()
        && suffix != "-00:00";
    if !matches!(suffix, "Z" | "z") && !numeric_offset {
        return None;
    }
    text.parse().ok()
}

fn canonical_timestamp(at: jiff::Timestamp) -> String {
    let base = at.strftime("%Y-%m-%dT%H:%M:%S");
    let millis = at.as_millisecond().rem_euclid(1000);
    if millis == 0 {
        format!("{base}Z")
    } else {
        format!("{base}.{millis:03}Z")
    }
}

fn canonical_cron(text: &str, max_per_day: u32) -> Option<String> {
    let fields = text.split_whitespace().collect::<Vec<_>>();
    if fields.len() != 5 || !fields[0].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let text = fields.join(" ");
    let parsed = schedule_spec::cron(&text).ok()?;
    // Count the permitted hours and minutes independently of the date; a
    // weekly or monthly restriction cannot make a busy day less busy.
    let hours = (0..24)
        .filter(|&hour| matches!(parsed.pattern.hour_match(hour), Ok(true)))
        .count();
    let minutes = (0..60)
        .filter(|&minute| matches!(parsed.pattern.minute_match(minute), Ok(true)))
        .count();
    (hours * minutes <= max_per_day as usize).then_some(text)
}

/// Compile the timing shape using bounds or fixed samples in place of settings.
/// Only the copy changes; approval hashes the original manifest with its placeholders.
pub(crate) fn validation_schedule(
    manifest: &Manifest,
    spec: &ScheduleSpec,
) -> Result<ScheduleSpec, ManifestError> {
    let mut spec = spec.clone();
    let decls = declarations(manifest)?;
    if let Some(interval) = &spec.interval
        && let Some(Parameter::Duration { min, .. }) =
            interval.strip_prefix("$params.").and_then(|n| decls.get(n))
    {
        spec.interval = Some(min.clone());
    }
    if spec.at.as_ref().is_some_and(|at| is_placeholder(at)) {
        spec.at = Some("2026-11-01T09:00:00Z".into());
    }
    if spec.cron.as_deref().is_some_and(is_placeholder) {
        spec.cron = Some("0 9 * * *".into());
    }
    if spec.tz.as_deref().is_some_and(is_placeholder) {
        spec.tz = Some("UTC".into());
    }
    Ok(spec)
}

/// Stable JSON for the validated scalar parameter values, ordered by UTF-8 keys.
pub fn canonical_params(values: &Value) -> String {
    let ordered: BTreeMap<_, _> = values
        .as_object()
        .expect("validated params are an object")
        .iter()
        .collect();
    serde_json::to_string(&ordered).expect("parameter values serialize")
}

pub fn instance_id(template: &str, agent: &str, values: &Value) -> String {
    let p = canonical_params(values);
    let mut h = blake3::Hasher::new();
    h.update(b"basal-template-instance-v1\0");
    for bytes in [template.as_bytes(), agent.as_bytes(), p.as_bytes()] {
        h.update(&(bytes.len() as u64).to_le_bytes());
        h.update(bytes);
    }
    format!("{template}_{}", &h.finalize().to_hex()[..16])
}

#[derive(Debug)]
pub struct Refusal {
    pub code: &'static str,
    pub message: Option<String>,
    pub detail: Value,
}

enum ParameterProblem<'a> {
    Unknown,
    Missing(&'a Parameter),
    OutOfBounds(&'a Parameter),
    MissingTimeZone(&'a Parameter),
    TimeOutOfBounds(&'a Parameter, &'a str),
    /// A usable path that is in no registered project.
    OutsideProjects(&'a Parameter, &'a [String]),
    /// The same, on a computer where no project has a folder yet.
    NoProjects(&'a Parameter, &'a [String]),
}

fn duration_words(text: &str) -> String {
    let (amount, unit) = text.split_at(text.len() - 1);
    let unit = match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        _ => unreachable!("registered duration units were validated"),
    };
    let amount = amount.trim_start_matches('0');
    let plural = if amount == "1" { "" } else { "s" };
    format!("{amount} {unit}{plural}")
}

/// Where a path or repo value may be, as creation refusals word it.
fn describe_roots(under: &[String]) -> String {
    let literal: Vec<_> = under.iter().filter(|root| *root != PROJECTS).collect();
    match (literal.len() < under.len(), literal.is_empty()) {
        (false, _) => format!("under {literal:?}"),
        (true, true) => "in a project on this computer".into(),
        (true, false) => format!("in a project on this computer or under {literal:?}"),
    }
}

fn describe_parameter(decl: &Parameter) -> String {
    match decl {
        Parameter::Path { under } => format!("file path {}", describe_roots(under)),
        Parameter::Repo { under } => format!("Git repository {}", describe_roots(under)),
        Parameter::Url { hosts } => format!("HTTPS URL on {}", hosts.join(", ")),
        Parameter::Duration { min, max } => format!("duration from `{min}` to `{max}`"),
        Parameter::Integer { min, max } => format!("whole number from {min} to {max}"),
        Parameter::String { max_bytes } => format!("text, up to {max_bytes} bytes"),
        Parameter::Enum { values } => format!("text, one of {values:?}"),
        Parameter::Timestamp { max_ahead } => format!(
            "time like 2026-11-26T16:33:30Z or 2026-11-26T17:33:30+01:00, up to {} ahead",
            duration_words(max_ahead)
        ),
        Parameter::Cron { max_per_day } => {
            let runs = if *max_per_day == 1 { "run" } else { "runs" };
            format!("five-field cron with one minute and up to {max_per_day} {runs} a day")
        }
        Parameter::Tz { values } => match values {
            Some(values) => format!("IANA time zone, one of {values:?}"),
            None => "any canonical IANA time zone".into(),
        },
    }
}

/// Every declared parameter with what it accepts, for a caller choosing values.
pub fn parameter_list(manifest: &Manifest) -> Result<String, ManifestError> {
    declarations(manifest).map(|decls| describe_parameters(manifest, &decls))
}

/// Every declared parameter, and whether a call without it is refused, as
/// [`resolve_values`] does for one without a default.
pub(crate) fn parameter_needs(manifest: &Manifest) -> Vec<(String, bool)> {
    let names = manifest.params.iter().flatten().map(|(name, _)| name);
    names
        .map(|name| (name.clone(), declared_default(manifest, name).is_none()))
        .collect()
}

fn describe_parameters(manifest: &Manifest, decls: &BTreeMap<String, Parameter>) -> String {
    decls
        .iter()
        .map(|(name, decl)| {
            let mut description = describe_parameter(decl);
            if let Some(value) = declared_default(manifest, name) {
                let kind = matches!(decl, Parameter::Tz { .. }).then_some("tz");
                description.push_str(&format!(", default {}", default_words(kind, value)));
            }
            format!("{name} ({description})")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A template may be installed before any of its folders exists. Then no path
/// can meet the bound, so the refusal names the folders instead. `$projects`
/// is no folder; [`outside_projects`] explains a refusal under it.
fn missing_roots(bound: &Parameter) -> Option<String> {
    let (Parameter::Path { under } | Parameter::Repo { under }) = bound else {
        return None;
    };
    under
        .iter()
        .all(|root| root != PROJECTS && basal_host::builtins::canonical_root(root).is_none())
        .then(|| under.join(" or "))
}

fn parameter_refusal(
    manifest: &Manifest,
    decls: &BTreeMap<String, Parameter>,
    name: &str,
    problem: ParameterProblem<'_>,
) -> Refusal {
    let template = &manifest.id;
    #[derive(Serialize)]
    struct Declaration<'a> {
        name: &'a str,
        #[serde(flatten)]
        bound: &'a Parameter,
    }

    let (code, bound, problem) = match problem {
        ParameterProblem::Unknown => (
            "param_unknown",
            None,
            format!("parameter `{name}` is not one of {template}'s parameters."),
        ),
        ParameterProblem::Missing(bound) => (
            "param_missing",
            Some(bound),
            format!("required parameter `{name}` is missing for {template}."),
        ),
        ParameterProblem::OutOfBounds(bound) => (
            "param_out_of_bounds",
            Some(bound),
            match missing_roots(bound) {
                Some(roots) => format!(
                    "parameter `{name}` can't be used for {template} yet: this computer has no folder {roots}."
                ),
                None => format!("parameter `{name}` does not meet the bounds for {template}."),
            },
        ),
        ParameterProblem::MissingTimeZone(bound) => (
            "param_out_of_bounds",
            Some(bound),
            format!(
                "`{name}` needs a time zone: write 2027-01-03T08:15:00Z or 2027-01-03T09:15:00+01:00."
            ),
        ),
        ParameterProblem::TimeOutOfBounds(bound, max_ahead) => (
            "param_out_of_bounds",
            Some(bound),
            format!(
                "`{name}` is out of bounds: it must be from now to {} ahead.",
                duration_words(max_ahead)
            ),
        ),
        ParameterProblem::OutsideProjects(bound, under) => (
            "param_out_of_bounds",
            Some(bound),
            format!(
                "parameter `{name}` must be {}, and this path isn't.",
                describe_roots(under)
            ),
        ),
        ParameterProblem::NoProjects(bound, under) => (
            "param_out_of_bounds",
            Some(bound),
            format!(
                "parameter `{name}` must be {}, and no project has a folder here yet. Add the folder to a project first.",
                describe_roots(under)
            ),
        ),
    };
    let params: Vec<_> = decls
        .iter()
        .map(|(name, bound)| Declaration { name, bound })
        .collect();
    let message = if params.is_empty() {
        format!("{problem} {template} takes no parameters.")
    } else {
        let list = describe_parameters(manifest, decls);
        let requirement = if params
            .iter()
            .any(|p| declared_default(manifest, p.name).is_some())
        {
            "Parameters without a default are required."
        } else {
            "All parameters are required."
        };
        format!("{problem} {template} takes: {list}. {requirement}")
    };
    Refusal {
        code,
        message: Some(message),
        detail: json!({"param": name, "bound": bound, "params": params}),
    }
}

/// Canonical path resolution shared with the host's per-access checks.
pub fn resolved_path(text: &str) -> Option<std::path::PathBuf> {
    basal_host::builtins::resolved_path(text)
}

fn is_repository(path: &std::path::Path) -> bool {
    let dot_git = path.join(".git");
    let git_dir = if dot_git.is_dir() {
        dot_git
    } else if dot_git.is_file() {
        let Some(text) = repository_pointer(&dot_git) else {
            return false;
        };
        let Some(dir) = text.trim().strip_prefix("gitdir: ") else {
            return false;
        };
        path.join(dir)
    } else {
        path.to_owned()
    };
    let common = repository_pointer(&git_dir.join("commondir"))
        .map(|dir| git_dir.join(dir.trim()))
        .unwrap_or_else(|| git_dir.clone());
    git_dir.join("HEAD").is_file()
        && common.join("objects").is_dir()
        && common.join("refs").is_dir()
}

fn repository_pointer(path: &std::path::Path) -> Option<String> {
    use std::io::Read;
    // Git layout pointers contain paths, not arbitrary file bodies. Limit the
    // read itself so malformed markers cannot allocate unbounded creation input.
    const LIMIT: u64 = 1024 * 1024;
    let mut text = String::new();
    std::fs::File::open(path)
        .ok()?
        .take(LIMIT + 1)
        .read_to_string(&mut text)
        .ok()?;
    (text.len() as u64 <= LIMIT).then_some(text)
}

/// [`validate_values_in`] for a template without a parameter bound to the
/// registered projects. A path under such a bound is refused.
pub fn validate_values(manifest: &Manifest, values: &Value, now: i64) -> Result<Value, Refusal> {
    validate_values_in(manifest, values, now, &ProjectFolders::default())
}

/// Checks the union of supplied and declared names in byte order, reporting only
/// its first failure. Returned values are canonical; paths resolve to their effective grants.
/// `projects` holds the registered project folders (see [`crate::project_folders::needed`]).
pub fn validate_values_in(
    manifest: &Manifest,
    values: &Value,
    now: i64,
    projects: &ProjectFolders,
) -> Result<Value, Refusal> {
    resolve_values(
        manifest,
        values,
        now,
        false,
        projects,
        schedule_spec::system_zone_name,
    )
    .map(|(values, _)| values)
}

/// The refusal for a request that needs the registered project folders while
/// they can't be read. It says nothing about the supplied path.
pub fn project_folders_unavailable() -> Refusal {
    Refusal {
        code: "project_folders_unavailable",
        message: Some(
            "The folders of this computer's projects can't be read right now. Nothing was created; try again in a moment.".into(),
        ),
        detail: json!({"retryable": true}),
    }
}

/// A backup has the values that the original computer already resolved.
/// Treat a past timestamp as an existing setting, as for a moved instance.
pub(crate) fn check_saved_values(
    manifest: &Manifest,
    values: &Value,
    now: i64,
    projects: &ProjectFolders,
) -> Result<Value, Refusal> {
    resolve_values(
        manifest,
        values,
        now,
        true,
        projects,
        schedule_spec::system_zone_name,
    )
    .map(|(values, _)| values)
}

fn resolve_values(
    manifest: &Manifest,
    values: &Value,
    now: i64,
    set_before: bool,
    projects: &ProjectFolders,
    system_zone: impl FnOnce() -> Option<String>,
) -> Result<(Value, Vec<Value>), Refusal> {
    let decls = declarations(manifest).expect("registered bounds were validated");
    let Some(object) = values.as_object() else {
        return Err(Refusal {
            code: "invalid_params",
            message: None,
            detail: json!({"field":"params"}),
        });
    };
    let names: BTreeSet<_> = decls.keys().chain(object.keys()).collect();
    let local = std::cell::LazyCell::new(system_zone);
    let mut warnings = Vec::new();
    let mut validated = serde_json::Map::new();
    for name in names {
        let refuse = |problem| parameter_refusal(manifest, &decls, name, problem);
        let decl = decls
            .get(name)
            .ok_or_else(|| refuse(ParameterProblem::Unknown))?;
        let check =
            |value: &Value| canonical_value(manifest, name, decl, value, now, set_before, projects);
        let supplied = object.get(name);
        let canonical = if let Some(value) = supplied {
            check(value)
        } else if let Some(value) = declared_default(manifest, name) {
            if is_local_default(decl, value) {
                let resolved = local.as_ref().and_then(|zone| check(&json!(zone)));
                Some(match resolved {
                    Some(zone) => zone,
                    None => {
                        let utc = check(&json!("UTC"))
                            .ok_or_else(|| refuse(ParameterProblem::Missing(decl)))?;
                        warnings.push(
                            json!({"code":"local_zone_unresolved","param":name,"used":"UTC"}),
                        );
                        utc
                    }
                })
            } else {
                check(value)
            }
        } else {
            return Err(refuse(ParameterProblem::Missing(decl)));
        };
        let canonical = canonical.ok_or_else(|| {
            refuse(
                supplied
                    .and_then(|value| match (decl, value.as_str()) {
                        (Parameter::Timestamp { max_ahead }, Some(text)) => {
                            if timestamp(text).is_some() {
                                Some(ParameterProblem::TimeOutOfBounds(decl, max_ahead))
                            } else if timestamp(&format!("{text}Z")).is_some()
                                || (text.len() == 10
                                    && timestamp(&format!("{text}T00:00:00Z")).is_some())
                            {
                                Some(ParameterProblem::MissingTimeZone(decl))
                            } else {
                                None
                            }
                        }
                        _ => None,
                    })
                    .or_else(|| supplied.and_then(|value| outside_projects(decl, value, projects)))
                    .unwrap_or(ParameterProblem::OutOfBounds(decl)),
            )
        })?;
        validated.insert(name.clone(), canonical);
    }
    Ok((Value::Object(validated), warnings))
}

/// Whether canonical `path` is inside one of the `under` roots.
fn is_under(path: &std::path::Path, under: &[String], projects: &ProjectFolders) -> bool {
    under.iter().any(|root| {
        if root == PROJECTS {
            projects.containing(path).next().is_some()
        } else {
            basal_host::builtins::canonical_root(root).is_some_and(|root| path.starts_with(root))
        }
    })
}

/// Why a refused value isn't in a project, when that is the reason. The answer
/// never says which folders the projects have.
fn outside_projects<'a>(
    decl: &'a Parameter,
    value: &Value,
    projects: &ProjectFolders,
) -> Option<ParameterProblem<'a>> {
    let (Parameter::Path { under } | Parameter::Repo { under }) = decl else {
        return None;
    };
    let path = value.as_str().and_then(resolved_path)?;
    if !uses_projects(decl) || is_under(&path, under, projects) {
        return None;
    }
    Some(if projects.is_empty() && under.len() == 1 {
        ParameterProblem::NoProjects(decl, under)
    } else {
        ParameterProblem::OutsideProjects(decl, under)
    })
}

/// The value in its one stored form, or `None` if it is outside its bounds. With
/// `set_before`, the value belongs to an instance that exists already, so a time
/// in it may have passed since.
#[allow(clippy::too_many_arguments)]
fn canonical_value(
    manifest: &Manifest,
    name: &str,
    decl: &Parameter,
    value: &Value,
    now: i64,
    set_before: bool,
    projects: &ProjectFolders,
) -> Option<Value> {
    let mut canonical = value.clone();
    let fits = match decl {
        Parameter::Path { under } | Parameter::Repo { under } => {
            value.as_str().and_then(resolved_path).is_some_and(|real| {
                let inside = is_under(&real, under, projects);
                if let Some(text) = real.to_str() {
                    canonical = Value::String(text.into());
                } else {
                    return false;
                }
                inside && (!matches!(decl, Parameter::Repo { .. }) || is_repository(&real))
            })
        }
        Parameter::Url { hosts } => value
            .as_str()
            .and_then(|s| basal_host::builtins::net::parse_url(s).ok())
            .is_some_and(|url| {
                hosts
                    .iter()
                    .any(|host| host.eq_ignore_ascii_case(&url.host))
            }),
        Parameter::Duration { min, max } => value
            .as_str()
            .and_then(duration_ms)
            .is_some_and(|ms| ms >= duration_ms(min).unwrap() && ms <= duration_ms(max).unwrap()),
        Parameter::Integer { min, max } => value.as_i64().is_some_and(|n| n >= *min && n <= *max),
        Parameter::String { max_bytes } => value
            .as_str()
            .is_some_and(|s| s.len() <= *max_bytes && !s.chars().any(char::is_control)),
        Parameter::Enum { values } => value
            .as_str()
            .is_some_and(|s| values.iter().any(|v| v == s)),
        Parameter::Timestamp { max_ahead } => {
            value.as_str().and_then(timestamp).is_some_and(|at| {
                canonical = Value::String(canonical_timestamp(at));
                (set_before || at.as_millisecond() >= now)
                    && at
                        .as_millisecond()
                        .checked_sub(now)
                        .is_some_and(|ahead| ahead <= duration_ms(max_ahead).unwrap())
            })
        }
        Parameter::Cron { max_per_day } => value
            .as_str()
            .and_then(|text| canonical_cron(text, *max_per_day))
            .is_some_and(|text| {
                canonical = Value::String(text);
                true
            }),
        Parameter::Tz { values } => value.as_str().is_some_and(|zone| {
            schedule_spec::zone(zone).is_ok()
                && values
                    .as_ref()
                    .is_none_or(|zones| zones.iter().any(|z| z == zone))
        }),
    };
    let used_as_pattern = manifest.trigger.events.iter().flatten().any(|event| {
        event
            .header_match
            .values()
            .any(|pattern| pattern.strip_prefix("$params.") == Some(name))
    });
    let fits = if used_as_pattern {
        fits && value
            .as_str()
            .is_some_and(crate::manifest::valid_header_pattern)
    } else {
        fits
    };
    fits.then_some(canonical)
}

/// Records path boundaries for validated values, shared by instances and previews.
/// `projects` must be the folders the values were validated with. Only those
/// around the value are recorded, so a guard never lists a person's projects.
pub fn grant_guards(
    manifest: &Manifest,
    values: &Value,
    projects: &ProjectFolders,
) -> Vec<basal_host::builtins::TemplateRoot> {
    let granted: BTreeSet<_> = manifest
        .roots()
        .into_iter()
        .filter_map(|(_, root)| root.strip_prefix("$params.").map(str::to_owned))
        .collect();
    declarations(manifest)
        .expect("validated declarations")
        .into_iter()
        .filter_map(|(name, decl)| {
            if !granted.contains(&name) {
                return None;
            }
            let under = match decl {
                Parameter::Path { under } | Parameter::Repo { under } => under,
                _ => return None,
            };
            let root = values[&name].as_str().expect("validated path").to_owned();
            let mut folders = Vec::new();
            for entry in &under {
                if entry == PROJECTS {
                    let around = projects.containing(std::path::Path::new(&root));
                    folders.extend(around.map(std::path::Path::to_path_buf));
                } else {
                    folders.extend(basal_host::builtins::canonical_root(entry));
                }
            }
            let under = folders
                .iter()
                .filter_map(|folder| folder.to_str().map(str::to_owned))
                .collect();
            Some(basal_host::builtins::TemplateRoot {
                param: name,
                existed: std::path::Path::new(&root).exists(),
                root,
                under,
            })
        })
        .collect()
}

/// Substitutes only validated grant, timing and header-filter slots, never arbitrary manifest
/// text. The stored manifest and its hash remain the exact approved bytes.
pub fn effective(manifest: &mut Manifest, values: &Value) {
    let replace = |slot: &mut String, host: bool| {
        if let Some(name) = slot.strip_prefix("$params.") {
            let value = values[name].as_str().expect("validated placeholder type");
            *slot = if host {
                basal_host::builtins::net::parse_url(value)
                    .expect("validated URL")
                    .host
            } else {
                value.into()
            };
        }
    };
    if let Some(fs) = &mut manifest.fs {
        for root in fs.read.iter_mut().chain(fs.write.iter_mut()) {
            replace(root, false);
        }
    }
    if let Some(git) = &mut manifest.git {
        for root in &mut git.read {
            replace(root, false);
        }
    }
    if let Some(net) = &mut manifest.net {
        for grant in &mut net.fetch {
            replace(&mut grant.host, true);
        }
    }
    if let Some(schedule) = &mut manifest.trigger.schedule {
        if let Some(interval) = &mut schedule.interval {
            replace(interval, false);
        }
        if let Some(at) = &mut schedule.at {
            replace(at, false);
        }
        if let Some(cron) = &mut schedule.cron {
            replace(cron, false);
        }
        if let Some(tz) = &mut schedule.tz {
            replace(tz, false);
        }
    }
    if let Some(events) = &mut manifest.trigger.events {
        for event in events {
            replace(&mut event.module, false);
            for pattern in event.header_match.values_mut() {
                replace(pattern, false);
            }
        }
    }
    for grant in &mut manifest.ops {
        replace(&mut grant.module, false);
    }
    manifest.normalize_stored_modules();
}

#[derive(Debug)]
pub enum TemplateError {
    Refused(Refusal),
    Store(crate::CoreError),
}
impl From<crate::CoreError> for TemplateError {
    fn from(error: crate::CoreError) -> Self {
        Self::Store(error)
    }
}
impl From<rusqlite::Error> for TemplateError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error.into())
    }
}
impl From<Refusal> for TemplateError {
    fn from(error: Refusal) -> Self {
        Self::Refused(error)
    }
}
fn refused(code: &'static str, detail: Value) -> TemplateError {
    TemplateError::Refused(Refusal {
        code,
        message: None,
        detail,
    })
}

fn moved(target: &str) -> TemplateError {
    Refusal {
        code: "template_moved",
        message: Some(format!("the template has moved to {target}")),
        detail: json!({"use":target}),
    }
    .into()
}

fn version_refused(code: &'static str) -> TemplateError {
    let detail = if matches!(code, "version_pending" | "identity_unavailable") {
        json!({"retryable": true})
    } else {
        Value::Null
    };
    refused(code, detail)
}

/// The refusal for an agent that the registry doesn't know, or that couldn't be
/// looked up.
fn agent_refusal<E>(
    known: &std::result::Result<Option<String>, E>,
    agent: &str,
) -> Option<TemplateError> {
    match known {
        Ok(Some(id)) if id == agent => None,
        Ok(_) => Some(refused("agent_unknown", Value::Null)),
        Err(_) => Some(TemplateError::Refused(Refusal {
            code: basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE,
            message: Some(
                "Automations couldn't check the list of Fonsos. This request didn't create or change an automation. Try again in a few seconds.".into(),
            ),
            detail: json!({"retryable": true}),
        })),
    }
}

/// A second copy would run beside the first one as soon as that one may run.
fn copy_waits(template: &str) -> TemplateError {
    Refusal {
        code: "instance_limit_reached",
        message: Some(format!(
            "You already have the one copy of {template:?} that a Fonso can have, but it doesn't run yet, for example because the person hasn't approved it. Nothing was changed. Set its values once it runs."
        )),
        detail: json!({"limit": 1, "scope": "agent"}),
    }
    .into()
}

/// The package id or Catalog name to start for `requested`, which may be a short
/// id. An id whose recorded successor is the package with that short id stays as
/// it is: the reply then tells the caller that the template moved.
fn requested_package(conn: &rusqlite::Connection, requested: &str) -> crate::Result<String> {
    if requested.starts_with('@') {
        return Ok(requested.to_owned());
    }
    let package = crate::template_menu::start_id(conn, requested)?;
    let successor = crate::packages::superseded_by(conn, requested)?;
    Ok(if successor.as_ref() == Some(&package) {
        requested.to_owned()
    } else {
        package
    })
}

/// No version of `template` may run. A template that this computer has never
/// had needs another answer than one whose approval is missing.
fn none_approved(conn: &rusqlite::Connection, template: &str) -> crate::Result<TemplateError> {
    let known: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM package_versions WHERE package=?1)",
        [template],
        |row| row.get(0),
    )?;
    let (reason, message) = if known {
        (
            "not_approved",
            format!(
                "No version of {template:?} is approved on this computer. A person approves it on its card."
            ),
        )
    } else {
        (
            "not_installed",
            crate::catalog_templates::not_installed(conn, template)?,
        )
    };
    Ok(Refusal {
        code: "version_not_approved",
        message: Some(message),
        detail: json!({"template": template, "reason": reason}),
    }
    .into())
}

/// Why `flow` is stopped and what starts it again, both for the agent that owns
/// it. The first completes "because …", the second is a sentence without its
/// full stop.
fn stopped_words(conn: &rusqlite::Connection, flow: &str) -> crate::Result<(String, &'static str)> {
    use crate::install;
    if let Some(reason) = crate::agent_move::waiting::reason(conn, flow)? {
        return Ok(reason.words());
    }
    let record = install::flow(conn, flow)?;
    let record = record.as_ref();
    let by = record.and_then(|flow| flow.disabled_by.as_deref());
    let reason = record.and_then(|flow| flow.disabled_reason.as_deref());
    if let Some(by) = by {
        use crate::flow_actions::{OwnerPause, owner_pause, replacement_pause};
        let replacement = replacement_pause(conn, flow, by, reason)?;
        if let Some(pause) = owner_pause(conn, flow, by, replacement)? {
            let because = match pause {
                OwnerPause::Backup(_) => format!("it {}", pause.predicate()),
                OwnerPause::ComputerReplaced => "this computer was replaced".into(),
            };
            return Ok((because, OwnerPause::ADVICE));
        }
    }
    let (because, advice) = match by {
        Some(by)
            if install::is_operator(by)
                && reason == Some(operator_stop::REASON)
                && crate::decisions::resume::awaiting_resume(conn, flow)? =>
        {
            (
                "the person removed an automation for this target",
                "Don't create another copy. Wait for the person to press Resume",
            )
        }
        // Resuming the original watch does not lift a different copy's pause.
        // That copy can outlive its question.
        Some(by) if install::is_operator(by) && reason == Some(operator_stop::REASON) => (
            "this copy still needs the person's approval",
            "Don't create another copy. Only the person can press Resume for this copy in Flows",
        ),
        Some(by) if install::is_operator(by) => (
            "the person switched it off or removed it",
            "Ask them to press Resume under Flows",
        ),
        Some(by) if by.starts_with("agent:") => (
            "its own Fonso switched it off",
            "Switch it on again with the flow tool's enable action",
        ),
        Some(install::RUNTIME_ACTOR) => (
            "it ran far too often",
            "Find out why, and ask the person to press Resume under Flows",
        ),
        Some(by) if install::basal_disable(by) && reason == Some("grant_lost") => (
            "it lost a permission that it needs",
            "Ask the person to give the permission back",
        ),
        _ if crate::persona_off::instance_is_off(conn, flow)? => (
            "the persona it belongs to is switched off",
            "Ask the person to switch that persona on",
        ),
        _ => (
            "Automations stopped it",
            "Ask the person to look at it under Flows",
        ),
    };
    Ok((because.to_owned(), advice))
}

const CREATION_MISSING_PREFIX: &str = "creation_missing:";
// Exclusive upper bound of the prefix in the meta key's binary order.
const CREATION_MISSING_END: &str = "creation_missing;";

/// Where the lifetime of `flow` is noted for which the creation run is still to
/// be started, because the instance came back stopped by a person.
pub(crate) fn missing_creation_key(flow: &str) -> String {
    format!("{CREATION_MISSING_PREFIX}{flow}")
}

pub(crate) fn creation_source_key(flow: &str) -> String {
    format!("creation_source:{flow}")
}

/// A moved lifetime can have a higher local number but still owe its original
/// creation trigger. The binding is valid only for the local lifetime it names.
pub(crate) fn creation_source_incarnation(
    conn: &rusqlite::Connection,
    flow: &str,
) -> crate::Result<i64> {
    let (incarnation, binding): (i64, Option<String>) = conn.query_row(
        "SELECT t.incarnation,m.value FROM template_instances t
         LEFT JOIN meta m ON m.key=?2 WHERE t.flow_id=?1",
        rusqlite::params![flow, creation_source_key(flow)],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let Some(binding) = binding else {
        return Ok(incarnation);
    };
    // The source number identifies the setup run as `created:<source>`.
    // Ignore a binding for another lifetime, but never guess a damaged one:
    // using the local number instead could run setup twice.
    let damaged = || crate::CoreError::Corrupt("invalid creation trigger binding".into());
    let (bound, source) = binding.split_once(':').ok_or_else(damaged)?;
    let bound = bound.parse::<i64>().map_err(|_| damaged())?;
    let source = source.parse::<i64>().map_err(|_| damaged())?;
    if !(1..=bound).contains(&source) {
        return Err(damaged());
    }
    Ok(if bound == incarnation {
        source
    } else {
        incarnation
    })
}

fn owing_creation_sql() -> String {
    format!(
        "SELECT f.flow_id FROM meta m CROSS JOIN flows f ON f.flow_id=substr(m.key,length(?1)+1)
         JOIN template_instances t ON t.flow_id=f.flow_id
         WHERE m.key>=?1 AND m.key<?2 AND m.value=CAST(t.incarnation AS TEXT)
           AND f.state='enabled' AND f.removed=0 AND t.expires_at>?3 AND {}
         ORDER BY f.flow_id",
        crate::admission::execution_ready_sql("f.flow_id")
    )
}

/// The live instances that are switched on although their creation run is noted
/// as missing. That happens if an earlier build, which doesn't know the note, was
/// put back and switched the instance on, or if the run couldn't be admitted at
/// that moment. A move hold or a wait for home confirmation leaves the creation
/// run owed until the flow can start again.
fn owing_creation(conn: &rusqlite::Connection, now: i64) -> crate::Result<Vec<String>> {
    Ok(conn
        .prepare_cached(&owing_creation_sql())?
        .query_map(
            rusqlite::params![CREATION_MISSING_PREFIX, CREATION_MISSING_END, now],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?)
}

/// Whether the instance's current lifetime still lacks its creation run.
pub(crate) fn creation_missing(conn: &rusqlite::Connection, flow: &str) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta m JOIN template_instances t ON t.flow_id=?2
             WHERE m.key=?1 AND m.value=CAST(t.incarnation AS TEXT))",
        [missing_creation_key(flow).as_str(), flow],
        |r| r.get(0),
    )?)
}

/// Whether the creation run of the instance's current lifetime was admitted on
/// this computer. The record of a trigger outlives its run.
fn creation_admitted(conn: &rusqlite::Connection, flow: &str) -> crate::Result<bool> {
    let trigger = crate::run_admission::creation_trigger(creation_source_incarnation(conn, flow)?);
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM trigger_inbox WHERE flow_id=?1 AND trigger_id=?2)
             OR EXISTS(SELECT 1 FROM tombstones WHERE kind='trigger' AND key=?3)",
        rusqlite::params![flow, trigger, crate::admission::trigger_key(flow, &trigger)],
        |r| r.get(0),
    )?)
}

/// A review can start the original setup if it never ran. Do not start a
/// second setup for a lifetime already initialized by the backed-up store.
pub(crate) fn note_missing_creation_after_restore(
    tx: &rusqlite::Transaction<'_>,
    flow: &str,
) -> crate::Result<()> {
    use rusqlite::OptionalExtension;
    let Some(incarnation) = tx
        .query_row(
            "SELECT incarnation FROM template_instances WHERE flow_id=?1",
            [flow],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
    else {
        return Ok(());
    };
    let has_creation = crate::standing::approval_for_restore_review(tx, flow)?
        .and_then(|(_, approved)| Manifest::parse_stored(&approved.manifest).ok())
        .is_some_and(|manifest| manifest.trigger.on_create == Some(true));
    if has_creation && !creation_admitted(tx, flow)? {
        tx.execute(
            "INSERT INTO meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            rusqlite::params![missing_creation_key(flow), incarnation.to_string()],
        )?;
    }
    Ok(())
}

fn creation_failed(flow: &str, error: &crate::CoreError) {
    tracing::warn!(flow_id = %flow, %error, "an automation is switched on, but its first run can't be started");
}

fn creation_refused(
    tx: &rusqlite::Transaction<'_>,
    flow: &str,
    admission: &crate::admission::Admission,
) -> crate::Result<Option<TemplateError>> {
    use crate::admission::Admission;
    let refused = |reason: &str, message: String| {
        Ok(Some(TemplateError::Refused(Refusal {
            code: "on_create_not_admitted",
            message: Some(message),
            detail: json!({"reason":reason}),
        })))
    };
    let (reason, words) = match admission {
        Admission::Admitted { .. } | Admission::Duplicate { .. } | Admission::Tombstoned { .. } => {
            return Ok(None);
        }
        Admission::Disabled => {
            let (because, advice) = stopped_words(tx, flow)?;
            let reason = if crate::persona_off::instance_is_off(tx, flow)? {
                "persona_off"
            } else {
                "disabled"
            };
            return refused(
                reason,
                format!(
                    "Could not start the instance because {because}. {advice}, then start it again."
                ),
            );
        }
        Admission::Draining => ("draining", "Basal is draining runs"),
        Admission::NotApproved => ("not_approved", "the version is not approved"),
        Admission::RateLimited => ("rate_limited", "the instance reached its run rate limit"),
        Admission::StateBusy => (
            "state_busy",
            "a previous run still holds the instance's state",
        ),
        Admission::Frozen => ("frozen", "the instance is held for an agent move"),
        Admission::RestorePending => return Err(crate::CoreError::RestoreHomePending),
        Admission::ExchangedEventDuplicate => {
            return Err(crate::CoreError::Invalid(
                "creation admission returned an event duplicate".into(),
            ));
        }
    };
    refused(
        reason,
        format!("Could not start the instance because {words}. Try again when that changes."),
    )
}

/// Explanations for the tool text, not part of the management reply.
#[derive(Default)]
pub struct InstanceNotes {
    pub setup_kept: bool,
    pub extended_for_catch_up: bool,
    pub persona_managed: bool,
}

/// A request to start or repeat a regular template instance.
pub enum InstanceLifetimeRequest<'a> {
    /// An explicit duration, including for a template that allows no end.
    Dated(&'a str),
    /// Only a confirmed capability permits a new lifetime without an end.
    Omitted {
        without_end_capability: Option<bool>,
    },
}

enum InstanceStart<'a> {
    Requested(InstanceLifetimeRequest<'a>),
    Moved(&'a crate::agent_move::waiting::Waiting),
}

struct ExistingInstance {
    package: Option<String>,
    owner: Option<String>,
    approved_version: Option<u32>,
    removed: bool,
    params: Option<String>,
    end: Option<i64>,
    expiry_notified: Option<bool>,
    current_version: Option<u32>,
    removed_by: Option<String>,
    grant_guards: Option<String>,
    waiting_after_move: bool,
}

/// A moved copy carries its deadline. Only a finite copy staying at the
/// version it ran can keep a deadline beyond that version's current limit.
pub(crate) fn check_moved_lifetime(
    stored_end: i64,
    limit: TemplateLifetime,
    now: i64,
    same_version: bool,
) -> Result<(), Refusal> {
    let TemplateLifetime::Dated(max_ms) = limit else {
        return Ok(());
    };
    let message = match instance_deadline(stored_end) {
        None => "the instance has no end, but this version requires a finite lifetime",
        Some(end) if !same_version && end > now.saturating_add(max_ms) => {
            "the instance's remaining lifetime is longer than this version allows"
        }
        Some(_) => return Ok(()),
    };
    Err(Refusal {
        code: "lifetime_too_long",
        message: Some(message.into()),
        detail: Value::Null,
    })
}

fn requested_end(
    start: InstanceStart<'_>,
    limit: TemplateLifetime,
    now: i64,
    once_at: Option<jiff::Timestamp>,
    previous_end: Option<i64>,
    live: bool,
    same_version: bool,
) -> Result<(i64, bool), Refusal> {
    let catch_up = match (once_at, limit) {
        (Some(at), TemplateLifetime::Dated(max_ms)) => {
            Some(earliest_end(at.as_millisecond(), now, max_ms))
        }
        _ => None,
    };
    let InstanceStart::Requested(request) = start else {
        // Resuming a move carries the old end, not a new lifetime request.
        return Ok((
            previous_end.unwrap_or(now).max(catch_up.unwrap_or(now)),
            false,
        ));
    };
    let invalid_duration = || Refusal {
        code: "invalid_params",
        message: None,
        detail: json!({"field":"expires_in"}),
    };
    let too_long = || Refusal {
        code: "lifetime_too_long",
        message: None,
        detail: Value::Null,
    };
    let previous_deadline = previous_end.map(instance_deadline);
    if live && previous_deadline == Some(None) {
        let mut refusal = match (limit, &request) {
            (TemplateLifetime::UntilStopped, InstanceLifetimeRequest::Omitted { .. }) => {
                return Ok((NO_INSTANCE_END, false));
            }
            (TemplateLifetime::UntilStopped, _) => invalid_duration(),
            (TemplateLifetime::Dated(_), _) => too_long(),
        };
        refusal.message = Some("End the copy first, then request a finite lifetime.".into());
        return Err(refusal);
    }
    let text = match request {
        InstanceLifetimeRequest::Dated(text) => text,
        InstanceLifetimeRequest::Omitted {
            without_end_capability,
        } => {
            if matches!(limit, TemplateLifetime::Dated(_)) {
                return Err(Refusal {
                    message: Some(
                        "Missing expires_in. Specify how long this automation should run.".into(),
                    ),
                    ..invalid_duration()
                });
            }
            if live && let Some(Some(end)) = previous_deadline {
                return Ok((end, false));
            }
            if without_end_capability == Some(true) {
                return Ok((NO_INSTANCE_END, false));
            }
            return Err(Refusal {
                code: "version_not_approved",
                message: Some("Update Agent Coordination on this computer before starting a copy without an end.".into()),
                detail: Value::Null,
            });
        }
    };
    let lifetime = duration_ms(text).ok_or_else(invalid_duration)?;
    if let TemplateLifetime::Dated(max_ms) = limit
        && lifetime > max_ms
    {
        return Err(too_long());
    }
    let end = now
        .checked_add(lifetime)
        .filter(|&end| {
            limit != TemplateLifetime::UntilStopped
                || jiff::Timestamp::from_millisecond(end).is_ok()
        })
        .ok_or_else(invalid_duration)?;
    // A one-shot gets its catch-up window even if the request was shorter.
    let requested = catch_up.map_or(end, |minimum| end.max(minimum));
    let mut previous = previous_deadline.flatten();
    match limit {
        TemplateLifetime::UntilStopped if !live => previous = None,
        TemplateLifetime::Dated(max_ms)
            if previous.is_some_and(|end| end > now.saturating_add(max_ms)) =>
        {
            if !live {
                previous = None;
            } else if !same_version {
                return Err(too_long());
            }
        }
        _ => {}
    }
    let expiry = previous.map_or(requested, |end| requested.max(end));
    if !live && once_at.is_some_and(|at| expiry <= at.as_millisecond()) {
        return Err(Refusal {
            code: "invalid_params",
            message: Some("Choose an earlier time so the copy can run before it expires.".into()),
            detail: json!({"field":"params"}),
        });
    }
    // If the previous expiry is later still, keeping it is why the copy lives
    // longer, not extra time for the one-shot.
    Ok((expiry, requested > end && expiry == requested))
}

impl crate::Runtime {
    #[cfg(any(test, feature = "test-support"))]
    pub fn instantiate(
        &self,
        template: &str,
        version: u32,
        agent: &str,
        values: &Value,
        expires_in: &str,
    ) -> Result<Value, TemplateError> {
        self.instantiate_selected(
            template,
            Some(version),
            agent,
            values,
            expires_in,
            crate::packages::InstanceMaker::Agent { agent_id: agent },
        )
        .map(|(reply, _)| reply)
    }

    /// The reply and any changes to the requested setup or lifetime.
    pub fn instantiate_selected(
        &self,
        requested_template: &str,
        version: Option<u32>,
        agent: &str,
        values: &Value,
        expires_in: &str,
        maker: crate::packages::InstanceMaker<'_>,
    ) -> Result<(Value, InstanceNotes), TemplateError> {
        self.instantiate_selected_with_lifetime(
            requested_template,
            version,
            agent,
            values,
            InstanceLifetimeRequest::Dated(expires_in),
            maker,
        )
    }

    /// Like [`Self::instantiate_selected`], accepting an omitted lifetime. The
    /// caller checks for `flow-instances-without-end/v1` in Agent Coordination
    /// before entering the store.
    pub fn instantiate_selected_with_lifetime(
        &self,
        requested_template: &str,
        version: Option<u32>,
        agent: &str,
        values: &Value,
        lifetime: InstanceLifetimeRequest<'_>,
        maker: crate::packages::InstanceMaker<'_>,
    ) -> Result<(Value, InstanceNotes), TemplateError> {
        self.instantiate_or_resume(
            requested_template,
            version,
            agent,
            values,
            InstanceStart::Requested(lifetime),
            maker,
        )
    }

    /// Starts `waiting`, an instance that came with a move, again with the same
    /// `values` at `version` of `template`, or at the version that this computer
    /// uses for new instances. The instance keeps its id and its end. It is
    /// refused with `not_waiting` if the instance is over or doesn't wait any
    /// more.
    pub(crate) fn instantiate_moved(
        &self,
        template: &str,
        version: Option<u32>,
        values: &Value,
        waiting: &crate::agent_move::waiting::Waiting,
    ) -> Result<(), TemplateError> {
        let agent = &waiting.agent;
        let maker = crate::packages::InstanceMaker::Agent { agent_id: agent };
        self.instantiate_or_resume(
            template,
            version,
            agent,
            values,
            InstanceStart::Moved(waiting),
            maker,
        )
        .map(drop)
    }

    fn instantiate_or_resume(
        &self,
        requested_template: &str,
        version: Option<u32>,
        agent: &str,
        values: &Value,
        start: InstanceStart<'_>,
        maker: crate::packages::InstanceMaker<'_>,
    ) -> Result<(Value, InstanceNotes), TemplateError> {
        use crate::{agent_retirement as identity, catalog_consumer, catalog_templates, packages};
        use rusqlite::{OptionalExtension, params};
        let waiting = match &start {
            InstanceStart::Moved(waiting) => Some(*waiting),
            InstanceStart::Requested(_) => None,
        };
        let made_by = maker.stored();
        let explicit = version.is_some();
        let resolved = match &start {
            InstanceStart::Requested(_) => self
                .store()
                .read(|conn| requested_package(conn, requested_template))?,
            InstanceStart::Moved(_) => requested_template.to_owned(),
        };
        let requested_template = resolved.as_str();
        let mapped = basal_host::catalog_consumer::map_name(requested_template);
        let catalog_name = mapped.as_ref().map(|_| requested_template);
        let mapped_template = mapped.as_deref().unwrap_or(requested_template);
        // An instance keeps the version that it runs when a newer one is
        // installed, so one that moved here may go on with that version as well.
        let select = |conn: &rusqlite::Connection,
                      template: &str,
                      version: Option<u32>|
         -> crate::Result<Result<u32, Refusal>> {
            if let Some(waiting) = waiting
                && version == Some(waiting.version)
                && crate::agent_move::catalog_version_serves(
                    conn,
                    &waiting.flow_id,
                    waiting.version,
                    &waiting.code_hash,
                )?
            {
                return Ok(Ok(waiting.version));
            }
            let selected = catalog_templates::select(conn, template, version, catalog_name)?;
            if let (Some(waiting), Ok(target)) = (waiting, &selected)
                && waiting.version != *target
                && catalog_templates::version_status(conn, template, Some(waiting.version))?
                    .is_some_and(|pin| pin.waiting)
            {
                // A move may fall back when its version is missing, but not
                // when that version is still known here and hasn't been checked.
                return Ok(Err(Refusal {
                    code: "version_not_approved",
                    message: Some(crate::InstallError::CatalogPinNotInstalled.to_string()),
                    detail: json!({"reason": "not_installed"}),
                }));
            }
            Ok(selected)
        };
        let (version, package, from_catalog, moved_to) = self.store().read(|conn| {
            // A catalog name has no local-package fallback, even if its mapped
            // id names a registered package or a supersession record.
            let moved_to = if catalog_name.is_none()
                && !catalog_templates::installed_waits(conn, mapped_template)?
            {
                packages::superseded_by(conn, mapped_template)?
            } else {
                None
            };
            if let Some(target) = &moved_to {
                tracing::info!(
                    moved_from = requested_template,
                    template = %target,
                    "following a template move"
                );
                if let Some(next) = packages::superseded_by(conn, target)? {
                    return Ok(Err(moved(&next)));
                }
            }
            let template = moved_to.as_deref().unwrap_or(mapped_template);
            if catalog_name.is_some()
                || moved_to.is_some()
                || catalog_consumer::owns(conn, template)?
            {
                let version = match select(conn, template, version)? {
                    Ok(version) => version,
                    Err(refusal) => return Ok(Err(refusal.into())),
                };
                return Ok(catalog_templates::get(conn, template, version)?
                    .map(|package| (version, package, true, moved_to))
                    .ok_or_else(|| version_refused("not_found")));
            }
            let version = match version {
                Some(version) => version,
                None => match packages::newest_approved(conn, template)? {
                    Some(version) => version,
                    None => return Ok(Err(none_approved(conn, template)?)),
                },
            };
            if let Some(code) = packages::version_refusal(conn, template, version, explicit)? {
                if code == "not_found" && !packages::is_registered(conn, template)? {
                    return Ok(Err(Refusal {
                        code,
                        message: Some(catalog_templates::not_installed(conn, template)?),
                        detail: Value::Null,
                    }
                    .into()));
                }
                return Ok(Err(version_refused(code)));
            }
            Ok(packages::get(conn, template, version)?
                .map(|package| (version, package, false, None))
                .ok_or_else(|| version_refused("not_found")))
        })??;
        if let Some(waiting) = waiting {
            // Under its new name the template would give the instance a new id.
            if let Some(target) = &moved_to {
                return Err(moved(target));
            }
            if version == waiting.version && waiting.differs(&package.code_hash) {
                return Err(refused("other_code", Value::Null));
            }
        }
        let template = moved_to.as_deref().unwrap_or(mapped_template);
        let manifest = Manifest::parse_stored(&package.manifest)
            .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
        if manifest.params.is_none() {
            return Err(refused("package_not_template", Value::Null));
        }
        manifest
            .check_package_secret_eligibility()
            .map_err(|e| refused("secrets_require_flow_install", Value::String(e.to_string())))?;
        manifest
            .check_package_notice_eligibility()
            .map_err(|e| refused("notice_grant_invalid", Value::String(e.to_string())))?;
        let limits = policy(&manifest).map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
        let lifetime_limit = limits
            .lifetime()
            .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
        // Only the agent itself may change its ensured copy this way. For
        // anybody else the copy counts towards the limit, as below.
        let own =
            matches!(&maker, packages::InstanceMaker::Agent { agent_id } if *agent_id == agent);
        if own
            && waiting.is_none()
            && limits.max_per_agent == 1
            && let Some(mut reply) = self.set_ensured_values(template, agent, values)?
        {
            if moved_to.is_some() {
                reply["moved_from"] = json!(requested_template);
            }
            return Ok((
                reply,
                InstanceNotes {
                    persona_managed: true,
                    ..InstanceNotes::default()
                },
            ));
        }
        let seen = identity::before_read(self, agent)?;
        // The registry read pages core's agent list over the network, so it
        // runs here, before the store's write lock is taken below. A failed
        // read is not evidence that the agent is unknown: it is refused as
        // retryable, and only an answered read without the agent is final.
        let known_agent = self.catalog().agent_id(agent);
        // Another module's answer too, so it is read before the write lock.
        // Always a new read: the project may have been registered just now.
        let projects = crate::project_folders::needed(&manifest)
            .then(|| self.read_project_folders())
            .transpose();
        let now = self.config().clock.now_ms();
        let mut notes = InstanceNotes::default();
        let prepared = (|| -> Result<_, TemplateError> {
            let projects = projects
                .map_err(|_| project_folders_unavailable())?
                .unwrap_or_default();
            let (values, warnings) = resolve_values(
                &manifest,
                values,
                now,
                waiting.is_some(),
                &projects,
                schedule_spec::system_zone_name,
            )?;
            let id = instance_id(template, agent, &values);
            if waiting.is_some_and(|waiting| waiting.flow_id != id) {
                return Err(Refusal {
                    code: "instance_id_conflict",
                    message: Some(
                        "the template that is installed here reads them in another way".into(),
                    ),
                    detail: Value::Null,
                }
                .into());
            }
            let guards = grant_guards(&manifest, &values, &projects);
            let grant_guards = serde_json::to_string(&guards).expect("guards serialize");
            let mut effective_manifest = manifest;
            effective(&mut effective_manifest, &values);
            let once_at = effective_manifest
                .trigger
                .schedule
                .as_ref()
                .and_then(|schedule| timestamp(schedule.at.as_deref()?));
            let stored = canonical_params(&values);
            Ok((
                values,
                warnings,
                once_at,
                id,
                grant_guards,
                effective_manifest,
                stored,
            ))
        })();
        let mut refusal = None;
        let mut creation = None;
        let mut left_over = Vec::new();
        let mut reply = identity::write(
            self,
            agent,
            seen,
            |r| version_refused(r.code()),
            |tx, reconfirmed| {
                crate::agent_move::refuse_held(tx, agent)?;
                if waiting.is_none() {
                    crate::restore_at_rest::home_wait::refuse_owner(tx, agent)?;
                }
                if moved_to.is_some()
                    && catalog_templates::installed_waits(tx, mapped_template)?
                    && let Err(error) =
                        catalog_templates::select(tx, mapped_template, Some(version), None)?
                {
                    refusal = Some(error.into());
                    return Ok(Value::Null);
                }
                if catalog_name.is_none()
                    && !catalog_templates::installed_waits(tx, template)?
                    && let Some(target) = packages::superseded_by(tx, template)?
                {
                    refusal = Some(moved(&target));
                    return Ok(Value::Null);
                }
                if catalog_name.is_some()
                    || moved_to.is_some()
                    || catalog_consumer::owns(tx, template)?
                {
                    if let Err(error) = select(tx, template, Some(version))? {
                        refusal = Some(error.into());
                        return Ok(Value::Null);
                    }
                    if !from_catalog {
                        refusal = Some(version_refused("version_not_approved"));
                        return Ok(Value::Null);
                    }
                } else if let Some(code) =
                    packages::version_refusal(tx, template, version, explicit)?
                {
                    refusal = Some(version_refused(code));
                    return Ok(Value::Null);
                }
                if !reconfirmed && let Some(error) = agent_refusal(&known_agent, agent) {
                    refusal = Some(error);
                    return Ok(Value::Null);
                }
                let (values, warnings, once_at, id, grant_guards, effective_manifest, stored) =
                    match prepared {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            refusal = Some(error);
                            return Ok(Value::Null);
                        }
                    };
                let time = jiff::Timestamp::from_millisecond(now)
                    .map_err(|e| crate::CoreError::Invalid(e.to_string()))?;
                // If the clock ran ahead and announced expiry too soon, bring
                // the copy back before checking whether it is live. A refusal
                // leaves that repair for the scheduler.
                tx.execute_batch("SAVEPOINT template_instantiation")?;
                let mut reject = |error| {
                    tx.execute_batch(
                        "ROLLBACK TO template_instantiation; RELEASE template_instantiation",
                    )?;
                    refusal = Some(error);
                    Ok(Value::Null)
                };
                undo_early_end(tx, &id, now)?;
                let existing = tx.query_row(
                    "SELECT f.package,f.owner,f.approved_version,f.removed,t.params,t.expires_at,t.expiry_notified,t.current_version,f.removed_by,
                            t.grant_guards, EXISTS(SELECT 1 FROM agent_move_pending p WHERE p.flow_id=f.flow_id)
                     FROM flows f LEFT JOIN template_instances t USING(flow_id) WHERE f.flow_id=?1",
                    [&id],
                    |r| Ok(ExistingInstance {
                        package: r.get(0)?, owner: r.get(1)?, approved_version: r.get(2)?, removed: r.get(3)?,
                        params: r.get(4)?, end: r.get(5)?, expiry_notified: r.get(6)?, current_version: r.get(7)?,
                        removed_by: r.get(8)?,
                        grant_guards: r.get(9)?, waiting_after_move: r.get(10)?,
                    }),
                ).optional()?;
                // A move back replaces an instance that the incoming copy
                // doesn't carry. Only its flow's row stays, without its values.
                // The id is made from the template, the agent and the values,
                // so it still proves that the row is this instance's.
                let replaced = existing
                    .as_ref()
                    .is_some_and(|e| e.removed && e.params.is_none());
                if packages::is_registered(tx, &id)?
                    || existing.as_ref().is_some_and(|e| {
                        e.package.as_deref() != Some(template)
                            || e.owner.as_deref() != Some(agent)
                            || (!replaced && e.params.as_deref() != Some(&stored))
                    })
                {
                    return reject(refused("instance_id_conflict", Value::Null));
                }
                if crate::install::revocation(tx, &id, version)?.is_some() {
                    return reject(version_refused("version_revoked"));
                }
                // An instance whose expiry was announced is over, even if this
                // call read the time a moment before the expiry.
                let reopen = existing.as_ref().is_some_and(|e| {
                    e.removed
                        || e.end.is_some_and(|at| at <= now)
                        || e.expiry_notified == Some(true)
                });
                if let Some(waiting) = waiting {
                    let Some(end) = existing.as_ref().and_then(|e| e.end) else {
                        return reject(refused("not_waiting", Value::Null));
                    };
                    if reopen || !waiting.still(tx)? {
                        return reject(refused("not_waiting", Value::Null));
                    }
                    if let Err(error) =
                        check_moved_lifetime(end, lifetime_limit, now, version == waiting.version)
                    {
                        return reject(error.into());
                    }
                }
                let (expiry, extended_for_catch_up) = match requested_end(
                    start,
                    lifetime_limit,
                    now,
                    once_at,
                    existing.as_ref().and_then(|e| e.end),
                    existing.is_some() && !reopen,
                    existing.as_ref().and_then(|e| e.current_version) == Some(version),
                ) {
                    Ok(end) => end,
                    Err(error) => return reject(error.into()),
                };
                notes.extended_for_catch_up = extended_for_catch_up;
                if existing.is_none() || reopen {
                    let agent_live: u32 = tx.query_row("SELECT count(*) FROM template_instances t JOIN flows f USING(flow_id) WHERE f.package=?1 AND f.owner=?2 AND f.removed=0 AND t.expires_at>?3", params![template,agent,now], |r|r.get(0))?;
                    // The persona owns its copy and can always ensure it. A
                    // later agent-created instance counts that copy in its limit.
                    let agent_live = agent_live + u32::from(ensured_live_for(tx, template, agent)?);
                    let total_live: u32 = tx.query_row("SELECT count(*) FROM template_instances t JOIN flows f USING(flow_id) WHERE f.package=?1 AND f.removed=0 AND t.expires_at>?2", params![template,now], |r|r.get(0))?;
                    let limit = if agent_live >= limits.max_per_agent {
                        Some((limits.max_per_agent, "agent"))
                    } else {
                        limits
                            .max_live
                            .filter(|limit| total_live >= *limit)
                            .map(|limit| (limit, "template"))
                    };
                    if let Some((limit, scope)) = limit {
                        return reject(refused(
                            "instance_limit_reached",
                            json!({"limit":limit,"scope":scope}),
                        ));
                    }
                }
                let created = existing.is_none() || existing.as_ref().is_some_and(|e| e.removed);
                let starting = created || reopen;
                let own_removal = existing
                    .as_ref()
                    .and_then(|e| e.removed_by.as_deref())
                    .filter(|by| crate::install::is_operator(by));
                let target_removal = if !starting {
                    None
                } else if let Some(by) = own_removal {
                    Some(by.to_owned())
                } else {
                    match operator_stop::matching_removal(tx, template, agent, &values)? {
                        operator_stop::Removal::None => None,
                        operator_stop::Removal::Matched(by) => Some(by),
                        operator_stop::Removal::Unreadable => {
                            return reject(Refusal {
                                code: "removed_target_unreadable",
                                message: Some("Automations couldn't check what the person removed. Nothing started.".into()),
                                detail: Value::Null,
                            }.into());
                        }
                    }
                };
                // An expired instance starts over too: whatever its setup
                // arranged elsewhere may have ended with the old lifetime.
                let has_creation = effective_manifest.trigger.on_create == Some(true);
                // Nobody can resume an instance that is removed or over. If a
                // person stopped it or this computer was replaced, it comes
                // back stopped, without the run. Resume starts the run. If the run
                // couldn't be admitted then, the next call here starts it. Any
                // other refusal of the run leaves things as they were.
                let stopped_by_operator = target_removal.is_some()
                    || (existing.is_some()
                        && crate::install::flow(tx, &id)?
                            .and_then(|flow| flow.disabled_by)
                            .is_some_and(|by| crate::install::is_operator(&by)));
                let replacement_stopped =
                    existing.is_some() && crate::replacement_stop::read(tx, &id)?.is_some();
                let on_create = has_creation
                    && !stopped_by_operator
                    && !replacement_stopped
                    && (starting || creation_missing(tx, &id)?);
                if reopen {
                    crate::events::refuse_waiting(tx, &id)?;
                    // What the old lifetime had planned must not run in the
                    // new one. Earlier builds left it behind at an expiry.
                    crate::schedule::table::disable(tx, &id, time)?;
                    // Only one run of a flow is under way at a time. An
                    // expiry stops none, so a run that is left from the old
                    // lifetime would keep every new one waiting.
                    left_over = crate::run_removal::capture(tx, &id, now)?;
                }
                // Record a passed deadline before a renewal can replace it, even if
                // the scheduler has not yet had a chance to observe the expiry.
                expire_schedules(tx, now)?;
                let first_catalog_use =
                    from_catalog && !catalog_templates::live_for(tx, template, agent)?;
                crate::agent_move::residence::changes::before(tx, agent, now)?;
                // Keep the removal on the exact template instance the person
                // removed until they resume it. A new watch for the same target
                // starts paused, but the person never removed that watch.
                tx.execute(
                    "INSERT INTO flows (flow_id,owner,approved_version,created_at,package,first_approved_at,made_by)
                     VALUES (?1,?2,?3,?4,?5,?4,?6)
                     ON CONFLICT(flow_id) DO UPDATE SET approved_version=excluded.approved_version,removed=0,
                         removed_by=CASE WHEN ?7 THEN flows.removed_by END,
                         removed_at=CASE WHEN ?7 THEN flows.removed_at END,
                         first_approved_at=COALESCE(flows.first_approved_at,excluded.first_approved_at)",
                    params![id, agent, version, now, template, made_by, own_removal.is_some()],
                )?;
                if let Some(by) = &target_removal {
                    // The default operator's removal audit omits the prefix
                    // that the disable state uses.
                    let by = if by == "operator" {
                        "operator:operator"
                    } else {
                        by
                    };
                    tx.execute(
                        "UPDATE flows SET state='disabled',disabled_by=?2,disabled_reason=?3,disabled_at=?4
                         WHERE flow_id=?1",
                        params![id, by, operator_stop::REASON, now],
                    )?;
                }
                packages::materialize_version(tx, &id, version, now)?;
                // A lifetime's creation run and an event are known by their
                // number, here and by readers elsewhere, so none may come
                // again. How far a replaced instance had counted is lost. The
                // time in milliseconds is above any count.
                let (incarnation, seq) = if replaced {
                    (now.max(1), now.max(0))
                } else {
                    (1, 0)
                };
                tx.execute("INSERT INTO template_instances(flow_id,params,expires_at,grant_guards,current_version,incarnation,seq) VALUES (?1,?2,?3,?5,?6,?7,?8) ON CONFLICT(flow_id) DO UPDATE SET expires_at=excluded.expires_at,grant_guards=excluded.grant_guards,incarnation=template_instances.incarnation+?4,current_version=excluded.current_version", params![id,stored,expiry,i64::from(reopen),grant_guards,version,incarnation,seq])?;
                if starting {
                    tx.execute("DELETE FROM meta WHERE key=?1", [creation_source_key(&id)])?;
                }
                if replaced {
                    crate::agent_move::lift_replaced(tx, &id, now)?;
                }
                crate::attribution::flow_approved(tx, &id, false, now)?;
                crate::agent_move::lift_reissued(tx, &id, reopen, now)?;
                tx.execute("UPDATE template_instances SET expiry_notified=0 WHERE flow_id=?1 AND expires_at>?2", params![id,now])?;
                if first_catalog_use {
                    crate::catalog_use::append(
                        tx,
                        crate::catalog_use::Change::Set,
                        &id,
                        template,
                        agent,
                    )?;
                }
                let event = if created {
                    Some("flow_instance_created")
                } else if existing
                    .as_ref()
                    .is_some_and(|e| e.approved_version != Some(version) || e.end != Some(expiry))
                {
                    Some("flow_instance_extended")
                } else {
                    None
                };
                if existing.as_ref().and_then(|e| e.approved_version) != Some(version) {
                    if let Some(spec) = effective_manifest.trigger.schedule.clone() {
                        crate::schedule::table::approve_instance(
                            tx,
                            &crate::schedule::ScheduledFlow {
                                flow_id: id.clone(),
                                version: version.into(),
                                spec,
                            },
                            time,
                            &self.config().schedule,
                        )?;
                    } else {
                        crate::schedule::table::remove(tx, &id)?;
                    }
                    // Nothing checks for a permission that the old version lost.
                    crate::grant_loss::resume_under_new_approval(tx, &id, now)?;
                }
                if crate::install::is_disabled(tx, &id)? {
                    crate::schedule::table::disable(tx, &id, time)?;
                } else if reopen {
                    crate::schedule::table::enable(tx, &id, time)?;
                }
                crate::persona_off::reconcile_instance(tx, &id, now)?;
                // Snapshot the schedule after approval and any disable or reopen,
                // so the event and reply describe the state this commit leaves.
                if let Some(event) = event {
                    crate::template_events::enqueue_with_manifest(
                        tx,
                        &id,
                        event,
                        now,
                        Some(&effective_manifest),
                    )?;
                }
                if on_create {
                    let ctx = crate::admission::AdmitContext {
                        now_ms: now,
                        ..self.admit_context()?
                    };
                    let admission = self.staged_admission().instance_created(tx, &id, &ctx)?;
                    if let Some(error) = creation_refused(tx, &id, &admission)? {
                        return reject(error);
                    }
                    tx.execute("DELETE FROM meta WHERE key=?1", [missing_creation_key(&id)])?;
                    creation = Some(admission);
                } else if has_creation && starting {
                    tx.execute(
                        "INSERT INTO meta(key,value)
                         SELECT ?1,incarnation FROM template_instances WHERE flow_id=?2
                         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        params![missing_creation_key(&id), id],
                    )?;
                } else if has_creation {
                    notes.setup_kept = creation_admitted(tx, &id)?;
                }
                // Only the owner's request can raise the first resume question.
                // If an operator or module changes a live copy, any open question
                // must refer to the new version and end date.
                let can_update_question = !starting
                    && matches!(
                        maker,
                        packages::InstanceMaker::Operator | packages::InstanceMaker::Module { .. }
                    );
                if (own || can_update_question)
                    && waiting.is_none()
                    && stopped_by_operator
                    && event.is_some()
                {
                    crate::decisions::resume::request(
                        tx,
                        &id,
                        now,
                        own && target_removal.is_some(),
                    )?;
                }
                let next_fire = crate::template_events::next_fire_at_ms(tx, &id, now)?;
                let deadline = instance_deadline(expiry);
                let mut reply = json!({"flow_id":id,"template":template,"version":version,"agent_id":agent,"params":values,"expires_at":deadline,"new":existing.is_none(),"next_fire_at_ms":next_fire,"fire_is_due":effective_manifest.fire_is_due()});
                if !warnings.is_empty() {
                    reply["warnings"] = json!(warnings);
                }
                if crate::install::is_disabled(tx, &id)? {
                    reply["paused"] = json!(true);
                }
                let changed = starting
                    || event.is_some()
                    || existing.as_ref().is_some_and(|e| {
                        e.current_version != Some(version)
                            || e.grant_guards.as_deref() != Some(&grant_guards)
                            || e.waiting_after_move
                    });
                if changed {
                    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                }
                if waiting.is_none() && changed {
                    // The ID check above ensures an existing copy has this owner.
                    crate::agent_move::restored_use::mark_used_in_tx(tx, agent)?;
                }
                tx.execute_batch("RELEASE template_instantiation")?;
                Ok(reply)
            },
        )?;
        if let Some(error) = refusal {
            return Err(error);
        }
        self.creation_committed(creation.as_ref())?;
        if !left_over.is_empty() {
            self.removal_captured(&left_over)?;
            self.settle_run_removals()?;
            self.flush_refusals()?;
        }
        if moved_to.is_some() {
            reply["moved_from"] = json!(requested_template);
        }
        Ok((reply, notes))
    }

    /// Gives the copy of `package` that Agent Coordination keeps for `agent` the
    /// `values`, checked against the version that this copy runs. A run that is
    /// under way keeps the values it started with, and a copy that is switched
    /// off stays off. `None` if there is no such copy, or if the agent has an
    /// instance of its own with exactly these values, which it then extends.
    fn set_ensured_values(
        &self,
        package: &str,
        agent: &str,
        values: &Value,
    ) -> Result<Option<Value>, TemplateError> {
        use crate::agent_retirement as identity;
        use crate::schedule::{ScheduledFlow, table};

        let flow = crate::packages::instance_id(package, agent);
        let now = self.config().clock.now_ms();
        let copy = self.store().read(|conn| {
            let copy = ensured_copy(conn, package, agent)?;
            // An instance of its own can be extended while the copy waits.
            Ok(match copy {
                EnsuredCopy::Waits if has_instance(conn, package, agent, None, now)? => {
                    EnsuredCopy::Missing
                }
                copy => copy,
            })
        })?;
        let manifest = match copy {
            EnsuredCopy::Missing => return Ok(None),
            EnsuredCopy::Waits => {
                self.store()
                    .read(|conn| crate::restore_at_rest::home_wait::refuse_owner(conn, agent))?;
                return Err(copy_waits(package));
            }
            EnsuredCopy::Serves(manifest) => manifest,
        };
        // The agent list and the project folders come from other modules, so they
        // are read before the write lock is taken.
        let seen = identity::before_read(self, agent)?;
        let known_agent = self.catalog().agent_id(agent);
        let projects = crate::project_folders::needed(&manifest)
            .then(|| self.read_project_folders())
            .transpose()
            .map_err(|_| project_folders_unavailable())?
            .unwrap_or_default();
        let now = self.config().clock.now_ms();
        let mut refusal = None;
        let reply = identity::write(
            self,
            agent,
            seen,
            |r| version_refused(r.code()),
            |tx, reconfirmed| {
                crate::agent_move::refuse_held(tx, agent)?;
                crate::restore_at_rest::home_wait::refuse_owner(tx, agent)?;
                if !reconfirmed && let Some(error) = agent_refusal(&known_agent, agent) {
                    refusal = Some(error);
                    return Ok(None);
                }
                // The copy can have got another version since it was read above.
                let mut manifest = match ensured_copy(tx, package, agent)? {
                    EnsuredCopy::Missing => return Ok(None),
                    EnsuredCopy::Waits => {
                        refusal = Some(copy_waits(package));
                        return Ok(None);
                    }
                    EnsuredCopy::Serves(manifest) => manifest,
                };
                let (values, warnings) = match resolve_values(
                    &manifest,
                    values,
                    now,
                    false,
                    &projects,
                    schedule_spec::system_zone_name,
                ) {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        refusal = Some(error.into());
                        return Ok(None);
                    }
                };
                let same = instance_id(package, agent, &values);
                if has_instance(tx, package, agent, Some(&same), now)? {
                    return Ok(None);
                }
                effective(&mut manifest, &values);
                let paused = crate::install::is_disabled(tx, &flow)?;
                let stored = canonical_params(&values);
                let bound: Option<String> = tx.query_row(
                    "SELECT COALESCE((SELECT params FROM catalog_copies WHERE flow_id=?1),params)
                     FROM flows WHERE flow_id=?1",
                    [&flow],
                    |r| r.get(0),
                )?;
                if bound.as_deref() != Some(&stored) {
                    crate::packages::set_copy_params(tx, &flow, package, agent, &stored)?;
                    if let Some(spec) = manifest.trigger.schedule.clone() {
                        let time = jiff::Timestamp::from_millisecond(now)
                            .map_err(|e| crate::CoreError::Invalid(e.to_string()))?;
                        table::rebind_instance(
                            tx,
                            &ScheduledFlow {
                                flow_id: flow.clone(),
                                version: manifest.version.into(),
                                spec,
                            },
                            time,
                            &self.config().schedule,
                        )?;
                        if paused {
                            table::disable(tx, &flow, time)?;
                        }
                    }
                    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                    crate::agent_move::restored_use::mark_used_in_tx(tx, agent)?;
                }
                let next_fire = table::load(tx, &flow)?
                    .filter(|schedule| !paused && schedule.state == table::ScheduleState::Active)
                    .and_then(|schedule| schedule.next_due)
                    .map(jiff::Timestamp::as_millisecond);
                // The copy lives as long as Agent Coordination keeps it, so it
                // has no end that this reply could name.
                let mut reply = json!({"flow_id":flow,"template":package,"version":manifest.version,"agent_id":agent,"params":values,"expires_at":null,"new":false,"next_fire_at_ms":next_fire,"fire_is_due":manifest.fire_is_due()});
                if !warnings.is_empty() {
                    reply["warnings"] = json!(warnings);
                }
                if paused {
                    reply["paused"] = json!(true);
                }
                Ok(Some(reply))
            },
        )?;
        if let Some(error) = refusal {
            return Err(error);
        }
        self.shared.signal.bump();
        Ok(reply)
    }

    /// Starts the creation run that `flow` still owes, because its instance came
    /// back while a person had it stopped. Call it in the transaction that
    /// switches the flow on, so that the run comes before any that the schedule
    /// starts, and give the result to [`Self::creation_committed`] after the
    /// commit. If the run can't be admitted, the flow stays on, and the next
    /// `flow.instantiate`, the next start of Basal or the end of a hold tries again.
    pub(crate) fn start_owed_creation(
        &self,
        tx: &rusqlite::Transaction<'_>,
        flow: &str,
        now: i64,
    ) -> crate::Result<Option<crate::admission::Admission>> {
        use crate::admission::Admission;
        if !creation_missing(tx, flow)?
            || !crate::admission::execution_ready(tx, flow)?
            || crate::replacement_stop::read(tx, flow)?.is_some()
        {
            return Ok(None);
        }
        tx.execute_batch("SAVEPOINT owed_creation")?;
        let admission = match self.owed_creation(tx, flow, now) {
            Ok(admission) => admission,
            Err(error) if crate::run_admission::fire_error(&error) => {
                creation_failed(flow, &error);
                None
            }
            Err(error) => return Err(error),
        };
        if matches!(
            admission,
            Some(
                Admission::Admitted { .. }
                    | Admission::Duplicate { .. }
                    | Admission::Tombstoned { .. }
            )
        ) {
            tx.execute_batch("RELEASE owed_creation")?;
            tx.execute(
                "DELETE FROM meta WHERE key=?1",
                [missing_creation_key(flow)],
            )?;
            Ok(admission)
        } else {
            tx.execute_batch("ROLLBACK TO owed_creation; RELEASE owed_creation")?;
            Ok(None)
        }
    }

    /// Starts the creation run of each instance of [`owing_creation`]. A start
    /// does this once the runtime can take runs, and before the first pass of the
    /// schedules. The end of a hold or a confirmed home does it too, because
    /// until then the flows of that agent are left out. It writes only for a run
    /// that can start.
    pub(crate) fn start_owed_creations(&self) -> crate::Result<()> {
        let now = self.config().clock.now_ms();
        let ready = self.store().read(|conn| {
            let mut ready = Vec::new();
            for flow in owing_creation(conn, now)? {
                match self.creation_can_start(conn, &flow, now) {
                    Ok(true) => ready.push(flow),
                    Ok(false) => {}
                    // One flow with unreadable data must not keep Basal from
                    // starting.
                    Err(error) if crate::run_admission::fire_error(&error) => {
                        creation_failed(&flow, &error);
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(ready)
        })?;
        for flow in ready {
            let creation = self
                .store()
                .write(|tx| self.start_owed_creation(tx, &flow, now))?;
            self.creation_committed(creation.as_ref())?;
        }
        Ok(())
    }

    /// Whether [`Self::start_owed_creation`] would change anything for `flow`. It
    /// asks the same conditions as the admission, but only reads.
    fn creation_can_start(
        &self,
        conn: &rusqlite::Connection,
        flow: &str,
        now: i64,
    ) -> crate::Result<bool> {
        let Some(approved) = crate::install::approved(conn, flow)? else {
            return Ok(false);
        };
        let manifest = Manifest::parse_stored(&approved.manifest)
            .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
        if manifest.trigger.on_create != Some(true) {
            return Ok(false);
        }
        // Then only the note that the run is missing is left to delete.
        if creation_admitted(conn, flow)? {
            return Ok(true);
        }
        let ctx = crate::admission::AdmitContext {
            now_ms: now,
            ..self.admit_context()?
        };
        crate::run_admission::admits_creation(conn, flow, &approved, &ctx)
    }

    /// Asks for the creation run of the current lifetime. `None` if the version
    /// that is approved now has no such run.
    fn owed_creation(
        &self,
        tx: &rusqlite::Transaction<'_>,
        flow: &str,
        now: i64,
    ) -> crate::Result<Option<crate::admission::Admission>> {
        let Some(approved) = crate::install::approved(tx, flow)? else {
            return Ok(None);
        };
        let manifest = Manifest::parse_stored(&approved.manifest)
            .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
        if manifest.trigger.on_create != Some(true) {
            return Ok(None);
        }
        let ctx = crate::admission::AdmitContext {
            now_ms: now,
            ..self.admit_context()?
        };
        self.staged_admission()
            .instance_created(tx, flow, &ctx)
            .map(Some)
    }

    /// Hands the creation run of a committed transaction, if it admitted one, to
    /// the engine.
    pub(crate) fn creation_committed(
        &self,
        creation: Option<&crate::admission::Admission>,
    ) -> crate::Result<()> {
        if let Some(admission @ crate::admission::Admission::Admitted { .. }) = creation {
            self.staged_admission().admission_committed()?;
            self.register_admission(admission)?;
        }
        self.shared.signal.bump();
        Ok(())
    }

    /// What the owner of a paused instance is told: why it is paused and what
    /// starts it again.
    pub fn paused_words(&self, flow_id: &str) -> crate::Result<String> {
        self.store().read(|conn| {
            let (because, advice) = stopped_words(conn, flow_id)?;
            Ok(format!(
                "It is paused, because {because}. {advice}; until then it never runs."
            ))
        })
    }

    pub fn end_instance(&self, flow_id: &str) -> Result<Value, TemplateError> {
        let now = self.config().clock.now_ms();
        let mut targets = Vec::new();
        let result = self.store().write(|tx| {
            if !is_instance(tx, flow_id)? {
                return Ok(None);
            }
            crate::agent_move::refuse_removal_while_held(tx, flow_id)?;
            let owner = crate::agent_move::restored_use::flow_owner(tx, flow_id)?;
            let ended = end(tx, flow_id, now)?;
            targets = crate::run_removal::capture(tx, flow_id, now)?;
            if ended {
                crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
            }
            Ok(Some(json!({"flow_id":flow_id,"ended":ended})))
        })?;
        self.shared.signal.bump();
        if result.is_some() {
            self.removal_captured(&targets)?;
            self.settle_run_removals()?;
            self.flush_refusals()?;
        }
        result.ok_or_else(|| refused("package_not_template", Value::Null))
    }
}

pub fn is_instance(conn: &rusqlite::Connection, flow_id: &str) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM template_instances WHERE flow_id=?1)",
        [flow_id],
        |r| r.get(0),
    )?)
}

/// SQL for a flow `f` left joined to its template instance `t`. NULL means the
/// instance was not ended by Undo; otherwise the result says whether it was a
/// reminder. A skip from an earlier Undo does not explain a later end.
pub fn undo_skip_is_reminder_sql() -> &'static str {
    "CASE WHEN f.removed=1 AND f.removed_by IS NULL AND t.flow_id IS NOT NULL
         AND EXISTS (SELECT 1 FROM undo_schedule_skips
                     WHERE flow_id=f.flow_id AND through_ms=f.removed_at)
     THEN COALESCE(json_type(COALESCE(
         (SELECT manifest FROM package_versions WHERE package=f.package AND version=t.current_version),
         (SELECT manifest FROM catalog_installs WHERE package=f.package AND version=t.current_version)
     ), '$.template.fire_is_due')='true', 0) END"
}

pub(crate) fn expired(conn: &rusqlite::Connection, flow_id: &str, now: i64) -> crate::Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM template_instances WHERE flow_id=?1 AND expires_at<=?2)",
        rusqlite::params![flow_id, now],
        |r| r.get(0),
    )?)
}

pub(crate) fn end(tx: &rusqlite::Transaction<'_>, flow_id: &str, now: i64) -> crate::Result<bool> {
    expire_schedules(tx, now)?;
    end_without_expiry_pass(tx, flow_id, now)
}

/// Ends just the selected instance, without running global expiry maintenance.
pub(crate) fn end_without_expiry_pass(
    tx: &rusqlite::Transaction<'_>,
    flow_id: &str,
    now: i64,
) -> crate::Result<bool> {
    let changed = mark_instance_removed(tx, flow_id, now)?;
    if changed {
        crate::decisions::close_stale_reenable(tx, flow_id, now)?;
        crate::run_removal::capture(tx, flow_id, now)?;
        crate::template_events::enqueue_if_readable(tx, flow_id, "flow_instance_ended", now)?;
        if !expired(tx, flow_id, now)? {
            crate::catalog_templates::clear_last_use(tx, flow_id)?;
        }
        let now = jiff::Timestamp::from_millisecond(now)
            .map_err(|e| crate::CoreError::Invalid(e.to_string()))?;
        crate::schedule::table::disable(tx, flow_id, now)?;
    }
    Ok(changed)
}

pub(crate) fn mark_instance_removed(
    tx: &rusqlite::Transaction<'_>,
    flow_id: &str,
    now: i64,
) -> crate::Result<bool> {
    Ok(tx.execute(
        "UPDATE flows SET removed=1,removed_at=?2 WHERE flow_id=?1 AND removed=0
         AND EXISTS(SELECT 1 FROM template_instances WHERE flow_id=?1)",
        rusqlite::params![flow_id, now],
    )? != 0)
}

/// How long an instance that runs only once lives on after its time, at least.
/// A computer that sleeps or is off at that time starts the run when it is back.
/// If the lifetime is over by then, the run never comes.
pub(crate) const LATE_RUN_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// The earliest end of an instance whose only run is due at `at`. The template's
/// longest lifetime, counted from `begun_at`, limits it.
fn earliest_end(at: i64, begun_at: i64, max_lifetime_ms: i64) -> i64 {
    at.saturating_add(LATE_RUN_MS)
        .min(begun_at.saturating_add(max_lifetime_ms))
}

/// The live instances with their only run still ahead or owed that end before
/// [`earliest_end`], each with that end. Earlier builds took any lifetime.
///
/// The longest lifetime counts from the creation of the flow, so the result
/// doesn't depend on `now` and a raised instance isn't found again. The time of
/// the run is one of the settings that make up the id, so it can't be further
/// from the creation than the template allows, also after a second start.
///
/// The rows of an agent that is being moved or is archived must not change. An
/// instance whose template isn't on this computer has no known longest lifetime.
fn early_ends(conn: &rusqlite::Connection, now: i64) -> crate::Result<Vec<(String, i64)>> {
    // One unreadable text must not fail the query for all the others.
    let text = |json: &str, path: &str| {
        format!("CASE WHEN json_valid({json}) THEN CAST(json_extract({json},'{path}') AS TEXT) END")
    };
    let at = text("s.spec", "$.at");
    let max_lifetime = |table: &str| {
        format!(
            "(SELECT {} FROM {table} p WHERE p.package=f.package
                AND p.version=COALESCE(t.current_version,f.approved_version))",
            text("p.manifest", "$.template.max_lifetime")
        )
    };
    let mut stmt = conn.prepare(&format!(
        "SELECT t.flow_id,t.expires_at,f.created_at,{at},COALESCE({},{})
         FROM schedules s CROSS JOIN template_instances t USING(flow_id) JOIN flows f USING(flow_id)
         WHERE f.removed=0 AND f.agent_retirement IS NULL AND t.expiry_notified=0
           AND t.expires_at>?1 AND t.expires_at<>?2
           AND {at} IS NOT NULL AND {}
            AND NOT EXISTS(SELECT 1 FROM agent_move_pending p WHERE p.flow_id=f.flow_id AND {})
           AND (s.next_due_ms IS NOT NULL
                OR EXISTS(SELECT 1 FROM schedule_fires p WHERE p.flow_id=t.flow_id)
                OR EXISTS(SELECT 1 FROM live_runs r WHERE r.flow_id=t.flow_id))
         ORDER BY t.flow_id",
        max_lifetime("package_versions"),
        max_lifetime("catalog_installs"),
        crate::agent_move::not_held("t.flow_id"),
        crate::agent_move::copied_pending("p.restore")
    ))?;
    let mut rows = stmt.query([now, NO_INSTANCE_END])?;
    let mut early = Vec::new();
    while let Some(r) = rows.next()? {
        let (expires_at, created_at): (i64, i64) = (r.get(1)?, r.get(2)?);
        let at = r.get::<_, Option<String>>(3)?;
        let max_lifetime = r.get::<_, Option<String>>(4)?;
        if let (Some(at), Some(TemplateLifetime::Dated(max_ms))) = (
            at.as_deref().and_then(timestamp),
            max_lifetime.as_deref().and_then(TemplateLifetime::parse),
        ) {
            let end = earliest_end(at.as_millisecond(), created_at, max_ms);
            if end > expires_at {
                early.push((r.get(0)?, end));
            }
        }
    }
    Ok(early)
}

/// Moves the end of each instance of [`early_ends`] and announces it, because
/// Agent Coordination keeps the end too and refuses messages after it.
pub(crate) fn raise_early_ends(tx: &rusqlite::Transaction<'_>, now: i64) -> crate::Result<()> {
    for (id, end) in early_ends(tx, now)? {
        tx.execute(
            "UPDATE template_instances SET expires_at=?2 WHERE flow_id=?1",
            rusqlite::params![id, end],
        )?;
        crate::template_events::enqueue_if_readable(tx, &id, "flow_instance_extended", now)?;
    }
    Ok(())
}

impl crate::Runtime {
    /// [`raise_early_ends`] for a start. It writes only if there is something to
    /// raise. It has to come before the first pass of the schedules, which ends
    /// what is over before it looks at what is due.
    pub(crate) fn raise_early_ends_after_update(&self) -> crate::Result<()> {
        let now = self.config().clock.now_ms();
        if self.store().read(|conn| early_ends(conn, now))?.is_empty() {
            return Ok(());
        }
        self.store().write(|tx| raise_early_ends(tx, now))
    }
}

/// When the first instance ends by itself, kept from one engine pass to the
/// next. Ended instances stay stored, and only the row of their flow says that
/// they were ended, so finding it reads all of them. It is read again only after
/// a write that can have changed it.
#[derive(Default)]
pub(crate) struct InstanceEnds(std::sync::Mutex<Option<KnownEnds>>);

#[derive(Clone)]
struct KnownEnds {
    /// The approvals revision, which moves with each write to `flows` and
    /// `template_instances`, the number of schedules started in this store and
    /// the agents that are held.
    read_at: (u64, u64, String),
    /// The first expiry that is still to be announced.
    unannounced: Option<i64>,
    /// The first expiry of an instance whose schedule runs.
    scheduled: Option<i64>,
    /// The last expiry that was announced. If it still lies ahead, the clock
    /// was put back since.
    announced: Option<i64>,
}

/// A SQL condition on the instance `t`: it has a deadline that may be handled here.
///
/// An agent that is being moved, lives on another computer or is archived is
/// held, and its rows stay unchanged. Its instances still can't run
/// after their end, because admission checks the time itself. An end that
/// passes meanwhile is handled once the agent is active here again.
fn may_end() -> String {
    format!(
        "t.expires_at<>{NO_INSTANCE_END} AND {}",
        crate::agent_move::not_held("t.flow_id")
    )
}

/// The instances whose end is still to be announced.
fn unannounced() -> String {
    format!(
        "FROM template_instances t JOIN flows f USING(flow_id)
         WHERE t.expiry_notified=0 AND f.removed=0 AND {}",
        may_end()
    )
}

/// The instances whose schedule runs. Starts from the running schedules,
/// because the stopped ones of ended instances pile up.
fn scheduled() -> String {
    format!(
        "FROM schedules s CROSS JOIN template_instances t USING(flow_id)
         WHERE s.state='active' AND {}",
        may_end()
    )
}

/// The instances whose expiry was announced and that nobody ended by hand.
fn announced() -> String {
    format!(
        "FROM template_instances t JOIN flows f USING(flow_id)
         WHERE t.expiry_notified=1 AND f.removed=0 AND {}",
        may_end()
    )
}

impl InstanceEnds {
    pub(crate) fn invalidate(&self) {
        *basal_proto::util::lock(&self.0) = None;
    }

    fn known(store: &crate::Store, conn: &rusqlite::Connection) -> crate::Result<KnownEnds> {
        // SQLite's update hook is silent for the table of holds, so the holds
        // themselves are compared. There are hardly ever any.
        let held: String = conn
            .prepare_cached("SELECT json_group_array(agent_id) FROM agent_move_holds")?
            .query_row([], |r| r.get(0))?;
        let read_at = (
            store.overview_changes().approvals_revision(),
            store.schedule_starts.count(),
            held,
        );
        let mut known = basal_proto::util::lock(&store.instance_ends.0);
        if let Some(known) = known.as_ref().filter(|known| known.read_at == read_at) {
            return Ok(known.clone());
        }
        let first = |from: &str| -> crate::Result<Option<i64>> {
            Ok(
                conn.query_row(&format!("SELECT MIN(t.expires_at) {from}"), [], |r| {
                    r.get(0)
                })?,
            )
        };
        let read = KnownEnds {
            read_at,
            unannounced: first(&unannounced())?,
            scheduled: first(&scheduled())?,
            announced: conn.query_row(
                &format!("SELECT MAX(t.expires_at) {}", announced()),
                [],
                |r| r.get(0),
            )?,
        };
        *known = Some(read.clone());
        Ok(read)
    }

    /// When the next expiry is to be announced. `conn` is `store`'s own
    /// connection, so that nothing can be written meanwhile.
    pub(crate) fn next_expiry(
        store: &crate::Store,
        conn: &rusqlite::Connection,
    ) -> crate::Result<Option<i64>> {
        Ok(Self::known(store, conn)?.unannounced)
    }

    /// The instances that [`undo_early_end`] brings back at `now`.
    pub(crate) fn ended_early(
        store: &crate::Store,
        conn: &rusqlite::Connection,
        now: i64,
    ) -> crate::Result<Vec<String>> {
        if !Self::known(store, conn)?
            .announced
            .is_some_and(|at| crate::clock::put_back_since(at, now))
        {
            return Ok(Vec::new());
        }
        Ok(conn
            .prepare(&format!(
                "SELECT t.flow_id {} AND t.expires_at>?1 ORDER BY t.flow_id",
                announced()
            ))?
            .query_map([now.saturating_add(crate::clock::PUT_BACK_MS)], |r| {
                r.get(0)
            })?
            .collect::<rusqlite::Result<_>>()?)
    }

    /// Whether [`expire_schedules`] has an instance to end at `now`.
    pub(crate) fn due(
        store: &crate::Store,
        conn: &rusqlite::Connection,
        now: i64,
    ) -> crate::Result<bool> {
        let known = Self::known(store, conn)?;
        if [known.unannounced, known.scheduled]
            .iter()
            .flatten()
            .all(|at| *at > now)
        {
            return Ok(false);
        }
        // A schedule can also have stopped since, which nothing reports.
        let due: bool = conn.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 {} AND t.expires_at<=?1)
                     OR EXISTS(SELECT 1 {} AND t.expires_at<=?1)",
                unannounced(),
                scheduled()
            ),
            [now],
            |r| r.get(0),
        )?;
        if !due {
            *basal_proto::util::lock(&store.instance_ends.0) = None;
        }
        Ok(due)
    }
}

pub(crate) fn expire_schedules(tx: &rusqlite::Transaction<'_>, now: i64) -> crate::Result<()> {
    crate::template_events::prune(tx, now)?;
    let ids = {
        let mut stmt = tx.prepare(&format!(
            "SELECT t.flow_id {} AND t.expires_at<=?1 ORDER BY t.flow_id",
            unannounced()
        ))?;
        stmt.query_map([now], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for id in ids {
        crate::template_events::enqueue_if_readable(tx, &id, "flow_instance_expired", now)?;
        crate::decisions::close_stale_reenable(tx, &id, now)?;
        tx.execute(
            "UPDATE template_instances SET expiry_notified=1 WHERE flow_id=?1",
            [&id],
        )?;
        crate::catalog_templates::clear_last_use(tx, &id)?;
    }
    // Only the schedules that still run: a pass for other due work must leave
    // the stopped ones alone.
    let running = tx
        .prepare(&format!(
            "SELECT s.flow_id {} AND t.expires_at<=?1 ORDER BY s.flow_id",
            scheduled()
        ))?
        .query_map([now], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let time = jiff::Timestamp::from_millisecond(now)
        .map_err(|e| crate::CoreError::Invalid(e.to_string()))?;
    for id in running {
        crate::schedule::table::disable(tx, &id, time)?;
    }
    Ok(())
}

/// Brings back an instance whose expiry was announced although it lies ahead:
/// the clock ran ahead when it was announced, and was put back since. The
/// instance goes on until its expiry, which is then announced again. Any other
/// flow stays as it is.
pub(crate) fn undo_early_end(
    tx: &rusqlite::Transaction<'_>,
    flow_id: &str,
    now: i64,
) -> crate::Result<()> {
    let early: bool = tx.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 {} AND t.flow_id=?1 AND t.expires_at>?2)",
            announced()
        ),
        rusqlite::params![flow_id, now.saturating_add(crate::clock::PUT_BACK_MS)],
        |r| r.get(0),
    )?;
    if !early {
        return Ok(());
    }
    crate::catalog_templates::set_first_use(tx, flow_id)?;
    tx.execute(
        "UPDATE template_instances SET expiry_notified=0 WHERE flow_id=?1",
        [flow_id],
    )?;
    if !crate::install::is_disabled(tx, flow_id)? {
        let time = jiff::Timestamp::from_millisecond(now)
            .map_err(|e| crate::CoreError::Invalid(e.to_string()))?;
        crate::run_admission::schedule_step(tx, flow_id, now, || {
            crate::schedule::table::enable(tx, flow_id, time)?;
            // The interval can count from a time that lies ahead, too.
            crate::schedule::table::resume_from(tx, flow_id, time)
        })?;
    }
    // The modules that follow the lifecycle events took the instance for ended.
    // This one tells them that it lives.
    crate::template_events::enqueue_if_readable(tx, flow_id, "flow_instance_extended", now)
}

struct UniqueJson(Value);
impl<'de> Deserialize<'de> for UniqueJson {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = UniqueJson;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("JSON with no duplicate keys")
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<UniqueJson, E> {
                Ok(UniqueJson(Value::Null))
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<UniqueJson, E> {
                Ok(UniqueJson(json!(v)))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<UniqueJson, E> {
                Ok(UniqueJson(json!(v)))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<UniqueJson, E> {
                Ok(UniqueJson(json!(v)))
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<UniqueJson, E> {
                Ok(UniqueJson(json!(v)))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<UniqueJson, E> {
                Ok(UniqueJson(json!(v)))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<UniqueJson, A::Error> {
                let mut values = Vec::new();
                while let Some(UniqueJson(value)) = seq.next_element()? {
                    values.push(value);
                }
                Ok(UniqueJson(Value::Array(values)))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<UniqueJson, A::Error> {
                let mut values = serde_json::Map::new();
                while let Some((name, UniqueJson(value))) =
                    map.next_entry::<String, UniqueJson>()?
                {
                    if values.insert(name.clone(), value).is_some() {
                        return Err(serde::de::Error::custom(format!("duplicate key {name}")));
                    }
                }
                Ok(UniqueJson(Value::Object(values)))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

pub(crate) fn decode_header_match<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    let UniqueJson(value) = UniqueJson::deserialize(deserializer)?;
    serde_json::from_value(value).map_err(serde::de::Error::custom)
}

pub(crate) fn decode_params<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, Value>>, D::Error> {
    let UniqueJson(value) = UniqueJson::deserialize(deserializer)?;
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}
pub(crate) fn decode_template<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    let UniqueJson(value) = UniqueJson::deserialize(deserializer)?;
    if !value.is_object() {
        return Err(serde::de::Error::custom("template must be an object"));
    }
    Ok(Some(value))
}

/// Bind each grant slot to its own recorded parameter boundary before replacing
/// placeholders. A script-only parameter cannot constrain a static grant.
pub(crate) fn effective_instance(
    manifest: &mut Manifest,
    values: &Value,
    guards: &[basal_host::builtins::TemplateRoot],
) {
    for primitive in basal_proto::Primitive::ALL {
        if let Some(grant) = manifest.builtin_grant(primitive) {
            let selected = guards
                .iter()
                .filter(|guard| {
                    grant
                        .roots
                        .iter()
                        .any(|root| root.strip_prefix("$params.") == Some(guard.param.as_str()))
                })
                .cloned()
                .collect();
            manifest.template_grants.insert(primitive.code(), selected);
        }
    }
    effective(manifest, values);
}

#[cfg(test)]
#[path = "instance_lifetime_tests.rs"]
mod lifetime_tests;
