//! How the apps word a template or package and each copy of it.
//!
//! A manifest's optional `display` block names an icon and lists name
//! patterns such as `"Remind {agent} at {at}"`. A parameter declaration may
//! add a `title`, and an enum parameter may add `labels` for its values.
//! None of this grants anything: it only changes the words the apps show.
//!
//! Decoding stays structural, so stored manifests read the same as before.
//! [`check_intake`] applies the limits and pattern rules to new manifests.
//! [`render_name`] words one copy from its bound parameter values, without
//! a store or network.

use std::collections::BTreeMap;

use basal_host::catalog::AgentProfile;
use jiff::tz::TimeZone;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::manifest::{Manifest, ManifestError};
use crate::templates::Parameter;

/// The longest icon name, in bytes.
pub const MAX_ICON_BYTES: usize = 64;
/// The most name patterns in `display.name`.
pub const MAX_NAME_PATTERNS: usize = 4;
/// The longest name pattern, in bytes.
pub const MAX_PATTERN_BYTES: usize = 200;
/// The longest parameter title or enum label, in Unicode scalar values.
pub const MAX_PARAM_TEXT_CHARS: usize = 64;
/// The most characters one placed value contributes to a name, ellipsis included.
pub const MAX_VALUE_CHARS: usize = 120;
/// The longest rendered name text, in bytes, ellipsis included.
pub const MAX_NAME_TEXT_BYTES: usize = 300;
/// The placeholder for the owning agent's name.
pub const AGENT_PLACEHOLDER: &str = "agent";

const ELLIPSIS: char = '…';
/// Declaration members that describe a parameter to people rather than bound it.
const PARAM_DISPLAY_MEMBERS: [&str; 2] = ["title", "labels"];

/// The manifest's `display` block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Display {
    /// A Lucide icon name. Basal checks only its shape; an app that doesn't
    /// know the name draws a plain icon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    /// Name patterns, tried in order; see [`render_name`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<Vec<String>>,
}

/// The wording a parameter declaration carries beside its type and bounds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParamDisplay {
    /// What the parameter is, for a list of templates ("Repository").
    #[serde(default)]
    pub title: Option<String>,
    /// For enum parameters, readable words for raw values
    /// (`pull_request` → "pull request").
    #[serde(default)]
    pub labels: Option<BTreeMap<String, String>>,
}

/// Splits one parameter declaration into its type and bounds, which
/// [`Parameter`] decodes, and its wording. Anything that isn't an object is
/// returned unchanged for [`Parameter`] to refuse.
pub(crate) fn split_declaration(value: &Value) -> Result<(Value, ParamDisplay), String> {
    let Some(object) = value.as_object() else {
        return Ok((value.clone(), ParamDisplay::default()));
    };
    let mut bounds = object.clone();
    let mut wording = serde_json::Map::new();
    for member in PARAM_DISPLAY_MEMBERS {
        if let Some(value) = bounds.remove(member) {
            wording.insert(member.into(), value);
        }
    }
    let wording = serde_json::from_value(Value::Object(wording)).map_err(|e| e.to_string())?;
    Ok((Value::Object(bounds), wording))
}

/// Each declared parameter's wording. A declaration that doesn't decode gets
/// none, so a name can still be rendered from the rest.
pub fn param_display(manifest: &Manifest) -> BTreeMap<String, ParamDisplay> {
    manifest
        .params
        .iter()
        .flatten()
        .map(|(name, value)| {
            let wording = split_declaration(value)
                .map(|(_, wording)| wording)
                .unwrap_or_default();
            (name.clone(), wording)
        })
        .collect()
}

/// One piece of a parsed name pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Piece {
    Literal(String),
    Agent,
    Param(String),
}

/// Parses a pattern: literal text with `{name}` placeholders, where `{{` and
/// `}}` stand for literal braces. Any other brace is an error.
fn parse_pattern(pattern: &str) -> Result<Vec<Piece>, &'static str> {
    let mut pieces = Vec::new();
    let mut literal = String::new();
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                literal.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                literal.push('}');
            }
            '}' => return Err("has a lone `}`; write `}}` for a literal brace"),
            '{' => {
                let mut name = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some('{') | None => {
                            return Err("has an unclosed `{`; write `{{` for a literal brace");
                        }
                        Some(c) => name.push(c),
                    }
                }
                if name.is_empty() {
                    return Err("has an empty `{}` placeholder");
                }
                if !literal.is_empty() {
                    pieces.push(Piece::Literal(std::mem::take(&mut literal)));
                }
                pieces.push(if name == AGENT_PLACEHOLDER {
                    Piece::Agent
                } else {
                    Piece::Param(name)
                });
            }
            c => literal.push(c),
        }
    }
    if !literal.is_empty() {
        pieces.push(Piece::Literal(literal));
    }
    Ok(pieces)
}

fn invalid(field: impl Into<String>, reason: impl Into<String>) -> ManifestError {
    ManifestError::Invalid {
        field: field.into(),
        reason: reason.into(),
    }
}

/// A short single-line text: a parameter title or an enum label.
fn check_param_text(field: &str, text: &str) -> Result<(), ManifestError> {
    if text.trim().is_empty() {
        return Err(invalid(field, "must not be empty or only whitespace"));
    }
    if text.chars().count() > MAX_PARAM_TEXT_CHARS {
        return Err(invalid(
            field,
            format!("longer than {MAX_PARAM_TEXT_CHARS} Unicode scalar values"),
        ));
    }
    if text.chars().any(char::is_control) {
        return Err(invalid(field, "contains a control character"));
    }
    if text.trim() != text {
        return Err(invalid(
            field,
            "must not have leading or trailing whitespace",
        ));
    }
    Ok(())
}

/// Checks a new manifest's `display` block, parameter titles and enum
/// labels. Stored manifests skip this, so a later tightening can't make an
/// approved version unreadable.
pub(crate) fn check_intake(manifest: &Manifest) -> Result<(), ManifestError> {
    let decls = crate::templates::declarations(manifest)?;
    for (name, value) in manifest.params.iter().flatten() {
        let field = format!("params.{name}");
        let (_, wording) = split_declaration(value).map_err(|reason| invalid(&field, reason))?;
        if let Some(title) = &wording.title {
            check_param_text(&format!("{field}.title"), title)?;
        }
        if let Some(labels) = &wording.labels {
            let Some(Parameter::Enum { values }) = decls.get(name) else {
                return Err(invalid(
                    format!("{field}.labels"),
                    "only enum parameters have labels",
                ));
            };
            for (value, label) in labels {
                let label_field = format!("{field}.labels.{value}");
                if !values.contains(value) {
                    return Err(invalid(label_field, "is not one of the parameter's values"));
                }
                check_param_text(&label_field, label)?;
            }
        }
    }
    let Some(display) = &manifest.display else {
        return Ok(());
    };
    if let Some(icon) = &display.icon
        && (icon.is_empty()
            || icon.len() > MAX_ICON_BYTES
            || !icon
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'))
    {
        return Err(invalid(
            "display.icon",
            format!("must be 1 to {MAX_ICON_BYTES} bytes of a-z, 0-9 or -"),
        ));
    }
    let Some(patterns) = &display.name else {
        return Ok(());
    };
    if !(1..=MAX_NAME_PATTERNS).contains(&patterns.len()) {
        return Err(invalid(
            "display.name",
            format!("needs 1 to {MAX_NAME_PATTERNS} patterns"),
        ));
    }
    for (index, pattern) in patterns.iter().enumerate() {
        let field = format!("display.name[{index}]");
        if pattern.is_empty() || pattern.len() > MAX_PATTERN_BYTES {
            return Err(invalid(
                field,
                format!("must be 1 to {MAX_PATTERN_BYTES} bytes"),
            ));
        }
        if pattern.chars().any(char::is_control) {
            return Err(invalid(field, "contains a control character"));
        }
        for piece in parse_pattern(pattern).map_err(|reason| invalid(&field, reason))? {
            match piece {
                Piece::Literal(_) => {}
                // `{agent}` always means the owner, so a parameter of that
                // name could never be shown and the pattern would mislead.
                Piece::Agent if decls.contains_key(AGENT_PLACEHOLDER) => {
                    return Err(invalid(
                        field,
                        "`{agent}` is the owning agent's name, so a parameter named agent can't be placed",
                    ));
                }
                Piece::Agent => {}
                Piece::Param(name) if !decls.contains_key(&name) => {
                    return Err(invalid(
                        field,
                        format!("`{{{name}}}` names no declared parameter"),
                    ));
                }
                Piece::Param(_) => {}
            }
        }
    }
    Ok(())
}

/// A rendered copy name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Name {
    /// The whole name, with times written in UTC as `YYYY-MM-DD HH:MMZ`.
    pub text: String,
    /// The same name in pieces, so an app can show each time in the
    /// person's own zone. Joining the pieces, with times in UTC, gives `text`.
    pub parts: Vec<Part>,
}

impl Name {
    /// A name without a time to localize.
    pub fn plain(text: String) -> Self {
        Self {
            parts: vec![Part::Text(text.clone())],
            text,
        }
    }

    /// The name with its times in `zone`, as a decision card shows them.
    fn text_in(&self, zone: &TimeZone) -> String {
        self.parts
            .iter()
            .map(|part| match part {
                Part::Text(text) => text.clone(),
                Part::Time { time_ms } => crate::decisions::clock(*time_ms, zone),
            })
            .collect()
    }
}

/// A concise title for a shipped template's copy. Pass the stored package id
/// and bound values, not caller text, and show it only to readers allowed to
/// see those values. `None` leaves the caller's existing fallback in place.
pub fn instance_title(package: &str, params: &Value) -> Option<String> {
    let package = package.strip_prefix("cortexkit--flow-").unwrap_or(package);
    let param = |name| params.get(name).and_then(Value::as_str);
    // A watch can move between computers that use different path separators.
    let leaf = |name| {
        let path = param(name)?.trim_end_matches(['/', '\\']);
        path.rsplit(['/', '\\'])
            .next()
            .filter(|part| !matches!(*part, "" | "." | ".."))
    };
    let title = match package {
        "remind-at" => {
            let mut title = one_line(param("note")?)?;
            if let Some((end, _)) = title.char_indices().nth(60) {
                // Leave one scalar for the ellipsis, and no space before it.
                let last = title[..end].char_indices().next_back()?.0;
                title.truncate(title[..last].trim_end().len());
                title.push(ELLIPSIS);
            }
            Some(title)
        }
        "watch-file" => one_line(leaf("path")?),
        "watch-git" => one_line(leaf("repo")?),
        "watch-github" => {
            let repo = one_line(param("repo")?)?;
            match param("kind")? {
                "release" => Some(format!("{repo} releases")),
                kind @ ("pr" | "issue") => {
                    let kind = if kind == "pr" { "PR" } else { "issue" };
                    let number = params.get("number")?.as_u64().filter(|n| *n > 0)?;
                    Some(format!("{repo} {kind} #{number}"))
                }
                _ => None,
            }
        }
        "github-ci-watch" | "github-repo-events" | "review-findings" => one_line(param("repo")?),
        _ => None,
    }?;
    // The title in a digest ends at 80 characters. Keep the extension or
    // issue number so that similar watches can still be told apart.
    let max = crate::manifest::MAX_TITLE_CHARS;
    if title.chars().count() > max {
        let start = title.char_indices().nth(max / 2)?.0;
        let end = title.char_indices().rev().nth(max / 2 - 2)?.0;
        Some(format!("{}{ELLIPSIS}{}", &title[..start], &title[end..]))
    } else {
        Some(title)
    }
}

fn one_line(input: &str) -> Option<String> {
    let mut line = String::new();
    let mut space = false;
    for ch in input.chars() {
        if ch.is_whitespace() {
            space = !line.is_empty();
        } else if !ch.is_control()
            && !matches!(ch, '\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{206f}')
        {
            if space {
                line.push(' ');
                space = false;
            }
            line.push(ch);
        }
    }
    (!line.is_empty()).then_some(line)
}

/// One piece of a [`Name`]: serialized as `{"text": …}` or `{"time_ms": …}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Part {
    Text(String),
    /// A moment, in milliseconds since the Unix epoch.
    Time {
        time_ms: i64,
    },
}

impl Serialize for Part {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            Self::Text(text) => map.serialize_entry("text", text)?,
            Self::Time { time_ms } => map.serialize_entry("time_ms", time_ms)?,
        }
        map.end()
    }
}

/// Words one copy of a template or package, or `None` when no pattern fits
/// and the caller should show the title instead.
///
/// The first pattern whose placeholders all have a value is used. A value is
/// missing when it is absent, null or an empty string; `{agent}` is missing
/// when `agent_name` is `None` or empty. A timestamp parameter becomes a
/// [`Part::Time`]; an enum value becomes its label, or stays raw without
/// one; an integer is written in decimal; any other value is placed as
/// stored, cut to [`MAX_VALUE_CHARS`] characters. The whole text is cut to
/// [`MAX_NAME_TEXT_BYTES`] bytes.
pub fn render_name(
    manifest: &Manifest,
    bound_params: &Value,
    agent_name: Option<&str>,
) -> Option<Name> {
    let patterns = manifest.display.as_ref()?.name.as_ref()?;
    // A stored manifest whose declarations no longer decode still names its
    // copies; its values are then placed as stored.
    let decls = crate::templates::declarations(manifest).unwrap_or_default();
    let wording = param_display(manifest);
    patterns.iter().find_map(|pattern| {
        let pieces = parse_pattern(pattern).ok()?;
        let mut segments = Vec::with_capacity(pieces.len());
        for piece in pieces {
            segments.push(match piece {
                Piece::Literal(text) => Segment::text(text),
                Piece::Agent => Segment::text(cut_value(agent_name.filter(|a| !a.is_empty())?)),
                Piece::Param(name) => {
                    let value = bound_params.get(&name)?;
                    if value.is_null() || value.as_str() == Some("") {
                        return None;
                    }
                    let labels = wording.get(&name).and_then(|w| w.labels.as_ref());
                    place_value(decls.get(&name), labels, value)?
                }
            });
        }
        Some(assemble(segments))
    })
}

/// What `{agent}` stands for in the name of a copy that the agent `id` owns:
/// the agent's name, or its id if it is known and has no name. `None` for an
/// agent that is unknown or can't be looked up, so that no guess ends up in a
/// name. `profile` is what the catalog answered for `id`.
pub fn agent_name(id: &str, profile: Option<AgentProfile>) -> Option<String> {
    profile.map(|profile| {
        profile
            .name
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| id.to_owned())
    })
}

/// SQL for the parameter values that the flow `f` runs with, where `t` is its
/// row in `template_instances`, if it has one. An ensured copy has none and
/// keeps its values with the flow, or with the copy if it is from the Catalog.
pub const BOUND_PARAMS: &str = "COALESCE(t.params,
    (SELECT copy.params FROM catalog_copies copy WHERE copy.flow_id=f.flow_id),f.params)";

/// The manifest whose `display` block words a copy of `package`: the package's
/// newest approved version, even if the copy runs an older one. A version
/// waiting for approval, or declined, gives no words. A Catalog package is
/// approved per copy, so its copy takes the words of `version`, the version
/// approved for that copy. `None` when nothing is approved.
pub fn approved_source(
    conn: &rusqlite::Connection,
    package: &str,
    version: Option<u32>,
) -> crate::Result<Option<String>> {
    // A stale status or a later revocation of a Catalog version stops its
    // copies, but they keep the name they were approved with.
    Ok(conn
        .prepare_cached(
            "SELECT manifest FROM (
                SELECT 1 AS registered,a.version AS version,v.manifest AS manifest
                FROM package_versions v JOIN package_approvals a USING(package,version)
                WHERE a.package=?1 AND a.state='approved' AND a.code_hash=v.code_hash
                UNION ALL
                SELECT 0,version,manifest FROM catalog_installs WHERE package=?1 AND version=?2
             ) ORDER BY registered DESC,version DESC LIMIT 1",
        )?
        .query_row(rusqlite::params![package, version], |r| r.get(0))
        .optional()?)
}

/// The name the apps show for a flow: a template instance or catalog copy
/// worded from its package's display patterns (see [`approved_source`]) and its
/// own values, otherwise the manifest's title. A flow without a package has the
/// title of its approved version. While no version is approved, the newest
/// stored one gives the words, or else the newest one that the flow has run: a
/// flow that moved here brings that along, also if its package isn't installed
/// here. `None` when none can be read. Without `agent_name`, a pattern that names
/// the agent doesn't fit. Times are in UTC.
pub(crate) fn stored_name(
    conn: &rusqlite::Connection,
    flow_id: &str,
    agent_name: Option<&str>,
) -> crate::Result<Option<String>> {
    Ok(stored(conn, flow_id, agent_name, InstanceTitleFor::Neither)?.map(|name| name.text))
}

/// The flow's name for an owner message. Only the stored owner may receive the
/// new title: the author of an old card need not still own the flow.
pub(crate) fn stored_name_for_owner(
    conn: &rusqlite::Connection,
    flow_id: &str,
    agent_name: Option<&str>,
    recipient: &str,
) -> crate::Result<Option<String>> {
    Ok(stored(
        conn,
        flow_id,
        agent_name,
        InstanceTitleFor::Owner(recipient),
    )?
    .map(|name| name.text))
}

/// [`stored_name`] with its times in `zone`.
pub(crate) fn stored_name_in(
    conn: &rusqlite::Connection,
    flow_id: &str,
    agent_name: Option<&str>,
    zone: &TimeZone,
) -> crate::Result<Option<String>> {
    Ok(
        stored(conn, flow_id, agent_name, InstanceTitleFor::Operator)?
            .map(|name| name.text_in(zone)),
    )
}

enum InstanceTitleFor<'a> {
    Operator,
    Owner(&'a str),
    Neither,
}

fn stored(
    conn: &rusqlite::Connection,
    flow_id: &str,
    agent_name: Option<&str>,
    recipient: InstanceTitleFor<'_>,
) -> crate::Result<Option<Name>> {
    let row = conn
        .query_row(
            &format!(
                "SELECT f.package,{BOUND_PARAMS},f.approved_version,f.owner FROM flows f \
                 LEFT JOIN template_instances t USING(flow_id) WHERE f.flow_id=?1 \
                 UNION ALL SELECT package,params,version,agent_id FROM catalog_copies WHERE flow_id=?1 \
                 LIMIT 1"
            ),
            [flow_id],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<u32>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((package, params, version, owner)) = row else {
        return Ok(None);
    };
    let params = params
        .and_then(|p| serde_json::from_str(&p).ok())
        .unwrap_or(Value::Null);
    let can_read = match recipient {
        InstanceTitleFor::Operator => true,
        InstanceTitleFor::Owner(id) => owner.as_deref() == Some(id),
        InstanceTitleFor::Neither => false,
    };
    if can_read
        && let Some(title) = package
            .as_deref()
            .and_then(|id| instance_title(id, &params))
    {
        return Ok(Some(Name::plain(title)));
    }
    let approved = match &package {
        Some(package) => approved_source(conn, package, version)?,
        None => None,
    };
    let text: Option<String> = match &package {
        _ if approved.is_some() => approved,
        Some(package) => conn
            .query_row(
                "SELECT manifest FROM package_versions WHERE package=?1 ORDER BY version DESC LIMIT 1",
                [package],
                |r| r.get(0),
            )
            .optional()?,
        None => conn
            .query_row(
                "SELECT manifest FROM installs WHERE flow_id=?1 \
                 ORDER BY version IS ?2 DESC,version DESC LIMIT 1",
                rusqlite::params![flow_id, version],
                |r| r.get(0),
            )
            .optional()?,
    };
    let text = match text {
        Some(text) => Some(text),
        None => conn
            .query_row(
                "SELECT manifest FROM run_snapshots WHERE flow_id=?1 \
                 ORDER BY flow_version DESC,snapshot_id DESC LIMIT 1",
                [flow_id],
                |r| r.get(0),
            )
            .optional()?,
    };
    let Some(manifest) = text.and_then(|t| Manifest::parse_stored(&t).ok()) else {
        return Ok(None);
    };
    Ok(render_name(&manifest, &params, agent_name)
        .or_else(|| manifest.title.map(Name::plain))
        .filter(|name| !name.text.is_empty()))
}

/// A rendered piece with its UTC text, which is what `text` is built from.
struct Segment {
    part: Part,
    utc: String,
}

impl Segment {
    fn text(text: String) -> Self {
        Self {
            part: Part::Text(text.clone()),
            utc: text,
        }
    }
}

fn place_value(
    decl: Option<&Parameter>,
    labels: Option<&BTreeMap<String, String>>,
    value: &Value,
) -> Option<Segment> {
    match (decl, value) {
        (Some(Parameter::Timestamp { .. }), Value::String(text)) => {
            let Some(at) = crate::templates::timestamp(text) else {
                return Some(Segment::text(cut_value(text)));
            };
            Some(Segment {
                part: Part::Time {
                    time_ms: at.as_millisecond(),
                },
                utc: at.strftime("%Y-%m-%d %H:%MZ").to_string(),
            })
        }
        (Some(Parameter::Enum { .. }), Value::String(raw)) => {
            let label = labels.and_then(|labels| labels.get(raw)).unwrap_or(raw);
            Some(Segment::text(cut_value(label)))
        }
        (_, Value::String(text)) => Some(Segment::text(cut_value(text))),
        (_, Value::Number(number)) => Some(Segment::text(number.to_string())),
        (_, Value::Bool(flag)) => Some(Segment::text(flag.to_string())),
        _ => None,
    }
}

/// One placed value on one line, at most [`MAX_VALUE_CHARS`] characters.
fn cut_value(text: &str) -> String {
    let flat = text.chars().map(|c| if c.is_control() { ' ' } else { c });
    if text.chars().count() <= MAX_VALUE_CHARS {
        return flat.collect();
    }
    let mut cut: String = flat.take(MAX_VALUE_CHARS - 1).collect();
    cut.push(ELLIPSIS);
    cut
}

/// Applies the text cap to `text` and `parts` together, so the two always
/// say the same words, then merges neighbouring text parts.
fn assemble(segments: Vec<Segment>) -> Name {
    let total: usize = segments.iter().map(|s| s.utc.len()).sum();
    let kept = if total <= MAX_NAME_TEXT_BYTES {
        segments
    } else {
        cap(segments)
    };
    let mut text = String::new();
    let mut parts: Vec<Part> = Vec::with_capacity(kept.len());
    for segment in kept {
        text.push_str(&segment.utc);
        match segment.part {
            Part::Text(next) if next.is_empty() => {}
            Part::Text(next) => match parts.last_mut() {
                Some(Part::Text(previous)) => previous.push_str(&next),
                _ => parts.push(Part::Text(next)),
            },
            part => parts.push(part),
        }
    }
    Name { text, parts }
}

/// Keeps the segments that fit in [`MAX_NAME_TEXT_BYTES`] with room for a
/// closing ellipsis, cutting the text segment that crosses the limit.
fn cap(segments: Vec<Segment>) -> Vec<Segment> {
    let budget = MAX_NAME_TEXT_BYTES - ELLIPSIS.len_utf8();
    let mut kept = Vec::with_capacity(segments.len() + 1);
    let mut used = 0;
    for segment in segments {
        if used + segment.utc.len() <= budget {
            used += segment.utc.len();
            kept.push(segment);
            continue;
        }
        // A time can't be shown in part, so a time that doesn't fit is
        // dropped whole.
        if let Part::Text(text) = &segment.part {
            let mut end = budget - used;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            kept.push(Segment::text(text[..end].to_owned()));
        }
        break;
    }
    kept.push(Segment::text(ELLIPSIS.to_string()));
    kept
}

#[cfg(test)]
#[path = "display_tests.rs"]
mod tests;
