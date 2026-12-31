use serde_json::{Value, json};

use super::*;
use crate::manifest::IntakeKind;

const AT: &str = "2026-12-03T18:00:00Z";
const AT_MS: i64 = 1_796_320_800_000;

fn template() -> Value {
    json!({
        "id": "display-test",
        "version": 1,
        "purpose": "Exercise display wording.",
        "explanation": "Wakes the agent that created it on a schedule and changes nothing.",
        "trigger": {"schedule": {"interval": "$params.every"}},
        "sinks": [{"agent": "$self", "digest_max": "wake"}],
        "params": {
            "note": {"type": "string", "max_bytes": 4096},
            "at": {"type": "timestamp", "max_ahead": "365d"},
            "kind": {
                "type": "enum",
                "values": ["pull_request", "issue"],
                "labels": {"pull_request": "pull request"}
            },
            "number": {"type": "integer", "min": 1, "max": 100000},
            "every": {"type": "duration", "min": "5m", "max": "1d"}
        },
        "template": {"max_per_agent": 1, "max_lifetime": "1d"}
    })
}

fn intake(value: &Value) -> Result<Manifest, ManifestError> {
    let manifest = Manifest::decode(&value.to_string())?;
    manifest.check_for_intake(IntakeKind::Package)?;
    Ok(manifest)
}

fn named(patterns: &[&str]) -> Manifest {
    let mut value = template();
    value["display"] = json!({"icon": "bell", "name": patterns});
    intake(&value).unwrap()
}

fn text(manifest: &Manifest, params: Value, agent: Option<&str>) -> Option<String> {
    render_name(manifest, &params, agent).map(|name| name.text)
}

/// The field and reason of an intake refusal.
fn refused(value: &Value) -> (String, String) {
    match intake(value) {
        Err(ManifestError::Invalid { field, reason }) => (field, reason),
        other => panic!("expected an invalid-field refusal, got {other:?}"),
    }
}

#[test]
fn the_first_pattern_whose_values_are_all_set_is_used() {
    let manifest = named(&["{note} for {agent}", "Remind {agent}", "A reminder"]);
    let agent = Some("MC");
    assert_eq!(
        text(&manifest, json!({"note": "Ship it"}), agent).as_deref(),
        Some("Ship it for MC")
    );
    // Absent, null and empty values all count as unset.
    for params in [json!({}), json!({"note": null}), json!({"note": ""})] {
        assert_eq!(text(&manifest, params, agent).as_deref(), Some("Remind MC"));
    }
    // `{agent}` is unset without a name, or with an empty one.
    for agent in [None, Some("")] {
        assert_eq!(
            text(&manifest, json!({"note": "Ship it"}), agent).as_deref(),
            Some("A reminder")
        );
    }
}

#[test]
fn no_fitting_pattern_or_no_patterns_gives_none() {
    let manifest = named(&["{note}", "{number}"]);
    assert_eq!(
        render_name(&manifest, &json!({"note": ""}), Some("MC")),
        None
    );
    assert_eq!(render_name(&manifest, &json!(null), Some("MC")), None);

    let mut value = template();
    value["display"] = json!({"icon": "bell"});
    let icon_only = intake(&value).unwrap();
    assert_eq!(
        render_name(&icon_only, &json!({"note": "x"}), Some("MC")),
        None
    );
    let plain = intake(&template()).unwrap();
    assert_eq!(plain.display, None);
    assert_eq!(render_name(&plain, &json!({"note": "x"}), Some("MC")), None);
}

#[test]
fn a_timestamp_becomes_a_time_part_and_utc_text() {
    let manifest = named(&["Remind {agent} at {at}"]);
    let name = render_name(&manifest, &json!({"at": AT}), Some("MC")).unwrap();
    assert_eq!(name.text, "Remind MC at 2026-12-03 18:00Z");
    assert_eq!(
        name.parts,
        [
            Part::Text("Remind MC at ".into()),
            Part::Time { time_ms: AT_MS }
        ]
    );
    assert_eq!(
        serde_json::to_value(&name).unwrap(),
        json!({
            "text": "Remind MC at 2026-12-03 18:00Z",
            "parts": [{"text": "Remind MC at "}, {"time_ms": AT_MS}]
        })
    );
    // Seconds and milliseconds stay in the time but not in the text.
    let seconds = json!({"at": "2026-12-03T18:00:59.500Z"});
    let name = render_name(&manifest, &seconds, Some("MC")).unwrap();
    assert_eq!(name.text, "Remind MC at 2026-12-03 18:00Z");
    let time_ms = AT_MS + 59_500;
    assert_eq!(name.parts[1], Part::Time { time_ms });
}

#[test]
fn enum_values_use_their_label_or_stay_raw() {
    let manifest = named(&["Watch {kind}s"]);
    assert_eq!(
        text(&manifest, json!({"kind": "pull_request"}), None).as_deref(),
        Some("Watch pull requests")
    );
    assert_eq!(
        text(&manifest, json!({"kind": "issue"}), None).as_deref(),
        Some("Watch issues")
    );
}

#[test]
fn integers_are_decimal_and_other_values_are_placed_as_stored() {
    let manifest = named(&["#{number} every {every}"]);
    let name = render_name(&manifest, &json!({"number": 42, "every": "15m"}), None).unwrap();
    assert_eq!(name.text, "#42 every 15m");
    assert_eq!(name.parts, [Part::Text("#42 every 15m".into())]);
}

#[test]
fn adjacent_text_parts_merge_into_one() {
    let manifest = named(&["Remind {agent}: {note} at {at}."]);
    let name = render_name(&manifest, &json!({"note": "Ship", "at": AT}), Some("MC")).unwrap();
    assert_eq!(
        name.parts,
        [
            Part::Text("Remind MC: Ship at ".into()),
            Part::Time { time_ms: AT_MS },
            Part::Text(".".into()),
        ]
    );
}

#[test]
fn doubled_braces_are_literal_braces() {
    let manifest = named(&["{{{note}}} and }}{{agent}}"]);
    assert_eq!(
        text(&manifest, json!({"note": "x"}), None).as_deref(),
        Some("{x} and }{agent}")
    );
}

#[test]
fn a_long_value_is_cut_to_120_characters() {
    let manifest = named(&["[{note}]"]);
    let long = "é".repeat(200);
    let shown = text(&manifest, json!({"note": long}), None).unwrap();
    let inner = shown.trim_start_matches('[').trim_end_matches(']');
    assert_eq!(inner.chars().count(), MAX_VALUE_CHARS);
    assert_eq!(inner, format!("{}…", "é".repeat(MAX_VALUE_CHARS - 1)));
    // Exactly 120 characters fit without an ellipsis.
    let fits = "a".repeat(MAX_VALUE_CHARS);
    assert_eq!(
        text(&manifest, json!({"note": fits}), None),
        Some(format!("[{fits}]"))
    );
    // A name is one line.
    assert_eq!(
        text(&manifest, json!({"note": "a\nb\tc"}), None).as_deref(),
        Some("[a b c]")
    );
}

#[test]
fn the_text_is_capped_at_300_bytes_and_the_parts_say_the_same() {
    let a = "a".repeat(120);
    // 377 bytes: the cut falls in the last text, after the time.
    let manifest = named(&["{note}{note}{at}{note}"]);
    let name = render_name(&manifest, &json!({"note": a, "at": AT}), None).unwrap();
    assert_eq!(name.text.len(), MAX_NAME_TEXT_BYTES);
    assert_eq!(
        name.text,
        format!("{a}{a}2026-12-03 18:00Z{}…", "a".repeat(40))
    );
    assert_eq!(
        name.parts,
        [
            Part::Text(format!("{a}{a}")),
            Part::Time { time_ms: AT_MS },
            Part::Text(format!("{}…", "a".repeat(40))),
        ]
    );

    // A time that would cross the cap is dropped whole, never cut.
    let digits = "0123456789".repeat(5);
    let manifest = named(&[format!("{{note}}{{note}}{digits}{{at}}").as_str()]);
    let name = render_name(&manifest, &json!({"note": a, "at": AT}), None).unwrap();
    assert_eq!(name.text, format!("{a}{a}{digits}…"));
    assert_eq!(name.parts, [Part::Text(name.text.clone())]);

    // A cut never splits a character.
    let manifest = named(&["{note}{note}"]);
    let wide = "é".repeat(200);
    let name = render_name(&manifest, &json!({"note": wide}), None).unwrap();
    assert!(name.text.len() <= MAX_NAME_TEXT_BYTES);
    assert!(name.text.ends_with('…'));
    assert_eq!(name.parts, [Part::Text(name.text.clone())]);

    // Exactly 300 bytes are kept whole.
    let tail = "c".repeat(60);
    let manifest = named(&[format!("{{note}}{{note}}{tail}").as_str()]);
    let exact = text(&manifest, json!({"note": a}), None).unwrap();
    assert_eq!(exact, format!("{a}{a}{tail}"));
    assert_eq!(exact.len(), MAX_NAME_TEXT_BYTES);
}

#[test]
fn intake_accepts_display_at_its_limits() {
    let mut value = template();
    value["display"] = json!({
        "icon": "a".repeat(MAX_ICON_BYTES),
        "name": ["x".repeat(MAX_PATTERN_BYTES), "{agent}", "{note}", "{{literal}}"]
    });
    value["params"]["note"]["title"] = json!("T".repeat(MAX_PARAM_TEXT_CHARS));
    value["params"]["kind"]["labels"]["issue"] = json!("é".repeat(MAX_PARAM_TEXT_CHARS));
    intake(&value).unwrap();
    // `display` may be empty, and a package without parameters may use `{agent}`.
    let mut package = template();
    for key in ["params", "template"] {
        package.as_object_mut().unwrap().remove(key);
    }
    package["trigger"] = json!({"schedule": {"interval": "5m"}});
    package["display"] = json!({"name": ["Tidy {agent}'s board"]});
    intake(&package).unwrap();
    package["display"] = json!({});
    intake(&package).unwrap();
}

#[test]
fn intake_refuses_malformed_display() {
    let cases: Vec<(Value, &str, &str)> = vec![
        (
            json!({"name": ["{nope}"]}),
            "display.name[0]",
            "`{nope}` names no declared parameter",
        ),
        (
            json!({"name": ["{Note}"]}),
            "display.name[0]",
            "`{Note}` names no declared parameter",
        ),
        (
            json!({"name": ["ok", "a } b"]}),
            "display.name[1]",
            "lone `}`",
        ),
        (
            json!({"name": ["a { b"]}),
            "display.name[0]",
            "unclosed `{`",
        ),
        (
            json!({"name": ["{no{te}"]}),
            "display.name[0]",
            "unclosed `{`",
        ),
        (
            json!({"name": ["{note"]}),
            "display.name[0]",
            "unclosed `{`",
        ),
        (json!({"name": ["{}"]}), "display.name[0]", "empty `{}`"),
        (
            json!({"name": ["a\tb"]}),
            "display.name[0]",
            "control character",
        ),
        (json!({"name": [""]}), "display.name[0]", "1 to 200 bytes"),
        (
            json!({"name": ["x".repeat(201)]}),
            "display.name[0]",
            "1 to 200 bytes",
        ),
        (json!({"name": []}), "display.name", "1 to 4 patterns"),
        (
            json!({"name": ["a", "b", "c", "d", "e"]}),
            "display.name",
            "1 to 4 patterns",
        ),
        (json!({"icon": ""}), "display.icon", "a-z, 0-9 or -"),
        (json!({"icon": "Bell"}), "display.icon", "a-z, 0-9 or -"),
        (
            json!({"icon": "bell_ring"}),
            "display.icon",
            "a-z, 0-9 or -",
        ),
        (
            json!({"icon": "a".repeat(65)}),
            "display.icon",
            "a-z, 0-9 or -",
        ),
    ];
    for (display, field, reason) in cases {
        let mut value = template();
        value["display"] = display.clone();
        let (got_field, got_reason) = refused(&value);
        assert_eq!(got_field, field, "{display}");
        assert!(got_reason.contains(reason), "{display}: {got_reason}");
    }
    let mut value = template();
    value["display"] = json!({"icon": "bell", "color": "red"});
    assert!(matches!(intake(&value), Err(ManifestError::Decode(_))));
}

#[test]
fn intake_refuses_bad_parameter_titles_and_labels() {
    let cases: Vec<(&str, &str, Value, &str, &str)> = vec![
        ("note", "title", json!(""), "params.note.title", "empty"),
        (
            "note",
            "title",
            json!(" Note"),
            "params.note.title",
            "whitespace",
        ),
        (
            "note",
            "title",
            json!("A\nB"),
            "params.note.title",
            "control character",
        ),
        (
            "note",
            "title",
            json!("T".repeat(65)),
            "params.note.title",
            "longer than 64",
        ),
        (
            "note",
            "labels",
            json!({"x": "y"}),
            "params.note.labels",
            "only enum parameters",
        ),
        (
            "kind",
            "labels",
            json!({"pr": "PR"}),
            "params.kind.labels.pr",
            "not one of",
        ),
        (
            "kind",
            "labels",
            json!({"issue": ""}),
            "params.kind.labels.issue",
            "empty",
        ),
        (
            "kind",
            "labels",
            json!({"issue": "x".repeat(65)}),
            "params.kind.labels.issue",
            "longer than 64",
        ),
    ];
    for (param, member, wording, field, reason) in cases {
        let mut value = template();
        value["params"][param][member] = wording.clone();
        let (got_field, got_reason) = refused(&value);
        assert_eq!(got_field, field, "{param}.{member} = {wording}");
        assert!(got_reason.contains(reason), "{wording}: {got_reason}");
    }
    // Wording of the wrong JSON type fails decoding like any other bound.
    let mut value = template();
    value["params"]["note"]["title"] = json!(7);
    assert!(matches!(
        intake(&value),
        Err(ManifestError::TemplateBoundInvalid { field, .. }) if field == "params.note"
    ));
}

#[test]
fn agent_is_the_owner_so_a_parameter_named_agent_cannot_be_placed() {
    let mut value = template();
    value["params"]["agent"] = json!({"type": "string", "max_bytes": 64});
    value["display"] = json!({"name": ["For {agent}"]});
    let (field, reason) = refused(&value);
    assert_eq!(field, "display.name[0]");
    assert!(reason.contains("owning agent's name"), "{reason}");
    value["display"] = json!({"name": ["For {note}"]});
    intake(&value).unwrap();
}

#[test]
fn a_plain_flow_cannot_declare_display() {
    let flow = json!({
        "id": "plain-flow",
        "version": 1,
        "purpose": "A plain flow.",
        "explanation": "Wakes its author every five minutes and changes nothing.",
        "trigger": {"schedule": {"interval": "5m"}},
        "sinks": [{"agent": "ag_author", "digest_max": "wake"}],
        "display": {"icon": "bell"}
    });
    let expected = ManifestError::ParamsRequirePackage {
        field: "display".into(),
    };
    assert_eq!(
        Manifest::parse_ordinary(&flow.to_string()).unwrap_err(),
        expected
    );
    let decoded = Manifest::decode(&flow.to_string()).unwrap();
    assert_eq!(decoded.check_ordinary().unwrap_err(), expected);
    assert_eq!(
        expected.to_string(),
        "display is available only in package manifests"
    );
}

#[test]
fn stored_manifests_decode_with_or_without_display_wording() {
    // Without the new fields, a stored template decodes exactly as before.
    let plain = Manifest::parse_stored(&template().to_string()).unwrap();
    assert_eq!(plain.display, None);
    let decls = crate::templates::declarations(&plain).unwrap();
    assert!(matches!(&decls["kind"], Parameter::Enum { values } if values.len() == 2));

    // Intake limits are not reapplied to stored rows: only their shape is read.
    let mut value = template();
    value["params"]["note"]["title"] = json!("T".repeat(100));
    value["params"]["kind"]["labels"]["gone"] = json!("a value since removed");
    value["display"] = json!({"icon": "Not-A-Shape", "name": ["{removed} {note}", "{note}"]});
    assert!(intake(&value).is_err());
    let stored = Manifest::parse_stored(&value.to_string()).unwrap();
    let wording = param_display(&stored);
    let title = "T".repeat(100);
    assert_eq!(wording["note"].title.as_deref(), Some(title.as_str()));
    let kind = crate::templates::declarations(&stored).unwrap()["kind"].clone();
    assert_eq!(format!("{kind:?}"), format!("{:?}", decls["kind"]));
    // A pattern naming a parameter that no longer exists simply never fits.
    assert_eq!(
        text(&stored, json!({"note": "x"}), None).as_deref(),
        Some("x")
    );
}

/// The template id, its manifest, bound values, the owner's name and the expected name.
type ShippedCase = (
    &'static str,
    &'static str,
    Value,
    Option<&'static str>,
    Option<&'static str>,
);

/// Each shipped template's manifest passes package intake and words a copy
/// as expected. All values are synthetic.
#[test]
fn shipped_templates_name_their_copies() {
    let cases: Vec<ShippedCase> = vec![
        (
            "remind-at",
            include_str!("../../../templates/remind-at/manifest.json"),
            json!({"note": "Check the release rollout", "at": "2027-01-01T09:00:00Z"}),
            Some("MC"),
            Some("Remind MC at 2027-01-01 09:00Z: Check the release rollout"),
        ),
        (
            "remind-at",
            include_str!("../../../templates/remind-at/manifest.json"),
            json!({"note": "", "at": "2027-01-01T09:00:00Z"}),
            Some("MC"),
            Some("Remind MC at 2027-01-01 09:00Z"),
        ),
        (
            "remind-every",
            include_str!("../../../templates/remind-every/manifest.json"),
            json!({"note": "Check the release rollout", "at": "0 */4 * * *", "zone": "UTC"}),
            Some("MC"),
            Some("Remind MC again and again: Check the release rollout"),
        ),
        (
            "remind-every",
            include_str!("../../../templates/remind-every/manifest.json"),
            json!({"note": "", "at": "0 */4 * * *", "zone": "UTC"}),
            Some("MC"),
            Some("Remind MC again and again"),
        ),
        (
            "watch-file",
            include_str!("../../../templates/watch-file/manifest.json"),
            json!({"note": "Review the report", "path": "/srv/project/report.txt",
                   "condition": "contains", "text": "READY", "every": "5m"}),
            None,
            Some("/srv/project/report.txt contains “READY”"),
        ),
        (
            "watch-file",
            include_str!("../../../templates/watch-file/manifest.json"),
            json!({"note": "Review the report", "path": "/srv/project/report.txt",
                   "condition": "exists", "text": "", "every": "5m"}),
            None,
            Some("/srv/project/report.txt exists"),
        ),
        (
            "watch-git",
            include_str!("../../../templates/watch-git/manifest.json"),
            json!({"note": "Start the release review", "repo": "/srv/project",
                   "condition": "commit_matching", "ref": "main", "pattern": "Release", "every": "5m"}),
            None,
            Some("/srv/project on main: new commit with “Release”"),
        ),
        (
            "watch-git",
            include_str!("../../../templates/watch-git/manifest.json"),
            json!({"note": "Tag landed", "repo": "/srv/project",
                   "condition": "ref_exists", "ref": "refs/tags/v1", "pattern": "", "every": "1h"}),
            None,
            Some("/srv/project on refs/tags/v1: ref exists"),
        ),
        (
            "watch-git",
            include_str!("../../../templates/watch-git/manifest.json"),
            json!({"note": "Anything new", "repo": "/srv/project",
                   "condition": "commit_matching", "ref": "", "pattern": "", "every": "1h"}),
            None,
            Some("/srv/project: new commit"),
        ),
        (
            "watch-github",
            include_str!("../../../templates/watch-github/manifest.json"),
            json!({"note": "The fix can ship now", "repo": "owner/project", "kind": "pr",
                   "number": 42, "state": "merged"}),
            None,
            Some("owner/project PR #42 merged"),
        ),
        (
            "watch-github",
            include_str!("../../../templates/watch-github/manifest.json"),
            json!({"note": "Triage it", "repo": "owner/project", "kind": "issue",
                   "number": 7, "state": "any_change"}),
            None,
            Some("owner/project issue #7 changed"),
        ),
        (
            "github-ci-watch",
            include_str!("../../../templates/github-ci-watch/manifest.json"),
            json!({"note": "Watch CI for the release", "repo": "example/*", "branch": "main",
                   "main_branch": "main"}),
            None,
            Some("CI failures in example/* on main"),
        ),
        (
            "github-repo-events",
            include_str!("../../../templates/github-repo-events/manifest.json"),
            json!({"repo": "owner/project"}),
            None,
            Some("GitHub activity in owner/project"),
        ),
        (
            "review-findings",
            include_str!("../../../templates/review-findings/manifest.json"),
            json!({"repo": "owner/project"}),
            None,
            Some("Review feedback on owner/project PRs"),
        ),
        (
            "docs-proposals",
            include_str!("../../../templates/docs-proposals/manifest.json"),
            json!({"project_id": "proj_example"}),
            None,
            Some("Docs proposals for proj_example"),
        ),
        (
            "board-tidy",
            include_str!("../../../templates/board-tidy/manifest.json"),
            json!({}),
            Some("MC"),
            Some("Board reminders for MC"),
        ),
        (
            "board-tidy",
            include_str!("../../../templates/board-tidy/manifest.json"),
            json!({}),
            None,
            None,
        ),
    ];
    for (id, source, params, agent, expected) in cases {
        let manifest = Manifest::decode(source).unwrap();
        manifest
            .check_for_intake(IntakeKind::Package)
            .unwrap_or_else(|error| panic!("{id}: {error}"));
        assert_eq!(manifest.id, id);
        let display = manifest.display.as_ref().unwrap();
        assert!(display.icon.is_some(), "{id}");
        assert!(manifest.title.is_some(), "{id}");
        assert!(manifest.explanation.is_some(), "{id}");
        assert_eq!(
            render_name(&manifest, &params, agent).map(|name| name.text),
            expected.map(str::to_owned),
            "{id}"
        );
    }
}

/// A copy is called what the apps show, with its owner's name if that is known,
/// and a flow without a package by its own title.
#[test]
fn a_stored_flow_has_the_name_that_the_apps_show() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE flows(flow_id,package,params,approved_version,owner);
         CREATE TABLE template_instances(flow_id,params);
         CREATE TABLE catalog_copies(flow_id,package,params,version,agent_id);
         CREATE TABLE package_versions(package,version,manifest,code_hash);
         CREATE TABLE package_approvals(package,version,state,code_hash);
         CREATE TABLE catalog_installs(package,version,manifest);
         CREATE TABLE installs(flow_id,version,manifest);
         CREATE TABLE run_snapshots(snapshot_id,flow_id,flow_version,manifest);
         INSERT INTO flows(flow_id,package,params,approved_version)
             VALUES ('copy_1','pack',NULL,1),('own',NULL,NULL,1),('bare',NULL,NULL,1),
             ('draft',NULL,NULL,NULL),('ensured','zoned','{\"zone\":\"Madrid\"}',1),
             ('catalog','zoned',NULL,1),('direct','zoned',NULL,1),('moved','elsewhere',NULL,2);
         INSERT INTO catalog_copies VALUES ('catalog','zoned','{\"zone\":\"Paris\"}',1,'sami');
         INSERT INTO template_instances VALUES ('direct','{\"zone\":\"Rome\"}'),
             ('moved','{\"zone\":\"Oslo\"}');",
    )
    .unwrap();
    let mut package = template();
    package["title"] = json!("Board reminders");
    package["display"] = json!({"name":["Board reminders for {agent}"]});
    let mut own = template();
    own["title"] = json!("Weekly report");
    conn.execute(
        "INSERT INTO package_versions VALUES ('pack',1,?1,x'01')",
        [package.to_string()],
    )
    .unwrap();
    let mut zoned = template();
    zoned["params"]["zone"] = json!({"type":"string","max_bytes":20});
    zoned["display"] = json!({"name":["Report for {zone}"]});
    conn.execute(
        "INSERT INTO package_versions VALUES ('zoned',1,?1,x'02')",
        [zoned.to_string()],
    )
    .unwrap();
    // Its package isn't installed here, but it ran on another computer.
    let mut older = zoned.clone();
    older["display"] = json!({"name":["Old report for {zone}"]});
    for (version, manifest) in [(1, &older), (2, &zoned)] {
        conn.execute(
            "INSERT INTO run_snapshots VALUES (?1,'moved',?1,?2)",
            rusqlite::params![version, manifest.to_string()],
        )
        .unwrap();
    }
    // A second version waits for approval.
    let mut waiting = template();
    waiting["title"] = json!("Monthly report");
    for (flow, version, manifest) in [
        ("own", 1, &own),
        ("own", 2, &waiting),
        ("bare", 1, &template()),
        ("draft", 1, &own),
        ("draft", 2, &waiting),
    ] {
        conn.execute(
            "INSERT INTO installs VALUES (?1,?2,?3)",
            rusqlite::params![flow, version, manifest.to_string()],
        )
        .unwrap();
    }
    for (flow, agent, name) in [
        ("copy_1", Some("Sami"), Some("Board reminders for Sami")),
        ("copy_1", None, Some("Board reminders")),
        ("own", Some("Sami"), Some("Weekly report")),
        ("bare", None, None),
        ("draft", None, Some("Monthly report")),
        ("ensured", None, Some("Report for Madrid")),
        ("catalog", None, Some("Report for Paris")),
        ("direct", None, Some("Report for Rome")),
        ("moved", None, Some("Report for Oslo")),
        ("gone", None, None),
    ] {
        assert_eq!(
            stored_name(&conn, flow, agent).unwrap().as_deref(),
            name,
            "{flow} {agent:?}"
        );
    }

    conn.execute_batch(
        "INSERT INTO catalog_copies VALUES ('reminder','remind-at','{\"note\":\"A private task\"}',1,'sami');",
    )
    .unwrap();
    let mut reminder = template();
    reminder["title"] = json!("Reminder");
    conn.execute(
        "INSERT INTO catalog_installs VALUES ('remind-at',1,?1)",
        [reminder.to_string()],
    )
    .unwrap();
    for (recipient, expected) in [("sami", "A private task"), ("other-agent", "Reminder")] {
        assert_eq!(
            stored_name_for_owner(&conn, "reminder", None, recipient)
                .unwrap()
                .as_deref(),
            Some(expected),
        );
    }
}

/// A list shows a copy's time in the app's own way, so only the text of a card
/// needs the computer's zone.
#[test]
fn a_name_on_a_card_has_its_times_in_the_given_zone() {
    let manifest =
        Manifest::decode(include_str!("../../../templates/remind-at/manifest.json")).unwrap();
    let params = json!({"at":"2026-12-26T17:00:00.000Z","note":"Call the office"});
    let name = render_name(&manifest, &params, Some("MC")).unwrap();
    assert_eq!(name.text, "Remind MC at 2026-12-26 17:00Z: Call the office");
    let madrid = crate::schedule::spec::zone("Europe/Madrid").unwrap();
    assert_eq!(
        name.text_in(&madrid),
        "Remind MC at 2026-12-26 18:00 CET: Call the office"
    );
    assert_eq!(
        name.text_in(&TimeZone::UTC),
        "Remind MC at 2026-12-26 17:00 UTC: Call the office"
    );
}
#[test]
fn instance_titles_use_only_the_known_bound_fields() {
    for package in ["remind-at", "cortexkit--flow-remind-at"] {
        assert_eq!(
            instance_title(
                package,
                &json!({"note":" \nPlan\u{202e}\u{2069}\u{0000}\t the\u{2003}café\u{200f}  "})
            )
            .as_deref(),
            Some("Plan the café"),
        );
        let boundary = "界".repeat(60);
        let longer = format!("{boundary}🌿");
        assert_eq!(
            instance_title(package, &json!({"note":boundary})),
            Some(boundary)
        );
        assert_eq!(
            instance_title(package, &json!({"note":longer})),
            Some(format!("{}…", "界".repeat(59))),
        );
        assert_eq!(
            instance_title(package, &json!({"note":" \u{202e}\u{0000}"})),
            None
        );
        assert_eq!(
            instance_title(package, &json!({"input":{"note":"Not a binding"}})),
            None
        );
    }
    let moved = format!(r"C:\private\{}.log", "界".repeat(100));
    let title = instance_title("watch-file", &json!({"path":moved})).unwrap();
    assert_eq!(
        title,
        format!("{}…{}.log", "界".repeat(40), "界".repeat(35))
    );
    for (package, params, title) in [
        (
            "watch-file",
            json!({"path":"/secret/notes/build.log","text":"READY"}),
            "build.log",
        ),
        (
            "watch-git",
            json!({"repo":"/secret/team/lanterns","ref":"main"}),
            "lanterns",
        ),
        (
            "watch-github",
            json!({"repo":"example/lanterns","kind":"pr","number":7}),
            "example/lanterns PR #7",
        ),
        (
            "watch-github",
            json!({"repo":"example/lanterns","kind":"issue","number":12}),
            "example/lanterns issue #12",
        ),
        (
            "watch-github",
            json!({"repo":"example/lanterns","kind":"release","number":1}),
            "example/lanterns releases",
        ),
        (
            "github-ci-watch",
            json!({"repo":"example/lanterns","branch":"main"}),
            "example/lanterns",
        ),
        (
            "github-repo-events",
            json!({"repo":"example/lanterns"}),
            "example/lanterns",
        ),
        (
            "review-findings",
            json!({"repo":"example/lanterns"}),
            "example/lanterns",
        ),
    ] {
        let mut params = params;
        params["note"] = json!("Not the title");
        for id in [package.to_owned(), format!("cortexkit--flow-{package}")] {
            assert_eq!(instance_title(&id, &params).as_deref(), Some(title), "{id}");
        }
    }
    for (package, params) in [
        ("watch-file", json!({"path":"/"})),
        ("watch-git", json!({"repo":" "})),
        (
            "watch-github",
            json!({"repo":"example/lanterns","kind":"issue","number":0}),
        ),
        (
            "watch-github",
            json!({"repo":"example/lanterns","kind":"pr","number":"7"}),
        ),
        ("remind-at-copy", json!({"note":"Not a known family"})),
        ("docs-proposals", json!({"repo":"example/lanterns"})),
    ] {
        assert_eq!(instance_title(package, &params), None, "{package}");
    }
}
