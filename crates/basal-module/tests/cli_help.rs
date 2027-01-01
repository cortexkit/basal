//! `ck-basal` CLI help: `--help` and `-h` print usage and exit 0 without
//! contacting a daemon, and unknown options are refused by name with exit 64.
//! The offline cause list is printed verbatim without creating local state.

use std::fs;
use std::path::Path;
use std::process::Command;

use basal_testkit::dev_binary;

fn command() -> Command {
    Command::new(dev_binary(env!("CARGO_BIN_EXE_ck-basal")))
}

fn output(args: &[&str]) -> std::process::Output {
    command()
        .args(args)
        // Offline inspection must not need a daemon connection.
        .env_remove("SUBC_MODULE_ID")
        .env_remove("SUBC_LAUNCH_NONCE")
        .output()
        .expect("run ck-basal")
}

fn help_output(flag: &str) -> String {
    let out = output(&[flag]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{flag}: exit {:?}, stderr: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "{flag}: help must not warn: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn assert_help_lists_every_option(text: &str, flag: &str) {
    for option in ["--subc", "--manifest", "--causes", "--version", "--help"] {
        assert!(
            text.contains(option),
            "{flag}: usage must list {option}: {text}"
        );
    }
    assert!(text.contains("-h"), "{flag}: usage must list -h: {text}");
    assert!(
        text.contains("started by the daemon"),
        "{flag}: --subc line must say it is started by the daemon: {text}"
    );
    assert!(
        text.contains("print the module manifest"),
        "{flag}: --manifest line must say it prints the module manifest: {text}"
    );
}

#[test]
fn closed_reader_is_quiet_only_for_ordinary_output() {
    for (args, expected) in [
        (&["--help"][..], 0),
        (&["-h"], 0),
        (&["--version"], 0),
        (&["doctor", "--help"], 0),
        (&["--manifest"], 1),
        (&["--causes"], 1),
    ] {
        // Close before spawning so even a short line cannot win the race.
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let out = command().args(args).stdout(writer).output().unwrap();
        assert_eq!(out.status.code(), Some(expected), "{args:?}: {out:?}");
        assert_eq!(out.stderr.is_empty(), expected == 0, "{args:?}: {out:?}");
    }
}

#[test]
fn help_flag_prints_usage() {
    assert_help_lists_every_option(&help_output("--help"), "--help");
}

#[test]
fn h_flag_prints_usage() {
    assert_help_lists_every_option(&help_output("-h"), "-h");
}

#[test]
fn invalid_restore_arguments_never_start_the_service_or_print_an_answer() {
    for args in [
        &["restore", "--here", "--undo", "folder"][..],
        &["restore", "--subc", "connection"],
        &["restore", "--run", "example", "--json"],
    ] {
        let out = output(args);
        assert_eq!(out.status.code(), Some(2), "{out:?}");
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("usage: restore"));
    }
}

#[test]
fn restore_cannot_take_a_destination_or_undo_authority_from_a_folder() {
    let private = tempfile::tempdir().unwrap();
    let path = private.path().to_str().unwrap();
    for args in [
        ["restore", "--undo", path, "--json"],
        ["restore", path, "--replace", "--json"],
        ["restore", path, "--check", "--json"],
    ] {
        let out = output(&args);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stderr.is_empty());
        let text = String::from_utf8(out.stdout).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(!text.contains(private.path().file_name().unwrap().to_str().unwrap()));
        let answer: cortexkit_restore::answer::Answer = serde_json::from_str(&text).unwrap();
        answer.validate().unwrap();
        assert_eq!(
            answer.result,
            cortexkit_restore::answer::AnswerResult::Refused
        );
        assert!(private.path().read_dir().unwrap().next().is_none());
    }
}

#[test]
fn restore_here_regression_prints_shared_progress_before_the_answer() {
    let home = tempfile::tempdir().unwrap();
    let data = home.path().join("data");
    fs::create_dir_all(data.join("cortexkit")).unwrap();
    let out = command()
        .args(["restore", "--here", "--json"])
        .env("HOME", home.path())
        .env("USERPROFILE", home.path())
        .env("LOCALAPPDATA", &data)
        .env("XDG_DATA_HOME", &data)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let text = String::from_utf8(out.stdout).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        lines[0],
        serde_json::json!({"progress": {"done": 1, "what": "files"}})
    );
    assert_eq!(lines[1]["result"], "nothing");
}

#[test]
fn causes_prints_exact_bytes_offline_without_creating_state() {
    let home = tempfile::tempdir().expect("create isolated home");
    let root = home.path();
    let out = command()
        .arg("--causes")
        .env_clear()
        .env("HOME", root)
        .env("USERPROFILE", root)
        .env("APPDATA", root.join("appdata"))
        .env("LOCALAPPDATA", root.join("localappdata"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_RUNTIME_DIR", root.join("runtime"))
        .current_dir(root)
        .output()
        .expect("run ck-basal --causes");
    assert!(out.status.success(), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("causes-basal.json");
    assert_eq!(out.stdout, fs::read(source).expect("read the cause list"));
    let list = cortexkit_causes::CauseList::parse(&out.stdout).expect("valid cause list");
    assert_eq!(list.owner, "basal");
    assert!(!list.causes.is_empty());
    list.allows(&cortexkit_causes::Cause::new(
        "restore_undo_pending",
        "wait",
    ))
    .unwrap();
    let wire: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = wire["causes"].as_array().unwrap();
    for pair in rows.windows(2) {
        assert!(pair[0]["code"].as_str().unwrap() < pair[1]["code"].as_str().unwrap());
    }
    let index = rows
        .iter()
        .position(|row| row["code"] == "restore_time_ended")
        .unwrap();
    assert_eq!(
        rows[index + 1],
        serde_json::json!({
            "code": "restore_undo_pending",
            "group": "wait",
            "about": "Undo isn't finished. Run the same Undo again.",
            "values": []
        })
    );
    assert_eq!(
        list.phrases
            .iter()
            .map(|entry| (entry.code.as_str(), entry.r#as.as_str()))
            .collect::<Vec<_>>(),
        [
            ("template_copies_allowed", "sentence"),
            ("template_copies_in_all", "sentence"),
            ("template_copies_no_total_limit", "sentence"),
            ("template_copies_per_fonso", "sentence"),
            ("template_due_date_not_shown", "sentence"),
            ("template_due_date_shown", "sentence"),
            ("template_no_longer_copied", "sentence"),
            ("template_rule_changed", "sentence"),
            ("template_setting_wider", "sentence"),
        ]
    );
    assert!(out.stdout.ends_with(b"\n"), "cause list must end with LF");
    assert!(
        fs::read_dir(root)
            .expect("read isolated home")
            .next()
            .is_none(),
        "printing the cause list must not create files or directories"
    );
}

#[test]
fn help_wins_over_causes() {
    for flag in ["--help", "-h"] {
        let out = output(&["--causes", flag]);
        assert!(out.status.success(), "{out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        assert_eq!(out.stdout, help_output(flag).into_bytes());
    }
}

#[test]
fn unknown_option_is_refused_by_name() {
    for arg in ["--bogus", "--json"] {
        let out = output(&[arg]);
        assert_eq!(
            out.status.code(),
            Some(64),
            "{arg}: exit {:?}",
            out.status.code()
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(arg),
            "{arg}: refusal must name the option: {stderr}"
        );
        assert!(
            stderr.contains("ck-basal --help"),
            "{arg}: refusal must point at --help: {stderr}"
        );
    }
}
