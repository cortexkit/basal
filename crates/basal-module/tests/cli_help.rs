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
