//! `ck-basal` CLI help: `--help` and `-h` print usage and exit 0 without
//! contacting a daemon, and unknown options are refused by name with exit 64.

use std::process::Command;

use basal_testkit::dev_binary;

fn output(args: &[&str]) -> std::process::Output {
    Command::new(dev_binary(env!("CARGO_BIN_EXE_ck-basal")))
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
    for option in ["--subc", "--manifest", "--version", "--help"] {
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
fn help_flag_prints_usage() {
    assert_help_lists_every_option(&help_output("--help"), "--help");
}

#[test]
fn h_flag_prints_usage() {
    assert_help_lists_every_option(&help_output("-h"), "-h");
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
