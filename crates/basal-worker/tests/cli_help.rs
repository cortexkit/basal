//! `ck-basal-worker` CLI help: `--help` and `-h` print usage and exit 0
//! before confinement, and unknown arguments are refused by name with
//! exit 64. Runs on every OS without confinement or frames.

use std::process::Command;

fn output(args: &[&str]) -> std::process::Output {
    // No env clearing: Windows needs its system environment to start the
    // GUI-subsystem image, and help exits before confinement either way.
    Command::new(basal_testkit::worker_binary())
        .args(args)
        .output()
        .expect("run ck-basal-worker")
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
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn assert_help_lists_every_option(text: &str, flag: &str) {
    for option in [
        "--confinement-probe",
        "--version",
        "--help",
        "--landlock=",
        "--package-sid=",
    ] {
        assert!(
            text.contains(option),
            "{flag}: usage must list {option}: {text}"
        );
    }
    assert!(text.contains("-h"), "{flag}: usage must list -h: {text}");
    assert!(
        text.contains("only by ck-basal"),
        "{flag}: usage must say the worker is started only by ck-basal: {text}"
    );
}

#[test]
fn closed_reader_does_not_change_help_or_version_status() {
    for flag in ["--help", "-h", "--version"] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let out = Command::new(basal_testkit::worker_binary())
            .arg(flag)
            .stdout(writer)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{flag}: {out:?}");
        assert!(out.stderr.is_empty(), "{flag}: {out:?}");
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
fn unknown_argument_is_refused_by_name() {
    for arg in ["--bogus", "--json"] {
        let out = output(&[arg]);
        assert_eq!(
            out.status.code(),
            Some(64),
            "{arg}: exit {:?}, stderr: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(arg),
            "{arg}: refusal must name the argument: {stderr}"
        );
    }
}
