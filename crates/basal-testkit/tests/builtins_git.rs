//! The git built-ins against real repositories built in temp directories:
//! the answers, the approved-repository check, argument checks, and that a
//! repository's own configuration cannot make a built-in run a program.

use basal_host::builtins::git::{self, Op};
#[cfg(unix)]
use basal_host::builtins::git::{hardened_command, run_command};
use basal_host::builtins::{Denial, codes};
use basal_proto::Primitive;
use basal_testkit::git::git_command;
use basal_testkit::harness::scratch;
use serde_json::{Value, json};
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};

fn child_exit(status: &std::process::ExitStatus) -> String {
    #[cfg(windows)]
    {
        status.to_string()
    }
    #[cfg(unix)]
    {
        match status.code() {
            Some(code) => format!("exit code {code}"),
            None => format!(
                "terminated by signal {}",
                status
                    .signal()
                    .map_or_else(|| "unknown".to_owned(), |signal| signal.to_string())
            ),
        }
    }
}

/// Runs git to build a fixture, with no outside configuration.
fn setup_git(dir: &Path, args: &[&str], date: &str) {
    let status = git_command()
        .current_dir(dir)
        .env("GIT_AUTHOR_DATE", date)
        .env("GIT_COMMITTER_DATE", date)
        .args(args)
        .status()
        .expect("git");
    assert!(status.success(), "git {args:?}: {}", child_exit(&status));
}

/// A repository with three commits and two tags.
struct Repo {
    base: PathBuf,
    dir: PathBuf,
}

impl Repo {
    fn new(tag: &str) -> Self {
        let base = scratch(tag);
        let dir = base.join("repo");
        std::fs::create_dir_all(&dir).expect("dir");
        let date = |s: i64| format!("@{s} +0000");
        setup_git(&dir, &["init", "-q", "-b", "main"], &date(0));
        std::fs::write(dir.join("notes.md"), "one\n").expect("file");
        setup_git(&dir, &["add", "notes.md"], &date(0));
        setup_git(&dir, &["commit", "-q", "-m", "first"], &date(1_700_000_000));
        setup_git(&dir, &["tag", "v1.0.0"], &date(1_700_000_000));
        std::fs::write(dir.join("notes.md"), "one\ntwo\n").expect("file");
        setup_git(
            &dir,
            &["commit", "-q", "-am", "second"],
            &date(1_700_000_100),
        );
        setup_git(
            &dir,
            &["tag", "-a", "v1.1.0", "-m", "release"],
            &date(1_700_000_100),
        );
        std::fs::write(dir.join("other.txt"), "x\n").expect("file");
        setup_git(&dir, &["add", "other.txt"], &date(1_700_000_200));
        setup_git(&dir, &["commit", "-q", "-m", "third"], &date(1_700_000_200));
        Self { base, dir }
    }

    fn repos(&self) -> Vec<String> {
        vec![self.dir.display().to_string()]
    }

    fn path(&self) -> String {
        self.dir.display().to_string()
    }
}

impl Drop for Repo {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

fn run(repo: &Repo, primitive: Primitive, args: Value) -> Result<Value, Denial> {
    let op = git::parse(primitive, &args)?;
    git::run(&repo.path(), &repo.repos(), &op)
}

#[test]
fn git_reads_answer_log_rev_parse_tags_show_and_diff() {
    let repo = Repo::new("git-reads");
    let log = run(&repo, Primitive::GitLog, json!({})).expect("log");
    let subjects: Vec<&str> = log
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| e["subject"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(subjects, ["third", "second", "first"]);
    assert_eq!(log[0]["author_ms"], 1_700_000_200_000_i64);
    assert_eq!(log[0]["sha"].as_str().map(str::len), Some(40));

    let limited = run(
        &repo,
        Primitive::GitLog,
        json!({ "options": { "path": "notes.md", "sinceMs": 1_700_000_050_000_i64, "maxCount": 5 } }),
    )
    .expect("log");
    assert_eq!(limited.as_array().map(Vec::len), Some(1), "{limited}");
    assert_eq!(limited[0]["subject"], "second");

    let head = run(&repo, Primitive::GitRevParse, json!({ "ref": "HEAD" })).expect("rev-parse");
    assert_eq!(head, log[0]["sha"]);
    // An annotated tag answers the commit it points at.
    let tagged = run(&repo, Primitive::GitRevParse, json!({ "ref": "v1.1.0" })).expect("tag");
    assert_eq!(tagged, log[1]["sha"]);
    let missing =
        run(&repo, Primitive::GitRevParse, json!({ "ref": "nope" })).expect_err("missing");
    assert_eq!(missing.code, codes::NOT_FOUND);

    let tags = run(&repo, Primitive::GitDescribeTags, json!({})).expect("tags");
    assert_eq!(tags["nearest"], "v1.1.0");
    assert_eq!(tags["tags"], json!(["v1.1.0", "v1.0.0"]));
    let matched = run(
        &repo,
        Primitive::GitDescribeTags,
        json!({ "options": { "pattern": "v1.0.*" } }),
    )
    .expect("tags");
    assert_eq!(matched, json!({ "nearest": "v1.0.0", "tags": ["v1.0.0"] }));

    let blob = run(
        &repo,
        Primitive::GitShow,
        json!({ "rev": "v1.0.0", "path": "notes.md" }),
    )
    .expect("show");
    assert_eq!(blob, json!("one\n"));

    let diff = run(
        &repo,
        Primitive::GitDiff,
        json!({ "repo": repo.path(), "from": "v1.0.0", "to": "HEAD", "options": { "path": "notes.md" } }),
    )
    .expect("diff");
    let diff = diff.as_str().expect("text");
    assert!(diff.contains("+two"), "{diff}");
    assert!(!diff.contains("other.txt"), "{diff}");
}

#[test]
fn tags_stay_separate_if_the_repository_asks_for_columns() {
    let repo = Repo::new("git-columns");
    setup_git(&repo.dir, &["config", "column.ui", "always"], "@0 +0000");
    let tags = run(&repo, Primitive::GitDescribeTags, json!({})).expect("tags");
    assert_eq!(tags["tags"], json!(["v1.1.0", "v1.0.0"]));
}

#[test]
fn every_name_git_allows_can_be_read() {
    let repo = Repo::new("git-names");
    let head = run(&repo, Primitive::GitRevParse, json!({ "ref": "HEAD" })).expect("head");
    // Left out are quotes and `<>|`, which Windows can't have in a file name.
    let names = [
        "fix#12",
        "pkg@1.0",
        "a{b",
        "a!$%&(),;='`]c",
        "gr\u{f6}\u{df}e/\u{65e5}",
    ];
    for name in names {
        setup_git(&repo.dir, &["tag", name], "@0 +0000");
        for (primitive, args) in [
            (Primitive::GitRevParse, json!({ "ref": name })),
            (Primitive::GitLog, json!({ "options": { "ref": name } })),
            (
                Primitive::GitShow,
                json!({ "rev": name, "path": "notes.md" }),
            ),
            (Primitive::GitDiff, json!({ "from": "v1.0.0", "to": name })),
        ] {
            let read = run(&repo, primitive, args).unwrap_or_else(|e| panic!("{name}: {e:?}"));
            if primitive == Primitive::GitRevParse {
                assert_eq!(read, head, "{name}");
            }
        }
    }
    for (pattern, found) in [
        ("pkg@*", names[1]),
        ("fix#[0-9]?", names[0]),
        ("gr\u{f6}*", names[4]),
    ] {
        let args = json!({ "options": { "pattern": pattern } });
        let tags = run(&repo, Primitive::GitDescribeTags, args).expect("tags");
        assert_eq!(
            tags,
            json!({ "nearest": found, "tags": [found] }),
            "{pattern}"
        );
    }
    for name in [
        "-a", "a b", "a:b", "a?", "a*", "a[b", "a\\b", "a\nb", "a\u{7f}", "",
    ] {
        let refused = git::parse(Primitive::GitRevParse, &json!({ "ref": name }));
        assert_eq!(
            refused.expect_err(name).code,
            codes::INVALID_ARGUMENTS,
            "{name:?}"
        );
    }
}

#[test]
fn a_revision_or_path_that_does_not_exist_is_not_found() {
    let repo = Repo::new("git-missing");
    let unknown = "deadbeef".repeat(5);
    for revision in ["nope", "HEAD~9", &unknown] {
        for (primitive, args) in [
            (Primitive::GitLog, json!({ "options": { "ref": revision } })),
            (Primitive::GitRevParse, json!({ "ref": revision })),
            (
                Primitive::GitShow,
                json!({ "rev": revision, "path": "notes.md" }),
            ),
            (
                Primitive::GitDiff,
                json!({ "from": revision, "to": "HEAD" }),
            ),
            (
                Primitive::GitDiff,
                json!({ "from": "HEAD", "to": revision }),
            ),
        ] {
            let refused = run(&repo, primitive, args.clone()).expect_err("missing");
            assert_eq!(refused.code, codes::NOT_FOUND, "{args}: {refused:?}");
        }
    }
    let path = json!({ "rev": "HEAD", "path": "nope.txt" });
    let refused = run(&repo, Primitive::GitShow, path).expect_err("missing");
    assert_eq!(refused.code, codes::NOT_FOUND);
}

#[test]
fn git_reads_only_approved_repositories() {
    let approved = Repo::new("git-approved");
    let other = Repo::new("git-other");
    let op = Op::RevParse {
        reference: "HEAD".into(),
    };
    let refused = git::run(&other.path(), &approved.repos(), &op).expect_err("refused");
    assert_eq!(refused.code, codes::DENIED);
    assert!(git::run(&approved.path(), &approved.repos(), &op).is_ok());
    // A directory inside an approved repository is not itself approved.
    std::fs::create_dir_all(approved.dir.join("sub")).expect("sub");
    let sub = approved.dir.join("sub").display().to_string();
    assert_eq!(
        git::run(&sub, &approved.repos(), &op)
            .expect_err("sub")
            .code,
        codes::DENIED
    );
    // Unix canonicalizes relative components; Windows refuses them before
    // opening a root, just as the Windows filesystem built-in does.
    let around = approved.dir.join("sub").join("..").display().to_string();
    #[cfg(unix)]
    assert!(git::run(&around, &approved.repos(), &op).is_ok());
    #[cfg(windows)]
    assert_eq!(
        git::run(&around, &approved.repos(), &op).unwrap_err().code,
        codes::DENIED
    );
}

#[test]
fn arguments_that_git_could_read_as_options_are_refused() {
    for (primitive, args) in [
        (Primitive::GitRevParse, json!({ "ref": "--output=/tmp/x" })),
        (
            Primitive::GitShow,
            json!({ "rev": "HEAD", "path": "../../etc/passwd" }),
        ),
        (
            Primitive::GitShow,
            json!({ "rev": "HEAD", "path": "/etc/passwd" }),
        ),
        (Primitive::GitDiff, json!({ "from": "-p", "to": "HEAD" })),
        (
            Primitive::GitDescribeTags,
            json!({ "options": { "pattern": "--all" } }),
        ),
        (Primitive::GitLog, json!({ "options": { "maxCount": 0 } })),
        (Primitive::GitLog, json!({ "options": { "colour": true } })),
    ] {
        let refused = git::parse(primitive, &args).expect_err("refused");
        assert_eq!(refused.code, codes::INVALID_ARGUMENTS, "{args}");
    }
}

/// A script `name` in `dir` that appends its name to `marker` when run.
#[cfg(unix)]
fn plant(dir: &Path, name: &str, marker: &Path) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(
        &path,
        format!("#!/bin/sh\necho {name} >> '{}'\nexit 0\n", marker.display()),
    )
    .expect("script");
    let mut perms = std::fs::metadata(&path).expect("meta").permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path
}

/// A repository whose `.git/config` names programs for `core.fsmonitor`,
/// an external diff, a pager and a hooks directory. None of them runs
/// through a built-in, nor through any command `hardened_command` builds,
/// while plain git in the same repository does run the fsmonitor program,
/// which shows the plant works.
#[test]
#[cfg(unix)]
fn a_repository_config_cannot_make_a_built_in_run_a_program() {
    let repo = Repo::new("git-fsmonitor");
    let marker = repo.base.join("marker");
    let fsmonitor = plant(&repo.base, "fsmonitor", &marker);
    let ext_diff = plant(&repo.base, "extdiff", &marker);
    let pager = plant(&repo.base, "pager", &marker);
    let hooks = repo.base.join("hooks");
    std::fs::create_dir_all(&hooks).expect("hooks");
    plant(&hooks, "post-checkout", &marker);
    plant(&hooks, "reference-transaction", &marker);
    let config = repo.dir.join(".git/config");
    let mut text = std::fs::read_to_string(&config).expect("config");
    text.push_str(&format!(
        "[core]\n\tfsmonitor = {}\n\tpager = {}\n\thooksPath = {}\n[diff]\n\texternal = {}\n",
        fsmonitor.display(),
        pager.display(),
        hooks.display(),
        ext_diff.display(),
    ));
    std::fs::write(&config, text).expect("plant config");

    // The plant works: git still honors repository-local fsmonitor settings.
    let status = git_command()
        .current_dir(&repo.dir)
        .args(["status", "--porcelain"])
        .output()
        .expect("git status");
    assert!(
        status.status.success(),
        "git status: {}",
        child_exit(&status.status)
    );
    assert!(
        std::fs::read_to_string(&marker)
            .unwrap_or_default()
            .contains("fsmonitor"),
        "plain git did not run the planted fsmonitor"
    );
    std::fs::remove_file(&marker).expect("reset marker");

    for (primitive, args) in [
        (
            Primitive::GitLog,
            json!({ "options": { "path": "notes.md" } }),
        ),
        (Primitive::GitRevParse, json!({ "ref": "HEAD" })),
        (Primitive::GitDescribeTags, json!({})),
        (
            Primitive::GitShow,
            json!({ "rev": "HEAD", "path": "notes.md" }),
        ),
        (
            Primitive::GitDiff,
            json!({ "from": "v1.0.0", "to": "HEAD" }),
        ),
    ] {
        run(&repo, primitive, args).expect("git read");
    }
    // The same command factory with a command that reads the work tree,
    // the kind `core.fsmonitor` exists for.
    let pinned = git::repo(&repo.path(), &repo.repos()).expect("pin repository");
    let mut command = hardened_command(&pinned);
    command.args(["status", "--porcelain"]);
    let ran = run_command(command).expect("ran");
    assert!(ran.success, "{}", ran.stderr);
    let ran = std::fs::read_to_string(&marker).unwrap_or_default();
    assert_eq!(ran, "", "a planted program ran");
}

/// Runs plain git, which shows that a planted program works, and forgets that it
/// ran.
#[cfg(unix)]
fn plain_git_runs_the_plant(dir: &Path, args: &[&str], marker: &Path) {
    git_command()
        .current_dir(dir)
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .expect("plain git");
    std::fs::remove_file(marker).expect("plain git did not run the planted program");
}

/// With `diff.submodule = diff`, git compares a submodule's commits with another
/// git command inside it, which follows the submodule's own configuration.
#[test]
#[cfg(unix)]
fn a_submodules_config_cannot_make_a_diff_run_a_program() {
    let repo = Repo::new("git-submodule");
    let marker = repo.base.join("marker");
    let program = plant(&repo.base, "extdiff", &marker);
    let inner = Repo::new("git-submodule-inner");
    let sub = repo.dir.join("sub");
    // A repository inside another one is recorded like a submodule.
    std::fs::rename(&inner.dir, &sub).expect("submodule");
    for tag in ["v1.0.0", "v1.1.0"] {
        setup_git(&sub, &["checkout", "-q", "--detach", tag], "@0 +0000");
        setup_git(&repo.dir, &["add", "sub"], "@0 +0000");
        setup_git(&repo.dir, &["commit", "-q", "-m", tag], "@0 +0000");
    }
    let set = |dir: &Path, key: &str, value: &str| {
        setup_git(dir, &["config", key, value], "@0 +0000");
    };
    set(&repo.dir, "diff.submodule", "diff");
    set(&sub, "diff.external", &program.display().to_string());
    let plain = ["diff", "--no-ext-diff", "HEAD~", "HEAD"];
    plain_git_runs_the_plant(&repo.dir, &plain, &marker);

    let args = json!({ "from": "HEAD~", "to": "HEAD" });
    let diff = run(&repo, Primitive::GitDiff, args).expect("diff");
    assert!(!marker.exists(), "the submodule's diff program ran");
    let diff = diff.as_str().expect("text");
    assert!(diff.contains("+Subproject commit"), "{diff}");
}

/// `^@` names a commit's parents, and the first commit has none. Git would take the
/// one revision left as a request to compare it with the work tree, and send the
/// changed files there through the repository's filter programs.
#[test]
#[cfg(unix)]
fn a_diff_never_reads_the_work_tree() {
    let repo = Repo::new("git-work-tree");
    let marker = repo.base.join("marker");
    let filter = plant(&repo.base, "filter", &marker);
    let command = filter.display().to_string();
    setup_git(
        &repo.dir,
        &["config", "filter.x.clean", &command],
        "@0 +0000",
    );
    std::fs::write(repo.dir.join(".gitattributes"), "*.md filter=x\n").expect("attributes");
    std::fs::write(repo.dir.join("notes.md"), "not committed\n").expect("change");
    let plain = ["diff", "HEAD", "v1.0.0^@", "--"];
    plain_git_runs_the_plant(&repo.dir, &plain, &marker);

    let args = json!({ "from": "HEAD", "to": "v1.0.0^@" });
    let refused = run(&repo, Primitive::GitDiff, args);
    assert!(!marker.exists(), "the filter program ran");
    assert!(refused.is_err(), "{refused:?}");
}

/// A partial clone fetches a missing object through a remote helper. A git that
/// doesn't know `GIT_NO_LAZY_FETCH` must not start one either, whatever the
/// repository's configuration allows.
#[test]
#[cfg(unix)]
fn a_missing_object_never_starts_a_remote_helper() {
    let repo = Repo::new("git-lazy-fetch");
    let marker = repo.base.join("marker");
    let helper = plant(&repo.base, "helper", &marker);
    let blob = git_command()
        .current_dir(&repo.dir)
        .args(["rev-parse", "HEAD:other.txt"])
        .output()
        .expect("blob id");
    let blob = String::from_utf8(blob.stdout).expect("text");
    let (dir, file) = blob.trim().split_at(2);
    let object = repo.dir.join(".git/objects").join(dir).join(file);
    std::fs::remove_file(object).expect("loose object");
    for (key, value) in [
        ("core.repositoryFormatVersion", "1"),
        ("extensions.partialClone", "origin"),
        ("remote.origin.promisor", "true"),
        ("protocol.ext.allow", "always"),
        ("alias.remote-none", &format!("!{}", helper.display())),
    ] {
        setup_git(&repo.dir, &["config", key, value], "@0 +0000");
    }
    let show = ["cat-file", "blob", "HEAD:other.txt"];
    let program = format!("ext::{} x", helper.display());
    for (key, value) in [("url", program.as_str()), ("vcs", "none")] {
        if key == "vcs" {
            setup_git(&repo.dir, &["config", "remote.origin.url", "x"], "@0 +0000");
        }
        let key = format!("remote.origin.{key}");
        setup_git(&repo.dir, &["config", &key, value], "@0 +0000");
        plain_git_runs_the_plant(&repo.dir, &show, &marker);

        let pinned = git::repo(&repo.path(), &repo.repos()).expect("pin repository");
        let mut command = hardened_command(&pinned);
        command.env_remove("GIT_NO_LAZY_FETCH").args(show);
        let ran = run_command(command).expect("ran");
        assert!(!ran.success);
        assert!(!marker.exists(), "{key} started a program: {}", ran.stderr);
    }
}
