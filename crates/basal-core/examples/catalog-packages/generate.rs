use std::{
    error::Error,
    fs, io,
    path::{Path, PathBuf},
    process::Command,
};

use basal_host::catalog_consumer::{map_name, sha256};
use serde_json::{Value, json};

const BUILT_INS: [&str; 11] = [
    "remind-at",
    "remind-every",
    "watch-file",
    "watch-git",
    "watch-github",
    "review-findings",
    "github-repo-events",
    "github-ci-watch",
    "board-tidy",
    "daily-check-in",
    "mail-address",
];
/// The page that names the Catalog version of each flow version.
const PAGE: &str = "script/README.catalog-packages.md";
const CHANGELOG: &str = "CHANGELOG.md";
const MAX_CHANGELOG_BYTES: usize = 32_768;
pub const REPO_URL: &str = "https://github.com/cortexkit/basal";

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy)]
pub struct VersionOverride<'a> {
    flow_name: &'a str,
    semver: &'a str,
}

impl<'a> VersionOverride<'a> {
    #[cfg_attr(test, allow(dead_code))]
    pub fn parse(arg: &'a str) -> Result<Self> {
        let (flow_name, semver) = arg
            .split_once('=')
            .ok_or("expected <flow-name>=<version>")?;
        if !BUILT_INS.contains(&flow_name) {
            return Err(format!("unknown built-in flow: {flow_name}").into());
        }
        if !is_semver(semver) {
            return Err(format!("expected a major.minor.patch version, got {semver}").into());
        }
        Ok(Self { flow_name, semver })
    }
}

fn is_semver(text: &str) -> bool {
    let mut parts = text.split('.');
    parts.clone().count() == 3
        && parts.all(|part| {
            !part.is_empty()
                && (part.len() == 1 || !part.starts_with('0'))
                && part.bytes().all(|byte| byte.is_ascii_digit())
        })
}

/// The Catalog version that the table on [`PAGE`] names for `version` of the flow
/// with the Basal id `id`. Personas accept a package only within a range, so a
/// number made up from the flow version could keep an update from ever arriving.
fn catalog_version<'a>(page: &'a str, id: &str, version: u32) -> Option<&'a str> {
    page.lines().find_map(|line| {
        let mut cells = line
            .strip_prefix('|')?
            .split('|')
            .map(|cell| cell.trim().trim_matches('`'));
        let found = cells.next()? == id && cells.next()? == version.to_string();
        cells.next().filter(|cell| found && is_semver(cell))
    })
}

pub fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[cfg_attr(test, allow(dead_code))]
pub fn revision(root: &Path) -> Result<String> {
    Ok(
        String::from_utf8(git(git_command(root), &["rev-parse", "--verify", "HEAD"])?)?
            .trim_end()
            .to_owned(),
    )
}

fn git_command(root: &Path) -> Command {
    let mut command = Command::new("git");
    command.current_dir(root);
    command
}

fn git(mut command: Command, args: &[&str]) -> io::Result<Vec<u8>> {
    let output = command.args(args).output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(output.stdout)
}

fn pretty_json(mut value: Value) -> Result<String> {
    value.sort_all_objects();
    let mut text = serde_json::to_string_pretty(&value)?;
    text.push('\n');
    Ok(text)
}

fn file(path: &str, bytes: &[u8]) -> Value {
    json!({"path": path, "sha256": sha256(bytes), "bytes": bytes.len()})
}

fn validate_changelog(flow_name: &str, version: &str, bytes: &[u8]) -> Result<()> {
    let path = format!("templates/{flow_name}/{CHANGELOG}");
    if bytes.len() > MAX_CHANGELOG_BYTES {
        return Err(format!("{path}: exceeds {MAX_CHANGELOG_BYTES} bytes").into());
    }
    let text = std::str::from_utf8(bytes).map_err(|err| format!("{path}: not UTF-8: {err}"))?;
    if bytes.contains(&b'\r') {
        return Err(format!("{path}: contains a carriage return; use LF line endings").into());
    }
    let heading = format!("## {version}");
    if text.split('\n').next() != Some(heading.as_str()) {
        return Err(format!("{path}: first line must be `{heading}`").into());
    }
    Ok(())
}

struct Package {
    directory: String,
    script: Vec<u8>,
    manifest: String,
    changelog: Option<Vec<u8>>,
    envelope: String,
}

impl Package {
    fn read(
        revision: &str,
        flow_name: &str,
        page: &str,
        version_override: Option<VersionOverride<'_>>,
        read: &impl Fn(&str, &str) -> io::Result<Vec<u8>>,
        read_changelog: &impl Fn(&str) -> io::Result<Option<Vec<u8>>>,
    ) -> Result<Self> {
        let directory = format!("flow-{flow_name}");
        let name = format!("@cortexkit/{directory}");
        let id = map_name(&name).ok_or_else(|| format!("invalid catalog name {name}"))?;
        let script = read(flow_name, "flow.js")?;
        let mut flow: Value = serde_json::from_slice(&read(flow_name, "manifest.json")?)?;
        if flow["id"] != flow_name {
            return Err(format!("expected flow id {flow_name}").into());
        }
        let version = flow["version"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|&v| v > 0)
            .ok_or_else(|| format!("{flow_name}: expected a positive Basal version"))?;
        let summary = flow["explanation"]
            .as_str()
            .and_then(|text| text.split_inclusive(". ").next())
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .ok_or_else(|| format!("{flow_name}: expected an explanation for the package summary"))?
            .to_owned();
        // Without a title the catalog lists the package under its raw name.
        let title = flow["title"]
            .as_str()
            .ok_or_else(|| format!("{flow_name}: expected a title for the catalog"))?
            .to_owned();
        let named = catalog_version(page, &id, version).ok_or_else(|| {
            format!(
                "{flow_name}: no Catalog version is written down for flow version {version}. \
                 Write it into the table of {PAGE} and commit that page."
            )
        })?;
        let catalog_version = version_override
            .filter(|value| value.flow_name == flow_name)
            .map_or(named, |value| value.semver);
        // A computer without a required capability skips the flow.
        let mut capabilities = match flow_name {
            "mail-address" => vec!["cap/mail.address@1"],
            "watch-file" | "watch-git" => vec!["cap/basal.projects@1"],
            _ => Vec::new(),
        };
        if flow["template"]["max_lifetime"] == "until_stopped" {
            capabilities.push("cap/basal.ongoing@1");
        }
        flow["id"] = json!(id);
        let manifest = pretty_json(flow)?;
        let changelog = read_changelog(flow_name)?;
        let mut files = Vec::new();
        if let Some(bytes) = &changelog {
            validate_changelog(flow_name, catalog_version, bytes)?;
            files.push(file(CHANGELOG, bytes));
        }
        files.extend([
            file("flow.js", &script),
            file("flow.json", manifest.as_bytes()),
        ]);
        let envelope = pretty_json(json!({
            "schema": "ck-package/v1",
            "name": name,
            "version": catalog_version,
            "kind": "flow",
            "title": title,
            "summary": summary,
            "license": env!("CARGO_PKG_LICENSE"),
            "source": format!("{REPO_URL}/tree/{revision}/templates/{flow_name}"),
            "requires": {"capabilities": capabilities, "packages": {}},
            "files": files,
            "body": {"manifest": "flow.json", "script": "flow.js"},
        }))?;
        Ok(Self {
            directory,
            script,
            manifest,
            changelog,
            envelope,
        })
    }

    fn write(self, out: &Path) -> io::Result<()> {
        let dir = out.join(self.directory);
        fs::create_dir(&dir)?;
        fs::write(dir.join("flow.js"), self.script)?;
        fs::write(dir.join("flow.json"), self.manifest)?;
        if let Some(bytes) = self.changelog {
            fs::write(dir.join(CHANGELOG), bytes)?;
        }
        fs::write(dir.join("ck.json"), self.envelope)
    }
}

#[cfg_attr(test, allow(dead_code))]
pub fn generate(
    root: &Path,
    revision: &str,
    out: &Path,
    version: Option<VersionOverride<'_>>,
) -> Result<()> {
    generate_with_git(revision, out, version, || git_command(root))
}

pub(crate) fn generate_with_git(
    revision: &str,
    out: &Path,
    version: Option<VersionOverride<'_>>,
    command: impl Fn() -> Command,
) -> Result<()> {
    // Read everything from the same commit the source URL names, even in a dirty checkout.
    let git = |args: &[&str]| git(command(), args);
    let page = String::from_utf8(git(&["show", &format!("{revision}:{PAGE}")])?)?;
    generate_with_reader(
        revision,
        out,
        &page,
        version,
        |flow_name, file| git(&["show", &format!("{revision}:templates/{flow_name}/{file}")]),
        |flow_name| {
            let path = format!("templates/{flow_name}/{CHANGELOG}");
            if git(&["ls-tree", "--name-only", revision, "--", &path])?.is_empty() {
                return Ok(None);
            }
            git(&["cat-file", "blob", &format!("{revision}:{path}")]).map(Some)
        },
    )
}

#[cfg(test)]
#[allow(dead_code)]
pub fn generate_from_worktree(
    root: &Path,
    revision: &str,
    out: &Path,
    version: Option<VersionOverride<'_>>,
) -> Result<()> {
    let page = fs::read_to_string(root.join(PAGE))?;
    let templates = root.join("templates");
    generate_with_reader(
        revision,
        out,
        &page,
        version,
        |flow_name, file| fs::read(templates.join(flow_name).join(file)),
        |flow_name| {
            let path = templates.join(flow_name).join(CHANGELOG);
            match fs::symlink_metadata(&path) {
                Ok(_) => fs::read(path).map(Some),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(err),
            }
        },
    )
}

fn generate_with_reader(
    revision: &str,
    out: &Path,
    page: &str,
    version: Option<VersionOverride<'_>>,
    read: impl Fn(&str, &str) -> io::Result<Vec<u8>>,
    read_changelog: impl Fn(&str) -> io::Result<Option<Vec<u8>>>,
) -> Result<()> {
    if out.try_exists()? && fs::read_dir(out)?.next().is_some() {
        return Err(format!("output directory is not empty: {}", out.display()).into());
    }
    let packages = BUILT_INS
        .into_iter()
        .map(|flow_name| Package::read(revision, flow_name, page, version, &read, &read_changelog))
        .collect::<Result<Vec<_>>>()?;
    fs::create_dir_all(out)?;
    for package in packages {
        package.write(out)?;
    }
    Ok(())
}
