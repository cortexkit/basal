//! The file, git and network built-ins: `fs.read`, `fs.list`, `fs.stat`,
//! `fs.write`, the git reads and `net.fetch`.
//!
//! The QuickJS worker has no file or socket access, and keeps none. A
//! script reaches files, repositories and the network only through these
//! host calls, which basal's parent carries out itself. Each built-in is a
//! permission line in the flow's manifest (`fs`, `git`, `net`). The parent
//! checks every call against the run's approved manifest before it is
//! journaled ([`authorize`]), and the call travels to [`BuiltinHost`] with
//! the scope it was granted ([`Grant`]), so the host checks the same scope
//! again at the moment it acts. Like every host call, a built-in's result is
//! journaled, so a replay returns the recorded result and never reads,
//! runs or fetches again.
//!
//! The dispatch class of each call ([`class`]) is what the journal does
//! with a call whose outcome it never learned:
//! - `fs.read`, `fs.list`, `fs.stat`, every git read, and `net.fetch` with
//!   `GET` or `HEAD` are queries, sent again after a crash;
//! - `fs.write` is a mutation that honours its key: writing the same bytes
//!   again leaves the same file, so it is sent again under the same key;
//! - `net.fetch` with any other method is a mutation that does not, so an
//!   unknown outcome stops the run for the operator to reconcile.

pub mod fs;
pub mod git;
pub(crate) mod limit;
pub mod net;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use basal_proto::{CallKind, JsonText, Primitive};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{CallClass, CallRequest, Dispatched, Host, HostOutcome, TransportError, UnknownReason};

#[cfg(any(test, feature = "test-support"))]
pub use limit::test_support as limit_test_support;
#[cfg(any(test, feature = "test-support"))]
pub use net::StaticResolver;
pub use net::{HostRule, NetConfig, Resolve, SystemResolver};

/// The rejection codes the built-ins answer with, as the script sees them
/// in `e.data.code`.
pub mod codes {
    /// Not granted by the manifest, or outside the granted scope.
    pub const DENIED: &str = "denied";
    /// Arguments that do not have the call's shape.
    pub const INVALID_ARGUMENTS: &str = "invalid_arguments";
    /// The file, directory, revision or repository does not exist.
    pub const NOT_FOUND: &str = "not_found";
    /// A file, listing, git output or response body over its cap.
    pub const TOO_LARGE: &str = "too_large";
    /// Text that is not UTF-8.
    pub const NOT_UTF8: &str = "not_utf8";
    /// A file system error other than the above.
    pub const IO: &str = "io_error";
    /// git ran and failed.
    pub const GIT: &str = "git_failed";
    /// The server's certificate did not verify.
    pub const TLS: &str = "tls_failed";
    /// A response basal cannot read, or a redirect it will not follow.
    pub const NET: &str = "net_failed";
    /// The operation ran past its time limit.
    pub const TIMEOUT: &str = "timeout";
    /// The call's dispatch class no longer matches the one journaled with it.
    pub const CLASS_CHANGED: &str = "class_changed";
}

/// Why a built-in call was refused or failed with a definite answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denial {
    pub code: &'static str,
    pub message: String,
}

impl Denial {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn denied(message: impl Into<String>) -> Self {
        Self::new(codes::DENIED, message)
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(codes::INVALID_ARGUMENTS, message)
    }

    /// The rejection a script sees.
    pub fn outcome(&self) -> HostOutcome {
        HostOutcome::rejected(crate::rejection_text(self.code, &self.message).unwrap_or_else(|_| {
            JsonText::new(json!({"message":"built-in result exceeds the encoded limit", "code":codes::TOO_LARGE}).to_string()).expect("small host-owned refusal")
        }))
    }
}

/// How a built-in call ended without a result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// A provider refusal keeps an owned future code, never provider prose.
    RefusedCode(String),
    /// A definite answer: the call was refused, or it ran and failed.
    Refused(Denial),
    /// The network could not carry the call; whether a request may have
    /// reached the server decides what the runtime may do next.
    Transport(TransportError),
}

impl From<Denial> for Failure {
    fn from(d: Denial) -> Self {
        Self::Refused(d)
    }
}

fn vault_failure(error: crate::transport::WireError) -> Failure {
    use crate::flow_refusal::{FlowRefusal, RefusalReason as R};
    use crate::transport::WireError;
    match error {
        WireError::Refused { code, .. } | WireError::RefusedDetails { code, .. }
            if code != "store_error" =>
        {
            Failure::RefusedCode(code)
        }
        WireError::Typed(refusal) => {
            if matches!(
                refusal.reason,
                R::NoFlowScope
                    | R::TargetFlowUnsupported
                    | R::ScopeNotCarrier
                    | R::ScopeEnded
                    | R::ScopeNotLive
                    | R::ScopeEpochRequired
                    | R::ScopeNotSynced
                    | R::ScopeChanged
                    | R::ScopeUnsupported
                    | R::FlowScopeRequired
                    | R::FlowDelegationUnsupported
                    | R::GrantRevocationsPending
                    | R::ModuleReloading
            ) {
                Failure::Transport(TransportError::Refused(refusal))
            } else {
                Failure::RefusedCode(refusal.reason.as_str().into())
            }
        }
        _ => Failure::Transport(TransportError::Refused(FlowRefusal::new(
            R::SecretVaultUnavailable,
            "claustrum",
            "secret.use",
        ))),
    }
}

fn text(value: &Value) -> Result<JsonText, Denial> {
    JsonText::new(value.to_string()).map_err(|_| {
        Denial::new(
            codes::TOO_LARGE,
            "built-in result exceeds the encoded limit",
        )
    })
}

// A JSON control character expands to six bytes. Reserve room for a response's
// escaped headers and framing before assigning the body or file-text budget.
pub const MAX_TEXT_RESULT_BYTES: usize =
    (basal_proto::MAX_VALUE_BYTES - 6 * net::MAX_HEAD_BYTES - 4096) / 6;

/// What the approved manifest grants one call, carried with it from the
/// parent's check to the host. For the `fs` built-ins `roots` holds the
/// roots of the call's kind (read roots for reads, write roots for
/// `fs.write`); for git it holds the approved repositories; for
/// `net.fetch`, `hosts` holds every approved host with its methods. Ordinary
/// paths are absolute with `~` expanded and resolve again at access. Template
/// parameter roots also carry their recorded canonical boundaries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roots: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<HostRule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<crate::secrets::Secret>,
    /// Recorded `under` bounds for paths supplied by template parameters. Each
    /// access rechecks those paths against the instance's creation-time bounds.
    /// Ordinary static roots, including approved symlink roots, are unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub template_roots: Vec<TemplateRoot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateRoot {
    pub param: String,
    pub root: String,
    pub under: Vec<String>,
    pub existed: bool,
}

impl Grant {
    /// Return `exists: false` for a missing target covered by a template path
    /// grant, after checking its resolved path and recorded bounds. Reads,
    /// writes and ordinary stat grants retain their existing resolution.
    fn missing_stat(&self, path: &str) -> Option<Value> {
        let target = resolved_path(path)?;
        let absolute = expand_home(path)?;
        for guard in &self.template_roots {
            if !self.roots.contains(&guard.root) {
                continue;
            }
            let Some(root) = resolved_path(&guard.root) else {
                continue;
            };
            if !target.starts_with(&root)
                || !guard.under.iter().any(|under| root.starts_with(under))
                || (guard.existed && root != std::path::Path::new(&guard.root))
            {
                continue;
            }
            if std::fs::symlink_metadata(&absolute)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                return Some(json!({"exists":false}));
            }
        }
        None
    }

    pub fn checked_roots(&self) -> Result<Vec<String>, Denial> {
        let mut roots = self.roots.clone();
        for guard in &self.template_roots {
            if !roots.contains(&guard.root) {
                continue;
            }
            let valid = resolved_path(&guard.root).is_some_and(|resolved| {
                guard.under.iter().any(|root| resolved.starts_with(root))
                    && (!guard.existed || resolved == std::path::Path::new(&guard.root))
            });
            if !valid && let Some(index) = roots.iter().position(|root| root == &guard.root) {
                roots.remove(index);
            }
        }
        if !self.roots.is_empty() && roots.is_empty() {
            return Err(Denial::denied(
                "path is outside the manifest's roots or missing",
            ));
        }
        Ok(roots)
    }
}

/// Resolve symlinks component by component, including the deepest existing
/// ancestor of a future path. A dangling symlink is not a future directory.
/// The result is spelled as the `fs` and `git` built-ins accept a root
/// ([`plain_spelling`]).
pub fn resolved_path(text: &str) -> Option<PathBuf> {
    use std::path::Component;
    let path = expand_home(text)?;
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => continue,
            // A Windows drive (`C:`) on its own names that drive's current
            // directory, so it is resolved together with the root that
            // follows it in an absolute path.
            Component::Prefix(prefix) => resolved.push(prefix.as_os_str()),
            Component::ParentDir => {
                resolved.pop();
            }
            other => {
                resolved.push(other.as_os_str());
                match std::fs::canonicalize(&resolved) {
                    Ok(real) => resolved = real,
                    Err(e)
                        if e.kind() == std::io::ErrorKind::NotFound
                            && std::fs::symlink_metadata(&resolved).is_err() => {}
                    Err(_) => return None,
                }
            }
        }
    }
    if !resolved.is_absolute() {
        return None;
    }
    plain_spelling(resolved)
}

/// [`resolved_path`], or `None` if the file system doesn't answer soon.
pub fn resolved_path_soon(text: &str) -> Option<Option<PathBuf>> {
    soon(text, resolved_path)
}

/// A restore review may need to resolve paths on a disconnected drive. Use
/// the same limits as built-ins, without putting a saved path in a timeout log.
pub fn review_folders_until<T: Send + 'static>(
    deadline: std::time::Instant,
    read: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    review_until("restored project folders", deadline, read)
}

/// Bound the wait for catalog checks used by restored-install validation.
pub fn review_catalog_until<T: Send + 'static>(
    deadline: std::time::Instant,
    read: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    review_until("restored install validation", deadline, read)
}

fn review_until<T: Send + 'static>(
    name: &str,
    deadline: std::time::Instant,
    read: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let place = limit::Place::new(name, &[]);
    if std::time::Instant::now() >= deadline || !limit::HELPERS.answers(&place) {
        return None;
    }
    let job = limit::HELPERS.start(&place, move |_| read()).ok()?;
    let left = deadline.saturating_duration_since(std::time::Instant::now());
    let answer = limit::HELPERS.wait(&job, &place, left.min(limit::short_limit()))?;
    (std::time::Instant::now() < deadline).then_some(answer)
}

/// [`canonical_root`], or `None` if the file system doesn't answer soon.
pub(crate) fn canonical_root_soon(text: &str) -> Option<Option<PathBuf>> {
    soon(text, canonical_root)
}

fn soon(text: &str, resolve: fn(&str) -> Option<PathBuf>) -> Option<Option<PathBuf>> {
    let place = limit::Place::new(text, &[]);
    if !limit::HELPERS.answers(&place) {
        return None;
    }
    let path = text.to_owned();
    let job = limit::HELPERS.start(&place, move |_| resolve(&path)).ok()?;
    limit::HELPERS.wait(&job, &place, limit::short_limit())
}

/// An existing root with `~` expanded and every symlink resolved, spelled as
/// the `fs` and `git` built-ins accept a root ([`plain_spelling`]). `None`
/// when it is not absolute or cannot be resolved.
pub fn canonical_root(text: &str) -> Option<PathBuf> {
    plain_spelling(std::fs::canonicalize(expand_home(text)?).ok()?)
}

/// A resolved path as the built-ins spell it. On Windows,
/// `std::fs::canonicalize` returns an extended-length `\\?\X:\...` path,
/// which the Windows `fs` and `git` built-ins refuse; this drops that
/// prefix and accepts only a drive path whose spelling the Windows `fs`
/// built-in accepts. Elsewhere the path is returned unchanged.
#[cfg(not(windows))]
fn plain_spelling(path: PathBuf) -> Option<PathBuf> {
    Some(path)
}

#[cfg(windows)]
fn plain_spelling(path: PathBuf) -> Option<PathBuf> {
    let text = path.to_str()?;
    let plain = text.strip_prefix(r"\\?\").unwrap_or(text);
    fs::windows::validate_raw_spelling(plain).ok()?;
    Some(PathBuf::from(plain))
}

/// Whether `kind` is a file, git or network built-in.
pub fn is_builtin(kind: &CallKind) -> bool {
    matches!(kind, CallKind::Primitive(p) if p.is_builtin())
}

/// The dispatch class of a built-in call, from the script's arguments.
/// `None` when `kind` is not a built-in. Arguments `net.fetch` cannot read
/// a method from are classed as a mutation that does not honour keys, the
/// class the runtime never sends twice; such a call is refused before it is
/// sent anyway.
pub fn class(kind: &CallKind, args: &Value) -> Option<CallClass> {
    let CallKind::Primitive(p) = kind else {
        return None;
    };
    match p {
        Primitive::FsRead
        | Primitive::FsList
        | Primitive::FsStat
        | Primitive::GitLog
        | Primitive::GitRevParse
        | Primitive::GitDescribeTags
        | Primitive::GitShow
        | Primitive::GitDiff => Some(CallClass::Query),
        Primitive::FsWrite => Some(CallClass::Mutation {
            honours_idempotency_keys: true,
        }),
        Primitive::NetFetch => Some(match net::method_of(args) {
            Ok(m) if net::is_query_method(&m) => CallClass::Query,
            _ => CallClass::Mutation {
                honours_idempotency_keys: false,
            },
        }),
        _ => None,
    }
}

/// The dispatch class of a built-in call from its journaled request (the
/// envelope [`envelope`] builds).
pub fn request_class(kind: &CallKind, request: &Value) -> Option<CallClass> {
    class(kind, request.get("args").unwrap_or(&Value::Null))
}

/// The request journaled and dispatched for a built-in call: the script's
/// arguments and the scope the manifest grants it.
pub fn envelope(args: &Value, grant: &Grant) -> Value {
    json!({ "args": args, "grant": grant })
}

/// Expands a leading `~` to `$HOME`. Returns `None` for a path that is not
/// absolute after expansion, or when `$HOME` is unset or relative.
///
/// On Windows `~` is the profile folder of the process token, the folder
/// the Windows `fs` built-in expands a `~` root to, never an environment
/// variable; `None` when that profile is unavailable or the expanded path
/// is not a drive path the `fs` built-in accepts.
pub fn expand_home(text: &str) -> Option<PathBuf> {
    #[cfg(windows)]
    if text == "~" || text.starts_with("~/") {
        return fs::windows::expand_root(text)
            .ok()
            .map(|path| PathBuf::from(path.into_owned()));
    }
    let home = || {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .filter(|h| h.is_absolute())
    };
    if text == "~" {
        return home();
    }
    if let Some(rest) = text.strip_prefix("~/") {
        return home().map(|h| h.join(rest));
    }
    let path = PathBuf::from(text);
    path.is_absolute().then_some(path)
}

/// One built-in call, its arguments checked for shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Call {
    FsRead { path: String, max_bytes: u64 },
    FsList { path: String },
    FsStat { path: String },
    FsWrite { path: String, text: String },
    Git { repo: String, op: git::Op },
    NetFetch(net::Request),
}

/// An options argument: absent, null or an object whose keys are all
/// among `known`. Unknown keys are refused so a misspelt option is an
/// error rather than silently ignored.
pub(crate) fn options<'a>(
    args: &'a Value,
    field: &str,
    known: &[&str],
) -> Result<Option<&'a Map<String, Value>>, Denial> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(o)) => {
            if let Some(k) = o.keys().find(|k| !known.contains(&k.as_str())) {
                return Err(Denial::invalid(format!("unknown option {k:?}")));
            }
            Ok(Some(o))
        }
        Some(_) => Err(Denial::invalid(format!("{field} must be an object"))),
    }
}

pub(crate) fn string_arg(args: &Value, field: &str) -> Result<String, Denial> {
    args.get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| Denial::invalid(format!("{field} must be a string")))
}

/// Reads a built-in call's arguments.
pub fn parse(primitive: Primitive, args: &Value) -> Result<Call, Denial> {
    match primitive {
        Primitive::FsRead => {
            let path = string_arg(args, "path")?;
            let opts = options(args, "options", &["maxBytes"])?;
            let max_bytes = match opts.and_then(|o| o.get("maxBytes")) {
                None | Some(Value::Null) => fs::DEFAULT_READ_BYTES,
                Some(v) => match v.as_u64() {
                    Some(n) if (1..=fs::MAX_READ_BYTES).contains(&n) => n,
                    _ => {
                        return Err(Denial::invalid(format!(
                            "maxBytes must be a whole number from 1 to {}",
                            fs::MAX_READ_BYTES
                        )));
                    }
                },
            };
            Ok(Call::FsRead { path, max_bytes })
        }
        Primitive::FsList => Ok(Call::FsList {
            path: string_arg(args, "path")?,
        }),
        Primitive::FsStat => Ok(Call::FsStat {
            path: string_arg(args, "path")?,
        }),
        Primitive::FsWrite => {
            let path = string_arg(args, "path")?;
            let text = string_arg(args, "text")?;
            fs::check_write_size(text.len())?;
            Ok(Call::FsWrite { path, text })
        }
        Primitive::GitLog
        | Primitive::GitRevParse
        | Primitive::GitDescribeTags
        | Primitive::GitShow
        | Primitive::GitDiff => Ok(Call::Git {
            repo: string_arg(args, "repo")?,
            op: git::parse(primitive, args)?,
        }),
        Primitive::NetFetch => Ok(Call::NetFetch(net::parse_request(args)?)),
        other => Err(Denial::invalid(format!(
            "{} is not a built-in",
            other.name()
        ))),
    }
}

/// Checks a call against the scope its manifest grants, without acting:
/// for paths, resolution and the root check; for git, the repository; for
/// `net.fetch`, the URL, its host and the method. The parent runs this
/// before it journals a call, and the host runs it again before it acts.
/// Resolving a path is file work, so it has the same time limit ([`limit`]).
pub fn authorize(call: &Call, grant: &Grant) -> Result<(), Denial> {
    let path = match call {
        Call::NetFetch(request) => return authorize_fetch(request, grant),
        Call::FsRead { path, .. }
        | Call::FsList { path }
        | Call::FsStat { path }
        | Call::FsWrite { path, .. } => path,
        Call::Git { repo, .. } => repo,
    };
    let place = limit::Place::new(path, &grant.roots);
    let call = match call {
        // The check doesn't need the text, which can be large.
        Call::FsWrite { path, .. } => Call::FsWrite {
            path: path.clone(),
            text: String::new(),
        },
        other => other.clone(),
    };
    let grant = grant.clone();
    limit::run(&place, move || authorize_path(&call, &grant))
}

fn authorize_path(call: &Call, grant: &Grant) -> Result<(), Denial> {
    let roots = grant.checked_roots()?;
    match call {
        Call::FsStat { path } if grant.missing_stat(path).is_some() => Ok(()),
        Call::FsRead { path, .. } | Call::FsList { path } | Call::FsStat { path } => {
            fs::resolve(path, &roots, fs::Purpose::Read).map(|_| ())
        }
        Call::FsWrite { path, .. } => fs::resolve(path, &roots, fs::Purpose::Write).map(|_| ()),
        Call::Git { repo, .. } => git::repo(repo, &roots).map(|_| ()),
        Call::NetFetch(request) => authorize_fetch(request, grant),
    }
}

fn authorize_fetch(request: &net::Request, grant: &Grant) -> Result<(), Denial> {
    let url = net::parse_url(&request.url)?;
    net::allowed_url(&grant.hosts, &url, &request.method)?;
    if let Some(name) = &request.secret {
        net::authorize_secret_request(request)?;
        let secret = grant
            .secrets
            .iter()
            .find(|s| s.key() == name)
            .ok_or_else(|| {
                Denial::new(
                    "secret_not_declared",
                    "the manifest does not declare this secret",
                )
            })?;
        if !secret.permits(&url, &request.method) {
            return Err(Denial::new(
                "secret_out_of_scope",
                "the secret does not permit this target and method",
            ));
        }
    }
    Ok(())
}

/// Settings of the built-ins.
#[derive(Clone, Default)]
pub struct BuiltinConfig {
    pub net: NetConfig,
}

// The vault owner must advertise this capability before we send `target.query`.
const SECRET_USE_QUERY_CAPABILITY: &str = "secret-use-query/v1";
const SECRET_USE_CREDENTIAL_CAPABILITY: &str = "secret-use-credential/v1";

/// Carries out built-in calls. Every call arrives as the envelope the
/// parent journaled; the host checks its scope again, then acts.
pub struct BuiltinHost {
    net: net::Client,
    secret_host: Option<Arc<dyn Host>>,
    vault_provides: Box<dyn Fn(&str) -> bool + Send + Sync>,
    /// Where `fs.write` records its temporary files, once a runtime has
    /// bound one ([`Host::bind_fs_temps`]).
    temps: std::sync::RwLock<Option<Arc<dyn fs::TempLedger>>>,
    writes: Writes,
}

type WriteJob = Arc<limit::Job<Result<Value, Denial>>>;

/// The `fs.write` calls whose work is still going on, by call key.
type Writes = Arc<Mutex<HashMap<String, WriteJob>>>;

/// Takes a write off the list when its work ends, however it ends.
struct Listed {
    writes: Writes,
    key: String,
}

impl Drop for Listed {
    fn drop(&mut self) {
        basal_proto::util::lock(&self.writes).remove(&self.key);
    }
}

impl Default for BuiltinHost {
    fn default() -> Self {
        Self::new(BuiltinConfig::default())
    }
}

impl BuiltinHost {
    fn secret_fetch(
        &self,
        context: &CallRequest,
        route: &str,
        envelope: &Value,
    ) -> Result<Value, Failure> {
        use base64::Engine;
        let grant: Grant = serde_json::from_value(envelope["grant"].clone())
            .map_err(|_| Denial::invalid("invalid secret fetch grant"))?;
        let call = parse(Primitive::NetFetch, &envelope["args"])?;
        authorize(&call, &grant)?;
        let Call::NetFetch(mut request) = call else {
            unreachable!()
        };
        let name = request
            .secret
            .clone()
            .ok_or_else(|| Denial::invalid("missing secret name"))?;
        let url = net::parse_url(&request.url)?;
        let (path, query) = url.target.split_once('?').unwrap_or((&url.target, ""));
        let mut params = serde_json::json!({"target":{"scheme":"https","host":url.host,
            "port":url.port,"path":path},"method":request.method});
        if !query.is_empty() && (self.vault_provides)(SECRET_USE_QUERY_CAPABILITY) {
            params["target"]["query"] = serde_json::json!(query);
        }
        let declaration = grant
            .secrets
            .iter()
            .find(|s| s.key() == name)
            .expect("authorization checked the secret declaration");
        let (field, key) = declaration.selector();
        if field == "credential" && !(self.vault_provides)(SECRET_USE_CREDENTIAL_CAPABILITY) {
            return Err(Denial::new(
                "secret_use_unsupported",
                "the vault can't serve this saved key yet",
            )
            .into());
        }
        params[field] = serde_json::json!(key);
        let host = self
            .secret_host
            .as_ref()
            .ok_or_else(|| vault_failure(crate::secrets::not_ready()))?;
        let reply = host.secret_use_on_route(
            context,
            route,
            envelope["flow_code_hash"].as_str().unwrap_or(""),
            params,
        );
        let mut reply = reply
            .and_then(crate::secrets::decode_use_reply)
            .map_err(vault_failure)?;
        if reply["kind"] != "agent_api_key" || reply["status"] != "released" {
            crate::secrets::clear_reply(&mut reply);
            return Err(
                Denial::new("secret_kind_unsupported", "net.fetch requires an API key").into(),
            );
        }
        let location = reply["location"].as_str().unwrap_or("").to_owned();
        let mut key = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(reply["key_b64url"].as_str().unwrap_or(""))
            .unwrap_or_default();
        crate::secrets::clear_reply(&mut reply);
        let result = self
            .net
            .fetch_secret(&mut request, &grant.hosts, &name, &mut key, &location);
        // This clears the decoded vault buffer, not copies in HTTP/TLS buffers.
        key.fill(0);
        result
    }

    pub fn new(config: BuiltinConfig) -> Self {
        Self {
            net: net::Client::new(config.net),
            secret_host: None,
            vault_provides: Box::new(|_| false),
            temps: std::sync::RwLock::new(None),
            writes: Writes::default(),
        }
    }

    pub fn with_secret_host(mut self, host: Arc<dyn Host>) -> Self {
        self.secret_host = Some(host);
        self
    }

    pub(crate) fn with_vault_capabilities(
        mut self,
        provides: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.vault_provides = Box::new(provides);
        self
    }

    /// Runs one built-in call from its journaled envelope, outside any
    /// journaled call: an `fs.write` gets a temporary file name of its own
    /// and no record of it.
    pub fn run(&self, primitive: Primitive, envelope: &Value) -> Result<Value, Failure> {
        self.run_call(primitive, envelope, None)
    }

    /// Runs one built-in call from its journaled envelope. `call_key` is the
    /// journaled call's idempotency key, which names an `fs.write`
    /// temporary file and the record of it in the bound ledger.
    pub fn run_call(
        &self,
        primitive: Primitive,
        envelope: &Value,
        call_key: Option<&str>,
    ) -> Result<Value, Failure> {
        let args = envelope.get("args").unwrap_or(&Value::Null);
        let grant: Grant =
            serde_json::from_value(envelope.get("grant").cloned().unwrap_or(Value::Null))
                .map_err(|e| Denial::invalid(format!("the call's grant does not decode: {e}")))?;
        let call = parse(primitive, args)?;
        // Each implementation checks its grant at the descriptor or connection
        // it acts on; resolving it here as well doubles filesystem traversal.
        match call {
            Call::FsRead { path, max_bytes } => {
                let place = limit::Place::new(&path, &grant.roots);
                Ok(limit::run(&place, move || {
                    fs::read(&path, &grant.checked_roots()?, max_bytes)
                })?)
            }
            Call::FsList { path } => {
                let place = limit::Place::new(&path, &grant.roots);
                Ok(limit::run(&place, move || {
                    fs::list(&path, &grant.checked_roots()?)
                })?)
            }
            Call::FsStat { path } => {
                let place = limit::Place::new(&path, &grant.roots);
                Ok(limit::run(&place, move || {
                    let roots = grant.checked_roots()?;
                    match grant.missing_stat(&path) {
                        Some(missing) => Ok(missing),
                        None => fs::stat(&path, &roots),
                    }
                })?)
            }
            Call::FsWrite { path, text } => self.write(path, text, grant, call_key),
            Call::Git { repo, op } => {
                // git itself runs with a time limit of its own.
                let place = limit::Place::new(&repo, &grant.roots);
                let repository =
                    limit::run(&place, move || git::repo(&repo, &grant.checked_roots()?))?;
                Ok(git::run_in(&repository, &op)?)
            }
            Call::NetFetch(request) => {
                if request.secret.is_some() {
                    return Err(Denial::new(
                        "secret_scope_unavailable",
                        "secret fetch requires an installed flow scope",
                    )
                    .into());
                }
                self.net.fetch(&request, &grant.hosts)
            }
        }
    }

    /// `fs.write` with the time limit. A write that isn't finished in time is
    /// given up: the script learns that the file is unchanged, and the work that
    /// is still going on can't replace the file any more. Only while the system is
    /// already replacing it can nobody say how that ends; the outcome is unknown
    /// then, and the call is sent again under its key.
    fn write(
        &self,
        path: String,
        text: String,
        grant: Grant,
        call_key: Option<&str>,
    ) -> Result<Value, Failure> {
        let bytes = text.len();
        let place = limit::Place::new(&path, &grant.roots);
        let key = call_key.map_or_else(fs::local_key, str::to_owned);
        let job = {
            let mut writes = basal_proto::util::lock(&self.writes);
            match writes.get(&key) {
                // An earlier send of this same call is still at work under the
                // same temporary file name. Wait for it instead of competing.
                Some(job) => job.clone(),
                None => {
                    let ledger =
                        call_key.and(self.temps.read().unwrap_or_else(|p| p.into_inner()).clone());
                    let (list, listed_key) = (self.writes.clone(), key.clone());
                    let job = limit::HELPERS.start(&place, move |step| {
                        // Made here and not outside: work that is refused before it
                        // starts is dropped while the list is locked. Declared
                        // first, so it is dropped after all file work.
                        let listed = Listed {
                            writes: list,
                            key: listed_key,
                        };
                        let roots = grant.checked_roots()?;
                        fs::write_step(&path, &roots, &text, &listed.key, ledger.as_deref(), step)
                    })?;
                    writes.insert(key, job.clone());
                    job
                }
            }
        };
        let given_up =
            || place.late("The file was not changed, and this call won't change it any more. ");
        if let Some(written) = limit::HELPERS.wait(&job, &place, limit::limit()) {
            // An earlier send of this call may have been given up.
            return written.map_err(|denial| {
                if job.step.is_cancelled() {
                    given_up().into()
                } else {
                    denial.into()
                }
            });
        }
        match job.step.cancel() {
            // The file is replaced; only making that durable takes long.
            limit::Phase::Done => Ok(fs::written(bytes)),
            limit::Phase::Begun => Err(Failure::Transport(TransportError::maybe_sent(
                UnknownReason::ReplyTimeout,
                "the system is still replacing the file",
            ))),
            limit::Phase::Ahead | limit::Phase::Cancelled => Err(given_up().into()),
        }
    }

    fn dispatch_checked(
        &self,
        request: &CallRequest,
        expected: Option<CallClass>,
        route: &str,
    ) -> Result<Dispatched, TransportError> {
        let CallKind::Primitive(p) = request.kind else {
            return Ok(Dispatched::Completed(
                Denial::invalid("not a built-in").outcome(),
            ));
        };
        let envelope: Value = match serde_json::from_str(request.args.as_str()) {
            Ok(v) => v,
            Err(_) => {
                return Ok(Dispatched::Completed(
                    Denial::invalid("the call's request is not JSON").outcome(),
                ));
            }
        };
        // The class was journaled from the same arguments; a mismatch means
        // the rules changed between the journal and this send, and a query
        // the runtime may repeat must not turn into something it may not.
        if let Some(expected) = expected
            && request_class(&request.kind, &envelope) != Some(expected)
        {
            return Ok(Dispatched::Completed(
                Denial::new(
                    codes::CLASS_CHANGED,
                    "the call's class differs from the one journaled with it",
                )
                .outcome(),
            ));
        }
        let secret = envelope["args"]["options"].get("secret").is_some();
        let result = if p == Primitive::NetFetch && secret {
            self.secret_fetch(request, route, &envelope)
        } else {
            self.run_call(p, &envelope, Some(&request.idempotency_key))
        };
        if p == Primitive::NetFetch
            && let Err(failure) = &result
        {
            log_fetch_failure(request, &envelope, secret, failure);
        }
        match result {
            Ok(value) => Ok(Dispatched::Completed(match text(&value) {
                Ok(value) => HostOutcome::fulfilled(value),
                Err(denial) => denial.outcome(),
            })),
            Err(Failure::Refused(d)) => Ok(Dispatched::Completed(d.outcome())),
            Err(Failure::RefusedCode(code)) => Ok(Dispatched::Completed(HostOutcome::rejected(
                crate::rejection_text(&code, crate::secrets::refusal_message(&code))
                    .unwrap_or_else(|_| {
                        crate::rejection_text("secret_refused", "secret use was refused")
                            .expect("bounded refusal")
                    }),
            ))),
            Err(Failure::Transport(e)) => Err(e),
        }
    }
}

/// A script sees why its fetch failed, but a flow that catches the error and
/// reports only "unreachable" leaves no trace of the cause, and a succeeded
/// run keeps no call detail. So each failed fetch is logged once: the host and
/// the failure's code or transport reason. Never the path, query, headers,
/// body or key; denial messages are left out because a server's words can
/// reach them.
fn log_fetch_failure(request: &CallRequest, envelope: &Value, secret: bool, failure: &Failure) {
    let host = envelope["args"]["url"]
        .as_str()
        .and_then(|url| net::parse_url(url).ok())
        .map(|url| url.host)
        .unwrap_or_default();
    let (kind, reason) = match failure {
        Failure::Refused(denial) => ("refused", denial.code.to_owned()),
        Failure::RefusedCode(code) => ("vault_refused", code.clone()),
        Failure::Transport(error) => ("transport", error.to_string()),
    };
    tracing::info!(
        target: "builtins",
        flow_id = %request.flow_id,
        run_id = %request.run_id,
        position = request.position,
        attempt = request.attempt,
        %host,
        secret,
        kind,
        %reason,
        "net.fetch failed"
    );
}

impl Host for BuiltinHost {
    fn shutdown(&self) {
        self.net.shutdown();
    }

    fn classify(&self, kind: &CallKind) -> CallClass {
        // Without the arguments, the most careful answer for `net.fetch`.
        // The runtime classes built-ins from their arguments ([`class`]).
        class(kind, &Value::Null).unwrap_or(CallClass::Mutation {
            honours_idempotency_keys: false,
        })
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        self.dispatch_checked(request, None, &request.route_key())
    }

    fn dispatch_classified(
        &self,
        request: &CallRequest,
        class: CallClass,
    ) -> Result<Dispatched, TransportError> {
        self.dispatch_classified_on_route(request, class, &request.route_key())
    }

    fn dispatch_classified_on_route(
        &self,
        request: &CallRequest,
        class: CallClass,
        route: &str,
    ) -> Result<Dispatched, TransportError> {
        self.dispatch_checked(request, Some(class), route)
    }

    crate::live_host_services!();

    fn bind_fs_temps(&self, ledger: Arc<dyn fs::TempLedger>) {
        *self.temps.write().unwrap_or_else(|p| p.into_inner()) = Some(ledger);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encoded_result_limit_never_fulfills_null() {
        assert_eq!(
            text(&json!("\u{0001}".repeat(200_000))).unwrap_err().code,
            codes::TOO_LARGE
        );
        assert!(text(&json!({"text":"\u{0001}".repeat(MAX_TEXT_RESULT_BYTES)})).is_ok());
    }
}
