//! Basal's part of catalog install reviews and the computer-wide install
//! target. Reviews and prefetch never authorize a copy or create an ordinary
//! package.

use basal_core::catalog_consumer::{
    ActiveReconcile, Commit, Error as CoreError, PreparedRoot, Progress, ReleasedCatalogTarget,
    RevokedPin, Root,
};
use basal_core::restore_at_rest::{FinishDecision, FinishOutcome};
use basal_core::{Clock, RestoreHold, Runtime, card_render, clock::Watcher};
use basal_host::catalog_consumer::{self as wire, BlobError, StatusNotice};
use basal_host::guarded;
use basal_host::transport::{Transport, WireError};
use basal_proto::util::lock;
use cortexkit_bus_trait::{
    BusError, BusResult, RegisterEntry, RegisterUpdate, RegisterWatch, WatchEvent,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::caller::Caller;
use crate::manifest::MODULE_ID;
use crate::module::Module;
use crate::ops::{ManagementAccess, OpError, OpResult};

#[path = "catalog_held_refresh.rs"]
mod held_refresh;
#[path = "catalog_released_refresh.rs"]
mod released_refresh;
pub(crate) use held_refresh::Handoff as HeldHandoff;

const MAX_ARCHIVE_BYTES: usize = 64 * 1024 * 1024;
/// How many bytes of archives stay in memory between two checks.
const MAX_KEPT_ARCHIVE_BYTES: usize = 8 * 1024 * 1024;
const MAX_FLOW_VIEW_BYTES: usize = 16 * 1024;
const STARTUP_OMISSION_HOLD_MS: i64 = 120_000;
pub(crate) const INSTALL_MARKER_KEY: &str = "catalog.install";
/// The `check` skip code for a flow that needs a module the operator turned
/// off on this computer.
const MODULE_OFF: &str = "module_off";
/// The name in `accepts` that asks for `text` in growth entries.
const GROWTH_TEXT: &str = "flow.growth_text";
/// Readers that only name `flow.growth_text` reject `text` on template entries.
const TEMPLATE_TEXT: &str = "flow.template_text";
/// Readers must also accept template text to get its translatable phrases.
const TEMPLATE_WORDS: &str = "flow.template_words";

enum TemplateWording {
    None,
    Text,
    TextAndWords,
}

#[derive(Debug, Serialize)]
struct Refusal {
    package: String,
    field: String,
    reason: String,
}

#[derive(Debug)]
enum Failure {
    Content(Refusal),
    Read(WireError),
    Transient(basal_core::InstallError),
    Store(basal_core::CoreError),
    ReviewTooLarge(Vec<String>),
}

fn content(package: &str, field: impl Into<String>, reason: impl Into<String>) -> Failure {
    Failure::Content(Refusal {
        package: package.into(),
        field: field.into(),
        reason: reason.into(),
    })
}

impl From<basal_core::CoreError> for Failure {
    fn from(error: basal_core::CoreError) -> Self {
        Self::Store(error)
    }
}

impl From<WireError> for Failure {
    fn from(error: WireError) -> Self {
        Self::Read(error)
    }
}

fn core_failure(package: &str, error: CoreError) -> Failure {
    match error {
        CoreError::Content { field, reason } => content(package, field, reason),
        CoreError::Transient(error) => Failure::Transient(error),
        CoreError::Store(error) => Failure::Store(error),
    }
}

/// The archives that checks have read lately, by checksum, least recently used
/// first. Entorhinal repeats a check for as long as it can't finish an install
/// review, and an archive can't change under its checksum, so only the first of
/// those checks reads it over the wire.
#[derive(Default)]
pub(crate) struct Archives(Mutex<VecDeque<(String, Arc<Vec<u8>>)>>);

impl Archives {
    fn read(&self, transport: &dyn Transport, sha256: &str) -> Result<Arc<Vec<u8>>, BlobError> {
        if let Some(kept) = self.take(sha256) {
            self.keep(sha256, kept.clone());
            return Ok(kept);
        }
        let read = Arc::new(wire::read_blob(transport, sha256, MAX_ARCHIVE_BYTES)?);
        self.keep(sha256, read.clone());
        Ok(read)
    }

    fn take(&self, sha256: &str) -> Option<Arc<Vec<u8>>> {
        let mut kept = lock(&self.0);
        let at = kept.iter().position(|(name, _)| name == sha256)?;
        kept.remove(at).map(|(_, archive)| archive)
    }

    fn keep(&self, sha256: &str, archive: Arc<Vec<u8>>) {
        if archive.len() > MAX_KEPT_ARCHIVE_BYTES {
            return;
        }
        let mut kept = lock(&self.0);
        // Two checks at once may both have read it.
        kept.retain(|(name, _)| name != sha256);
        kept.push_back((sha256.to_owned(), archive));
        let mut bytes: usize = kept.iter().map(|(_, archive)| archive.len()).sum();
        while bytes > MAX_KEPT_ARCHIVE_BYTES
            && let Some((_, oldest)) = kept.pop_front()
        {
            bytes -= oldest.len();
        }
    }
}

#[derive(Deserialize)]
struct Package {
    name: String,
    version: String,
    archive_sha256: String,
    manifest_sha256: String,
    incarnation: Option<String>,
    connect_ref: Option<String>,
}

impl Package {
    fn decode(value: Value) -> Result<Self, Failure> {
        let package = value["name"].as_str().unwrap_or("").to_owned();
        serde_json::from_value(value)
            .map_err(|error| content(&package, "packages", error.to_string()))
    }

    fn fetch(
        &self,
        read: impl FnOnce(&str) -> Result<Arc<Vec<u8>>, BlobError>,
        incarnation: String,
    ) -> Result<(Root, String), Failure> {
        #[derive(Deserialize)]
        struct Manifest {
            schema: String,
            kind: String,
            name: String,
            version: String,
            body: Body,
        }
        #[derive(Deserialize)]
        struct Body {
            manifest: String,
            script: Option<String>,
            module: Option<String>,
        }

        let invalid = |field, reason| content(&self.name, field, reason);
        let package =
            wire::map_name(&self.name).ok_or_else(|| invalid("id", "invalid catalog name"))?;
        let blob = read(&self.archive_sha256).map_err(|error| match error {
            BlobError::Read(error) => Failure::Read(error),
            BlobError::Invalid(reason) => invalid("archive_sha256", reason),
        })?;
        let members = wire::ustar::members(&blob).map_err(|rule| invalid("archive", rule))?;
        let ck_json = members["ck.json"];
        if wire::sha256(ck_json) != self.manifest_sha256 {
            return Err(invalid(
                "manifest_sha256",
                "ck.json does not match the catalog digest",
            ));
        }
        let ck: Manifest =
            serde_json::from_slice(ck_json).map_err(|_| invalid("manifest", "invalid ck.json"))?;
        if ck.schema != "ck-package/v1" || ck.kind != "flow" {
            return Err(invalid("manifest", "expected a ck-package/v1 flow"));
        }
        if ck.name != self.name {
            return Err(invalid("id", "ck.json name differs from the catalog name"));
        }
        if ck.version != self.version {
            return Err(invalid(
                "version",
                "ck.json version differs from the catalog version",
            ));
        }
        if ck.body.module.is_some() {
            return Err(invalid("body.module", "flow_module_unsupported"));
        }
        let text = |name, field, limit| {
            let bytes: &[u8] = members
                .get(name)
                .copied()
                .ok_or_else(|| invalid(field, "declared member is missing"))?;
            if bytes.len() > limit {
                return Err(invalid(field, "declared member is too large"));
            }
            String::from_utf8(bytes.to_vec())
                .map_err(|_| invalid(field, "declared member is not UTF-8"))
        };
        let script = ck
            .body
            .script
            .as_deref()
            .ok_or_else(|| invalid("script", "ck.json must name a script"))?
            .to_owned();
        let manifest = text(
            ck.body.manifest.as_str(),
            "manifest",
            basal_proto::MAX_VALUE_BYTES,
        )?;
        let flow: Value = serde_json::from_str(&manifest)
            .map_err(|_| invalid("manifest", "invalid flow JSON"))?;
        if flow["id"] != package {
            return Err(invalid(
                "id",
                "the manifest id differs from the catalog mapping",
            ));
        }
        // The catalog service already compared this integer to the signed record's
        // flow_version. The catalog semver is a separate version namespace.
        let version = flow["version"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .filter(|&v| v > 0)
            .ok_or_else(|| invalid("version", "expected a positive Basal version"))?;
        Ok((
            Root {
                item_id: self.name.clone(),
                incarnation,
                catalog_semver: self.version.clone(),
                archive_sha256: self.archive_sha256.clone(),
                package,
                version,
                script: text(&script, "script", basal_proto::MAX_SCRIPT_BYTES)?,
                manifest,
            },
            script,
        ))
    }
}

impl Module {
    /// Record a restore decision after the caller verifies completion with the
    /// restore service and, for a reviewed decision, authenticates the operator
    /// and has findings from the current review for the candidate flows.
    pub(crate) fn finish_restore(
        &self,
        run: &str,
        decision: FinishDecision<'_>,
    ) -> basal_core::Result<FinishOutcome> {
        self.held_catalog_handoff
            .finish(self.rt.store(), run, decision)
    }

    pub(crate) fn op_catalog_consumer(
        &self,
        caller: &Caller,
        op: &str,
        params: Value,
        access: ManagementAccess,
    ) -> OpResult {
        if !matches!(caller, Caller::Module { module_id } if module_id == wire::MODULE) {
            return Err(OpError::not_permitted(op, caller));
        }
        let held = matches!(access, ManagementAccess::HeldCatalog);
        if held {
            self.require_held_catalog_progress()?;
        }
        let prefetch = op == "catalog_consumer.prefetch";
        let review = params.get("review").cloned();
        // The caller opts in to skips by listing the codes it can read. A
        // caller that predates skips sends nothing and keeps getting
        // `catalog_unavailable` for a turned-off module. Codes this build
        // does not know are ignored rather than refused. Prefetch only reads
        // archives and never asks a module anything, so it has nothing to skip.
        let skip_module_off = !prefetch
            && params
                .get("skip_codes")
                .and_then(Value::as_array)
                .is_some_and(|codes| codes.iter().any(|code| code == MODULE_OFF));
        // Entorhinal's older versions refuse a member they don't know, so this
        // text goes only to a caller that names it.
        let accepts = params.get("accepts").and_then(Value::as_array);
        let accepts = |name| accepts.is_some_and(|names| names.iter().any(|value| value == name));
        let growth_text = accepts(GROWTH_TEXT);
        let template_wording = if !growth_text || !accepts(TEMPLATE_TEXT) {
            TemplateWording::None
        } else if accepts(TEMPLATE_WORDS) {
            TemplateWording::TextAndWords
        } else {
            TemplateWording::Text
        };
        #[derive(Deserialize)]
        struct Params {
            packages: Vec<Value>,
        }
        let p: Params = serde_json::from_value(params)
            .map_err(|e| OpError::new("invalid_params", e.to_string()))?;
        let compact_v2 = match (prefetch, review.as_ref()) {
            (true, _) | (false, None) => false,
            (false, Some(Value::String(review))) if review == "compact/v2" => true,
            (false, Some(_)) => {
                return Err(OpError::new(
                    "invalid_params",
                    "review must be \"compact/v2\"",
                ));
            }
        };
        if !prefetch
            && p.packages.iter().any(|entry| {
                entry
                    .get("status")
                    .is_some_and(|status| status != "added" && status != "present")
            })
        {
            return Err(OpError::new(
                "invalid_params",
                "status must be \"added\" or \"present\"",
            ));
        }
        let result = self.check_catalog(
            p.packages,
            prefetch,
            compact_v2,
            skip_module_off,
            growth_text,
            template_wording,
        );
        if held {
            // Prefetch and checks with no flows can finish without a Core review
            // read. Archive work still must not authorize an invalid or gone hold.
            self.require_held_catalog_progress()?;
        }
        match result {
            Ok(reply) => Ok(reply),
            Err(Failure::Content(refusal)) => {
                let accepted = if prefetch { "ready" } else { "ok" };
                Ok(json!({accepted: false, "refusals": [refusal]}))
            }
            Err(Failure::ReviewTooLarge(packages)) => Err(OpError {
                code: "review_too_large".into(),
                message: format!(
                    "catalog check reply exceeds {} bytes",
                    basal_proto::MAX_VALUE_BYTES
                ),
                detail: Some(json!({"packages":packages})),
            }),
            Err(Failure::Read(error)) => {
                Err(OpError::new("catalog_unavailable", format!("{error:?}")))
            }
            Err(Failure::Transient(error)) => {
                Err(OpError::new("catalog_unavailable", error.to_string()))
            }
            Err(Failure::Store(basal_core::CoreError::Unavailable(_))) if held => {
                Err(self.held_restore_refusal())
            }
            Err(Failure::Store(error)) => {
                Err(OpError::new("storage_unavailable", error.to_string()))
            }
        }
    }

    fn require_held_catalog_progress(&self) -> Result<(), OpError> {
        let store = self.rt.store();
        match store.held_catalog_progress() {
            Ok(Some(progress))
                if matches!(store.restore_hold(), RestoreHold::Held(summary)
                if summary.run_id == progress.run_id()) =>
            {
                Ok(())
            }
            Ok(_) | Err(basal_core::CoreError::Unavailable(_)) => Err(self.held_restore_refusal()),
            Err(error) => Err(OpError::new("storage_unavailable", error.to_string())),
        }
    }

    fn check_catalog(
        &self,
        packages: Vec<Value>,
        prefetch: bool,
        compact_v2: bool,
        skip_module_off: bool,
        growth_text: bool,
        template_wording: TemplateWording,
    ) -> Result<Value, Failure> {
        let mut flows = Vec::new();
        let mut skipped = Vec::new();
        let mut skipped_names = HashSet::new();
        for value in packages.into_iter().filter(|value| value["kind"] == "flow") {
            let present = value["status"] == "present";
            let package = Package::decode(value)?;
            let (root, script_member) = package.fetch(
                |sha256| {
                    self.catalog_archives
                        .read(self.flow_transport.as_ref(), sha256)
                },
                String::new(),
            )?;
            if !prefetch
                && !present
                && skip_module_off
                && !self
                    .rt
                    .catalog_package_installed(&root.package, &root.item_id)
                    .map_err(|error| core_failure(&package.name, error))?
                && let Some(module) = self.turned_off_module(&root.manifest)
            {
                // Validating this flow would wait on a module the operator
                // turned off, and the caller retries a failed check forever.
                // The caller leaves a skipped package out of this computer's
                // install target and asks again on its next build. So only a
                // package with no version installed here is skipped: leaving
                // an installed flow or an update of one out of the target
                // would uninstall it. The store is read before the module
                // probe, which goes to the daemon.
                if !skipped_names.insert(package.name.clone()) {
                    return Err(content(
                        &package.name,
                        "packages",
                        "check repeats a flow package",
                    ));
                }
                skipped.push(json!({
                    "package": package.name,
                    "version": package.version,
                    "code": MODULE_OFF,
                    "module": module,
                }));
                continue;
            }
            if !prefetch {
                let prepared = if present {
                    self.rt.prepare_present_catalog_root(root)
                } else {
                    self.rt.prepare_catalog_root(root)
                }
                .map_err(|error| core_failure(&package.name, error))?;
                flows.push((prepared, present, script_member));
            }
        }
        if prefetch {
            return Ok(json!({"ready":true}));
        }
        let mut facts = serde_json::Map::new();
        // Each added flow contributes one need per provider secret so a
        // multi-flow check stays attributable to its package.
        // Already-installed ("present") flows add no needs. Sorted by
        // package, version, then provider.
        let mut needs: BTreeSet<(String, String, String)> = BTreeSet::new();
        let mut sections = Vec::with_capacity(flows.len());
        let mut flow_views = Vec::with_capacity(flows.len());
        if !flows.is_empty() {
            let (_, mut catalog) = self.consent.install_catalog().map_err(|e| {
                Failure::Read(WireError::Unreadable(format!(
                    "install card catalog unavailable: {e:?}"
                )))
            })?;
            for (prepared, ..) in &flows {
                card_render::add_dynamic_tools(
                    &mut catalog,
                    &prepared.root().manifest,
                    self.rt.catalog(),
                );
            }
            let mut seen = HashSet::with_capacity(flows.len());
            for (prepared, present, script_member) in &flows {
                let root = prepared.root();
                let version = card_render::Version {
                    manifest_json: &root.manifest,
                    script: &root.script,
                };
                let mut flow_update = None;
                let mut asks_nothing_new = false;
                let review = if *present {
                    None
                } else {
                    let review = self
                        .rt
                        .review_catalog_root(prepared)
                        .map_err(|e| core_failure(&root.item_id, e))?;
                    asks_nothing_new = review.asks_nothing_new;
                    let history = card_render::History {
                        has_earlier_version: review.update.is_some(),
                        approved: review
                            .previous
                            .as_ref()
                            .filter(|_| review.update.is_some())
                            .map(|(manifest, script)| card_render::Version {
                                manifest_json: manifest,
                                script,
                            }),
                    };
                    if compact_v2 {
                        let (section, update) =
                            card_render::catalog_install_compact_review(version, history, &catalog)
                                .map_err(|error| {
                                    content(&root.item_id, "manifest", error.message)
                                })?;
                        sections.push(section);
                        flow_update = update;
                    } else {
                        let section =
                            card_render::catalog_install_section(version, history, &catalog)
                                .map_err(|error| {
                                    content(&root.item_id, "manifest", error.message)
                                })?;
                        sections.push(section);
                    }
                    needs.extend(prepared.providers().map(|provider| {
                        (
                            root.item_id.clone(),
                            root.catalog_semver.clone(),
                            provider.to_owned(),
                        )
                    }));
                    Some(review)
                };
                let mut flow = if compact_v2 {
                    card_render::catalog_install_flow_view_v2(version, script_member, &catalog)
                } else {
                    card_render::catalog_install_flow_view(version, &catalog)
                }
                .map_err(|error| content(&root.item_id, "manifest", error.message))?;
                if let Some(update) = flow_update {
                    flow["update"] = update;
                }
                if compact_v2
                    || basal_core::codemode::canonical::to_canonical_json(&flow).len()
                        <= MAX_FLOW_VIEW_BYTES
                {
                    let mut entry = json!({
                        "name":root.item_id,
                        "version":root.catalog_semver,
                        "flow":flow,
                    });
                    if compact_v2 {
                        entry["status"] = json!(if *present { "present" } else { "added" });
                        // Never send `asks: true`: absence leaves the update to a person.
                        if asks_nothing_new {
                            entry["asks"] = json!(false);
                        }
                    }
                    flow_views.push(entry);
                }
                if skipped_names.contains(&root.item_id) || !seen.insert(root.item_id.as_str()) {
                    return Err(content(
                        &root.item_id,
                        "packages",
                        "check repeats a flow package",
                    ));
                }
                if let Some(review) = review {
                    let mut flow_facts = json!({"basal_id":root.package, "version":root.version,
                        "code_hash":basal_core::ids::hex(&review.code_hash)});
                    if !compact_v2 && review.asks_nothing_new {
                        flow_facts["asks"] = json!(false);
                    }
                    if let Some(update) = review.update {
                        let mut facts = json!(update);
                        if growth_text {
                            for (index, entry) in update.growth.iter().enumerate() {
                                let growth = &mut facts["growth"][index];
                                let text = if entry.kind == "template_changed" {
                                    match template_wording {
                                        TemplateWording::None => None,
                                        TemplateWording::Text => {
                                            card_render::template_growth_text(entry)
                                        }
                                        TemplateWording::TextAndWords => {
                                            card_render::template_growth_text_and_words(entry).map(
                                                |(text, phrases)| {
                                                    growth["words"] = json!(phrases);
                                                    text
                                                },
                                            )
                                        }
                                    }
                                } else {
                                    card_render::growth_text(&entry.kind, &entry.item, &catalog)
                                };
                                if let Some(text) = text {
                                    growth["text"] = json!(text);
                                }
                            }
                        }
                        flow_facts["update"] = facts;
                    }
                    facts.insert(root.item_id.clone(), flow_facts);
                }
            }
        }
        let facts = Value::Object(facts);
        // Facts contain only strings, booleans and integer versions. Compact
        // serialization and canonical JSON have the same encoded length here.
        // V2 instead applies only the whole-reply limit below.
        if !compact_v2 && facts.to_string().len() > 16_384 {
            return Err(content(
                "",
                "card_facts",
                "catalog check facts exceed 16384 bytes",
            ));
        }
        let mut reply = json!({"ok":true, "card_section":sections.join("\n\n"), "card_facts":facts, "flows":flow_views});
        if !needs.is_empty() {
            reply["needs"] = json!(
                needs
                    .into_iter()
                    .map(|(package, version, provider)| json!({"provider":provider,"package":package,"version":version}))
                    .collect::<Vec<_>>()
            );
        }
        if !skipped.is_empty() {
            reply["skipped"] = Value::Array(skipped);
        }
        if compact_v2
            && basal_core::codemode::canonical::to_canonical_json(&reply).len()
                > basal_proto::MAX_VALUE_BYTES
        {
            let mut packages: Vec<_> = reply["flows"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|entry| {
                    (
                        entry["name"].as_str().unwrap_or_default().to_owned(),
                        basal_core::codemode::canonical::to_canonical_json(entry).len(),
                    )
                })
                .collect();
            // Keep every offender, ordered by its contribution to the reply.
            packages.sort_by_key(|entry| std::cmp::Reverse(entry.1));
            return Err(Failure::ReviewTooLarge(
                packages.into_iter().map(|(name, _)| name).collect(),
            ));
        }
        Ok(reply)
    }

    /// The first module this flow reaches that the operator turned off, in
    /// the order install validation reads them. A manifest that does not
    /// parse names none, so validation refuses it as it always has.
    fn turned_off_module(&self, manifest: &str) -> Option<String> {
        basal_core::Manifest::parse(manifest)
            .ok()?
            .reached_modules()
            .ok()?
            .into_iter()
            .find(|module| self.flow_transport.module_turned_off(module))
    }
}

#[derive(Deserialize)]
struct GenerationRead {
    // The registry journal position can stay unchanged across ready targets.
    generation: i64,
    active: Option<Active>,
    ready: Vec<Target>,
    locked: Vec<Value>,
}

impl GenerationRead {
    fn ready_id(&self) -> Option<&str> {
        match self.ready.as_slice() {
            [target] => Some(&target.generation_id),
            _ => None,
        }
    }

    /// The generation that a refresh of this reply can commit.
    fn target_id(&self) -> Option<&str> {
        match self.ready.as_slice() {
            [] => self
                .active
                .as_ref()
                .map(|active| active.target.generation_id.as_str()),
            _ => self.ready_id(),
        }
    }
}

#[derive(Deserialize)]
struct Active {
    #[serde(flatten)]
    target: Target,
    state: String,
    error: Option<Value>,
    #[serde(default)]
    pinned_status: Vec<PinnedStatus>,
}

#[derive(Deserialize)]
struct PinnedStatus {
    name: String,
    version: String,
    state: String,
}

fn apply_pinned_status<'a>(
    rt: &Runtime,
    reply: &'a GenerationRead,
    expected_committed: i64,
) -> Result<Option<Vec<RevokedPin<'a>>>, Failure> {
    let Some(active) = &reply.active else {
        return Ok(Some(Vec::new()));
    };
    if active.state != "degraded"
        || active
            .error
            .as_ref()
            .and_then(|error| error["code"].as_str())
            != Some("pinned_revoked")
    {
        return Ok(Some(Vec::new()));
    }
    let Ok(closure) = active.target.entries() else {
        return Ok(Some(Vec::new()));
    };
    let pins: Vec<_> = active
        .pinned_status
        .iter()
        .filter(|pin| matches!(pin.state.as_str(), "revoked" | "tombstoned"))
        .filter_map(|pin| {
            let entry = closure.iter().find(|entry| {
                entry["kind"] == "flow"
                    && entry["name"] == pin.name
                    && entry["version"] == pin.version
            })?;
            Some(RevokedPin {
                item_id: &pin.name,
                catalog_semver: &pin.version,
                archive_sha256: entry["archive_sha256"].as_str()?,
            })
        })
        .collect();
    if !pins.is_empty()
        && !rt.revoke_catalog_pins(expected_committed, &active.target.generation_id, &pins)?
    {
        return Ok(None);
    }
    Ok(Some(pins))
}

#[derive(Deserialize)]
struct Target {
    generation_id: String,
    #[serde(default, deserialize_with = "decode_consumers")]
    consumers: Option<Vec<String>>,
    // Keep the package list raw so a malformed active list cannot prevent
    // decoding a valid ready proposal in the same reply.
    #[serde(default)]
    closure: Value,
}

fn decode_consumers<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // Older catalog replies omit the field. Treat a malformed list the same
    // way so it cannot block a ready install; an empty list is still known.
    Ok(serde_json::from_value(Value::deserialize(deserializer)?).ok())
}

impl Target {
    fn unreadable(&self, reason: impl std::fmt::Display) -> WireError {
        WireError::Unreadable(format!(
            "install generation {}: {reason}",
            self.generation_id
        ))
    }

    fn entries(&self) -> Result<&[Value], WireError> {
        self.closure
            .as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| self.unreadable("closure is not an array"))
    }

    fn flow_ids(&self) -> Result<BTreeSet<String>, WireError> {
        if self.generation_id.is_empty() {
            return Err(self.unreadable("missing generation id"));
        }
        let mut ids = BTreeSet::new();
        for entry in self.entries()? {
            let kind = entry["kind"]
                .as_str()
                .filter(|kind| !kind.is_empty())
                .ok_or_else(|| self.unreadable("closure entry has no kind"))?;
            if kind != "flow" {
                continue;
            }
            let package = Package::deserialize(entry)
                .map_err(|error| self.unreadable(format_args!("invalid flow entry: {error}")))?;
            if !entry["root"].is_boolean() {
                return Err(self.unreadable("flow entry has no root flag"));
            }
            let id = wire::map_name(&package.name)
                .ok_or_else(|| self.unreadable("flow entry has an invalid catalog name"))?;
            if !ids.insert(id) {
                return Err(self.unreadable("closure repeats a Basal package id"));
            }
        }
        Ok(ids)
    }
}

fn retained_flow_ids<'a>(
    active: &'a Target,
    ready: &'a [Target],
) -> Result<BTreeSet<String>, (&'a str, Box<WireError>)> {
    let mut retained = BTreeSet::new();
    for generation in std::iter::once(active).chain(ready) {
        retained.extend(
            generation
                .flow_ids()
                .map_err(|error| (generation.generation_id.as_str(), Box::new(error)))?,
        );
    }
    Ok(retained)
}

// Only ready can name an activation that Basal still has to acknowledge.
fn target(read: &GenerationRead) -> Result<Option<&Target>, Failure> {
    match read.ready.as_slice() {
        [ready] => Ok(Some(ready)),
        [] => Ok(None),
        _ => Err(content(
            "",
            "generation",
            "install target has multiple ready activations",
        )),
    }
}

// An active target has every consumer's acknowledgement, so Basal has committed
// it, unless its store went back to an earlier copy since. Entorhinal builds no
// new target for that, so take the active one again. Compare its packages and not
// only its id: when the selection changes, Entorhinal withdraws a ready target
// that Basal has committed already, and the older active one is all it lists.
fn unseen_active<'a>(
    rt: &Runtime,
    read: &'a GenerationRead,
    progress: &Progress,
    waiting: bool,
) -> Result<Option<&'a Target>, Failure> {
    let Some(active) = &read.active else {
        return Ok(None);
    };
    let target = &active.target;
    let names_basal = target
        .consumers
        .as_ref()
        .is_some_and(|ids| ids.iter().any(|id| id == MODULE_ID));
    if !names_basal
        || !matches!(active.state.as_str(), "active" | "degraded")
        || progress.committed_id.as_deref() == Some(target.generation_id.as_str())
        || target.flow_ids().is_err()
    {
        return Ok(None);
    }
    let flows: Vec<_> = target
        .entries()?
        .iter()
        .filter(|entry| entry["kind"] == "flow")
        .filter_map(|entry| {
            Some((
                entry["name"].as_str()?,
                entry["version"].as_str()?,
                entry["archive_sha256"].as_str()?,
            ))
        })
        .collect();
    let lacks = if waiting {
        rt.catalog_lacks_checked_or_absent(&flows)?
    } else {
        rt.catalog_lacks_any(&flows)?
    };
    Ok(lacks.then_some(target))
}

fn prepare_generation(
    rt: &Runtime,
    transport: &dyn Transport,
    read: &GenerationRead,
    target: &Target,
) -> Result<Vec<PreparedRoot>, Failure> {
    target
        .entries()?
        .iter()
        .filter(|value| value["kind"] == "flow")
        .map(|value| prepare_generation_package(rt, transport, read, value))
        .collect()
}

fn prepare_generation_package(
    rt: &Runtime,
    transport: &dyn Transport,
    read: &GenerationRead,
    value: &Value,
) -> Result<PreparedRoot, Failure> {
    let package = Package::deserialize(value).map_err(|error| {
        content(
            value["name"].as_str().unwrap_or(""),
            "packages",
            error.to_string(),
        )
    })?;
    let is_root = value["root"].as_bool().ok_or_else(|| {
        content(
            &package.name,
            "packages",
            "a flow entry must name whether it is a root",
        )
    })?;
    let from_lock = read
        .locked
        .iter()
        .find(|lock| lock["name"] == package.name)
        .and_then(|lock| lock["incarnation"].as_str())
        .filter(|inc| !inc.is_empty());
    let from_closure = package.incarnation.as_deref().filter(|inc| !inc.is_empty());
    let incarnation = if is_root {
        from_lock
            .filter(|inc| from_closure == Some(*inc))
            .ok_or_else(|| {
                content(
                    &package.name,
                    "incarnation",
                    "flow root does not match the install lock",
                )
            })?
    } else {
        // A dependency can appear in the closure without a lock entry.
        from_lock.or(from_closure).ok_or_else(|| {
            content(
                &package.name,
                "incarnation",
                "flow dependency has no incarnation",
            )
        })?
    };
    let (root, _) = package.fetch(
        |sha256| wire::read_blob(transport, sha256, MAX_ARCHIVE_BYTES).map(Arc::new),
        incarnation.to_owned(),
    )?;
    Ok(rt
        .prepare_catalog_root(root)
        .map_err(|error| core_failure(&package.name, error))?
        .with_generation_connect_ref(package.connect_ref))
}

fn prepare_active_while_waiting(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    reply: &GenerationRead,
    target: &Target,
    retry: &mut Option<Retry>,
) -> Result<Option<Vec<PreparedRoot>>, Failure> {
    let mut roots = Vec::new();
    let mut failed = false;
    for value in target
        .entries()?
        .iter()
        .filter(|value| value["kind"] == "flow")
    {
        match prepare_generation_package(rt, transport, reply, value) {
            Ok(root) => roots.push(root),
            Err(error) => {
                failed = true;
                match error {
                    Failure::Content(refusal) => {
                        released_refresh::record_package_content(rt, findings, reply, refusal)
                    }
                    other => {
                        retry.get_or_insert_with(|| Retry::new(Some(&target.generation_id), other));
                    }
                }
            }
        }
    }
    Ok((!failed).then_some(roots))
}

#[derive(Clone)]
pub(crate) struct Finding {
    // A blocked ack reports the local sequence; read findings report the journal position.
    pub generation: i64,
    pub at_ms: i64,
    pub kind: FindingKind,
}

#[derive(Clone)]
pub(crate) enum FindingKind {
    BadGeneration {
        field: String,
        package: Option<String>,
    },
    ObservationChanged,
    ActivationBlocked {
        generation_id: String,
    },
    PackageKindChanged(Vec<basal_core::catalog_consumer::KindChange>),
}

#[derive(Default)]
pub(crate) struct Findings {
    bad_generation: Option<(Finding, Option<String>)>,
    package_content: std::collections::BTreeMap<String, released_refresh::PackageFinding>,
    observation_changed: Option<Finding>,
    activation_blocked: Option<(Finding, u64)>,
    kind_changed: Option<Finding>,
    warned_unreadable_closures: HashSet<String>,
    logged_omission_skips: HashSet<String>,
}

impl Findings {
    pub(crate) fn entries(&self) -> impl Iterator<Item = &Finding> {
        self.bad_generation
            .iter()
            .map(|(finding, _)| finding)
            .chain(
                self.package_content
                    .values()
                    .map(|package| &package.finding),
            )
            .chain(self.observation_changed.iter())
            .chain(self.activation_blocked.iter().map(|(finding, _)| finding))
            .chain(self.kind_changed.iter())
    }
}

#[derive(Debug)]
struct Retry {
    generation_id: Option<String>,
    failure: Box<Failure>,
}

impl Retry {
    fn new(generation_id: Option<&str>, error: impl Into<Failure>) -> Self {
        Self {
            generation_id: generation_id.map(str::to_owned),
            failure: Box::new(error.into()),
        }
    }

    fn code(&self) -> &str {
        match self.failure.as_ref() {
            Failure::Read(error) => error
                .refusal_code()
                .or_else(|| error.unknown_reason().map(|reason| reason.as_str()))
                .unwrap_or("never_sent"),
            Failure::Store(basal_core::CoreError::Unavailable(_)) => "unavailable",
            Failure::Store(_) => "store",
            Failure::Transient(_) => "install_unavailable",
            Failure::Content(_) => "invalid_content",
            Failure::ReviewTooLarge(_) => "review_too_large",
        }
    }
}

#[derive(Default)]
struct RetryWarnings(HashMap<(Option<String>, String), Instant>);

impl RetryWarnings {
    fn log_retry(&mut self, retry: &Retry, delay: Duration, now: Instant) {
        const WARN_INTERVAL: Duration = Duration::from_secs(60 * 60);
        let code = retry.code();
        let generation_id = retry.generation_id.as_deref();
        self.0
            .retain(|_, warned| now.duration_since(*warned) < WARN_INTERVAL);
        if let std::collections::hash_map::Entry::Vacant(entry) =
            self.0.entry((retry.generation_id.clone(), code.into()))
        {
            entry.insert(now);
            tracing::warn!(target: "catalog_consumer", generation_id, code, "install set consumer retrying after failure");
        }
        let error = &retry.failure;
        tracing::debug!(target: "catalog_consumer", generation_id, code, ?error, ?delay, "retrying install target read or acknowledgement");
    }

    fn log_held_retry(&mut self, retry: &Retry, delay: Duration, now: Instant) {
        const WARN_INTERVAL: Duration = Duration::from_secs(60 * 60);
        let code = match retry.failure.as_ref() {
            Failure::Read(error) if error.refusal_code().is_some() => "catalog_refused",
            _ => retry.code(),
        };
        self.0
            .retain(|_, warned| now.duration_since(*warned) < WARN_INTERVAL);
        if let std::collections::hash_map::Entry::Vacant(entry) =
            self.0.entry((retry.generation_id.clone(), code.into()))
        {
            entry.insert(now);
            tracing::warn!(target: "catalog_consumer", code, "held install set consumer retrying after failure");
        }
        tracing::debug!(target: "catalog_consumer", code, ?delay, "retrying held install refresh");
    }
}

// Returns true if the peer refused a stale commitment and we need another read.
fn ack_pending(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    status_revision: u64,
    check_for_replacement: bool,
) -> Result<bool, Retry> {
    let progress = rt.catalog_progress().map_err(|e| Retry::new(None, e))?;
    if progress.committed > progress.acked
        && let Some(id) = progress.committed_id
    {
        if findings
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .activation_blocked
            .as_ref()
            .is_some_and(|(finding, revision)| {
                matches!(&finding.kind, FindingKind::ActivationBlocked { generation_id } if generation_id == &id)
                    && (check_for_replacement || *revision == status_revision)
            })
        {
            return Ok(false);
        }
        if !rt
            .drain_catalog_removals(progress.committed)
            .map_err(|e| Retry::new(Some(&id), e))?
        {
            return Err(Retry::new(
                Some(&id),
                basal_core::CoreError::Unavailable("catalog detach runs are still closing".into()),
            ));
        }
        let reread = match wire::ack_install(transport, &id) {
            Ok(()) => false,
            Err(error) if error.refusal_code() == Some("activation_blocked") => {
                let mut health = findings.lock().unwrap_or_else(|p| p.into_inner());
                health.activation_blocked = Some((
                    Finding {
                        generation: progress.committed,
                        at_ms: rt.config().clock.now_ms(),
                        kind: FindingKind::ActivationBlocked { generation_id: id },
                    },
                    status_revision,
                ));
                return Ok(false);
            }
            Err(error) => match error.refusal_code() {
                Some(code @ ("caller_forbidden" | "invalid_transition" | "plan_stale")) => {
                    tracing::debug!(target: "catalog_consumer", generation_id = id, code, "dropping refused install acknowledgement");
                    true
                }
                _ => return Err(Retry::new(Some(&id), error)),
            },
        };
        rt.record_catalog_ack(progress.committed, &id)
            .map_err(|e| Retry::new(Some(&id), e))?;
        clear_settled_block(findings, progress.committed);
        return Ok(reread);
    }
    clear_settled_block(findings, progress.acked);
    Ok(false)
}

fn clear_settled_block(findings: &Mutex<Findings>, settled: i64) {
    let mut health = findings.lock().unwrap_or_else(|p| p.into_inner());
    if health
        .activation_blocked
        .as_ref()
        .is_some_and(|(finding, _)| finding.generation <= settled)
    {
        health.activation_blocked = None;
    }
}

#[cfg(test)]
fn refresh(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    wake: &Wake,
    wake_filer: impl Fn(),
) -> Result<(), Retry> {
    refresh_serial(
        rt,
        transport,
        findings,
        wake,
        &mut released_refresh::Refresh::default(),
        wake_filer,
    )
}

fn refresh_serial(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    wake: &Wake,
    released_refresh: &mut released_refresh::Refresh,
    wake_filer: impl Fn(),
) -> Result<(), Retry> {
    use basal_core::catalog_consumer::held::GenerationEvidence;

    let status_revision = wake.begin_refresh();
    released_refresh.save_retained_denials(rt)?;
    // On restart (or a lost reply), retry the same id from the committed
    // row. Do not fetch the old root bytes or reapply the transaction.
    // If activation was blocked, look for a replacement generation before retrying the ack.
    ack_pending(rt, transport, findings, status_revision, true)?;
    let mut retry = None;
    let mut followed_adoption = false;
    loop {
        let position = rt
            .released_catalog_position()
            .map_err(|e| Retry::new(None, e))?;
        let progress = match &position {
            Some(position) => position.progress().clone(),
            None => rt.catalog_progress().map_err(|e| Retry::new(None, e))?,
        };
        let raw = wire::install_generation(transport).map_err(|e| Retry::new(None, e))?;
        let evidence = position.as_ref().map(|_| GenerationEvidence::decode(&raw));
        let position = if let Some((position, evidence)) = position.zip(evidence.as_ref()) {
            let Some(position) = released_refresh.save_raw_denials(rt, position, &raw, evidence)?
            else {
                return Ok(());
            };
            Some(position)
        } else {
            None
        };
        // Avoid fetching obsolete archives if a commit landed during the read.
        // The store checks again under its write lock after preparation.
        if rt
            .catalog_progress()
            .map_err(|e| Retry::new(None, e))?
            .committed
            != progress.committed
        {
            continue;
        }
        let reply = GenerationRead::deserialize(&raw).map_err(|e| {
            Retry::new(
                None,
                WireError::Unreadable(format!("install generation reply: {e}")),
            )
        })?;
        let released = position
            .as_ref()
            .zip(evidence)
            .map(|(position, evidence)| released_refresh::Read { position, evidence });
        released_refresh::prune_package_content(rt, findings, &reply);
        if let Some(released) = &released
            && released.position.awaiting_local_check()
            && !released.confirm(rt, transport, findings, &reply, &wake_filer, &mut retry)?
        {
            continue;
        }
        let applied = apply_generation(
            rt,
            transport,
            findings,
            Read {
                reply: &reply,
                progress: &progress,
                released: released.as_ref(),
            },
            wake,
            &wake_filer,
            &mut retry,
        );
        released_refresh::prune_package_content(rt, findings, &reply);
        match applied {
            Ok(Applied::Reread) => continue,
            Ok(Applied::Adopted)
                if !followed_adoption
                    && rt
                        .released_catalog_position()
                        .map_err(|error| Retry::new(reply.target_id(), error))?
                        .is_some_and(|position| position.awaiting_local_check()) =>
            {
                followed_adoption = true;
                continue;
            }
            Ok(_) => {}
            Err(Failure::Content(refusal)) => {
                let mut health = findings.lock().unwrap_or_else(|p| p.into_inner());
                health.bad_generation = Some((
                    Finding {
                        generation: reply.generation,
                        at_ms: rt.config().clock.now_ms(),
                        kind: FindingKind::BadGeneration {
                            field: refusal.field,
                            package: None,
                        },
                    },
                    reply.target_id().map(str::to_owned),
                ));
                return retry.map_or(Ok(()), Err);
            }
            Err(error) => return Err(Retry::new(reply.target_id(), error)),
        }
        if !ack_pending(rt, transport, findings, status_revision, false)? {
            return retry.map_or(Ok(()), Err);
        }
    }
}

struct Read<'a> {
    reply: &'a GenerationRead,
    progress: &'a Progress,
    released: Option<&'a released_refresh::Read<'a>>,
}

enum Applied {
    Complete,
    Reread,
    Adopted,
}

fn apply_generation(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    Read {
        reply,
        progress,
        released,
    }: Read<'_>,
    wake: &Wake,
    wake_filer: impl FnOnce(),
    retry: &mut Option<Retry>,
) -> Result<Applied, Failure> {
    let revoked = if released.is_some() {
        // Released reads have already saved exact denials from the raw reply.
        Vec::new()
    } else {
        let Some(revoked) = apply_pinned_status(rt, reply, progress.committed)? else {
            return Ok(Applied::Reread);
        };
        revoked
    };
    // Entorhinal bumps the catalog.install marker on activation, so the watch
    // wakes a fresh read even when the install selection itself hasn't changed.
    if let Some(active) = &reply.active
        && matches!(active.state.as_str(), "active" | "degraded")
    {
        // A generation built without Basal's acknowledgement can be missing
        // its packages. Only use its pinned status, not its omissions.
        if active
            .target
            .consumers
            .as_ref()
            .is_some_and(|ids| !ids.iter().any(|id| id == MODULE_ID))
        {
            let generation_id = active.target.generation_id.as_str();
            let first = findings
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .logged_omission_skips
                .insert(generation_id.to_owned());
            if first {
                tracing::info!(target: "catalog_consumer", generation_id, "skipping catalog detach because the generation did not require Basal's acknowledgement");
            }
        } else {
            // A degraded generation is still in force. Revocation affects its
            // pins, not whether all consumers agreed to its closure.
            // Every listed ready closure protects its flows, including the locally
            // committed one if it is still listed. A replacement proposal can
            // retain a flow from a superseded proposal before Basal commits it.
            match retained_flow_ids(&active.target, &reply.ready) {
                Ok(retained) => {
                    let result = if let Some(released) = released {
                        rt.reconcile_released_active_catalog(
                            released.position,
                            &released.evidence,
                            &retained,
                            wake.hold_until_ms,
                        )
                    } else {
                        rt.reconcile_active_catalog(
                            progress.committed,
                            &retained,
                            wake.hold_until_ms,
                        )
                    }?;
                    match result {
                        ActiveReconcile::Complete => {}
                        ActiveReconcile::SupersededRead => return Ok(Applied::Reread),
                        ActiveReconcile::Held(packages) => wake.hold_omissions(&packages),
                    }
                }
                Err((generation_id, error)) => {
                    // Without every package list, Basal cannot establish which
                    // flows to remove. The ready proposal is checked separately.
                    let first = findings
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .warned_unreadable_closures
                        .insert(generation_id.to_owned());
                    if first {
                        tracing::warn!(target: "catalog_consumer", generation_id, ?error, "skipping catalog detach because a closure is unreadable");
                    }
                }
            }
        }
    }
    let waiting = released.is_some_and(|read| read.position.awaiting_local_check());
    let (target, kind) = match target(reply)? {
        Some(ready) => (ready, ReleasedCatalogTarget::Ready),
        None => match unseen_active(rt, reply, progress, waiting)? {
            Some(active) => (active, ReleasedCatalogTarget::Active),
            None => {
                if let (Some(read), Some(active)) = (released, &reply.active)
                    && waiting
                    && progress.committed_id.as_deref() != Some(&active.target.generation_id)
                    && rt.waiting_catalog_lacks_active(&read.evidence)?
                {
                    (
                        &active.target,
                        ReleasedCatalogTarget::ActiveForWaitingInstall,
                    )
                } else {
                    return Ok(Applied::Complete);
                }
            }
        },
    };
    let id = target.generation_id.as_str();
    let already_bad = findings
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .bad_generation
        .as_ref()
        .is_some_and(|(_, bad_id)| bad_id.as_deref() == Some(id));
    if already_bad || progress.committed_id.as_deref() == Some(id) {
        return Ok(Applied::Complete);
    }
    let acknowledged = !matches!(kind, ReleasedCatalogTarget::Ready);
    let roots = if waiting && acknowledged {
        let Some(roots) =
            prepare_active_while_waiting(rt, transport, findings, reply, target, retry)?
        else {
            return Ok(Applied::Complete);
        };
        roots
    } else {
        prepare_generation(rt, transport, reply, target)?
    };
    let at_ms = rt.config().clock.now_ms();
    if acknowledged {
        tracing::info!(target: "catalog_consumer", generation_id = id, "installing an active generation that this store doesn't have");
    }
    let commit = if let Some(read) = released {
        rt.commit_released_catalog_generation(read.position, id, &roots, kind)
    } else if acknowledged {
        rt.commit_active_catalog_generation(progress.committed, id, &roots, &revoked)
    } else {
        rt.commit_catalog_generation(progress.committed, id, &roots, &revoked)
    };
    match commit.map_err(|error| core_failure("", error))? {
        Commit::Ignored => {}
        Commit::SupersededRead => return Ok(Applied::Reread),
        Commit::Applied {
            observation_changed,
            reserved_cards,
            kind_changes,
        } => {
            if reserved_cards {
                wake_filer();
            }
            if observation_changed {
                let mut health = findings.lock().unwrap_or_else(|p| p.into_inner());
                health.observation_changed = Some(Finding {
                    generation: reply.generation,
                    at_ms,
                    kind: FindingKind::ObservationChanged,
                });
            }
            if !kind_changes.is_empty() {
                let mut health = findings.lock().unwrap_or_else(|p| p.into_inner());
                health.kind_changed = Some(Finding {
                    generation: reply.generation,
                    at_ms,
                    kind: FindingKind::PackageKindChanged(kind_changes),
                });
            }
            if acknowledged && released.is_some() {
                return Ok(Applied::Adopted);
            }
        }
    }
    Ok(Applied::Complete)
}

#[derive(Default)]
struct Pending {
    stopped: bool,
    wake: bool,
    status_revision: u64,
    reconcile_at_ms: Option<i64>,
}

#[derive(Default)]
pub(crate) struct Wake {
    pending: Mutex<Pending>,
    changed: Condvar,
    clock: Clock,
    hold_until_ms: Option<i64>,
    held: bool,
}

impl Wake {
    pub(crate) fn marker(&self) {
        self.push(false);
    }

    fn push(&self, status_changed: bool) {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        pending.wake = true;
        if status_changed {
            pending.status_revision = pending.status_revision.wrapping_add(1);
        }
        self.changed.notify_all();
    }

    fn hold_omissions(&self, packages: &[String]) {
        if let Some(until_ms) = self.schedule_omission_recheck() {
            tracing::info!(target: "catalog_consumer", ?packages, until_ms, "holding startup catalog omissions");
        }
    }

    fn hold_held_omissions(&self, count: usize) {
        if count != 0 && self.schedule_omission_recheck().is_some() {
            tracing::info!(target: "catalog_consumer", count, "holding startup catalog omissions under restore hold");
        }
    }

    fn schedule_omission_recheck(&self) -> Option<i64> {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        if pending.reconcile_at_ms.is_none()
            && let Some(until_ms) = self.hold_until_ms
        {
            pending.reconcile_at_ms = Some(until_ms);
            return Some(until_ms);
        }
        None
    }

    fn omissions_held(&self) -> bool {
        self.hold_until_ms
            .is_some_and(|until| self.clock.now_ms() < until)
    }

    fn reconcile_delay(&self, pending: &Pending) -> Option<Duration> {
        pending
            .reconcile_at_ms
            .map(|at| Duration::from_millis(at.saturating_sub(self.clock.now_ms()).max(0) as u64))
    }

    fn begin_refresh(&self) -> u64 {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        if self.reconcile_delay(&pending) == Some(Duration::ZERO) {
            pending.reconcile_at_ms = None;
            tracing::info!(target: "catalog_consumer", "rereading catalog after startup omission hold");
        }
        pending.status_revision
    }

    fn clock_moved(&self) {
        // Pair the notification with the mutex so the waiter cannot miss it
        // between checking the clock and entering the condition variable.
        let _pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        self.changed.notify_all();
    }

    fn wait(&self) -> bool {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        while !pending.stopped && !pending.wake {
            pending = match self.reconcile_delay(&pending) {
                Some(Duration::ZERO) => break,
                Some(delay) => {
                    self.changed
                        .wait_timeout(pending, delay)
                        .unwrap_or_else(|p| p.into_inner())
                        .0
                }
                None => self
                    .changed
                    .wait(pending)
                    .unwrap_or_else(|p| p.into_inner()),
            };
        }
        pending.wake = false;
        !pending.stopped
    }

    fn backoff(&self, delay: Duration) -> std::sync::MutexGuard<'_, Pending> {
        let pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        self.changed
            .wait_timeout_while(pending, delay, |p| !p.stopped)
            .unwrap_or_else(|p| p.into_inner())
            .0
    }

    fn retry_after(&self, delay: Duration) -> bool {
        let pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        let delay = self
            .reconcile_delay(&pending)
            .map_or(delay, |left| left.min(delay));
        let mut pending = self
            .changed
            .wait_timeout_while(pending, delay, |p| {
                !p.stopped && self.reconcile_delay(p) != Some(Duration::ZERO)
            })
            .unwrap_or_else(|p| p.into_inner())
            .0;
        pending.wake = false;
        !pending.stopped
    }
}

#[derive(Deserialize, PartialEq, Eq)]
struct InstallMarker {
    generation: u64,
    incarnation: String,
}

impl InstallMarker {
    fn decode(entry: &RegisterEntry) -> Option<Self> {
        if entry.key != INSTALL_MARKER_KEY {
            return None;
        }
        serde_json::from_slice::<Self>(&entry.value)
            .ok()
            .filter(|marker| !marker.incarnation.is_empty())
    }
}

pub(crate) async fn recheck_after_startup(wake: Arc<Wake>) {
    // Entorhinal can rebuild the install generation after Basal re-registers.
    // Check once more in case the marker watch isn't available yet; the watch
    // is the primary feed for all later changes.
    tokio::time::sleep(Duration::from_secs(30)).await;
    wake.marker();
}

pub(crate) async fn follow_install_markers<W: RegisterWatch>(
    wake: &Wake,
    mut open: impl AsyncFnMut() -> BusResult<W>,
) -> ! {
    const MIN_DELAY: Duration = Duration::from_millis(250);
    const MAX_DELAY: Duration = Duration::from_secs(30);
    let mut delay = MIN_DELAY;
    let mut last_warning: Option<tokio::time::Instant> = None;
    let mut warned_denied = false;
    loop {
        let error = match open().await {
            Ok(mut watch) => {
                // A connection can miss a change. Re-read even if the snapshot
                // is empty or identical, without advancing pinned status.
                wake.marker();
                let attached_at = tokio::time::Instant::now();
                let mut last = None;
                loop {
                    match watch.next().await {
                        Ok(WatchEvent::Snapshot { entries, .. }) => {
                            last = entries.iter().find_map(InstallMarker::decode);
                        }
                        Ok(WatchEvent::Update(RegisterUpdate::Put(entry))) => {
                            if let Some(marker) = InstallMarker::decode(&entry)
                                && last.as_ref() != Some(&marker)
                            {
                                last = Some(marker);
                                wake.marker();
                            }
                        }
                        Ok(_) => {}
                        Err(error) => {
                            if attached_at.elapsed() >= MAX_DELAY {
                                delay = MIN_DELAY;
                            }
                            break error;
                        }
                    }
                }
            }
            Err(error) => error,
        };
        if matches!(error, BusError::Denied { .. }) {
            delay = MAX_DELAY;
            if !warned_denied {
                if wake.held {
                    tracing::warn!(
                        code = "watch_denied",
                        "held catalog install marker watch denied"
                    );
                } else {
                    tracing::warn!(%error, "permission denied watching entorhinal.changes / catalog.install");
                }
                warned_denied = true;
            }
        } else if last_warning.is_none_or(|at| at.elapsed() >= Duration::from_secs(60)) {
            if wake.held {
                tracing::warn!(
                    code = "watch_unavailable",
                    ?delay,
                    "retrying held catalog install marker watch"
                );
            } else {
                tracing::warn!(%error, ?delay, "retrying watch on entorhinal.changes / catalog.install");
            }
            last_warning = Some(tokio::time::Instant::now());
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_DELAY);
    }
}

fn follow_status(
    transport: &dyn Transport,
    wake: &Wake,
    mut stop: tokio::sync::watch::Receiver<bool>,
    held: bool,
) {
    let min_delay = Duration::from_millis(250);
    let mut delay = min_delay;
    let mut token: Option<String> = None;
    while !*stop.borrow() {
        match transport.open_catalog_status_watch(token.as_deref()) {
            Ok(Some(mut stream)) => loop {
                match stream.next(&mut stop) {
                    Ok(Some(StatusNotice::Resync { token: next })) => {
                        token = Some(next);
                        delay = min_delay;
                        wake.marker();
                    }
                    Ok(Some(StatusNotice::Changes { token: next })) => {
                        delay = min_delay;
                        if token.as_ref() != Some(&next) {
                            token = Some(next);
                            wake.push(true);
                        }
                    }
                    Ok(None) => return,
                    Err(error) => {
                        if held {
                            tracing::debug!(
                                code = "watch_ended",
                                "held catalog status watch ended"
                            );
                        } else {
                            tracing::debug!(?error, "Entorhinal catalog status watch ended");
                        }
                        // A close can hide a change. Re-read the install set,
                        // but wait for an actual status push to retry a refused ack.
                        wake.marker();
                        break;
                    }
                }
            },
            Ok(None) => return,
            Err(_) if held => {
                tracing::debug!(
                    code = "watch_unavailable",
                    "opening held catalog status watch"
                );
            }
            Err(error) => tracing::debug!(?error, "opening Entorhinal catalog status watch"),
        }
        if wake.backoff(delay).stopped {
            return;
        }
        delay = (delay * 2).min(Duration::from_secs(30));
    }
}

pub(crate) struct Worker {
    wake: Arc<Wake>,
    thread: Option<std::thread::JoinHandle<()>>,
    status_thread: Option<std::thread::JoinHandle<()>>,
    status_stop: tokio::sync::watch::Sender<bool>,
}

impl Worker {
    pub(crate) fn start(
        module: &Module,
        transport: Arc<dyn Transport>,
        filer: Option<std::sync::mpsc::SyncSender<()>>,
    ) -> Self {
        let rt = module.rt.clone();
        let findings = module.catalog_findings.clone();
        let handoff = module.held_catalog_handoff.clone();
        let fatal = &module.fatal;
        let held = !matches!(rt.store().restore_hold(), RestoreHold::Absent);
        let clock = rt.config().clock.clone();
        let hold_until_ms = Some(clock.now_ms().saturating_add(STARTUP_OMISSION_HOLD_MS));
        let wake = Arc::new(Wake {
            clock,
            hold_until_ms,
            held,
            ..Wake::default()
        });
        wake.marker(); // Startup also resumes a committed but unacknowledged activation.
        let thread_wake = wake.clone();
        let status_wake = wake.clone();
        let status_transport = transport.clone();
        let (status_stop, stop) = tokio::sync::watch::channel(false);
        let status_thread = guarded::spawn("catalog-status", fatal.on_panic(), move || {
            follow_status(status_transport.as_ref(), &status_wake, stop, held);
        })
        .expect("failed to spawn thread");
        let thread = guarded::spawn("catalog-installs", fatal.on_panic(), move || {
            let clock_wake = thread_wake.clone();
            let clock_watcher: Watcher = Arc::new(move || clock_wake.clock_moved());
            thread_wake.clock.watch(&clock_watcher);
            let mut warnings = RetryWarnings::default();
            let mut held_refresh = held_refresh::Refresh::default();
            let mut released_refresh = released_refresh::Refresh::default();
            while thread_wake.wait() {
                let mut delay = Duration::from_millis(250);
                loop {
                    let result = if held {
                        held_refresh.read_and_apply(
                            &rt,
                            transport.as_ref(),
                            &findings,
                            &thread_wake,
                            &handoff,
                        )
                    } else {
                        refresh_serial(
                            &rt,
                            transport.as_ref(),
                            &findings,
                            &thread_wake,
                            &mut released_refresh,
                            || {
                                if let Some(filer) = &filer {
                                    let _ = filer.try_send(());
                                }
                            },
                        )
                    };
                    let Err(retry) = result else { break };
                    if held {
                        warnings.log_held_retry(&retry, delay, Instant::now());
                    } else {
                        warnings.log_retry(&retry, delay, Instant::now());
                    }
                    if !thread_wake.retry_after(delay) {
                        return;
                    }
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        })
        .expect("failed to spawn thread");
        Self {
            wake,
            thread: Some(thread),
            status_thread: Some(status_thread),
            status_stop,
        }
    }

    pub(crate) fn wake(&self) -> Arc<Wake> {
        self.wake.clone()
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.status_stop.send(true);
        self.wake
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .stopped = true;
        self.wake.changed.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if let Some(thread) = self.status_thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
#[path = "catalog_consumer_tests.rs"]
pub(crate) mod tests;
