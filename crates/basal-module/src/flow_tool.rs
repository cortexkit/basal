//! Agent flow management through the existing flow.* management handlers, which
//! decide ownership and permissions for each operation.

use basal_core::exchanged_requests::{self, Identity};
use base64::{Engine, engine::general_purpose::STANDARD};
use cortexkit_role_tool_provider::{
    CallMode,
    call::ToolCallRequest,
    catalog::{CatalogTool, ToolVersion, schema_digest},
};
use rusqlite::OptionalExtension;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use subc_protocol::{
    ErrorBody, Principal,
    manifest::EventDeclaration,
    scope::{ScopeKind, ScopeSelector},
};

use crate::{
    caller::Caller,
    module::Module,
    ops::FlowListText,
    tool::{Context, InvocationRefusal},
};

mod text;

/// Any change of this text needs a higher [`VERSION`].
pub const DESCRIPTION: &str = "Manage your flows. Before writing one, read knowhow(id=\"tool-basal-flow-manage-v1\").\ninstall: submit script_path and manifest_path with a capture dry run; approval may be needed.\ndry_run: preview flow_id with optional version and window (e.g. 6h) or a sample trigger; no live effects.\ndisable: stop flow_id, with an optional reason.\nenable: resume flow_id if you stopped it.\nlist: show flows (optional flow_ids) and templates with their params.\ninstantiate: supply a template and params without defaults; version defaults to the newest approved. Give expires_in for a dated copy; omit it for no end or for persona settings. Reminder: template \"cortexkit--flow-remind-at\", params {\"at\":\"2026-11-26T16:30:00Z\",\"note\":\"…\"}, expires_in \"2d\". Repeated wake: template \"cortexkit--flow-remind-every\", params {\"at\":\"0 */4 * * *\",\"note\":\"…\"}; runs until you end it.\nend: end your template instance by flow_id.\nevents: discover declared events (optional module).";

const FILE_READ_EXCERPT_BYTES: usize = 200;

fn escaped_excerpt(bytes: &[u8]) -> String {
    const TRUNCATION: &str = "…";
    let excerpt_limit = FILE_READ_EXCERPT_BYTES - TRUNCATION.len();
    let mut excerpt = String::new();
    let mut truncated = false;
    for byte in bytes {
        let escaped: String = std::ascii::escape_default(*byte).map(char::from).collect();
        if excerpt.len() + escaped.len() > excerpt_limit {
            truncated = true;
            break;
        }
        excerpt.push_str(&escaped);
    }
    if truncated {
        excerpt.push_str(TRUNCATION);
    }
    excerpt
}

fn malformed_file_read_reply(reply: &Value) -> ErrorBody {
    let encoded = serde_json::to_vec(reply).expect("JSON values always serialize");
    ErrorBody::new(
        "flow_read_bad_response",
        format!(
            "invalid file.read_exact response: {}",
            escaped_excerpt(&encoded)
        ),
    )
}

pub fn schema() -> Value {
    // A dry-run trigger is a sample of what the script receives as `trigger`,
    // which is always an object (`{kind, ...}` or `{event: {...}}`). Omit it to
    // replay the flow's scheduled fires over the chosen window instead.
    json!({"type":"object","properties":{
        "action":{"type":"string","enum":["install","dry_run","disable","enable","list","instantiate","end","events"]},
        "script_path":{"type":"string"},"manifest_path":{"type":"string"},
        "flow_id":{"type":"string"},"version":{"type":"integer","minimum":1,"maximum":u32::MAX},
        "window":{"type":"string"},"trigger":{"type":"object"},"reason":{"type":"string"},
        "flow_ids":{"type":"array","items":{"type":"string"}},
        "template":{"type":"string"},"params":{"type":"object"},"expires_in":{"type":"string"},
        "module":{"type":"string"}
    },"required":["action"],"additionalProperties":false})
}

/// The version of this definition. Raise it with every change of
/// [`DESCRIPTION`] or [`schema`]; [`crate::tool::VERSION`] says which number.
pub(crate) const VERSION: ToolVersion = ToolVersion::new(1, 3, 0);

pub fn catalog_tool() -> CatalogTool {
    let schema = schema();
    let mut tool = CatalogTool::new(
        "flow",
        schema_digest(&schema).expect("static schema"),
        1,
        schema,
    )
    .with_capabilities(vec!["basal:flow.manage/v1".into()])
    .with_modes(vec![CallMode::Classic, CallMode::Codemode]);
    tool.version = Some(VERSION);
    tool.description = Some(DESCRIPTION.into());
    tool.result_format = Some(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1);
    tool
}

fn storage(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("storage", error.to_string())
}

fn known_call(
    conn: &rusqlite::Connection,
    carrier: &str,
    call_key: &str,
    agent_id: &str,
) -> basal_core::Result<Option<Result<Value, InvocationRefusal>>> {
    let record: Option<(String, Option<String>, i64)> = conn
        .query_row(
            "SELECT agent,result,saved_at FROM flow_tool_calls WHERE carrier=?1 AND call_key=?2",
            rusqlite::params![carrier, call_key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((agent, result, saved_at)) = record {
        let answer = if agent != agent_id {
            Err(crate::tool::invalid(
                "call_key",
                "this carrier already used the key for another agent",
            ))
        } else {
            match result {
                Some(result) => serde_json::from_str::<Result<Value, ErrorBody>>(&result)
                    .unwrap_or_else(|error| Err(storage(error))),
                None if saved_at > 0 => Err(ErrorBody::new(
                    "outcome_unknown",
                    "This flow call finished earlier, but Basal keeps a reply for 24 hours only. Look at what it did before repeating it.",
                )),
                None => Err(ErrorBody::new(
                    "outcome_unknown",
                    "the earlier flow call may have taken effect; inspect before repeating",
                )),
            }
        };
        return Ok(Some(answer.map_err(InvocationRefusal::from)));
    }
    if exchanged_requests::contains(conn, Identity::FlowCall { carrier, call_key })? {
        return Ok(Some(Err(InvocationRefusal::Restored(ErrorBody::new(
            "outcome_unknown",
            "This call was accepted before Automations' data was exchanged in a restore. It isn't known how it ended. It won't be run again. Check where it was sent whether it took effect.",
        )))));
    }
    Ok(None)
}

#[derive(serde::Serialize)]
struct EventGroup<'a> {
    module: &'a str,
    events: &'a [EventDeclaration],
}

fn action_params(arguments: &Value, allowed: &[&str]) -> Result<Map<String, Value>, ErrorBody> {
    let mut params = arguments
        .as_object()
        .cloned()
        .ok_or_else(|| crate::tool::invalid("arguments", "expected an object"))?;
    params.remove("action");
    if let Some(key) = params.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(crate::tool::invalid(
            key,
            "argument is not accepted for this action",
        ));
    }
    Ok(params)
}

fn reply(summary: String, result: Value) -> Result<Value, ErrorBody> {
    use cortexkit_role_tool_provider::result::{ContentPart, ToolResult};
    let reply = ToolResult::new(vec![ContentPart::text(summary)]).with_structured_content(
        result
            .as_object()
            .cloned()
            .expect("flow action returns an object"),
    );
    serde_json::to_value(reply).map_err(storage)
}

pub(crate) fn wire(error: basal_host::transport::WireError) -> ErrorBody {
    use basal_host::transport::WireError;
    match error {
        WireError::Refused { code, message } => ErrorBody::new(code, message),
        WireError::RefusedDetails {
            code,
            message,
            detail,
        } => ErrorBody::new(code, message).with_detail(detail),
        WireError::Typed(refusal) => {
            let message = refusal
                .message
                .as_deref()
                .unwrap_or_else(|| refusal.message());
            let mut body = ErrorBody::new(refusal.reason.as_str(), message);
            body.detail = refusal.detail;
            body
        }
        other => ErrorBody::new(
            "flow_read_failed",
            format!(
                "Reading the file failed ({other}). Nothing was changed. Try again in a moment."
            ),
        ),
    }
}

fn read_scope(context: &Context) -> Result<ScopeSelector, ErrorBody> {
    let scope = context
        .scope
        .as_ref()
        .filter(|scope| {
            let core_owned = matches!(
                &scope.owner,
                Principal::Reserved { module_id } if basal_host::core_identity::is_core_module(module_id)
            );
            core_owned
                && scope.owner_authorized
                && match scope.kind {
                    ScopeKind::Head => scope
                        .attributes
                        .agent_id
                        .as_ref()
                        .is_some_and(|id| !id.is_empty()),
                    ScopeKind::Ephemeral => scope
                        .scope_ref
                        .strip_prefix("flow-read/")
                        .is_some_and(|suffix| !suffix.is_empty()),
                    _ => false,
                }
        })
        .ok_or_else(|| {
            ErrorBody::new(
                "flow_read_scope_missing",
                "install needs the caller's prefrontal-authorized head or relay file-read scope",
            )
        })?;
    Ok(ScopeSelector::new(
        scope.owner.clone(),
        scope.scope_ref.clone(),
        Some(scope.scope_epoch),
    ))
}

impl Module {
    pub(crate) fn flow_tool(
        &self,
        context: &Context,
        request: &ToolCallRequest,
    ) -> Result<Value, ErrorBody> {
        let mut queued = std::time::Duration::ZERO;
        self.flow_tool_timed(context, request, &mut queued)
            .map_err(InvocationRefusal::into_error)
    }

    pub(crate) fn flow_tool_timed(
        &self,
        context: &Context,
        request: &ToolCallRequest,
        queued: &mut std::time::Duration,
    ) -> Result<Value, InvocationRefusal> {
        self.guard_flow_tool()?;
        let tool = catalog_tool();
        if let Some(pin) = crate::tool::check_pin(request, &tool, &crate::schema_history::VERSIONS)?
        {
            if pin.schema_digest != tool.schema_digest
                && !crate::schema_history::FLOW.contains(&pin.schema_digest)
            {
                return Err(
                    ErrorBody::new("tool_schema_changed", "flow input schema changed")
                        .with_detail(json!({
                            "tool": "flow",
                            "expected": pin.schema_digest,
                            "current": tool.schema_digest,
                        }))
                        .into(),
                );
            }
            if pin.semantics != tool.semantics {
                return Err(
                    ErrorBody::new("tool_semantics_changed", "flow semantics changed").into(),
                );
            }
        }
        let action = request.arguments["action"]
            .as_str()
            .ok_or_else(|| crate::tool::invalid("action", "expected an action"))?;
        let caller = crate::caller::from_route(Some(&context.principal), context.scope.as_ref());
        if action == "install" {
            if let Caller::Agent {
                scope_kind: ScopeKind::Ephemeral,
                scope_ref,
                ..
            } = &caller
                && !scope_ref.starts_with("flow-read/")
                && context
                    .scope
                    .as_ref()
                    .is_some_and(|scope| scope.attributes.run_id.is_some())
            {
                return Err(ErrorBody::new(
                    "flow_install_from_program_unsupported",
                    "Install a flow with a direct flow call, not from inside a code program: \
                     Basal reads your files under your own session, which a program doesn't carry.",
                )
                .into());
            }
            read_scope(context)?;
        }
        let Caller::Agent { agent_id, .. } = &caller else {
            return Err(
                ErrorBody::new("scope_mismatch", "flow needs a core-owned agent scope").into(),
            );
        };
        let carrier = crate::tool::principal(&context.principal)?;
        // Discovery always reads the current catalog, so do not save or replay
        // a result even when the caller supplied a call key.
        if action == "events" {
            return self.flow_events(&request.arguments).map_err(Into::into);
        }
        // One carrier's call_key identifies one invocation and its saved reply,
        // so a duplicate waits here for the first call and gets its reply. No
        // SQLite transaction stays open meanwhile: the call may read files, run
        // a preview or file an approval card.
        //
        // Different calls need no lock against each other. Installs,
        // instances with their limits, disables and enables are each decided
        // in one store transaction, `InstallFiler::serial` keeps two installs
        // of one version from filing two cards, and every preview has a store
        // of its own.
        let queue_start = std::time::Instant::now();
        let call = request.call_key.as_ref().map(|key| {
            self.flow_calls
                .key(format!("{}:{carrier}:{key}", carrier.len()))
        });
        let _serial = call.as_ref().map(crate::key_lock::KeyLock::lock);
        *queued = queue_start.elapsed();
        if let Some(key) = &request.call_key {
            let store = self.rt.store();
            if let Some(answer) = store
                .read(|conn| known_call(conn, &carrier, key, agent_id))
                .map_err(storage)?
            {
                return answer;
            }
            if let Some(answer) = store
                .write(|tx| {
                    if let Some(answer) = known_call(tx, &carrier, key, agent_id)? {
                        return Ok(Some(answer));
                    }
                    tx.execute(
                        "INSERT INTO flow_tool_calls(carrier,call_key,agent) VALUES (?1,?2,?3)",
                        rusqlite::params![carrier, key, agent_id],
                    )?;
                    Ok(None)
                })
                .map_err(storage)?
            {
                return answer;
            }
        }
        let result = self.flow_action(context, &caller, action, &request.arguments);
        if let Some(key) = &request.call_key {
            let encoded = serde_json::to_string(&result).map_err(storage)?;
            let saved_at = self.rt.config().clock.now_ms().max(1);
            self.rt
                .store()
                .write(|tx| {
                    tx.execute(
                        "UPDATE flow_tool_calls SET result=?3,saved_at=?4 WHERE carrier=?1 AND call_key=?2",
                        rusqlite::params![carrier, key, encoded, saved_at],
                    )?;
                    Ok(())
                })
                .map_err(storage)?;
        }
        result.map_err(Into::into)
    }

    fn flow_events(&self, arguments: &Value) -> Result<Value, ErrorBody> {
        let params = action_params(arguments, &["module"])?;
        let requested = params
            .get("module")
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| crate::tool::invalid("module", "expected a module id"))
            })
            .transpose()?;
        let Some(snapshot) = self.flow_transport.cached_catalog_snapshot() else {
            return reply(
                "No current daemon catalog snapshot is available.".into(),
                json!({"modules":[]}),
            );
        };
        let groups: Vec<_> = snapshot
            .modules()
            .filter_map(|(module, entry)| {
                let events = entry.events.as_deref()?;
                (!events.is_empty()).then_some(EventGroup { module, events })
            })
            .collect();
        let selected: &[_] = match requested {
            Some(id) => match groups.iter().find(|group| group.module == id) {
                Some(group) => std::slice::from_ref(group),
                None if snapshot.module(id).is_some() => &[],
                None => {
                    return reply(
                        text::unknown_event_module(id, &groups),
                        json!({"modules":[]}),
                    );
                }
            },
            None => &groups,
        };
        reply(
            text::events(selected, requested),
            json!({"modules":selected}),
        )
    }

    fn read_flow_file(
        &self,
        context: &Context,
        path: &str,
        max: usize,
    ) -> Result<String, ErrorBody> {
        let scope = read_scope(context)?;
        let reply = self
            .flow_transport
            .flow_read_exact(&scope, &context.bind_identity, path)
            .map_err(|error| {
                let mut refusal = wire(error);
                // AFT serves this read only inside the project, although its other
                // tools may let the agent read more. Without the reason an agent
                // that wrote the files to a temporary folder can't correct itself.
                if refusal.code == "file_read_exact_access_denied" {
                    refusal.message = format!(
                        "{} Both files must be inside your project's folder.",
                        refusal.message
                    );
                }
                refusal
            })?;
        let malformed = || malformed_file_read_reply(&reply);
        let size = reply["size"].as_u64().ok_or_else(malformed)?;
        if size > max as u64 {
            return Err(ErrorBody::new(
                "file_read_exact_too_large",
                format!("{path} exceeds {max} bytes"),
            ));
        }
        let encoded = reply["bytes_base64"].as_str().ok_or_else(malformed)?;
        if encoded.len() > max.div_ceil(3) * 4 {
            return Err(ErrorBody::new(
                "file_read_exact_too_large",
                format!("{path} exceeds {max} bytes"),
            ));
        }
        let bytes = STANDARD.decode(encoded).map_err(|_| malformed())?;
        if bytes.len() > max {
            return Err(ErrorBody::new(
                "file_read_exact_too_large",
                format!("{path} exceeds {max} bytes"),
            ));
        }
        if size != bytes.len() as u64 {
            return Err(malformed());
        }
        let digest = format!("{:x}", Sha256::digest(&bytes));
        if reply["sha256"].as_str() != Some(digest.as_str()) {
            return Err(ErrorBody::new(
                "flow_read_digest_mismatch",
                format!("digest mismatch reading {path}"),
            ));
        }
        String::from_utf8(bytes)
            .map_err(|_| ErrorBody::new("invalid_params", format!("{path} is not UTF-8")))
    }

    fn flow_action(
        &self,
        context: &Context,
        caller: &Caller,
        action: &str,
        arguments: &Value,
    ) -> Result<Value, ErrorBody> {
        let (method, allowed): (&str, &[&str]) = match action {
            "install" => ("flow.install", &["script_path", "manifest_path"]),
            "dry_run" => ("flow.dry_run", &["flow_id", "version", "window", "trigger"]),
            "disable" => ("flow.disable", &["flow_id", "reason"]),
            "enable" => ("flow.enable", &["flow_id"]),
            "list" => ("flow.list", &["flow_ids"]),
            "instantiate" => (
                "flow.instantiate",
                &["template", "version", "params", "expires_in"],
            ),
            "end" => ("flow.instance.end", &["flow_id"]),
            _ => return Err(crate::tool::invalid("action", "unknown flow action")),
        };
        let mut params = action_params(arguments, allowed)?;
        if action == "install" {
            let path = |field: &str| {
                params
                    .get(field)
                    .and_then(Value::as_str)
                    .ok_or_else(|| crate::tool::invalid(field, "expected a path"))
            };
            let script = self.read_flow_file(context, path("script_path")?, 1_048_576)?;
            let manifest = self.read_flow_file(context, path("manifest_path")?, 65_536)?;
            params = serde_json::from_value(json!({"script":script,"manifest":manifest}))
                .expect("install arguments");
        }
        let params = Value::Object(params);
        let mut instance = basal_core::templates::InstanceNotes::default();
        let (result, list_text) = if action == "list" {
            self.handle_flow_list(caller, params, true)
        } else if action == "instantiate" {
            self.handle_instantiate(caller, params)
                .map(|(result, notes)| {
                    instance = notes;
                    (result, FlowListText::default())
                })
        } else {
            self.handle(caller, method, params)
                .map(|result| (result, FlowListText::default()))
        }
        .map_err(|error| {
            let mut body = ErrorBody::new(error.code, error.message);
            body.detail = error.detail;
            body
        })?;
        let now = self.rt.config().clock.now_ms();
        let zone = basal_core::schedule::spec::system_zone();
        let install = if action == "install" {
            self.install_text(&result, now, &zone).map_err(storage)?
        } else {
            text::InstallText::default()
        };
        let mut summary = if action == "list" {
            text::list(&result, &list_text, now, &zone)
        } else {
            text::summary(
                action,
                &result,
                instance.persona_managed,
                &install,
                now,
                &zone,
            )
        };
        if instance.extended_for_catch_up {
            summary.push_str(" It ends later than you asked, so that a run missed while the computer was off can still happen.");
        }
        if instance.setup_kept {
            summary.push_str(" Setup won't run again.");
        }
        if action == "instantiate" && result["paused"] == true {
            let flow = result["flow_id"].as_str().unwrap_or_default();
            let words = self
                .paused_words(flow)
                .map_err(|error| ErrorBody::new(error.code, error.message))?;
            summary.push(' ');
            summary.push_str(&words);
        }
        reply(summary, result)
    }

    // Read the serving schedule after approval so retries report its current
    // position rather than calculating a fresh interval from the retry time.
    fn install_text(
        &self,
        result: &Value,
        now: i64,
        zone: &jiff::tz::TimeZone,
    ) -> basal_core::Result<text::InstallText> {
        use basal_core::{install, schedule::table};

        let Some(id) = result["flow_id"].as_str() else {
            return Ok(text::InstallText::default());
        };
        self.rt.store().read(|conn| {
            let mut text = text::InstallText::default();
            if result["state"] == "approved" {
                let approved = install::approved(conn, id)?;
                let current = approved.as_ref().filter(|a| Some(u64::from(a.version)) == result["version"].as_u64());
                let enabled = install::flow(conn, id)?.is_some_and(|f| f.enabled);
                if let Some(approved) = current.filter(|_| enabled) {
                    let schedule = table::load(conn, id)?;
                    let due = schedule.as_ref().and_then(|row| row.next_due);
                    if let Some(at) = due.and_then(|at| text::local_time(at.as_millisecond(), now, zone)) {
                        text.next = format!(" Next run: {at} ({}).", text::zone_name(zone));
                    }
                    let manifest = basal_core::Manifest::parse_stored(&approved.manifest)
                        .map_err(|error| basal_core::CoreError::Corrupt(error.to_string()))?;
                    let events: Vec<_> = manifest.trigger.events.iter().flatten().map(|event| {
                        format!("{}:{} v{} arrives", event.module, event.name, event.version)
                    }).collect();
                    if !events.is_empty() {
                        text.next.push_str(&format!(" It runs when {}.", events.join(" or ")));
                    } else if text.next.is_empty() {
                        text.next.push_str(" No run scheduled.");
                    }
                } else {
                    text.off = true;
                }
            } else if let Some(card) = result["card_id"].as_str() {
                text.reason = conn.query_row(
                    "SELECT json_extract(card,'$.policy_facts[0].value') FROM install_cards WHERE card_id=?1",
                    [card], |row| row.get::<_, Option<String>>(0),
                ).optional()?.flatten();
            }
            Ok(text)
        })
    }
}

#[cfg(test)]
mod tests {
    mod restored_floor;

    use super::*;
    use crate::module::{Hosts, ModuleConfig};
    use crate::pool::{PoolConfig, ProcessSpawner};
    use crate::process::WorkerLaunch;
    use basal_core::Clock;
    use basal_host::transport::{Transport, WireError};
    use basal_host::{MockCatalog, MockConsent, mock::MockHost};
    use cortexkit_role_tool_provider::CallMode;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;
    use subc_protocol::{
        BindIdentity,
        scope::{ScopeAttributes, ScopeStamp},
    };

    mod listing;
    mod ongoing;

    // The description is where a Fonso learns a reminder's params before its
    // first call, so it must name exactly those the published template takes.
    #[test]
    fn the_description_names_every_param_of_a_reminder() {
        let manifest: Value =
            serde_json::from_str(include_str!("../../../templates/remind-at/manifest.json"))
                .unwrap();
        let start = DESCRIPTION.split_once("params {").unwrap().1;
        let example = format!("{{{}}}", start.split_once('}').unwrap().0);
        let example: Value = serde_json::from_str(&example).unwrap();
        let names = |value: &Value| {
            value
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&example), names(&manifest["params"]));
        let id = basal_host::catalog_consumer::map_name("@cortexkit/flow-remind-at").unwrap();
        assert!(DESCRIPTION.contains(&format!("template \"{id}\"")));
    }

    #[test]
    fn file_read_excerpt_escapes_binary_bytes() {
        assert_eq!(escaped_excerpt(b"reply:\0\xff\n"), r"reply:\x00\xff\n");
    }

    /// A new computer has only the guide that this module's own catalog serves,
    /// whose id core makes from the tag: `<module>:<capability>/v<n>` becomes
    /// `tool-<module>-<capability with dashes>-v<n>`. A skill in somebody's own
    /// folder can have the same content under another id and hide a wrong one.
    #[test]
    fn the_description_names_the_guide_that_every_computer_has() {
        let tool = catalog_tool();
        let [tag] = tool.capabilities.as_slice() else {
            panic!("one guide, one tag");
        };
        let id = format!("tool-{}", tag.replace([':', '.', '/'], "-"));
        assert!(
            DESCRIPTION.contains(&format!("read knowhow(id=\"{id}\")")),
            "{id}"
        );
    }

    #[test]
    fn the_description_shows_a_repeated_wake_without_an_end_date() {
        assert!(DESCRIPTION.contains(
            r#"template "cortexkit--flow-remind-every", params {"at":"0 */4 * * *","note":"…"}; runs until you end it."#
        ));
    }

    fn head_context() -> Context {
        Context {
            principal: Principal::Direct,
            scope: Some(
                ScopeStamp::new(
                    Principal::Reserved {
                        module_id: "prefrontal".into(),
                    },
                    "head/fixture",
                    37,
                    ScopeKind::Head,
                )
                .with_attributes(ScopeAttributes::new().with_agent_id(Some("fixture-agent".into())))
                .with_owner_authorized(true),
            ),
            bind_identity: BindIdentity::new("fixture-harness", "fixture-session"),
            call_mode: CallMode::Classic,
            consumer_capabilities: None,
        }
    }

    #[test]
    fn head_scope_read_refuses_non_agent_or_untrusted_scopes() {
        for (owner, authorized, kind, agent) in [
            ("basal", true, ScopeKind::Head, Some("fixture-agent")),
            ("prefrontal", false, ScopeKind::Head, Some("fixture-agent")),
            ("prefrontal", true, ScopeKind::Head, None),
            ("prefrontal", true, ScopeKind::Head, Some("")),
            ("prefrontal", true, ScopeKind::Worker, Some("fixture-agent")),
            (
                "prefrontal",
                true,
                ScopeKind::Ephemeral,
                Some("fixture-agent"),
            ),
        ] {
            let mut context = head_context();
            let scope = context.scope.as_mut().unwrap();
            scope.owner = Principal::Reserved {
                module_id: owner.into(),
            };
            scope.owner_authorized = authorized;
            scope.kind = kind;
            scope.attributes.agent_id = agent.map(str::to_owned);
            assert_eq!(
                read_scope(&context).unwrap_err().code,
                "flow_read_scope_missing",
                "{:?}",
                context.scope
            );
        }
    }

    const SCRIPT: &str = "return { exact: true };\n";
    const MANIFEST: &str = r#"{
        "id":"head-read-fixture", "version":1, "purpose":"Test an exact head-scope install",
        "explanation":"On a pull request review, send the fixture agent a digest. This test flow reads and writes no other data.",
        "trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},
        "sinks":[{"agent":"fixture-agent","digest_max":"piggyback"}]
    }"#;

    #[derive(Default)]
    struct Aft {
        reads: Mutex<Vec<String>>,
        /// Set to make the next read report that it started, then wait.
        pause: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    }

    impl Transport for Aft {
        fn flow_read_exact(
            &self,
            scope: &ScopeSelector,
            identity: &BindIdentity,
            path: &str,
        ) -> Result<Value, WireError> {
            assert_eq!(
                scope.owner,
                Principal::Reserved {
                    module_id: "prefrontal".into()
                }
            );
            assert_eq!(scope.scope_ref, "head/fixture");
            assert_eq!(scope.scope_epoch, Some(37));
            assert_eq!(
                *identity,
                BindIdentity::new("fixture-harness", "fixture-session")
            );
            self.reads.lock().unwrap().push(path.to_owned());
            let pause = self.pause.lock().unwrap().take();
            if let Some((started, resume)) = pause {
                started.send(()).unwrap();
                resume.recv().unwrap();
            }
            let bytes = match path {
                "flows/sample.js" => SCRIPT,
                "flows/sample.json" => MANIFEST,
                other => panic!("unexpected file read: {other}"),
            }
            .as_bytes();
            Ok(
                json!({"bytes_base64":STANDARD.encode(bytes),"size":bytes.len(),"sha256":format!("{:x}", Sha256::digest(bytes))}),
            )
        }

        fn catalog(&self) -> Result<Value, WireError> {
            Ok(json!({"modules":[]}))
        }

        fn management(&self, module: &str, op: &str, _: Value) -> Result<Value, WireError> {
            panic!("unexpected management call: {module}.{op}");
        }

        fn tool(&self, module: &str, name: &str, _: Value, _: &str) -> Result<Value, WireError> {
            panic!("unexpected tool call: {module}.{name}");
        }
    }

    fn start(dir: &std::path::Path, transport: Arc<dyn Transport>, clock: Clock) -> Module {
        start_with_catalog(dir, transport, clock, Arc::new(MockCatalog::standard()))
    }

    fn start_with_catalog(
        dir: &std::path::Path,
        transport: Arc<dyn Transport>,
        clock: Clock,
        catalog: Arc<MockCatalog>,
    ) -> Module {
        let mut pool = PoolConfig::new(dir.join("unused-worker"), WorkerLaunch::Plain);
        pool.warm_spares = 0;
        let spawner = Arc::new(ProcessSpawner::new(&pool));
        catalog.add_named_agent("fixture-agent", "Fixture Agent");
        Module::start(
            ModuleConfig {
                store_path: dir.join("store.db"),
                durability: basal_core::Durability::throwaway(),
                runtime: basal_core::Config {
                    clock,
                    ..Default::default()
                },
                pool,
                engine: Default::default(),
                dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry-run")),
            },
            Hosts {
                host: Arc::new(MockHost::new()),
                transport,
                catalog,
                consent: Arc::new(MockConsent::new()),
                hooks: Arc::new(basal_core::NoHooks),
            },
            spawner,
        )
        .unwrap()
    }

    #[test]
    fn head_scope_read_installs_exact_files_without_a_relay_scope() {
        let dir = basal_testkit::harness::scratch("flow-head-read");
        let aft = Arc::new(Aft::default());
        let module = start(&dir, aft.clone(), Clock::system());
        let request = serde_json::from_value(json!({"name":"flow","arguments":{
            "action":"install","script_path":"flows/sample.js","manifest_path":"flows/sample.json"
        }}))
        .unwrap();
        let reply = module
            .handle_tool(&head_context(), request, Duration::ZERO)
            .unwrap();
        let result = &reply["structuredContent"];
        assert_eq!(result["outcome"], "card_raised");
        assert_eq!(result["flow_id"], "head-read-fixture");
        assert_eq!(
            result["code_hash"],
            basal_core::ids::hex(&basal_core::ids::code_hash(SCRIPT, MANIFEST))
        );
        assert_eq!(
            *aft.reads.lock().unwrap(),
            ["flows/sample.js", "flows/sample.json"]
        );
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn own_flow_install_reports_the_next_local_run_or_event() {
        let dir = basal_testkit::harness::scratch("flow-install-next");
        let module = start(&dir, Arc::new(Aft::default()), Clock::manual(0));
        let zone = jiff::tz::db().get("America/New_York").unwrap();
        let base: Value = serde_json::from_str(MANIFEST).unwrap();
        for (id, trigger, next) in [
            (
                "interval",
                json!({"schedule":{"interval":"1h"}}),
                " Next run: today at 20:00 (America/New_York).",
            ),
            (
                "cron",
                json!({"schedule":{"cron":"0 2 * * *","tz":"UTC"}}),
                " Next run: today at 21:00 (America/New_York).",
            ),
            (
                "event",
                base["trigger"].clone(),
                " It runs when plexus:pull_request_review v1 arrives.",
            ),
        ] {
            let mut manifest = base.clone();
            manifest["id"] = json!(id);
            manifest["trigger"] = trigger;
            let installed = module
                .rt
                .install(&basal_core::InstallRequest {
                    script: SCRIPT.into(),
                    manifest: manifest.to_string(),
                    author: "fixture-agent".into(),
                    loop_override: false,
                })
                .unwrap();
            module
                .rt
                .approve(id, 1, &installed.code_hash, "fixture")
                .unwrap();
            for new in [true, false] {
                let result = json!({"flow_id":id,"version":1,"state":"approved","new":new});
                let install = module.install_text(&result, 0, &zone).unwrap();
                let words = if new { "is on" } else { "unchanged" };
                let response = text::summary("install", &result, false, &install, 0, &zone);
                assert_eq!(response, format!("{id} v1 {words}.{next}"));
            }
        }
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn installing_the_approved_version_of_a_removed_flow_says_that_it_stays_removed() {
        const NOTE: &str = "The operator removed this automation, and this version stays removed. Install a new version to ask them for it again.";
        for approved_by in ["card", "policy"] {
            let dir = basal_testkit::harness::scratch(&format!("flow-stays-removed-{approved_by}"));
            let module = start(&dir, Arc::new(Aft::default()), Clock::system());
            let install = || {
                let request = serde_json::from_value(json!({"name":"flow","arguments":{
                    "action":"install","script_path":"flows/sample.js","manifest_path":"flows/sample.json"
                }}))
                .unwrap();
                module.flow_tool(&head_context(), &request).unwrap()
            };
            install();
            let hash = basal_core::ids::code_hash(SCRIPT, MANIFEST);
            module
                .rt
                .approve("head-read-fixture", 1, &hash, "fixture-approval")
                .unwrap();
            if approved_by == "policy" {
                module
                    .rt
                    .store()
                    .write(|tx| {
                        tx.execute_batch(
                            "UPDATE installs SET approval_kind='policy',approval_rule='self';
                             DELETE FROM install_cards;",
                        )?;
                        Ok(())
                    })
                    .unwrap();
            }
            let first_line = |reply: &Value| {
                let text = reply["content"][0]["text"].as_str().unwrap();
                text.lines().next().unwrap().to_owned()
            };
            let before = install();
            assert!(before["structuredContent"].get("note").is_none());
            assert!(!first_line(&before).contains("removed"));

            module.rt.uninstall_flow("head-read-fixture").unwrap();
            let reply = install();
            let result = &reply["structuredContent"];
            assert_eq!(result["state"], "approved");
            assert_eq!(result["outcome"], "approved");
            assert_eq!(result["approval"]["kind"], approved_by);
            assert_eq!(result["note"], NOTE);
            assert_eq!(
                first_line(&reply),
                "head-read-fixture v1 stays removed. Install a new version to ask for approval again."
            );
            drop(module);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn a_repeat_after_a_day_says_that_the_reply_is_gone_and_does_nothing() {
        let dir = basal_testkit::harness::scratch("flow-old-reply");
        let aft = Arc::new(Aft::default());
        let clock = Clock::manual(1_000);
        let module = start(&dir, aft.clone(), clock.clone());
        let install = || {
            let request = serde_json::from_value(json!({"name":"flow","call_key":"once","arguments":{
                "action":"install","script_path":"flows/sample.js","manifest_path":"flows/sample.json"
            }}))
            .unwrap();
            module.flow_tool(&head_context(), &request)
        };
        let first = install().unwrap();
        clock.advance(23 * 60 * 60 * 1000);
        module.rt.enforce_deadlines().unwrap();
        assert_eq!(install().unwrap(), first);
        clock.advance(2 * 60 * 60 * 1000);
        module.rt.enforce_deadlines().unwrap();
        for _ in 0..2 {
            let error = install().unwrap_err();
            assert_eq!(error.code, "outcome_unknown");
            assert_eq!(
                error.message,
                "This flow call finished earlier, but Basal keeps a reply for 24 hours only. Look at what it did before repeating it."
            );
        }
        assert_eq!(
            aft.reads.lock().unwrap().len(),
            2,
            "the files are read once"
        );
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_slow_flow_call_holds_up_only_a_repeat_of_itself() {
        let dir = basal_testkit::harness::scratch("flow-slow-call");
        let aft = Arc::new(Aft::default());
        let module = Arc::new(start(&dir, aft.clone(), Clock::system()));
        let call = |key: Option<&str>, arguments: Value| {
            let mut request = json!({"name":"flow","arguments":arguments});
            if let Some(key) = key {
                request["call_key"] = json!(key);
            }
            let request = serde_json::from_value(request).unwrap();
            let (done, reply) = mpsc::channel();
            let module = module.clone();
            std::thread::spawn(move || {
                let result = module.flow_tool(&head_context(), &request);
                drop(module);
                let _ = done.send(result);
            });
            reply
        };
        let install = json!({
            "action":"install","script_path":"flows/sample.js","manifest_path":"flows/sample.json"
        });
        let (started, reading) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        *aft.pause.lock().unwrap() = Some((started, paused));
        let wait = Duration::from_secs(60);
        let slow = call(Some("slow"), install.clone());
        reading.recv_timeout(wait).unwrap();

        for key in [None, Some("other")] {
            call(key, json!({"action":"list"}))
                .recv_timeout(wait)
                .expect("a list waited for another call's install")
                .unwrap();
        }
        let repeat = call(Some("slow"), install);
        assert!(
            repeat.recv_timeout(Duration::from_millis(200)).is_err(),
            "a repeat answered before the call it repeats"
        );
        resume.send(()).unwrap();
        let first = slow.recv_timeout(wait).unwrap().unwrap();
        assert_eq!(repeat.recv_timeout(wait).unwrap().unwrap(), first);
        assert_eq!(
            aft.reads.lock().unwrap().len(),
            2,
            "the files are read once"
        );
        drop(module);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
