//! Policy and frozen-request preparation shared by log-backed activation services.
use crate::{
    authorize::{self, Refusal, codes},
    manifest::{Audience, Manifest},
    run_store_sql::LiveRun,
    runs::Lease,
    runtime::Runtime,
};
use basal_proto::{CallKind, HostCall, JsonText, Primitive};
use serde_json::{Value, json};
use std::time::Duration;

/// A call ready to journal, including a board call waiting for its registry read.
#[derive(Debug, Default)]
pub(crate) struct Prepared {
    /// Prepared dispatch bytes, rather than the script's arguments. Absent
    /// while a board or targeted call's agent registry read is deferred.
    pub(crate) request: Option<JsonText>,
    pub(crate) classify_cost: bool,
    pub(crate) args: Option<Value>,
    /// A failed agent registry read is retried without dispatching the call.
    pub(crate) deferred: Option<basal_host::flow_refusal::FlowRefusal>,
}

/// Prepare approved requests from the owning actor snapshot. Targeted module
/// calls count stable agent ids in frozen requests to enforce max_targets.
pub(crate) struct CallPreparation<'a> {
    pub(crate) rt: &'a Runtime,
    pub(crate) lease: &'a Lease,
    pub(crate) live: &'a LiveRun,
    pub(crate) code_hash: &'a [u8; 32],
    /// Absent before the first claim and once the run has ended.
    pub(crate) deadline_at: Option<i64>,
    /// The approved manifest of the run's version, bound to the run.
    pub(crate) manifest: &'a Manifest,
    /// The lasting id of the Fonso that installed the version under its own
    /// name. Its flow without an audience may name only itself, which the
    /// install checked. So every name in such a manifest means this Fonso, also
    /// after it was renamed and its old name went to another one.
    pub(crate) owner: Option<&'a str>,
    /// The saved policies of the run's version. Only `Op` calls need them.
    pub(crate) tool_policies: Option<&'a crate::classify_cost::ToolPolicies>,
    /// The run as copied under its actor; preparation itself runs without it.
    pub(crate) view: &'a crate::run_driver::PrepareView,
}

pub(crate) fn disabled_refusal() -> Refusal {
    Refusal::new(
        codes::FLOW_DISABLED,
        "the flow is disabled; it makes no new calls",
    )
}

impl CallPreparation<'_> {
    fn sink_identity(&self) -> std::result::Result<basal_host::core_host::FlowIdentity, Refusal> {
        self.rt
            .sink_identity(
                &self.live.flow_id,
                self.live.flow_version,
                &self.live.run_id,
            )
            .map_err(|error| Refusal::denied(error.to_string()))?
            .ok_or_else(|| Refusal::denied("core calls require an approved install identity"))
    }

    fn board_read_audience(
        &self,
        manifest: &Manifest,
        owner: Option<&str>,
    ) -> std::result::Result<Value, Refusal> {
        let unavailable = |message| {
            Refusal::new(
                basal_host::flow_refusal::RefusalReason::SinkAudienceUnavailable.as_str(),
                message,
            )
            .retryable()
        };
        let mut agents = match &manifest.audience {
            Some(Audience::Global {}) => return Ok(json!({"all": true})),
            Some(Audience::Agent { id }) if !id.starts_with('$') && !id.is_empty() => {
                vec![id.clone()]
            }
            Some(Audience::Agent { .. }) => {
                return Err(Refusal::denied("board.read has no approved agent id"));
            }
            Some(Audience::Workspace { id }) => {
                let failed =
                    "board.read workspace audience unavailable: fleet identity read failed";
                let remaining_ms = self
                    .deadline_at
                    .map(|deadline| deadline.saturating_sub(self.rt.config.clock.now_ms()))
                    .filter(|ms| *ms > 0)
                    .ok_or_else(|| unavailable(failed))?;
                // Preparation runs outside the run actor and store transactions. Read
                // live membership only for a new intent, not on recovery of a saved one.
                let agents = self
                    .rt
                    .catalog()
                    .workspace_agents(id, Duration::from_millis(remaining_ms as u64))
                    .map_err(|_| unavailable(failed))?;
                if agents.is_empty() {
                    return Err(unavailable(
                        "board.read workspace audience unavailable: workspace has no live agents",
                    ));
                }
                agents
            }
            None => {
                let grants = manifest
                    .board_read
                    .iter()
                    .map(String::as_str)
                    .filter(|id| !id.starts_with('$') && !id.is_empty())
                    .collect::<Vec<_>>();
                if grants.is_empty() {
                    return Err(Refusal::denied("board.read has no approved board audience"));
                }
                if let Some(author) = self.owner {
                    return Ok(json!({"agents": [owner.unwrap_or(author)]}));
                }
                let agents = self
                    .rt
                    .catalog()
                    .resolve_agents(&grants)
                    .map_err(|_| {
                        unavailable("board.read could not resolve approved board targets")
                    })?
                    .into_iter()
                    .flatten()
                    // An agent's named grant cannot follow a reassigned alias to a new owner.
                    .filter(|id| owner.is_none_or(|owner| owner == id))
                    .collect::<Vec<_>>();
                if agents.is_empty() {
                    return Err(unavailable("board.read has no live approved board targets"));
                }
                agents
            }
        };
        agents.sort_unstable();
        agents.dedup();
        Ok(json!({"agents": agents}))
    }

    /// Checks argument size and the approved grant before preparing a request.
    pub(crate) fn prepare(&self, call: &HostCall) -> std::result::Result<Prepared, Refusal> {
        let cap = self.rt.config.limits.max_arg_bytes;
        if call.args.len() > cap {
            return Err(Refusal::new(
                codes::TOO_LARGE,
                format!(
                    "arguments of {} bytes exceed the cap of {cap}",
                    call.args.len()
                ),
            ));
        }
        let mut args: Value = serde_json::from_str(call.args.as_str())
            .map_err(|_| Refusal::new(codes::INVALID_ARGUMENTS, "arguments are not JSON"))?;
        let manifest = self.manifest;
        if matches!(
            call.kind,
            CallKind::Primitive(
                Primitive::SinkDigest
                    | Primitive::SinkStatus
                    | Primitive::SinkBoard
                    | Primitive::Facts
            )
        ) && args["agent"] == "$self"
            && let Some(agent) = self.live.self_input["agent_id"].as_str()
        {
            args["agent"] = Value::String(agent.to_owned());
        }
        // Before the board target is looked up in the registry, so a
        // placeholder is refused for what it is rather than as an unknown agent.
        authorize::placeholder_target(manifest, &call.kind, &args)?;
        let owner = self.owner.filter(|_| manifest.audience.is_none());
        let resolved_manifest = if matches!(call.kind, CallKind::Primitive(Primitive::SinkBoard))
            && !manifest.board.is_empty()
        {
            let target = args["agent"].as_str().ok_or_else(|| {
                Refusal::new(
                    codes::INVALID_ARGUMENTS,
                    "sink.board needs an agent reference",
                )
            })?;
            // A name from the owner's own manifest needs no lookup. Any other
            // one may still be the owner's present name.
            let names_owner = owner
                .filter(|_| manifest.board.iter().any(|grant| grant.agent == target))
                .map(|owner| vec![Some(owner.to_owned())]);
            let mut refs = vec![target];
            if manifest.audience.is_none() && owner.is_none() {
                refs.extend(manifest.board.iter().map(|grant| grant.agent.as_str()));
            }
            // Resolve the target and every grant from the same registry read,
            // so aliases are compared as stable ids without a second lookup.
            let resolved =
                match names_owner.map_or_else(|| self.rt.catalog().resolve_agents(&refs), Ok) {
                    Ok(ids) if ids.len() == refs.len() => ids,
                    _ => {
                        return Ok(Prepared {
                            deferred: Some(basal_host::flow_refusal::FlowRefusal::new(
                                basal_host::flow_refusal::RefusalReason::SinkBoardTargetUnavailable,
                                basal_host::subc_catalog::CORE,
                                "agent.list",
                            )),
                            args: Some(args),
                            ..Prepared::default()
                        });
                    }
                };
            let agent = resolved[0].as_ref().ok_or_else(|| {
                Refusal::new(
                    "sink_board_target_not_granted",
                    "board target is not in the agent registry",
                )
            })?;
            args["agent"] = Value::String(agent.clone());
            let mut resolved_manifest = manifest.clone();
            if let Some(owner) = owner {
                for grant in &mut resolved_manifest.board {
                    grant.agent = owner.to_owned();
                }
            } else if manifest.audience.is_none() {
                resolved_manifest.board = manifest
                    .board
                    .iter()
                    .zip(&resolved[1..])
                    .filter_map(|(grant, id)| {
                        id.as_ref().map(|id| {
                            let mut grant = grant.clone();
                            grant.agent = id.clone();
                            grant
                        })
                    })
                    .collect();
            }
            Some(resolved_manifest)
        } else {
            None
        };
        let manifest = resolved_manifest.as_ref().unwrap_or(manifest);
        if matches!(call.kind, CallKind::Primitive(Primitive::SinkDigest))
            && args.get("withdraw").and_then(Value::as_bool) != Some(true)
            && args.get("action").is_none_or(Value::is_null)
            && let Some(cap) = args
                .get("agent")
                .and_then(Value::as_str)
                .and_then(|agent| manifest.digest_cap(agent))
        {
            args["action"] = serde_json::to_value(cap)
                .map_err(|e| Refusal::new(codes::INVALID_ARGUMENTS, e.to_string()))?;
        }
        if let Err(refusal) = authorize::check(
            manifest,
            &self.rt.config.shell_denylist,
            self.rt.catalog(),
            &call.kind,
            &args,
        ) {
            use basal_host::flow_refusal::{FlowRefusal, RefusalReason};
            let reason = if refusal.code == RefusalReason::ProviderNotCatalogued.as_str() {
                RefusalReason::ProviderNotCatalogued
            } else if refusal.code == RefusalReason::CatalogUnavailable.as_str() {
                RefusalReason::CatalogUnavailable
            } else {
                return Err(refusal);
            };
            let (CallKind::Op { module, op } | CallKind::OpFor { module, op }) = &call.kind else {
                return Err(refusal);
            };
            // Authorization has not built or sent a request. Recheck the live
            // declaration after the same readiness backoff as scope registration.
            return Ok(Prepared {
                deferred: Some(FlowRefusal::new(reason, module, op)),
                args: Some(args),
                ..Prepared::default()
            });
        }
        if let Some(owner) = owner
            && matches!(
                call.kind,
                CallKind::Primitive(
                    Primitive::SinkDigest | Primitive::SinkStatus | Primitive::Facts
                )
            )
        {
            args["agent"] = Value::String(owner.to_owned());
        }
        if matches!(
            call.kind,
            CallKind::Primitive(Primitive::SinkNoticeSend | Primitive::SinkNoticeResolve)
        ) && !self
            .rt
            .shared
            .host
            .supports_core_capability(basal_host::core_host::FLOW_NOTICE_V1)
        {
            return Err(Refusal::new(
                codes::NOTICE_UNSUPPORTED,
                "prefrontal does not currently advertise flow-notice/v1",
            ));
        }
        if matches!(call.kind, CallKind::Primitive(Primitive::SinkWaitResolve))
            && !self
                .rt
                .shared
                .host
                .supports_core_capability(basal_host::core_host::FLOW_WAIT_RESOLVE_V1)
        {
            return Err(Refusal::new(
                "wait_resolve_unsupported",
                "prefrontal does not currently advertise flow-wait-resolve/v1",
            ));
        }
        if matches!(call.kind, CallKind::Primitive(Primitive::SinkRoomPost))
            && !self
                .rt
                .shared
                .host
                .supports_core_capability(basal_host::core_host::FLOW_ROOM_POST_V1)
        {
            return Err(Refusal::new(
                codes::ROOM_POST_UNSUPPORTED,
                "prefrontal does not currently advertise flow-room-post/v1",
            ));
        }
        if matches!(call.kind, CallKind::Primitive(Primitive::SinkDigest))
            && args.get("withdraw").and_then(Value::as_bool) != Some(true)
            && args
                .get("options")
                .and_then(|options| options.get("replace_key"))
                .is_some()
            && !self
                .rt
                .shared
                .host
                .supports_core_capability(basal_host::core_host::FLOW_DIGEST_REPLACE_KEY_V1)
        {
            return Err(Refusal::new(
                codes::DIGEST_REPLACE_KEY_UNSUPPORTED,
                "prefrontal does not currently advertise flow-digest-replace-key/v1",
            ));
        }
        if matches!(call.kind, CallKind::Primitive(Primitive::SinkDigest))
            && args.get("withdraw").and_then(Value::as_bool) == Some(true)
            && !self
                .rt
                .shared
                .host
                .supports_core_capability(basal_host::core_host::FLOW_DIGEST_WITHDRAW_V1)
        {
            return Err(Refusal::new(
                codes::DIGEST_WITHDRAW_UNSUPPORTED,
                "prefrontal does not currently advertise flow-digest-withdraw/v1",
            ));
        }
        if !matches!(call.kind, CallKind::OpFor { .. }) {
            let route = self
                .rt
                .run_route(
                    &self.live.flow_id,
                    Some(self.live.flow_version),
                    &self.live.run_id,
                )
                .map_err(|error| Refusal::denied(error.to_string()))?;
            self.rt
                .shared
                .host
                .provider_ready(&route, &call.kind)
                .map_err(|refusal| {
                    if refusal.reason == basal_host::flow_refusal::RefusalReason::NoFlowScope {
                        self.rt.warn_missing_flow_scope(
                            &self.live.flow_id,
                            &self.live.run_id,
                            &route,
                            &refusal.provider,
                            &refusal.action,
                            None,
                        );
                    }
                    let mut rejected = Refusal::new(refusal.reason.as_str(), refusal.message());
                    rejected.module = Some(refusal.provider);
                    rejected
                })?;
        }
        let classify_cost = match &call.kind {
            CallKind::Op { module, op } => {
                // A legacy grant's saved policy is keyed by the spelling
                // that was approved, even when the request routes to prefrontal.
                let policy = self.tool_policies.and_then(|policies| {
                    policies.get(&(module.clone(), op.clone())).or_else(|| {
                        if module == basal_host::core_identity::CORE_MODULE
                            && manifest.legacy_prefrontal_ops.contains(op)
                        {
                            policies.get(&(crate::manifest::LEGACY_PREFRONTAL.into(), op.clone()))
                        } else {
                            None
                        }
                    })
                });
                match policy {
                    Some(crate::classify_cost::ToolPolicy::Classify) => true,
                    Some(
                        crate::classify_cost::ToolPolicy::Ordinary
                        | crate::classify_cost::ToolPolicy::LegacyOrdinary,
                    ) => false,
                    None => {
                        return Err(Refusal::new(
                            "tool_policy_missing",
                            "the approved version has no saved policy for this op",
                        ));
                    }
                }
            }
            _ => false,
        };
        let prepared: std::result::Result<Prepared, Refusal> = match &call.kind {
            CallKind::Op { .. } if classify_cost => {
                if manifest.model_cost_usd.is_none() {
                    return Err(Refusal::new(
                        "model_cost_cap_required",
                        "the manifest grants no model tool dollar cap",
                    ));
                }
                Ok(Prepared {
                    classify_cost: true,
                    ..Prepared::default()
                })
            }
            CallKind::Op { module, op }
                if basal_host::core_host::is_core_carrier_op(module, op) =>
            {
                let object = args.as_object_mut().ok_or_else(|| {
                    Refusal::new(
                        codes::INVALID_ARGUMENTS,
                        "core carrier arguments must be an object",
                    )
                })?;
                if [
                    "stamp",
                    "flow_id",
                    "flow_version",
                    "flow_install_id",
                    "code_hash",
                    "agent_id",
                ]
                .iter()
                .any(|field| object.contains_key(*field))
                {
                    return Err(Refusal::new(
                        codes::INVALID_ARGUMENTS,
                        "scripts cannot supply an approved-install stamp",
                    ));
                }
                if op == "board.read" && object.contains_key("audience") {
                    return Err(Refusal::new(
                        codes::INVALID_ARGUMENTS,
                        "scripts cannot supply a board.read audience",
                    ));
                }
                let identity = self.sink_identity()?;
                if op == "board.waits_on_me" && identity.agent_id.is_none() {
                    return Err(Refusal::denied(
                        "board.waits_on_me requires an agent-scoped flow identity",
                    ));
                }
                if op == "board.read" {
                    let audience =
                        self.board_read_audience(manifest, identity.agent_id.as_deref())?;
                    object.insert("audience".into(), audience);
                }
                // Freeze the stamp and any audience before journaling. Replays
                // must not use a newer install or a different fleet membership.
                object.insert("stamp".into(), identity.stamp());
                let request = JsonText::new(args.to_string())
                    .map_err(|e| Refusal::new(codes::TOO_LARGE, e.to_string()))?;
                Ok(Prepared {
                    request: Some(request),
                    ..Prepared::default()
                })
            }
            CallKind::OpFor { .. } => {
                if let CallKind::OpFor { module, op } = &call.kind
                    && basal_host::core_host::is_core_carrier_op(module, op)
                {
                    return Err(Refusal::new(
                        codes::INVALID_ARGUMENTS,
                        "core carrier ops do not accept the for option",
                    ));
                }
                let name = args
                    .get("for")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Refusal::new(codes::INVALID_ARGUMENTS, "for must name an agent")
                    })?;
                let agent = match self.rt.catalog().agent_id(name) {
                    Ok(Some(agent)) => agent,
                    Ok(None) => {
                        return Err(Refusal::new(
                            "sink_audience_unavailable",
                            "target agent is not in the agent registry",
                        ));
                    }
                    // A failed registry read is not evidence that the target is
                    // unknown. Defer the provably unsent call with the same
                    // durable backoff, bounded by the run deadline, that core's
                    // own transient audience refusal uses.
                    Err(_) => {
                        return Ok(Prepared {
                            deferred: Some(basal_host::flow_refusal::FlowRefusal::new(
                                basal_host::flow_refusal::RefusalReason::SinkAudienceUnavailable,
                                basal_host::subc_catalog::CORE,
                                "agent.list",
                            )),
                            args: Some(args),
                            ..Prepared::default()
                        });
                    }
                };
                let targets = self.view.op_for_targets.iter().cloned().collect::<Vec<_>>();
                if !targets.contains(&agent) && targets.len() >= manifest.max_targets as usize {
                    return Err(Refusal::new(
                        "too_many_targets",
                        "distinct target limit reached",
                    ));
                }
                let version = self.live.flow_version;
                let expires_at_ms = self
                    .deadline_at
                    .ok_or_else(|| Refusal::denied("target calls require a run deadline"))?;
                let request = JsonText::new(serde_json::json!({"agent":agent,"version":version,"expires_at_ms":expires_at_ms,"args":args.get("args").unwrap_or(&Value::Null)}).to_string())
                    .map_err(|e| Refusal::new(codes::TOO_LARGE,e.to_string()))?;
                Ok(Prepared {
                    request: Some(request),
                    ..Prepared::default()
                })
            }
            CallKind::Primitive(Primitive::SinkWaitResolve) => {
                // Freeze the approved identity and outcome before sending. A
                // lost reply must reuse the same payload and receipt on retry.
                let mut value = serde_json::json!({
                    "stamp": self.sink_identity()?.stamp(),
                    "outcome":args["outcome"],
                });
                if let Some(note) = args.get("note") {
                    value["note"] = note.clone();
                }
                Ok(Prepared {
                    request: Some(
                        JsonText::new(value.to_string())
                            .map_err(|e| Refusal::new(codes::TOO_LARGE, e.to_string()))?,
                    ),
                    ..Prepared::default()
                })
            }
            CallKind::Primitive(Primitive::SinkNoticeSend | Primitive::SinkNoticeResolve) => {
                // Freeze only the supplied fields with the approved stamp. In
                // particular, omitted body/resolution must not become null.
                let mut value = args.clone();
                value["stamp"] = self.sink_identity()?.stamp();
                Ok(Prepared {
                    request: Some(
                        JsonText::new(value.to_string())
                            .map_err(|e| Refusal::new(codes::TOO_LARGE, e.to_string()))?,
                    ),
                    ..Prepared::default()
                })
            }
            CallKind::Primitive(Primitive::SinkRoomPost) => {
                // Freeze the approved identity, room, text and mentions before
                // sending, so a retry after a lost reply posts the same
                // message under the same receipt instead of a newer install's.
                // Core requires a list, so a post that names no one (options
                // omitted, or `mentions: []`) sends an empty one.
                let mentions = match args.get("mentions") {
                    Some(list @ Value::Array(_)) => list.clone(),
                    _ => Value::Array(Vec::new()),
                };
                let value = serde_json::json!({
                    "stamp": self.sink_identity()?.stamp(),
                    "room_id":args["room_id"], "text":args["text"], "mentions":mentions,
                });
                Ok(Prepared {
                    request: Some(
                        JsonText::new(value.to_string())
                            .map_err(|e| Refusal::new(codes::TOO_LARGE, e.to_string()))?,
                    ),
                    ..Prepared::default()
                })
            }
            CallKind::Primitive(Primitive::SinkBoard) => {
                // Record the approved flow identity and board operation before
                // sending, so recovery cannot switch to a newer install. The
                // host adds receipt_key from this call's journal idempotency key
                // so core can return the original result after a lost reply.
                let value = serde_json::json!({
                    "stamp": self.sink_identity()?.stamp(),
                    "agent":args["agent"], "operation":args["operation"],
                });
                Ok(Prepared {
                    request: Some(
                        JsonText::new(value.to_string())
                            .map_err(|e| Refusal::new(codes::TOO_LARGE, e.to_string()))?,
                    ),
                    ..Prepared::default()
                })
            }
            CallKind::Primitive(
                p @ (Primitive::SinkDigest | Primitive::SinkStatus | Primitive::Facts),
            ) => {
                let version = self.live.flow_version;
                let due_at = match self.live.trigger.get("due").and_then(Value::as_str) {
                    Some(due) => due
                        .parse::<jiff::Timestamp>()
                        .map_err(|_| {
                            Refusal::new(codes::INVALID_ARGUMENTS, "invalid schedule due time")
                        })?
                        .as_millisecond(),
                    None => self.live.admitted_at,
                };
                // Store the entire core request with the intent so a restart
                // reuses its timestamps instead of sampling a new clock.
                let mut value = if *p == Primitive::Facts {
                    basal_host::core_host::facts_intent(&args, &self.live.flow_id, version)
                } else {
                    basal_host::core_host::intent(
                        *p,
                        &args,
                        basal_host::core_host::IntentContext {
                            identity: self.sink_identity()?,
                            run_id: &self.lease.run_id,
                            position: call.position,
                            due_at,
                            created_at: self.rt.config.clock.now_ms(),
                        },
                    )
                };
                // The reader sees this name instead of the flow's id.
                if *p == Primitive::SinkDigest
                    && args["withdraw"] != true
                    && let Some(title) = &manifest.title
                    && self
                        .rt
                        .shared
                        .host
                        .supports_core_capability(basal_host::core_host::FLOW_DIGEST_TITLE_V1)
                {
                    value["flow_title"] = Value::String(
                        self.digest_instance_title(manifest, &args)
                            .unwrap_or_else(|| title.clone()),
                    );
                }
                let request = JsonText::new(value.to_string())
                    .map_err(|e| Refusal::new(codes::INVALID_ARGUMENTS, e.to_string()))?;
                Ok(Prepared {
                    request: Some(request),
                    args: None,
                    ..Prepared::default()
                })
            }
            CallKind::Primitive(p) if p.is_builtin() => {
                // The scope travels with the call, so the host checks the
                // same scope again at the moment it acts, and a resend after
                // a crash carries the scope the call was approved under.
                let grant = authorize::builtin_grant(manifest, *p, &args)?;
                let mut envelope = basal_host::builtins::envelope(&args, &grant);
                if *p == Primitive::NetFetch && args["options"].get("secret").is_some() {
                    envelope["flow_code_hash"] = serde_json::json!(crate::ids::hex(self.code_hash));
                    envelope["credential"] =
                        serde_json::json!({"name":args["options"]["secret"],"value":"[secret]"});
                }
                let request = JsonText::new(envelope.to_string())
                    .map_err(|e| Refusal::new(codes::INVALID_ARGUMENTS, e.to_string()))?;
                Ok(Prepared {
                    request: Some(request),
                    args: None,
                    ..Prepared::default()
                })
            }
            _ => Ok(Prepared::default()),
        };
        Ok(Prepared {
            args: Some(args),
            ..prepared?
        })
    }

    fn digest_instance_title(&self, manifest: &Manifest, args: &Value) -> Option<String> {
        // A non-template run has no bound settings to display. Admission
        // freezes the instance owner and bindings. A broadcast (or
        // a digest for another agent) must not disclose those bindings.
        let owner = self.live.self_input["agent_id"].as_str()?;
        if !self.live.params_input.is_object() {
            return None;
        }
        let private_audience = match &manifest.audience {
            None => true,
            Some(Audience::Agent { id }) => id == owner,
            _ => false,
        };
        if private_audience && args["agent"].as_str() == Some(owner) {
            crate::display::instance_title(&manifest.id, &self.live.params_input)
        } else {
            None
        }
    }
}
