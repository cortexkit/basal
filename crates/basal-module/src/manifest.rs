//! The subc manifest, built in Rust so the binary and its declaration cannot
//! drift: `ck-basal --manifest` prints exactly what `serve` registers.

use serde_json::json;
use subc_protocol::PROTOCOL_VERSION;
use subc_protocol::manifest::{
    BuildGitShaSource, Concurrency, EventDeclaration, GitTreeState, ManagementOperation,
    ManagementOperationKind, ManifestProvenance, ModuleManifest, ProviderRole,
    build_provenance_from_source,
};

/// The id the daemon serves basal under. subc stamps a reserved module's
/// routes with `reserved:<module id>`, so this is what makes basal's
/// principal in the fleet `reserved:basal`. The daemon also derives the
/// module's store path from it, so it never changes once deployed.
pub const MODULE_ID: &str = "basal";

/// Every op basal serves, with whether it changes anything and what it does.
pub const OPERATIONS: &[(&str, ManagementOperationKind, &str)] = &[
    (
        "attribution.read",
        ManagementOperationKind::Query,
        "Replay permanent ownership facts in sequence order; reserved:astrocyte only.",
    ),
    (
        "catalog_consumer.check",
        ManagementOperationKind::Query,
        "Validate catalog flow packages and summarize their grants for the install review; Entorhinal only.",
    ),
    (
        "catalog_consumer.prefetch",
        ManagementOperationKind::Query,
        "Verify that catalog flow package bytes are available; Entorhinal only.",
    ),
    (
        "diagnostics.findings",
        ManagementOperationKind::Query,
        "Read bounded, privacy-safe diagnoses of basal's health and standing state.",
    ),
    (
        "flow.overview",
        ManagementOperationKind::Query,
        "The list of automations, when each one runs and how its last run went.",
    ),
    (
        "flow.overview_watch",
        ManagementOperationKind::Query,
        "Keeps the open list of automations up to date.",
    ),
    (
        "flow.details",
        ManagementOperationKind::Query,
        "What one automation may do, how it was approved, and its recent runs.",
    ),
    (
        "flow.restore_status",
        ManagementOperationKind::Query,
        "Review which automations can be switched back on after a restore.",
    ),
    (
        "flow.restore_resume",
        ManagementOperationKind::Mutate,
        "After reviewing a restore, switch eligible automations back on or keep them all off.",
    ),
    (
        "flow.templates",
        ManagementOperationKind::Query,
        "Ready-made automations, their settings and how many copies of each are on.",
    ),
    (
        "flow.display",
        ManagementOperationKind::Query,
        "Read a flow title for display only; reserved:callosum only.",
    ),
    (
        "flow.uninstall",
        ManagementOperationKind::Mutate,
        "Stop an automation for good. Its history is kept.",
    ),
    (
        "flow.instance.live",
        ManagementOperationKind::Query,
        "Snapshot every unended template instance; prefrontal only.",
    ),
    (
        "events_get",
        ManagementOperationKind::Query,
        "Retrieve template lifecycle or flow_version_changed.v1 body bytes by event name and key; prefrontal only.",
    ),
    (
        "flow.revoked_install_ids",
        ManagementOperationKind::Query,
        "Page revoked install ids in revocation order using an opaque cursor; prefrontal only.",
    ),
    (
        "flow.instantiate",
        ManagementOperationKind::Mutate,
        "Create or extend a bounded instance of an approved template; omit version to use the newest approved, unheld one.",
    ),
    (
        "flow.instance.end",
        ManagementOperationKind::Mutate,
        "End a template instance, keeping history; owner or operator only.",
    ),
    (
        "package.register",
        ManagementOperationKind::Mutate,
        "Register immutable package bytes and ask for approval: card_raised, approved, or declined. Operator or core only; only core may supply catalog. Refusals include invalid_params, catalog_conflict, flow_id_taken, version_revoked, and retryable consent_unavailable.",
    ),
    (
        "package.supersede",
        ManagementOperationKind::Mutate,
        "Mark a registered package as moved to an installed catalog template and withdraw its pending cards. Only the registering owner can supersede it.",
    ),
    (
        "package.get",
        ManagementOperationKind::Query,
        "Return exact registered package bytes; core only.",
    ),
    (
        "package.catalog_status",
        ManagementOperationKind::Mutate,
        "Report a fresh, stale or revoked catalog pin for a registered package version; prefrontal only. Does not grant approval.",
    ),
    (
        "flow.instance.ensure",
        ManagementOperationKind::Mutate,
        "Ensure an agent's approved package version, ordered by generation; core only. A pending version is retryable.",
    ),
    (
        "flow.instance.remove",
        ManagementOperationKind::Mutate,
        "Mark an instance removed without changing enable state; core only.",
    ),
    (
        "flow.install",
        ManagementOperationKind::Mutate,
        "Validate a flow version, run its capture-only dry run and raise its consent card; returns the pending install.",
    ),
    (
        "flow.install_status",
        ManagementOperationKind::Query,
        "Read the local approval state of a flow, package, template or instance version; prefrontal, Cerebellum and the operator only.",
    ),
    (
        "flow.dry_run",
        ManagementOperationKind::Query,
        "Run a flow against a schedule window or a synthetic trigger in an isolated scratch store and return the trace of every call and sink write.",
    ),
    (
        "flow.list",
        ManagementOperationKind::Query,
        "List caller-visible flows and their approval, disable and last-run state.",
    ),
    (
        "flow.audience",
        ManagementOperationKind::Query,
        "Return the approved delivery audience and its revision; reserved:plexus only.",
    ),
    (
        "flow.private_content_providers",
        ManagementOperationKind::Query,
        "Return the approved extra private-content model providers, version and hash; broca only.",
    ),
    (
        "flow.health",
        ManagementOperationKind::Query,
        "Per-flow health (state, last run, overdue work, consecutive failures, runs needing reconcile) and the runtime's own figures.",
    ),
    (
        "flow.reconcile",
        ManagementOperationKind::Mutate,
        "Resolve a call whose outcome is unknown: an observed result, not applied, or cancel the run.",
    ),
    (
        "flow.drain",
        ManagementOperationKind::Mutate,
        "Stop (or resume) admitting runs and list the runs not yet finished, before an engine-affecting upgrade.",
    ),
    (
        "flow.disable",
        ManagementOperationKind::Mutate,
        "Disable a flow at once: no new runs, no new calls from runs in flight.",
    ),
    (
        "flow.enable",
        ManagementOperationKind::Mutate,
        "Enable a disabled flow; its schedule resumes from the next due time.",
    ),
    (
        "flow.persona.switch",
        ManagementOperationKind::Mutate,
        "Switch a package persona's instances off or on; operator only.",
    ),
    (
        "restore.here",
        ManagementOperationKind::Query,
        "List the ids of all current automations on this computer; unscoped local direct callers only.",
    ),
];

/// Shown to people who choose what a paired phone may do: one title for each
/// operation declared for phones. The operation's description stands below it.
const OPERATION_TITLES: [(&str, &str); 9] = [
    ("flow.overview", "See automations"),
    ("flow.overview_watch", "Follow changes to automations"),
    ("flow.details", "See an automation's details"),
    ("flow.restore_status", "Review automations after a restore"),
    ("flow.restore_resume", "Confirm what runs after a restore"),
    ("flow.templates", "See ready-made automations"),
    ("flow.disable", "Pause automations"),
    ("flow.enable", "Resume automations"),
    ("flow.uninstall", "Remove automations"),
];

pub fn manifest() -> ModuleManifest {
    let builder = ModuleManifest::builder(MODULE_ID, env!("CARGO_PKG_VERSION"))
        .display_name(Some("Automations".into()))
        .expect("static module display name")
        .module_name(Some("Basal".into()))
        .expect("static module name")
        // A Lucide icon name; the apps draw it beside the module in Settings.
        .icon("workflow")
        .expect("static module icon")
        // ck-basal itself hosts no third-party code: it loads no plugin,
        // script engine or outside library at run time. Flow and program
        // scripts run only in the separate sandboxed ck-basal-worker
        // process, so the parent must not link the QuickJS engine.
        .hosts_third_party_code(false)
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![
            ProviderRole::ToolProvider {
                tools: vec![
                    subc_protocol::manifest::Tool {
                        name: "codemode".into(),
                        description: Some(crate::tool::DESCRIPTION.into()),
                        execution_mode: subc_protocol::manifest::ExecutionMode::Unfenceable,
                        schema: crate::tool::schema(),
                    },
                    subc_protocol::manifest::Tool {
                        name: "flow".into(),
                        description: Some(crate::flow_tool::DESCRIPTION.into()),
                        execution_mode: subc_protocol::manifest::ExecutionMode::Unfenceable,
                        schema: crate::flow_tool::schema(),
                    },
                ],
                identity_scope: vec![],
                concurrency: Concurrency::ModuleManaged,
                emits_push: false,
                sub_supervises: false,
            },
            ProviderRole::ManagementSurface {
                operations: OPERATIONS
                    .iter()
                    .map(|(name, kind, description)| ManagementOperation {
                        name: (*name).to_owned(),
                        kind: kind.clone(),
                        description: Some((*description).to_owned()),
                    })
                    .collect(),
                config_schema: json!({"type": "object"}),
                observability: Vec::new(),
                // The daemon records the route's principal and scope when
                // binding it. The scope's agent_id limits an agent to its own
                // flows; project and session configuration cannot change that.
                identity_scope: Vec::new(),
                // Blocking request threads and the engine share the store's serial
                // SQLite writes and conditional transitions, preventing races.
                concurrency: Concurrency::ModuleManaged,
            },
            // Entorhinal moves an agent's flows to another computer through
            // these ops (`agent_data.rs`); only `reserved:entorhinal` is served.
            ProviderRole::InternalService {
                service_id: cortexkit_role_agent_data::SERVICE_ID.into(),
                transport: subc_protocol::manifest::InternalTransport::Bulk,
                agent_facing: false,
                operations: cortexkit_role_agent_data::REQUIRED_OPS
                    .iter()
                    .map(|op| (*op).to_owned())
                    .collect(),
            },
            // Entorhinal checks and prefetches catalog flow packages through
            // this service; the kind capability alone does not open its route.
            // Requests are `{method, params}` like the management surface, and
            // only `reserved:entorhinal` is admitted (`catalog_consumer.rs`).
            ProviderRole::InternalService {
                service_id: basal_host::catalog_consumer::SERVICE_ID.into(),
                transport: subc_protocol::manifest::InternalTransport::Bulk,
                agent_facing: false,
                operations: basal_host::catalog_consumer::SERVICE_OPS
                    .iter()
                    .map(|op| (*op).to_owned())
                    .collect(),
            },
        ])
        .capabilities(Some(subc_protocol::manifest::CapabilityDeclarations {
            provides: vec![
                cortexkit_role_tool_provider::PROVIDES.into(),
                cortexkit_role_tool_provider::TOOL_VIEWS_CAPABILITY.into(),
                cortexkit_role_tool_provider::STOP_SESSION_V1.into(),
                cortexkit_role_tool_provider::CALL_MODES_CAPABILITY.into(),
                subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.into(),
                cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT.into(),
                "flow-approvals/v1".into(),
                // Alfonso shows the Mail page only where the notices are sent.
                "mail-delivery/v1".into(),
                "doctor/v1".into(),
                cortexkit_role_agent_data::PROVIDES.into(),
                // Ask the daemon to include its operator-app stamp on route binds.
                subc_protocol::peer::OPERATOR_APP_CAPABILITY.into(),
                // Lets the daemon admit flow-scoped routes to basal, so flows can
                // read `diagnostics.findings`. The serving loop refuses a flow
                // scope everything else.
                subc_protocol::scope::FLOW_SCOPES_CAPABILITY.into(),
                // Basal relays the described flow stamp to the vault exactly as
                // delivered, never edits its fields and never builds a stamp.
                subc_protocol::scope::FLOW_IDENTITY_SCOPES_CAPABILITY.into(),
                // basal reads a worker run's `on_behalf_of_agent` from the
                // daemon's description of the run's scope, which the daemon
                // includes only for a module declaring this. basal treats
                // the field as attribution only and never acts as that agent.
                subc_protocol::scope::SCOPE_ON_BEHALF_OF_CAPABILITY.into(),
                basal_host::catalog_consumer::FLOW_CAPABILITY.into(),
                // This build reads `cron` template settings. A catalog flow that
                // needs them lists `cap/basal.cron@1` in `requires.capabilities`,
                // so a computer with an older Automations skips that version
                // instead of refusing the whole install set.
                "cap-basal-cron/v1".into(),
                // The same for templates whose path or repo setting lists
                // `$projects`: they require `cap/basal.projects@1`.
                "cap-basal-projects/v1".into(),
                // Templates that allow copies without an end require `cap/basal.ongoing@1`.
                "cap-basal-ongoing/v1".into(),
                // Codemode asks the plugins that check a session's tool calls
                // for the calls of its programs, too. Core offers a checked
                // tool in programs only to a build that declares this.
                "program-step-hooks/v1".into(),
            ],
            requires: vec![],
            must_never_reach: vec![],
        }))
        // basal declares no self-signals: its effects are its flows', and
        // those are reported through flow.health.
        .self_signals(None)
        .operation_delivery(std::collections::BTreeMap::from([(
            "flow.overview_watch".into(),
            subc_protocol::manifest::OperationDelivery::WATCH,
        )]))
        .flow_operations(Some(vec!["diagnostics.findings".into()]))
        // Callosum checks the app's own pairing. Pairing its host computer
        // does not grant these operations to the app or the host.
        .provider_declarations(Some(std::collections::BTreeMap::from([(
            "callosum".to_owned(),
            serde_json::json!({
                "version": 1,
                "phone_operations": [
                    {"surface": "management", "name": "flow.details", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.disable", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.enable", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.overview", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.overview_watch", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.restore_resume", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.restore_status", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.templates", "audience": ["phone", "app"]},
                    {"surface": "management", "name": "flow.uninstall", "audience": ["phone", "app"]}
                ]
            })
            .as_object()
            .expect("callosum declaration is an object")
            .clone(),
        )])))
        .events(Some(
            basal_core::template_events::EVENTS
                .iter()
                .map(|name| {
                    let mut event = EventDeclaration::new(*name, 1).with_headers(vec![
                        "flow_id".into(),
                        "agent".into(),
                        "seq".into(),
                    ]);
                    event.body_schema = Some(lifecycle_body_schema(name));
                    event
                })
                .chain(std::iter::once(version_changed_event()))
                .chain(std::iter::once(copy_changed_event()))
                .collect(),
        ))
        .provenance(Some(build_provenance()))
        .operation_requires(
            "flow.restore_status",
            vec!["flow.details".into(), "flow.overview".into()],
        )
        .expect("static restore status requirements")
        .operation_requires(
            "flow.restore_resume",
            vec!["flow.enable".into(), "flow.restore_status".into()],
        )
        .expect("static restore resume requirements");
    // Titles name operations, so they come after the operations' declaration.
    OPERATION_TITLES
        .into_iter()
        .fold(builder, |builder, (operation, title)| {
            builder
                .operation_title(operation, title)
                .expect("static operation title")
        })
        .build()
}

fn lifecycle_body_schema(name: &str) -> serde_json::Value {
    let mut required = vec![
        "flow_id",
        "template",
        "version",
        "agent_id",
        "expires_at",
        "seq",
        "next_fire_at_ms",
        "fire_is_due",
    ];
    let properties = json!({
        "flow_id":{"type":"string"},
        "template":{"type":"string"},
        "version":{"type":"integer"},
        "agent_id":{"type":"string"},
        "expires_at":{"type":["integer","null"]},
        "seq":{"type":"integer"},
        "next_fire_at_ms":{"type":["integer","null"]},
        "fire_is_due":{"type":"boolean"}
    });
    let mut schema = json!({"type":"object","properties":properties});
    if name == "flow_instance_expired" {
        required.push("params");
        schema["properties"]["expires_at"] = json!({"type":"integer"});
        schema["properties"]["params"] = json!({"type":"object"});
    }
    schema["required"] = json!(required);
    schema
}

fn version_changed_event() -> EventDeclaration {
    let mut event = EventDeclaration::new(basal_core::template_events::FLOW_VERSION_CHANGED, 1)
        .with_headers(vec!["flow_id".into(), "seq".into()]);
    event.body_schema = Some(json!({
        "type":"object",
        "required":["kind","flow_id","version","code_hash","install_id","state","at_ms","seq"],
        "properties":{
            "kind":{"type":"string","enum":["flow","package"]},
            "flow_id":{"type":"string"},
            "version":{"type":"integer"},
            "code_hash":{"type":"string"},
            "install_id":{"type":"string"},
            "state":{"type":"string","enum":["active","revoked"]},
            "at_ms":{"type":"integer"},
            "seq":{"type":"integer"}
        }
    }));
    event
}

fn copy_changed_event() -> EventDeclaration {
    let mut event = EventDeclaration::new(basal_core::bus_outbox::FLOW_COPY_CHANGED, 1);
    event.summary =
        Some("An automation from the Catalog is turned on, turned off or approved.".into());
    event.body_schema = Some(json!({
        "type":"object",
        "required":["flow_id","package","agent_id","state","seq"],
        "properties":{
            "flow_id":{"type":"string"},
            "package":{"type":"string"},
            "agent_id":{"type":"string"},
            "state":{"enum":["pending","ensured","declined","not_installed"]},
            "card_id":{"type":"string"},
            "version":{"type":"integer","minimum":1},
            "seq":{"type":"integer","minimum":1}
        }
    }));
    event
}

/// The commit this binary was built from, as `build.rs` embedded it.
pub const BUILD_GIT_SHA: &str = env!("BASAL_BUILD_GIT_SHA");
/// Whether that commit's tree had uncommitted changes. Anything but an
/// explicit clean build counts as dirty.
pub const BUILD_GIT_DIRTY: bool = matches!(env!("BASAL_BUILD_GIT_DIRTY").as_bytes(), b"true");

/// The build's revision for the manifest. `script/stage.sh` builds from a
/// clean tree with the commit set, so a staged binary declares it; any other
/// build (cargo test, the rig without a revision) declares that it never
/// derived one, and a dirty build declares none, which is subc-protocol's
/// rule for a tree the commit does not describe.
pub fn build_provenance() -> ManifestProvenance {
    let source = if BUILD_GIT_SHA == "unknown" {
        BuildGitShaSource::NeverDerived
    } else {
        BuildGitShaSource::Git {
            revision: BUILD_GIT_SHA,
            tree_state: if BUILD_GIT_DIRTY {
                GitTreeState::Dirty
            } else {
                GitTreeState::Clean
            },
        }
    };
    let lock_digest = Some(env!("BASAL_BUILD_LOCK_DIGEST")).filter(|d| *d != "unknown");
    // The launch nonce's source is left unset: subc-client-rs fills it in at
    // HELLO, from the nonce it actually read.
    build_provenance_from_source(source, lock_digest, None)
        .expect("build.rs embeds only canonical hex digests or unknown")
}

/// `ck-basal --version`: the crate version and the embedded build revision.
pub fn version_line() -> String {
    format!(
        "ck-basal {} ({}{})",
        env!("CARGO_PKG_VERSION"),
        BUILD_GIT_SHA,
        if BUILD_GIT_DIRTY { ", dirty" } else { "" }
    )
}
