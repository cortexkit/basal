//! The install card's fields, built from the version as installed, the
//! catalog and the dry run. The card shows everything
//! the manifest grants and the code itself, because approval binds to the
//! code hash: what the operator approves is exactly what runs.

use basal_core::manifest::Manifest;
use basal_core::{Installed, Warning};
use basal_host::Catalog;
use serde_json::{Value, json};

use basal_proto::util::hex;

pub fn code_hash_hex(hash: &[u8; 32]) -> String {
    hex(hash)
}

/// A stored warning as the approval card shows it. The card says "automation"
/// where the stored text, which the install reply gives to the Fonso, says "flow".
/// The words follow from the kind, so a new card for a version that was installed
/// earlier has them too.
pub(crate) fn warning_on_card(stored: &Value) -> Value {
    let detail = match stored["kind"].as_str() {
        Some("private_text_with_outbound_op") => {
            json!("the automation reads private text and holds an op that can send data out")
        }
        Some("loop_override") => json!(
            "the operator overrode the loop install rule; loop protection for this automation is rate limiting only"
        ),
        Some("private_text_with_net_fetch") => json!(
            "the automation reads private text and can fetch from this host, which can carry that text out"
        ),
        _ => stored["text"].clone(),
    };
    json!({"code": stored["kind"], "detail": detail})
}

/// A warning as the install stores it and as the install and dry-run replies give
/// it to the Fonso.
pub(crate) fn warning(w: &Warning) -> Value {
    match w {
        Warning::ProtectedRoot {
            field,
            path,
            protections,
        } => json!({
            "kind": "protected_root",
            "field": field,
            "path": path,
            "protections": protections.iter().map(|p| json!({
                "os": p.os.as_str(),
                "folder": p.folder,
                "effect": p.effect(),
            })).collect::<Vec<_>>(),
            // One sentence per OS, one per line.
            "text": protections.iter().map(|p| p.text()).collect::<Vec<_>>().join("\n"),
        }),
        Warning::AgentlessAudienceOp {
            module,
            op,
            audience,
        } => json!({
            "kind": "agentless_audience_op",
            "module": module,
            "op": op,
            "audience": audience,
            "text": format!("runs without an agent identity ({audience} audience), so writes through an agent's bot account will be refused; use for: with a delegate grant to act for an agent"),
        }),
        Warning::PrivateTextWithOutboundOp { module, op } => json!({
            "kind": "private_text_with_outbound_op",
            "module": module,
            "op": op,
            "text": "the flow reads private text and holds an op that can send data out",
        }),
        Warning::LoopOverride { module, op } => json!({
            "kind": "loop_override",
            "module": module,
            "op": op,
            "text": "the operator overrode the loop install rule; loop protection for this flow is rate limiting only",
        }),
        Warning::LoopExemptNoEvents { module, op } => json!({
            "kind": "loop_exempt_no_events",
            "module": module,
            "op": op,
            "text": "the module declares that no call to this tool makes it emit an event, so the loop install rule does not apply; loop protection for this op rests on that declaration",
        }),
        Warning::PrivateTextWithNetFetch { host } => json!({
            "kind": "private_text_with_net_fetch",
            "host": host,
            "text": "the flow reads private text and can fetch from this host, which can carry that text out",
        }),
    }
}

/// Everything the card shows.
pub struct CardInput<'a> {
    pub manifest: &'a Manifest,
    pub script: &'a str,
    pub manifest_text: &'a str,
    pub author: &'a str,
    pub installed: &'a Installed,
    pub catalog: &'a dyn Catalog,
    pub dry_run: Value,
}

pub fn fields(input: &CardInput<'_>) -> Value {
    let m = input.manifest;
    let mut trigger = json!({});
    if let Some(schedule) = &m.trigger.schedule {
        trigger["schedule"] = json!(schedule);
    }
    if let Some(events) = &m.trigger.events {
        trigger["events"] = json!(events.iter().map(|e| {
                let origin = input
                    .catalog
                    .event(&e.module, &e.name, e.version)
                    .map(|d| match d.origin {
                        basal_host::EventOrigin::External => "external",
                        basal_host::EventOrigin::Internal => "internal",
                    });
                let mut fields = json!({ "module": e.module, "name": e.name, "version": e.version, "origin": origin });
                if let Some(max_age) = &e.max_age {
                    fields["max_age"] = json!(max_age);
                }
                fields
            }).collect::<Vec<_>>());
    }
    let ops: Vec<Value> = m
        .ops
        .iter()
        .map(|o| {
            // A plugin read tool its provider serves undeclared records as a
            // query, as install admitted it.
            let decl = basal_host::catalog::lookup_flow_op(input.catalog, &o.module, &o.op)
                .ok()
                .flatten();
            // Install reads a tool's emits_events only for an op the loop
            // rule would otherwise refuse, and records the result as a
            // warning. So this is `false` for an op that passed the rule by
            // that declaration, and null (not read) for every other op.
            let emits_events = input
                .installed
                .warnings
                .iter()
                .any(|w| {
                    matches!(w, Warning::LoopExemptNoEvents { module, op }
                        if *module == o.module && *op == o.op)
                })
                .then_some(false);
            json!({
                "module": o.module,
                "op": o.op,
                "kind": decl.as_ref().and_then(|d| d.kind).map(|k| k.as_str()),
                "cause_echo": decl.as_ref().map(|d| d.cause_echo),
                "emits_events": emits_events,
            })
        })
        .collect();
    json!({
        "kind": "flow_install",
        "flow_id": m.id,
        "version": m.version,
        "purpose": m.purpose,
        "author": input.author,
        "trigger": trigger,
        "sinks": m.sinks.iter().map(|s| match s {
            basal_core::manifest::SinkGrant::Wait(_) => json!({"kind":"wait"}),
            basal_core::manifest::SinkGrant::Notice(n) => json!({
                "kind":"notice", "severity_max":n.severity_max,
            }),
            basal_core::manifest::SinkGrant::Room(r) => json!({
            "kind": "room",
            "room_id": r.room_id,
            "mentions": r.mentions,
        }),
            basal_core::manifest::SinkGrant::Digest(s) => json!({
            "agent": s.agent,
            "digest_max": s.digest_max,
            "break_through_requested": s.break_through,
        })}).collect::<Vec<_>>(),
        "status_targets": m.status,
        "claims": m.claims.iter().map(|c| json!({ "agent": c.agent, "source_kind": c.source_kind })).collect::<Vec<_>>(),
        "ops": ops,
        "facts": m.facts.as_ref().map(|f| json!({ "targets": f.targets, "private_text": f.text })),
        "model_cost_usd": m.model_cost_usd.as_ref().map(|cap| json!({"per_run":cap.per_run,"usd":cap.usd,"window":cap.window})),
        // The built-in lines, as approved: roots as written (`~` is the
        // user's home) and each host with the methods it is approved for.
        "fs": m.fs.as_ref().map(|f| json!({ "read": f.read, "write": f.write })),
        "git": m.git.as_ref().map(|g| json!({ "read": g.read })),
        "net": m.net.as_ref().map(|n| json!({
            "fetch": n.fetch.iter().map(|f| json!({
                "host": f.host,
                "methods": f.effective_methods(),
            })).collect::<Vec<_>>(),
        })),
        "placement": m.placement,
        "warnings": input.installed.warnings.iter().map(warning).collect::<Vec<_>>(),
        "code_hash": code_hash_hex(&input.installed.code_hash),
        // The exact bytes the hash covers; the card shows them collapsed.
        "code": { "script": input.script, "manifest": input.manifest_text },
        // The raw summary stays for audits; the plain-language text is what
        // core and cingulate show the operator, when core accepts it.
        "dry_run_text": serde_json::to_value(basal_core::dry_run_text::render(m, &input.dry_run))
            .unwrap_or(Value::Null),
        "dry_run_summary": input.dry_run,
    })
}

#[cfg(test)]
mod warning_tests {
    use super::*;

    #[test]
    fn card_warnings_say_automation_and_the_fonsos_text_stays() {
        let op = || ("mail".to_owned(), "send".to_owned());
        let cases = [
            (
                Warning::PrivateTextWithOutboundOp {
                    module: op().0,
                    op: op().1,
                },
                "private_text_with_outbound_op",
                "the flow reads private text and holds an op that can send data out",
                "the automation reads private text and holds an op that can send data out",
            ),
            (
                Warning::LoopOverride {
                    module: op().0,
                    op: op().1,
                },
                "loop_override",
                "the operator overrode the loop install rule; loop protection for this flow is rate limiting only",
                "the operator overrode the loop install rule; loop protection for this automation is rate limiting only",
            ),
            (
                Warning::PrivateTextWithNetFetch {
                    host: "example.com".into(),
                },
                "private_text_with_net_fetch",
                "the flow reads private text and can fetch from this host, which can carry that text out",
                "the automation reads private text and can fetch from this host, which can carry that text out",
            ),
        ];
        for (stored, kind, for_fonso, on_card) in cases {
            let stored = warning(&stored);
            assert_eq!(stored["text"], for_fonso);
            assert_eq!(
                warning_on_card(&stored),
                json!({"code": kind, "detail": on_card})
            );
        }
        // Any other kind keeps its stored text.
        let other = json!({"kind":"protected_root","text":"On macOS, it asks."});
        assert_eq!(
            warning_on_card(&other),
            json!({"code":"protected_root","detail":"On macOS, it asks."})
        );
    }

    #[test]
    fn protected_root_warning_keeps_its_manifest_source_and_one_line_per_os() {
        use basal_core::{ProtectingOs, Protection};

        assert_eq!(
            warning(&Warning::ProtectedRoot {
                field: "fs.read".into(),
                path: "~/Documents/project".into(),
                protections: vec![
                    Protection {
                        os: ProtectingOs::Macos,
                        folder: "~/Documents".into(),
                    },
                    Protection {
                        os: ProtectingOs::Windows,
                        folder: "~/Documents".into(),
                    },
                ],
            }),
            json!({
                "kind": "protected_root",
                "field": "fs.read",
                "path": "~/Documents/project",
                "protections": [
                    {
                        "os": "macos",
                        "folder": "~/Documents",
                        "effect": "the first access asks the operator for permission",
                    },
                    {
                        "os": "windows",
                        "folder": "~/Documents",
                        "effect": "writes are blocked while Controlled Folder Access is on",
                    },
                ],
                "text": "On macOS, the first access to ~/Documents asks the operator for permission.\n\
                         On Windows, writes under ~/Documents are blocked while Controlled Folder Access is on.",
            }),
        );
    }
}
