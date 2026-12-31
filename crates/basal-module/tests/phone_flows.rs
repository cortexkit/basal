#[path = "flow_causes/samples.rs"]
#[allow(dead_code)] // Shared by integration tests and in-crate handler tests.
mod cause_samples;
mod common;
use common::phone_vector_rows;
#[path = "flow_causes/phone.rs"]
mod flow_causes;
#[path = "common/phone_kind_vectors.rs"]
mod phone_kind_vectors;
#[path = "flow_causes/replacement.rs"]
mod replacement_causes;
#[path = "phone_flows/undo_skip.rs"]
mod undo_skip;

use basal_host::{CardDecision, transport::WireError};
use basal_module::caller::Caller;
use common::{Fixture, Options, T0, agent, events_manifest, fixture, install, install_approved};
use rusqlite::params;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const OWNER: &str = "agent_phone_owner";
const TARGET: &str = "agent_phone_target";
const OTHER: &str = "agent_phone_other";
const WORKSPACE: &str = "workspace_phone_synthetic";

fn setup(tag: &str) -> Fixture {
    let f = fixture(
        tag,
        Options {
            dry_run_max_fires: Some(0),
            ..Options::default()
        },
    );
    for (id, name) in [(OWNER, "Owner"), (TARGET, "Target"), (OTHER, "Other")] {
        f.catalog.add_named_agent(id, name);
    }
    f.catalog.name_workspace(WORKSPACE, "Synthetic workspace");
    f.catalog.place_agent(TARGET, WORKSPACE);
    f
}

fn op(f: &Fixture, method: &str, params: Value) -> Value {
    f.module.handle(&Caller::Operator, method, params).unwrap()
}

fn manifest(id: &str, audience: Option<Value>) -> Value {
    let mut m = events_manifest(id);
    m["title"] = json!("Synthetic flow");
    m["sinks"][0]["agent"] = json!(if audience.is_some() {
        "$audience"
    } else {
        "Target"
    });
    if let Some(audience) = audience {
        m["audience"] = audience;
    }
    m
}

// Seed stored history with fixed synthetic identifiers. The response itself is
// always produced by Module::handle, including the checked-in phone vectors.
fn seed(f: &Fixture, id: &str, audience: Option<Value>, author: &str) {
    let m = manifest(id, audience);
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at) VALUES (?1,?2,'enabled',1,?3)",params![id,author,T0])?;
        tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind)
            VALUES (?1,1,zeroblob(32),?2,'return 1;',?3,'approved',?4,?5,'synthetic-card','card')",params![id,m.to_string(),author,T0,T0+1])?;
        Ok(())
    }).unwrap();
}

#[allow(clippy::too_many_arguments)]
fn seed_run(
    f: &Fixture,
    flow: &str,
    id: &str,
    seq: i64,
    state: &str,
    ended: Option<i64>,
    trigger: Value,
    error: Option<&str>,
) {
    use basal_core::run_records::{Body, CallIdentity, Intent, State};
    let rt = &f.module.rt;
    rt.fixture_run(id, flow, 1, "SECRET SCRIPT", "{}", State::new(T0 + seq))
        .unwrap();
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE live_runs SET trigger=?2,admit_seq=?3,attempt=1 WHERE run_id=?1",
                params![id, trigger.to_string(), seq],
            )?;
            Ok(())
        })
        .unwrap();
    if let Some(ended) = ended {
        let now = rt.config().clock.now_ms();
        rt.config().clock.set(ended);
        rt.fixture_finish(
            id,
            basal_core::RunState::parse(state).unwrap(),
            None,
            error.map(|detail| ("script", detail)),
        )
        .unwrap();
        rt.config().clock.set(now);
    } else if state == "needs_reconcile" {
        rt.fixture_append(
            id,
            Body::Intent(Intent {
                call: CallIdentity::new(
                    basal_proto::HostCall {
                        position: 0,
                        kind: basal_proto::CallKind::Op {
                            module: "mock".into(),
                            op: "post".into(),
                        },
                        args: basal_proto::JsonText::null(),
                    },
                    basal_core::StoredClass::Mutation,
                ),
                idempotency_key: Some(format!("{id}:0")),
                frozen_request: basal_proto::JsonText::null(),
                attempts: 1,
                dispatch_count_window: None,
                audit_at: T0 + seq,
                reservation: None,
            }),
        )
        .unwrap();
        // A live reconciliation error is projected from its unknown call, not
        // a mutable script-error column. A long handle exercises UTF-8 bounds.
        if let Some(handle) = error {
            rt.fixture_append(
                id,
                Body::Accepted {
                    position: 0,
                    handle: handle.into(),
                },
            )
            .unwrap();
        }
        rt.fixture_append(
            id,
            Body::Unknown {
                position: 0,
                reason: "basal_restarted".into(),
            },
        )
        .unwrap();
    } else {
        assert_eq!(state, "pending");
    }
}

fn ids(reply: &Value) -> Vec<&str> {
    reply["flows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["flow_id"].as_str().unwrap())
        .collect()
}

#[test]
fn overview_pages_removed_flows_across_a_concurrent_removal() {
    let f = setup("phone-removed-paging");
    for id in ["newest", "tied-a", "tied-b", "concurrent", "live"] {
        seed(&f, id, None, OWNER);
    }
    let remove = |id, time| {
        f.clock.set(time);
        op(&f, "flow.uninstall", json!({"flow_id":id}));
    };
    remove("tied-a", T0 + 1);
    remove("tied-b", T0 + 1);
    remove("newest", T0 + 2);

    let first = op(&f, "flow.overview", json!({}));
    assert_eq!(ids(&first), ["concurrent", "live"]);
    assert_eq!(first["removed_count"], 3);
    assert_eq!(first["removed_next_cursor"], Value::Null);

    let page = |cursor: Option<&Value>, limit| {
        let mut params = json!({"include_removed":true,"removed_limit":limit});
        if let Some(cursor) = cursor {
            params["removed_cursor"] = cursor.clone();
        }
        op(&f, "flow.overview", params)
    };
    let first = page(None, 2);
    assert_eq!(ids(&first), ["concurrent", "live", "newest", "tied-b"]);
    assert_eq!(first["removed_count"], 3);
    assert!(first["removed_next_cursor"].is_string());

    remove("concurrent", T0 + 3);
    let next = page(Some(&first["removed_next_cursor"]), 2);
    assert_eq!(ids(&next), ["live", "tied-a"]);
    assert_eq!(next["removed_count"], 4);
    assert_eq!(next["removed_next_cursor"], Value::Null);
    assert_eq!(
        ids(&page(None, 4)),
        ["live", "concurrent", "newest", "tied-b", "tied-a"]
    );
}

/// Ends an instance the way the store keeps one: no version of its own, and the
/// manifest of its package.
fn seed_ended_instance(f: &Fixture, id: &str, package: &str, owner: &str, removed_at: i64) {
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at,package,removed,removed_at)
            VALUES (?1,?2,'enabled',1,?3,?4,1,?5)", params![id, owner, T0, package, removed_at])?;
        tx.execute("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES (?1,'{}','[]',?2)", params![id, T0])?;
        Ok(())
    }).unwrap();
}

#[test]
fn overview_filters_count_and_page_removed_flows() {
    let f = setup("phone-removed-filters");
    let agent = |id: &str| Some(json!({"kind":"agent","id":id}));
    seed(&f, "live", agent(TARGET), "operator");
    for (at, id, audience, author) in [
        (1, "owned", agent(OTHER), TARGET),
        (2, "unrelated", agent(OTHER), OTHER),
        (
            3,
            "workspace",
            Some(json!({"kind":"workspace","id":WORKSPACE})),
            "operator",
        ),
        (4, "digest", None, "operator"),
    ] {
        seed(&f, id, audience, author);
        f.clock.set(T0 + at);
        op(&f, "flow.uninstall", json!({"flow_id":id}));
    }
    f.module.rt.store().write(|tx| {
        for (package, audience) in [("shared", json!({"kind":"global"})), ("private", json!({"kind":"agent","id":"$self"}))] {
            tx.execute("INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                VALUES (?1,1,zeroblob(32),?2,'return 1;',?3)", params![package, manifest(package, Some(audience)).to_string(), T0])?;
        }
        Ok(())
    }).unwrap();
    seed_ended_instance(&f, "reaches-all", "shared", OTHER, T0 + 5);
    seed_ended_instance(&f, "own-instance", "private", TARGET, T0 + 5);
    seed_ended_instance(&f, "their-instance", "private", OTHER, T0 + 6);

    let read = |params: Value| op(&f, "flow.overview", params);
    assert_eq!(read(json!({}))["removed_count"], 7);
    let target = read(json!({"agent_id":TARGET}));
    assert_eq!(ids(&target), ["live"]);
    assert_eq!(target["removed_count"], 5);
    let mut params = json!({"agent_id":TARGET,"include_removed":true,"removed_limit":2});
    let first = read(params.clone());
    assert_eq!(ids(&first), ["live", "reaches-all", "own-instance"]);
    assert_eq!(first["flows"][2]["state"], "removed");
    assert_eq!(first["flows"][2]["audience"]["id"], TARGET);
    params["removed_cursor"] = first["removed_next_cursor"].clone();
    let second = read(params.clone());
    assert_eq!(ids(&second), ["live", "digest", "workspace"]);
    params["removed_cursor"] = second["removed_next_cursor"].clone();
    let last = read(params);
    assert_eq!(ids(&last), ["live", "owned"]);
    assert_eq!(last["removed_count"], 5);
    assert_eq!(last["removed_next_cursor"], Value::Null);
    let workspace = read(json!({"workspace_id":WORKSPACE,"include_removed":true}));
    assert_eq!(ids(&workspace), ["workspace"]);
    assert_eq!(workspace["removed_count"], 1);
}

/// A person sees no difference between a watch that ended itself and one whose
/// time is up, and the Fonso's own list leaves both out.
#[test]
fn overview_lists_a_copy_whose_time_is_up_among_the_removed_flows() {
    let f = setup("phone-time-up");
    register_template(&f, 1);
    let copy = |limit| {
        instantiate(&f, &agent(OWNER), 1, limit)["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (quiet_id, busy_id) = (copy(1), copy(2));
    let (quiet, busy) = (quiet_id.as_str(), busy_id.as_str());
    let pending = json!({"kind":"manual"});
    seed_run(&f, busy, "run-busy", 1, "pending", None, pending, None);
    for id in ["live", "removed-before", "removed-after"] {
        seed(&f, id, None, OWNER);
    }
    let end = T0 + 3_600_000;
    let read = |params: Value| op(&f, "flow.overview", params);
    let live = |mut copies: Vec<&str>| {
        copies.sort_unstable();
        copies.insert(0, "live");
        copies.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };
    f.clock.set(end - 1);
    op(&f, "flow.uninstall", json!({"flow_id":"removed-before"}));
    let before = read(json!({"agent_id":OWNER}));
    let mut expected = live(vec![quiet, busy]);
    expected.push("removed-after".into());
    let sorted = |reply: &Value| {
        let mut ids = ids(reply);
        ids.sort_unstable();
        ids.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };
    expected.sort_unstable();
    assert_eq!(sorted(&before), expected);
    assert_eq!(before["removed_count"], 1);

    f.clock.set(end + 1);
    op(&f, "flow.uninstall", json!({"flow_id":"removed-after"}));
    for filter in [json!({}), json!({"agent_id":OWNER})] {
        // The run that is still under way keeps its flow in the list.
        let now = read(filter.clone());
        assert_eq!(ids(&now), live(vec![busy]), "{filter}");
        assert_eq!(now["removed_count"], 3);

        let mut params = filter;
        params["only_removed"] = json!(true);
        params["removed_limit"] = json!(1);
        for id in ["removed-after", quiet, "removed-before"] {
            let page = read(params.clone());
            assert_eq!(ids(&page), [id]);
            assert_eq!(page["flows"][0]["state"], "removed");
            assert_eq!(page["flows"][0]["allowed_actions"], json!([]));
            assert_eq!(page["removed_count"], 3);
            params["removed_cursor"] = page["removed_next_cursor"].clone();
        }
        assert_eq!(params["removed_cursor"], Value::Null);
    }
    let details = op(&f, "flow.details", json!({"flow_id":quiet}));
    assert_eq!(details["state"], "removed");
    assert_eq!(details["allowed_actions"], json!([]));
    assert_eq!(details["expires_at_ms"], end);
    let details = op(&f, "flow.details", json!({"flow_id":busy}));
    assert_eq!(details["state"], "enabled");

    f.module
        .rt
        .fixture_finish("run-busy", basal_core::RunState::Succeeded, None, None)
        .unwrap();
    let now = read(json!({}));
    assert_eq!(ids(&now), ["live"]);
    assert_eq!(now["removed_count"], 4);

    // Started again, it is live again, also in what counts the removed ones.
    assert_eq!(copy(1), quiet);
    let now = read(json!({"include_removed":true}));
    let expected = ["live", quiet, "removed-after", busy, "removed-before"];
    assert_eq!(ids(&now), expected);
    assert_eq!(now["flows"][1]["state"], "enabled");
    assert_eq!(now["removed_count"], 3);
}

#[test]
fn overview_counts_removed_flows_without_reading_them() {
    let f = setup("phone-removed-unread");
    for id in ["live", "older", "newer"] {
        seed(&f, id, None, OWNER);
    }
    for (at, id) in [(1, "older"), (2, "newer")] {
        f.clock.set(T0 + at);
        op(&f, "flow.uninstall", json!({"flow_id":id}));
    }
    // A manifest that can't be read shows which rows a reply looks into.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET manifest='[]' WHERE flow_id='older'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let reply = op(&f, "flow.overview", json!({}));
    assert_eq!(ids(&reply), ["live"]);
    assert_eq!(reply["removed_count"], 2);
    let reply = op(
        &f,
        "flow.overview",
        json!({"include_removed":true,"removed_limit":1}),
    );
    assert_eq!(ids(&reply), ["live", "newer"]);
    assert!(reply["removed_next_cursor"].is_string());
}

#[test]
fn overview_only_removed_pages_removed_flows_without_reading_live_ones() {
    let f = setup("phone-only-removed");
    for id in ["live", "oldest", "older", "newest"] {
        seed(&f, id, Some(json!({"kind":"agent","id":TARGET})), OWNER);
    }
    for (at, id) in [(1, "oldest"), (2, "older"), (3, "newest")] {
        f.clock.set(T0 + at);
        op(&f, "flow.uninstall", json!({"flow_id":id}));
    }
    let whole = op(
        &f,
        "flow.overview",
        json!({"include_removed":true,"removed_limit":2}),
    );
    assert_eq!(ids(&whole), ["live", "newest", "older"]);
    // A live row that can't be read fails every read that looks into it.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE installs SET manifest='[]' WHERE flow_id='live'", [])?;
            Ok(())
        })
        .unwrap();
    f.module
        .handle(&Caller::Operator, "flow.overview", json!({}))
        .unwrap_err();
    for filter in [json!({}), json!({"agent_id":TARGET})] {
        let page = |more: Value| {
            let mut params = filter.clone();
            for (name, value) in more.as_object().unwrap() {
                params[name] = value.clone();
            }
            op(&f, "flow.overview", params)
        };
        let first = page(json!({"only_removed":true,"removed_limit":2}));
        assert_eq!(ids(&first), ["newest", "older"]);
        for (n, row) in first["flows"].as_array().unwrap().iter().enumerate() {
            assert_eq!(
                *row,
                whole["flows"][n + 1],
                "the same rows as in a full read"
            );
        }
        assert_eq!(first["removed_count"], 3);
        assert_eq!(first["removed_next_cursor"], whole["removed_next_cursor"]);
        for include_removed in [true, false] {
            assert_eq!(
                page(json!({
                    "only_removed":true,"include_removed":include_removed,"removed_limit":2
                })),
                first
            );
        }
        let last = page(json!({
            "only_removed":true,"removed_cursor":first["removed_next_cursor"]
        }));
        assert_eq!(ids(&last), ["oldest"]);
        assert_eq!(last["removed_next_cursor"], Value::Null);
    }
}

#[test]
fn overview_validates_removed_page_parameters() {
    let f = setup("phone-removed-params");
    for limit in [1, 200] {
        op(
            &f,
            "flow.overview",
            json!({"include_removed":true,"removed_limit":limit}),
        );
    }
    for params in [
        json!({"removed_limit":0}),
        json!({"removed_limit":201}),
        json!({"removed_limit":-1}),
        json!({"removed_limit":1.5}),
        json!({"removed_cursor":"not a cursor"}),
        json!({"only_removed":"true"}),
        json!({"only_removed":true,"removed_limit":0}),
    ] {
        assert_eq!(
            f.module
                .handle(&Caller::Operator, "flow.overview", params)
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
}

#[test]
fn phone_overview_filters_reach_and_registry_failure() {
    let f = setup("phone-filters");
    seed(&f, "a-global", Some(json!({"kind":"global"})), "operator");
    seed(
        &f,
        "b-workspace",
        Some(json!({"kind":"workspace","id":WORKSPACE})),
        "operator",
    );
    seed(
        &f,
        "c-agent",
        Some(json!({"kind":"agent","id":TARGET})),
        "operator",
    );
    seed(
        &f,
        "d-owned",
        Some(json!({"kind":"agent","id":OTHER})),
        TARGET,
    );
    seed(&f, "e-static", None, "operator");
    seed(
        &f,
        "f-other",
        Some(json!({"kind":"agent","id":OTHER})),
        OTHER,
    );
    assert_eq!(
        ids(&op(&f, "flow.overview", json!({"agent_id":TARGET}))),
        ["a-global", "b-workspace", "c-agent", "d-owned", "e-static"]
    );
    assert_eq!(
        ids(&op(&f, "flow.overview", json!({"workspace_id":WORKSPACE}))),
        ["b-workspace"]
    );
    assert_eq!(
        ids(&op(
            &f,
            "flow.overview",
            json!({"agent_id":TARGET,"workspace_id":WORKSPACE})
        )),
        ["b-workspace"]
    );
    assert_eq!(
        ids(&op(
            &f,
            "flow.overview",
            json!({"agent_id":OTHER,"workspace_id":WORKSPACE})
        )),
        Vec::<&str>::new()
    );
    assert_eq!(
        ids(&op(
            &f,
            "flow.overview",
            json!({"agent_id":"agent_unknown"})
        )),
        ["a-global"]
    );
    let full = op(&f, "flow.overview", json!({}));
    assert_eq!(full["as_of_ms"], T0);
    assert_eq!(full["flows"][1]["audience"]["name"], "Synthetic workspace");
    assert!(full.get("workspace_membership").is_none());
    f.catalog
        .fail_memberships(Some(WireError::NeverSent("offline".into())));
    let partial = op(&f, "flow.overview", json!({"agent_id":TARGET}));
    assert_eq!(partial["workspace_membership"], "unavailable");
    assert_eq!(
        ids(&partial),
        ["a-global", "c-agent", "d-owned", "e-static"]
    );
    seed(
        &f,
        "g-unreadable-workspace",
        Some(json!({"kind":"workspace","id":"workspace_unknown"})),
        "operator",
    );
    let full = op(&f, "flow.overview", json!({}));
    assert_eq!(
        full["flows"][6]["audience"],
        json!({"kind":"workspace","id":"workspace_unknown","name":null})
    );
}

#[test]
fn phone_details_fields_precedence_history_and_limits() {
    let f = setup("phone-details");
    seed(&f, "flow-details", None, OWNER);
    seed_run(
        &f,
        "flow-details",
        "run-old",
        9,
        "failed",
        Some(T0 + 90),
        json!({"kind":"schedule"}),
        Some("first\nerror"),
    );
    seed_run(
        &f,
        "flow-details",
        "run-new",
        10,
        "succeeded",
        Some(T0 + 80),
        json!({"event_notice":{"subject":"ck.synthetic.event.plexus.pull_request_review.v1"}}),
        None,
    );
    seed_run(
        &f,
        "flow-details",
        "run-wait",
        11,
        "needs_reconcile",
        None,
        Value::Null,
        Some(&"é".repeat(150)),
    );
    let detail = op(&f, "flow.details", json!({"flow_id":"flow-details"}));
    assert_eq!(detail["state"], "needs_reconcile");
    assert_eq!(detail["title"], "Synthetic flow");
    assert_eq!(detail["purpose"], "A test flow.");
    assert_eq!(detail["audience"], Value::Null);
    assert_eq!(detail["owner"], OWNER);
    assert_eq!(detail["version"], 1);
    assert_eq!(detail["disabled"], Value::Null);
    assert_eq!(detail["trigger"], "on plexus pull_request_review");
    assert_eq!(detail["manifest"], manifest("flow-details", None));
    assert_eq!(
        detail["last_run"],
        json!({"at_ms":T0+90,"outcome":"failed",
            "causes":[{"code":"run_failed","group":"other"}]})
    );
    assert_eq!(
        detail["installs"][0],
        json!({"version":1,"code_hash":"00".repeat(32),"requested_by":OWNER,"requested_at_ms":T0,"approval":{"kind":"card"},"state":"approved","decided_at_ms":T0+1})
    );
    assert_eq!(detail["runs"][0]["run_id"], "run-wait");
    assert_eq!(detail["runs"][0]["trigger"], "manual");
    assert_eq!(detail["runs"][0]["admitted_at_ms"], T0 + 11);
    assert_eq!(detail["runs"][0]["ended_at_ms"], Value::Null);
    assert_eq!(detail["runs"][0]["error_kind"], "unknown_outcome");
    assert!(detail["runs"][0]["error"].as_str().unwrap().len() <= 200);
    assert!(detail["runs"][0]["error"].as_str().unwrap().contains('é'));
    assert_eq!(detail["runs"][1]["trigger"], "pull_request_review");
    assert_eq!(detail["runs"][2]["trigger"], "schedule");
    assert_eq!(detail["runs"][2]["error"], "first error");
    assert!(!detail.to_string().contains("SECRET SCRIPT"));
    assert!(detail["runs"][0].get("output").is_none());
    assert!(detail["runs"][0].get("started_at_ms").is_none());
    assert_eq!(
        op(
            &f,
            "flow.details",
            json!({"flow_id":"flow-details","runs":1})
        )["runs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    for n in [0, 51] {
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    "flow.details",
                    json!({"flow_id":"flow-details","runs":n})
                )
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
    op(
        &f,
        "flow.disable",
        json!({"flow_id":"flow-details","reason":"phone pause"}),
    );
    let disabled = op(&f, "flow.details", json!({"flow_id":"flow-details"}));
    assert_eq!(disabled["state"], "disabled");
    assert_eq!(
        disabled["disabled"],
        json!({"by":"operator","reason":"phone pause"})
    );
    assert!(disabled.get("causes").is_none());
    assert_eq!(
        disabled["runs"][0]["causes"],
        json!([{"code":"flow_needs_reconcile","group":"other"}])
    );
    op(&f, "flow.uninstall", json!({"flow_id":"flow-details"}));
    assert!(ids(&op(&f, "flow.overview", json!({}))).is_empty());
    assert_eq!(
        op(&f, "flow.overview", json!({"include_removed":true}))["flows"][0]["state"],
        "removed"
    );
}

#[test]
fn phone_pending_titles_and_all_install_decisions_are_truthful() {
    let f = setup("phone-install-history");
    seed(&f, "flow-history", None, OWNER);
    f.module.rt.store().write(|tx| {
        let mut old = manifest("flow-history",None);
        old.as_object_mut().unwrap().remove("title");
        tx.execute("UPDATE installs SET manifest=?1 WHERE flow_id='flow-history'",[old.to_string()])?;
        for (version,state,author) in [(2,"declined","operator"),(3,"expired","operator"),(4,"rejected","operator"),(5,"stale","operator"),(6,"pending","local:unverified")] {
            let mut m = manifest("flow-history",None);
            m["version"] = json!(version);
            m["title"] = json!("Pending title");
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at) VALUES ('flow-history',?1,zeroblob(32),?2,'return 1;',?3,'validated',?4)",params![version,m.to_string(),author,T0+version])?;
            tx.execute("INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,decided_by,decided_at) VALUES (?1,'flow-history',?2,zeroblob(32),?3,'{}',?4,?5,?6,?7)",params![format!("synthetic-{version}"),version,author,state,T0+version,if state=="pending" {None} else {Some("operator")},if state=="pending" {None} else {Some(T0+version+1)}])?;
        }
        tx.execute("UPDATE installs SET approval_kind='policy',approval_rule='synthetic-rule' WHERE version=1 AND flow_id='flow-history'",[])?;
        Ok(())
    }).unwrap();
    let detail = op(&f, "flow.details", json!({"flow_id":"flow-history"}));
    assert_eq!(detail["title"], "Pending title");
    assert_eq!(detail["version"], 1);
    assert_eq!(detail["owner"], OWNER);
    let installs = detail["installs"].as_array().unwrap();
    assert_eq!(
        installs
            .iter()
            .map(|v| v["state"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "pending", "stale", "rejected", "expired", "declined", "approved"
        ]
    );
    assert_eq!(installs[0]["requested_by"], "local");
    assert_eq!(installs[1]["requested_by"], "operator");
    assert!(installs[0].get("decided_at_ms").is_none());
    assert_eq!(installs[0]["approval"], json!({"kind":"card"}));
    assert_eq!(
        installs[5]["approval"],
        json!({"kind":"policy","rule":"synthetic-rule"})
    );
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE flows SET approved_version=NULL,owner=NULL WHERE flow_id='flow-history'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let pending = op(&f, "flow.details", json!({"flow_id":"flow-history"}));
    assert_eq!(pending["state"], "pending_approval");
    assert_eq!(pending["version"], 6);
    assert_eq!(pending["owner"], Value::Null);
    assert_eq!(pending["manifest"]["version"], 6);
    assert!(pending.get("causes").is_none());
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE install_cards SET sending=0,send_result='filed' WHERE card_id='synthetic-6'", [])?;
        Ok(())
    }).unwrap();
    let filed = op(&f, "flow.details", json!({"flow_id":"flow-history"}));
    assert_eq!(
        filed["causes"],
        json!([{"code":"waiting_for_card","group":"wait"}])
    );
    let mut legacy = filed.clone();
    cause_samples::legacy_details(&mut legacy);
    assert_eq!(legacy, pending);
    let mut sample = filed;
    phone_vector_rows::strip_new_phone_fields(&mut sample);
    cause_samples::pin("phone-card.json", &sample);
    f.module.rt.store().write(|tx| {
        tx.execute("UPDATE installs SET manifest=json_remove(manifest,'$.title') WHERE flow_id='flow-history'",[])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        op(&f, "flow.details", json!({"flow_id":"flow-history"}))["title"],
        "flow-history"
    );
}

#[test]
fn phone_uninstall_stops_events_and_reinstall_does_not_replay_backlog() {
    let f = setup("phone-uninstall");
    let m = manifest("flow-uninstall", None);
    install_approved(&f, &Caller::Operator, "return 1;", &m);
    let admitted = common::admit(&f, "flow-uninstall", "in-flight");
    let notice = basal_core::events::Notice {
        subject: "ck.synthetic.event.plexus.pull_request_review.v1".into(),
        event_key: "a".repeat(64),
        digest: "b".repeat(64),
        headers: BTreeMap::new(),
        published_at_ms: T0 + 1,
    };
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO event_receipts(flow_id,subject,event_key,notice,state,received_at) VALUES ('flow-uninstall',?1,?2,?3,'backlog',?4)",params![notice.subject,notice.event_key,serde_json::to_string(&notice).unwrap(),T0+1])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        op(&f, "flow.uninstall", json!({"flow_id":"flow-uninstall"})),
        json!({"flow_id":"flow-uninstall","removed":true,"changed":true})
    );
    assert_eq!(
        op(&f, "flow.uninstall", json!({"flow_id":"flow-uninstall"}))["changed"],
        false
    );
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.enable",
                json!({"flow_id":"flow-uninstall"})
            )
            .unwrap_err()
            .code,
        "flow_removed"
    );
    assert_eq!(
        f.module
            .rt
            .admit_events(std::slice::from_ref(&notice))
            .unwrap()
            .matched,
        0
    );
    assert_eq!(f.module.rt.drain_event_backlog().unwrap(), 0);
    f.module.engine.run_until_idle(20).unwrap();
    assert_eq!(
        f.module.rt.run(&admitted).unwrap().state,
        basal_core::RunState::Cancelled
    );
    let mut m2 = m.clone();
    m2["version"] = json!(2);
    m2["changes"] =
        json!("Changes the test behavior to exercise an upgrade while retaining its state.");
    let pending = install(&f, &Caller::Operator, "return 2;", &m2);
    assert_eq!(
        op(&f, "flow.details", json!({"flow_id":"flow-uninstall"}))["state"],
        "removed"
    );
    assert!(f.consent.decide(
        pending["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    let detail = op(&f, "flow.details", json!({"flow_id":"flow-uninstall"}));
    assert_eq!(detail["state"], "enabled");
    assert_eq!(detail["version"], 2);
    assert_eq!(f.module.rt.drain_event_backlog().unwrap(), 0);
    let (state, audit, count): (String, Option<String>, i64) = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok((
                c.query_row(
                    "SELECT state FROM event_receipts WHERE flow_id='flow-uninstall'",
                    [],
                    |r| r.get(0),
                )?,
                c.query_row(
                    "SELECT removed_by FROM flows WHERE flow_id='flow-uninstall'",
                    [],
                    |r| r.get(0),
                )?,
                c.query_row(
                    "SELECT COUNT(*) FROM run_identities WHERE flow_id='flow-uninstall'",
                    [],
                    |r| r.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(state, "refused");
    assert_eq!(audit, None);
    assert_eq!(
        count, 1,
        "queued event must never become a run after approval"
    );
    assert_eq!(f.module.rt.admit_events(&[notice]).unwrap().duplicate, 1);
}

#[test]
fn phone_uninstall_stops_schedules_and_keeps_history() {
    let f = setup("phone-schedule-remove");
    let mut m = manifest("flow-scheduled", None);
    m["trigger"] = json!({"schedule":{"interval":"5m"}});
    install_approved(&f, &Caller::Operator, "return 1;", &m);
    op(&f, "flow.uninstall", json!({"flow_id":"flow-scheduled"}));
    f.clock.set(T0 + 600_000);
    let tick = f.module.rt.scheduler().unwrap().tick().unwrap();
    assert!(tick.admitted.is_empty());
    assert_eq!(
        op(&f, "flow.details", json!({"flow_id":"flow-scheduled"}))["installs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    f.module
        .rt
        .store()
        .read(|c| {
            let audit: (String, i64) = c.query_row(
                "SELECT removed_by,removed_at FROM flows WHERE flow_id='flow-scheduled'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(audit, ("operator".into(), T0));
            Ok(())
        })
        .unwrap();
}

#[test]
fn phone_uninstall_ends_templates_but_refuses_core_packages() {
    let f = setup("phone-instances");
    let mut m = manifest("synthetic-package", None);
    m["sinks"][0]["agent"] = json!("$self");
    common::register_approved_package(&f, "return 1;", &m);
    let instance = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            json!({"package":"synthetic-package","version":1,"agent_id":TARGET,"generation":1}),
        )
        .unwrap();
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.uninstall",
                json!({"flow_id":instance["flow_id"]})
            )
            .unwrap_err()
            .code,
        "managed_by_core"
    );
    m["id"] = json!("synthetic-template");
    m["params"] = json!({"note":{"type":"string","max_bytes":100}});
    m["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
    common::register_approved_package(&f, "return 1;", &m);
    let instance = f.module.handle(&agent(TARGET),"flow.instantiate",json!({"template":"synthetic-template","version":1,"params":{"note":"synthetic"},"expires_in":"1h"})).unwrap();
    let detail = op(&f, "flow.details", json!({"flow_id":instance["flow_id"]}));
    assert_eq!(detail["template"], "synthetic-template");
    assert_eq!(detail["expires_at_ms"], T0 + 3_600_000);
    assert_eq!(detail["owner"], TARGET);
    assert_eq!(detail["params"], json!({"note":"synthetic"}));
    assert_eq!(detail["made_by"], json!({"kind":"agent","agent_id":TARGET}));
    assert_eq!(
        detail["installs"],
        json!([]),
        "package registry has no per-instance install request history"
    );
    op(&f, "flow.uninstall", json!({"flow_id":instance["flow_id"]}));
    assert_eq!(
        op(
            &f,
            "flow.instance.end",
            json!({"flow_id":instance["flow_id"]})
        )["ended"],
        false
    );
    assert_eq!(
        op(&f, "flow.details", json!({"flow_id":instance["flow_id"]}))["state"],
        "removed"
    );
}

/// A Fonso can set up again what the person removed, but only the person's
/// Resume starts it.
#[test]
fn a_removed_template_comes_back_paused_until_the_person_resumes_it() {
    let f = setup("phone-instance-again");
    let mut m = manifest("synthetic-again", None);
    m["sinks"][0]["agent"] = json!("$self");
    m["trigger"] = json!({"schedule":{"interval":"5m"}});
    m["params"] = json!({"note":{"type":"string","max_bytes":100}});
    m["template"] = json!({"max_per_agent":2,"max_lifetime":"1d"});
    common::register_approved_package(&f, "return 1;", &m);
    let start = |expires_in: &str| {
        f.module
            .handle(
                &agent(TARGET),
                "flow.instantiate",
                json!({"template":"synthetic-again","version":1,"params":{"note":"synthetic"},"expires_in":expires_in}),
            )
            .unwrap()
    };
    let scheduler = f.module.rt.scheduler().unwrap();
    let first = start("1h");
    assert!(first.get("paused").is_none());
    let flow = json!({"flow_id":first["flow_id"]});
    op(&f, "flow.uninstall", flow.clone());

    let again = start("2h");
    assert_eq!(again["flow_id"], first["flow_id"]);
    assert_eq!(again["paused"], true);
    assert_eq!(again["next_fire_at_ms"], Value::Null);
    let details = op(&f, "flow.details", flow.clone());
    assert_eq!(details["state"], "disabled");
    assert_eq!(details["allowed_actions"], json!(["resume", "uninstall"]));
    f.clock.set(T0 + 360_000);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert_eq!(start("3h")["paused"], true, "extending it changes nothing");

    op(&f, "flow.enable", flow.clone());
    assert!(start("3h").get("paused").is_none());
    f.clock.set(T0 + 600_000);
    assert_eq!(scheduler.tick().unwrap().new_runs().len(), 1);
}

#[test]
fn phone_ops_refuse_every_non_operator_and_invalid_params() {
    let f = setup("phone-refusals");
    seed(&f, "flow-refuse", None, OWNER);
    for method in [
        "flow.overview",
        "flow.details",
        "flow.uninstall",
        "flow.templates",
    ] {
        for caller in [
            agent(OWNER),
            Caller::Core,
            Caller::Local,
            Caller::Module {
                module_id: "broca".into(),
            },
            Caller::Other("synthetic".into()),
        ] {
            // Core reads `flow.templates` with the operator's reply; the
            // dedicated templates test below covers it.
            if method == "flow.templates" && caller == Caller::Core {
                continue;
            }
            let code = if caller == Caller::Local {
                "operator_carrier_required"
            } else {
                "not_permitted"
            };
            assert_eq!(
                f.module
                    .handle(&caller, method, json!({"flow_id":"flow-refuse"}))
                    .unwrap_err()
                    .code,
                code,
                "{method} {caller:?}"
            );
        }
    }
    for method in ["flow.details", "flow.uninstall"] {
        assert_eq!(
            f.module
                .handle(&Caller::Operator, method, json!({"flow_id":"unknown"}))
                .unwrap_err()
                .code,
            "not_found"
        );
        assert_eq!(
            f.module
                .handle(
                    &Caller::Operator,
                    method,
                    json!({"flow_id":"flow-refuse","extra":true})
                )
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.overview",
                json!({"agent_id":"Target"})
            )
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(
        f.module
            .handle(&Caller::Operator, "flow.overview", json!({"extra":true}))
            .unwrap_err()
            .code,
        "invalid_params"
    );
    for method in [
        "flow.overview",
        "flow.details",
        "flow.uninstall",
        "flow.templates",
    ] {
        assert!(
            basal_module::manifest::OPERATIONS
                .iter()
                .any(|(name, _, _)| *name == method)
        );
    }
}

#[test]
fn phone_pause_and_resume_admit_the_callers_that_uninstall_admits() {
    let f = setup("phone-pause-admission");
    seed(&f, "flow-pause", None, OWNER);
    let params = json!({"flow_id":"flow-pause"});
    let code = |caller: &Caller, method: &str| {
        f.module
            .handle(caller, method, params.clone())
            .unwrap_err()
            .code
    };
    for caller in [
        Caller::Local,
        Caller::Core,
        agent(OTHER),
        Caller::Module {
            module_id: "broca".into(),
        },
        Caller::Other("synthetic".into()),
    ] {
        let refused = code(&caller, "flow.uninstall");
        assert_eq!(code(&caller, "flow.disable"), refused, "{caller:?}");
        assert_eq!(code(&caller, "flow.enable"), refused, "{caller:?}");
    }
    assert_eq!(
        code(&Caller::Local, "flow.disable"),
        "operator_carrier_required"
    );

    for (caller, by) in [
        (Caller::Operator, "operator:operator"),
        (Caller::OperatorApp, "operator:local-direct"),
    ] {
        let call = |method: &str| f.module.handle(&caller, method, params.clone()).unwrap();
        for changed in [true, false] {
            assert_eq!(
                call("flow.disable"),
                json!({"flow_id":"flow-pause","state":"disabled","changed":changed})
            );
        }
        let flow = f.module.rt.flow("flow-pause").unwrap().unwrap();
        assert_eq!(flow.disabled_by.as_deref(), Some(by));
        assert_eq!(
            op(&f, "flow.details", params.clone())["disabled"],
            json!({"by":"operator","reason":"disabled by request"})
        );
        // It counts as the operator's pause, whichever app made it.
        assert_eq!(code(&agent(OWNER), "flow.enable"), "not_permitted");
        for changed in [true, false] {
            assert_eq!(
                call("flow.enable"),
                json!({"flow_id":"flow-pause","state":"enabled","changed":changed})
            );
        }
    }
}

/// One flow in one state: what the apps may offer for it, and what each
/// operation does with it when an app calls it anyway. `changed` and
/// `unchanged` are the reply's `changed`; anything else is a refusal's code.
struct ActionState {
    name: &'static str,
    flow_id: String,
    allowed: Vec<&'static str>,
    /// Pause, resume and uninstall.
    outcomes: [&'static str; 3],
}

/// A flow in every state an app can meet.
fn action_states(f: &Fixture) -> Vec<ActionState> {
    use basal_core::{Actor, install};
    const MANAGED: &str = "managed_by_core";
    let sql = |statement: &str, id: &str| {
        f.module
            .rt
            .store()
            .write(|tx| Ok(tx.execute(statement, [id])?))
            .unwrap()
    };
    let pause = |caller: &Caller, id: &str| {
        f.module
            .handle(caller, "flow.disable", json!({"flow_id":id}))
            .unwrap();
    };
    let disable = |actor: Actor, id: &str, reason: &str| {
        assert!(f.module.rt.disable_flow(id, &actor, reason).unwrap());
    };
    let mut states = Vec::new();
    let mut state = |name, flow_id: String, allowed: &[&'static str], outcomes| {
        states.push(ActionState {
            name,
            flow_id,
            allowed: allowed.to_vec(),
            outcomes,
        });
    };
    let flow = |id: &str| {
        seed(f, id, None, OWNER);
        id.to_owned()
    };
    let running = &["pause", "uninstall"];
    let paused = &["resume", "uninstall"];

    state(
        "enabled",
        flow("s-enabled"),
        running,
        ["changed", "unchanged", "changed"],
    );
    let id = flow("s-running");
    seed_run(f, &id, "run-s1", 1, "pending", None, Value::Null, None);
    state("running", id, running, ["changed", "unchanged", "changed"]);
    let id = flow("s-reconcile");
    seed_run(
        f,
        &id,
        "run-s2",
        2,
        "needs_reconcile",
        None,
        Value::Null,
        None,
    );
    state(
        "needs_reconcile",
        id,
        running,
        ["changed", "unchanged", "changed"],
    );
    let id = flow("s-pending");
    sql(
        "UPDATE installs SET state='validated',approval_ref=NULL,approved_at=NULL WHERE flow_id=?1",
        &id,
    );
    sql(
        "UPDATE flows SET approved_version=NULL WHERE flow_id=?1",
        &id,
    );
    state(
        "pending approval",
        id,
        &["uninstall"],
        ["changed", "unchanged", "changed"],
    );

    let id = flow("s-by-phone");
    pause(&Caller::Operator, &id);
    state(
        "paused from the phone",
        id,
        paused,
        ["unchanged", "changed", "changed"],
    );
    let id = flow("s-by-desktop");
    pause(&Caller::OperatorApp, &id);
    state(
        "paused from the desktop app",
        id,
        paused,
        ["unchanged", "changed", "changed"],
    );
    let id = flow("s-by-owner");
    pause(&agent(OWNER), &id);
    state(
        "paused by its owner",
        id,
        paused,
        ["changed", "changed", "changed"],
    );
    let id = flow("s-by-auto");
    disable(Actor::Runtime, &id, "run_limit_saturated");
    state(
        "stopped for running too often",
        id,
        paused,
        ["changed", "changed", "changed"],
    );
    let id = flow("s-grant-lost");
    disable(Actor::Core, &id, "grant_lost");
    state(
        "stopped for a lost permission",
        id,
        paused,
        ["changed", "changed", "changed"],
    );
    let id = flow("s-revoked");
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET install_id='install-s-revoked' WHERE flow_id=?1",
                [&id],
            )?;
            install::revoke(tx, &id, 1, "synthetic", T0)
        })
        .unwrap();
    state(
        "version revoked",
        id,
        &["uninstall"],
        ["changed", "changed", "changed"],
    );

    // An agent that retired: its version is withdrawn with it. An older store
    // can also hold a retired flow that still has its approved version.
    let retired = "agent_phone_retired";
    seed(f, "s-retired", None, retired);
    f.module
        .rt
        .observe_agent_identity(retired, basal_host::identity_watch::AgentIdentity::Retired)
        .unwrap();
    state(
        "retired agent",
        "s-retired".into(),
        &["uninstall"],
        ["changed", "agent_retired", "changed"],
    );
    let id = flow("s-retired-old");
    disable(Actor::Core, &id, "agent_retired");
    state(
        "retired agent, version kept",
        id,
        &["uninstall"],
        ["changed", "agent_retired", "changed"],
    );

    let id = flow("s-removed");
    op(f, "flow.uninstall", json!({"flow_id":id}));
    state(
        "removed by the operator",
        id,
        &[],
        ["unchanged", "flow_removed", "unchanged"],
    );

    // Package copies that prefrontal or another module keeps in place.
    let copies = Caller::Core;
    let copy = |package: &str| {
        let m = managed_copy_manifest(package, "Synthetic copy");
        register_copy_package(f, &copies, &m, None);
        ensure_copy(f, &copies, &m, None)["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    state(
        "managed copy",
        copy("s-managed"),
        &["pause"],
        ["changed", "unchanged", MANAGED],
    );
    let id = copy("s-managed-paused");
    pause(&Caller::OperatorApp, &id);
    state(
        "managed copy, paused",
        id,
        &["resume"],
        ["unchanged", "changed", MANAGED],
    );
    let id = copy("s-managed-removed");
    f.module
        .handle(
            &copies,
            "flow.instance.remove",
            json!({"package":"s-managed-removed","agent_id":OWNER,"generation":2}),
        )
        .unwrap();
    state(
        "managed copy, removed by prefrontal",
        id,
        &[],
        ["changed", "unchanged", MANAGED],
    );
    let persona = register_persona(f, None);
    let (switched, own_pause) = (persona(OWNER), persona(OTHER));
    pause(&agent(OTHER), &own_pause);
    op(
        f,
        "flow.persona.switch",
        json!({"package":"phone-persona","persona_id":"docs","on":false}),
    );
    state(
        "stopped by the persona switch",
        switched,
        &[],
        ["changed", "persona_off", MANAGED],
    );
    state(
        "paused by its owner while the persona is off",
        own_pause,
        &[],
        ["changed", "persona_off", MANAGED],
    );

    // Copies of a template that agents made for themselves.
    register_template(f, 1);
    let mut limit = 0;
    let mut own = || {
        limit += 1;
        instantiate(f, &agent(OWNER), 1, limit)["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    state(
        "own template copy",
        own(),
        running,
        ["changed", "unchanged", "changed"],
    );
    let id = own();
    pause(&Caller::OperatorApp, &id);
    op(f, "flow.instance.end", json!({"flow_id":id}));
    state(
        "own template copy, ended while paused",
        id,
        &[],
        ["unchanged", "changed", "unchanged"],
    );
    let expire = "UPDATE template_instances SET expires_at=1 WHERE flow_id=?1";
    let id = own();
    sql(expire, &id);
    state(
        "own template copy, expired",
        id,
        &[],
        ["changed", "unchanged", "changed"],
    );
    let id = own();
    pause(&Caller::OperatorApp, &id);
    sql(expire, &id);
    state(
        "own template copy, expired while paused",
        id,
        &[],
        ["unchanged", "changed", "changed"],
    );
    let bound = docs_proposals_manifest();
    register_copy_package(f, &Caller::Core, &bound, Some(&alfonso_persona(None)));
    let id = own_copy(f, &bound, json!({"limit":2}))["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    op(
        f,
        "flow.persona.switch",
        json!({"package":bound["id"],"persona_id":"alfonso","on":false}),
    );
    state(
        "own template copy, stopped by the persona switch",
        id,
        &["uninstall"],
        ["changed", "persona_off", "changed"],
    );

    // Moved here from another computer and not approved on this one yet. A
    // copy keeps the version it had there; an ordinary flow has none.
    let moved = "UPDATE flows SET state='disabled',disabled_by='move',
        disabled_reason='moved_pending_approval' WHERE flow_id=?1";
    let other_template = "s-moved-template";
    let mut m: Value = serde_json::from_str(&template_manifest(1)).unwrap();
    m["id"] = json!(other_template);
    register_copy_package(f, &Caller::Operator, &m, None);
    let id = own_copy(f, &m, json!({"limit":1,"tone":"short"}))["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    sql(moved, &id);
    state(
        "template copy that moved in",
        id,
        &["uninstall"],
        ["changed", "changed", "changed"],
    );
    let id = flow("s-moved");
    sql(moved, &id);
    sql(
        "UPDATE flows SET approved_version=NULL WHERE flow_id=?1",
        &id,
    );
    state(
        "flow that moved in",
        id,
        &["uninstall"],
        ["changed", "changed", "changed"],
    );

    // Agents that aren't here any more.
    let archived = "agent_phone_archived";
    seed(f, "s-archived", None, archived);
    sql(
        "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
         VALUES (?1,'archived','cut-archived','synthetic.alfonso',1)",
        archived,
    );
    state(
        "archived agent",
        "s-archived".into(),
        &[],
        ["agent_archived"; 3],
    );
    let gone = "agent_phone_gone";
    seed(f, "s-gone", None, gone);
    f.module
        .rt
        .release_agent(gone, "cut-gone", "box-synthetic", |_, _| Ok(()))
        .unwrap();
    state(
        "agent that moved away",
        "s-gone".into(),
        &[],
        ["agent_moved"; 3],
    );
    states
}

#[test]
fn allowed_actions_match_what_each_operation_does_in_every_state() {
    for (index, (action, method)) in [
        ("pause", "flow.disable"),
        ("resume", "flow.enable"),
        ("uninstall", "flow.uninstall"),
    ]
    .into_iter()
    .enumerate()
    {
        let f = setup("phone-allowed-actions");
        let states = action_states(&f);
        let overview = op(
            &f,
            "flow.overview",
            json!({"include_removed":true,"removed_limit":200}),
        );
        let rows = overview["flows"].as_array().unwrap();
        assert_eq!(rows.len(), states.len(), "every flow has one state");
        for ActionState {
            name,
            flow_id,
            allowed,
            outcomes,
        } in states
        {
            let params = json!({"flow_id":flow_id});
            let row = rows.iter().find(|row| row["flow_id"] == flow_id.as_str());
            let detail = op(&f, "flow.details", params.clone());
            assert_eq!(row.unwrap()["allowed_actions"], json!(allowed), "{name}");
            assert_eq!(detail["allowed_actions"], json!(allowed), "{name}");
            let outcome = match f.module.handle(&Caller::OperatorApp, method, params) {
                Ok(reply) if reply["changed"] == true => "changed".into(),
                Ok(_) => "unchanged".into(),
                Err(error) => error.code,
            };
            assert_eq!(outcome, outcomes[index], "{action}: {name}");
            if allowed.contains(&action) {
                assert_eq!(outcome, "changed", "offers a useless {action}: {name}");
            }
        }
    }
}

#[test]
fn held_requests_phone_projections_offer_no_actions() {
    let f = setup("phone-held-actions");
    seed(&f, "phone-held-flow", None, OWNER);
    let params = json!({"flow_id":"phone-held-flow"});
    assert_eq!(
        op(&f, "flow.details", params.clone())["allowed_actions"],
        json!(["pause", "uninstall"])
    );

    basal_core::restore_at_rest::prepare(
        f.module.rt.store(),
        basal_core::restore_at_rest::Inputs {
            run_id: "phone-restore",
            this_computer: true,
            restored_at_ms: T0 + 1,
            read_at_ms: T0 + 1,
        },
    )
    .unwrap();
    let overview = op(&f, "flow.overview", json!({}));
    assert_eq!(overview["flows"][0]["flow_id"], "phone-held-flow");
    assert_eq!(overview["flows"][0]["allowed_actions"], json!([]));
    assert_eq!(op(&f, "flow.details", params)["allowed_actions"], json!([]));
}

#[test]
fn a_move_in_progress_keeps_the_actions_it_refuses_for_now() {
    let f = setup("phone-allowed-frozen");
    seed(&f, "flow-frozen", None, OWNER);
    f.module
        .rt
        .store()
        .write(|tx| basal_core::agent_move::freeze(tx, OWNER, "cut-frozen", T0))
        .unwrap()
        .unwrap();
    let params = json!({"flow_id":"flow-frozen"});
    assert_eq!(
        op(&f, "flow.details", params.clone())["allowed_actions"],
        json!(["pause", "uninstall"])
    );
    let refused = f
        .module
        .handle(&Caller::OperatorApp, "flow.disable", params);
    assert_eq!(refused.unwrap_err().code, "agent_moving");
}

/// The next version of a manifest, with the reason its card needs.
fn next_version(m: &Value) -> Value {
    let mut m = m.clone();
    m["version"] = json!(m["version"].as_u64().unwrap() + 1);
    m["changes"] = json!("A later version, approved while the flow is paused.");
    m
}

#[test]
fn a_persons_pause_outlasts_the_approval_of_a_new_version() {
    let f = setup("phone-pause-versions");
    let every = json!({"schedule":{"interval":"5m"}});
    // One flow already runs on a schedule. The other gets its first schedule
    // from the version that is approved while it is paused.
    let mut flows = Vec::new();
    for (id, trigger) in [
        ("flow-pause-scheduled", Some(&every)),
        ("flow-pause-events", None),
    ] {
        let mut m = manifest(id, None);
        m["sinks"][0]["agent"] = json!(OWNER);
        if let Some(trigger) = trigger {
            m["trigger"] = trigger.clone();
        }
        install_approved(&f, &agent(OWNER), "return 1;", &m);
        flows.push((id.to_owned(), m, json!(["resume", "uninstall"])));
    }
    let mut package = managed_copy_manifest("phone-pause-package", "Synthetic copy");
    package["trigger"] = every.clone();
    register_copy_package(&f, &Caller::Core, &package, None);
    let copy = ensure_copy(&f, &Caller::Core, &package, None)["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    flows.push((copy, package, json!(["resume"])));

    for (id, m, allowed) in &flows {
        let params = json!({"flow_id":id});
        f.module
            .handle(&Caller::OperatorApp, "flow.disable", params.clone())
            .unwrap();
        let mut next = next_version(m);
        next["trigger"] = every.clone();
        if m["id"] == id.as_str() {
            install_approved(&f, &agent(OWNER), "return 2;", &next);
        } else {
            register_copy_package(&f, &Caller::Core, &next, None);
            f.module
                .handle(
                    &Caller::Core,
                    "flow.instance.ensure",
                    json!({"package":m["id"],"version":2,"agent_id":OWNER,"generation":2}),
                )
                .unwrap();
        }
        let row = op(&f, "flow.details", params);
        assert_eq!(row["version"], 2, "{id}");
        assert_eq!(row["state"], "disabled", "{id}");
        assert_eq!(row["disabled"]["by"], "operator", "{id}");
        assert_eq!(row["allowed_actions"], *allowed, "{id}");
    }

    let scheduler = f.module.rt.scheduler().unwrap();
    f.clock.set(T0 + 3_600_000 + 60_000);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    for (id, _, _) in &flows {
        f.module
            .handle(&Caller::OperatorApp, "flow.enable", json!({"flow_id":id}))
            .unwrap();
    }
    assert!(
        scheduler.tick().unwrap().new_runs().is_empty(),
        "nothing from the time before the resume is made up for"
    );
    f.clock.set(T0 + 3_600_000 + 300_000);
    assert_eq!(scheduler.tick().unwrap().new_runs().len(), flows.len());
}

#[test]
fn a_resume_makes_up_for_neither_missed_times_nor_missed_events() {
    let f = setup("phone-resume-missed");
    let mut m = manifest("flow-missed", None);
    m["sinks"][0]["agent"] = json!(OWNER);
    // The policy that would catch up on each missed time after a sleep.
    m["trigger"]["schedule"] = json!({"interval":"5m","missed":"each","each_cap":10});
    install_approved(&f, &agent(OWNER), "return 1;", &m);
    let params = json!({"flow_id":"flow-missed"});
    let app = |method: &str| {
        f.module
            .handle(&Caller::OperatorApp, method, params.clone())
            .unwrap()
    };
    let event = |n: u8, at: i64| basal_core::events::Notice {
        subject: "ck.synthetic.event.plexus.pull_request_review.v1".into(),
        event_key: format!("{n:064}"),
        digest: "b".repeat(64),
        headers: BTreeMap::new(),
        published_at_ms: at,
    };
    let runs = || {
        op(&f, "flow.details", params.clone())["runs"]
            .as_array()
            .unwrap()
            .len()
    };
    let scheduler = f.module.rt.scheduler().unwrap();
    app("flow.disable");

    // Twenty minutes pass, one event among them. The engine keeps looking at
    // the schedule, as it does while the computer is awake.
    for minute in 1..=22 {
        f.clock.set(T0 + minute * 60_000);
        assert!(scheduler.tick().unwrap().planned.is_empty());
    }
    let missed = event(1, T0 + 10 * 60_000);
    assert_eq!(
        f.module
            .rt
            .admit_events(std::slice::from_ref(&missed))
            .unwrap()
            .matched,
        0
    );

    app("flow.enable");
    assert_eq!(f.module.rt.drain_event_backlog().unwrap(), 0);
    assert!(scheduler.tick().unwrap().planned.is_empty());
    assert_eq!(runs(), 0);

    // It goes on with the next event and the next due time.
    let next = event(2, T0 + 23 * 60_000);
    assert_eq!(f.module.rt.admit_events(&[next]).unwrap().admitted, 1);
    f.clock.set(T0 + 25 * 60_000);
    assert_eq!(scheduler.tick().unwrap().new_runs().len(), 1);
    assert_eq!(runs(), 2);
}

#[test]
fn phone_templates_admits_core_with_operator_reply() {
    let f = setup("phone-templates-core");
    let mut package = manifest("synthetic-package", None);
    package["sinks"][0]["agent"] = json!("$self");
    common::register_approved_package(&f, "return 1;", &package);
    let operator = f
        .module
        .handle(&Caller::Operator, "flow.templates", json!({}))
        .unwrap();
    let core = f
        .module
        .handle(&Caller::Core, "flow.templates", json!({}))
        .unwrap();
    assert_eq!(core, operator);
    assert_eq!(
        operator["templates"].as_array().unwrap().len(),
        1,
        "the reply lists the approved package"
    );
    assert_eq!(
        f.module
            .handle(&Caller::Core, "flow.templates", Value::Null)
            .unwrap(),
        operator
    );
    for (caller, code) in [
        (agent(OWNER), "not_permitted"),
        (Caller::Local, "operator_carrier_required"),
        (
            Caller::Module {
                module_id: "broca".into(),
            },
            "not_permitted",
        ),
    ] {
        assert_eq!(
            f.module
                .handle(&caller, "flow.templates", json!({}))
                .unwrap_err()
                .code,
            code,
            "flow.templates {caller:?}"
        );
    }
}

fn refusal(f: &Fixture, caller: &Caller, method: &str, params: Value) -> Value {
    let error = f.module.handle(caller, method, params).unwrap_err();
    let mut value = json!({"error":{"code":error.code,"message":error.message}});
    if let Some(detail) = error.detail {
        value["error"]["detail"] = detail;
    }
    value
}

fn held_vectors() -> BTreeMap<String, Value> {
    use basal_core::{InstallGate, RunState, run_records::State};

    // Keep the gated fixture separate so the existing ungated samples retain
    // their flow set and bytes. Only the held run reaches these readers.
    let f = fixture(
        "phone-vectors-held",
        Options {
            install_gate: InstallGate::Core,
            dry_run_max_fires: Some(0),
            ..Options::with_worker()
        },
    );
    let flow = "flow-phone-held";
    let run = "run-phone-held";
    seed(&f, flow, None, "operator");
    f.module
        .rt
        .fixture_run(
            run,
            flow,
            1,
            "return 1;",
            &manifest(flow, None).to_string(),
            State::new(T0),
        )
        .unwrap();
    let hash = f.module.rt.run(run).unwrap().code_hash;
    // Keep the pinned install history for the phone projection. The current
    // approval and catalog hold are now sourced from the instance's package.
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
            VALUES ('phone-hold-parent',1,?1,?2,'return 1;',?3)",
            params![hash.as_slice(),manifest(flow,None).to_string(),T0])?;
        tx.execute("INSERT INTO package_approvals(package,version,code_hash,install_id,state)
            VALUES ('phone-hold-parent',1,?1,'parent-held-install','approved')", [hash.as_slice()])?;
        tx.execute("UPDATE flows SET package='phone-hold-parent' WHERE flow_id=?1",[flow])?;
        tx.execute("INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES (?1,1,'held-instance-install')",[flow])?;
        tx.execute("INSERT INTO schedules(flow_id,version,spec,state,anchor_ms,next_due_ms,updated_at)
            VALUES (?1,1,'{\"interval\":\"15m\"}','active',?2,?3,?2)", params![flow,T0,T0+15*60_000])?;
        Ok(())
    }).unwrap();
    f.module.rt.set_test_flow_head_ready(flow, 1, true);
    let mut values = BTreeMap::new();
    for (suffix, since) in [("held", Some(T0 - 60_000)), ("held-no-since", None)] {
        let catalog = json!({"code":"catalog_status_stale","stale_since_ms":since});
        f.module.rt.store().write(|tx| {
            Ok(tx.execute("UPDATE package_approvals SET catalog_held=1,catalog=?1 WHERE package='phone-hold-parent' AND version=1",
                [catalog.to_string()])?)
        }).unwrap();
        f.module.engine.run_until_idle(20).unwrap();
        assert_eq!(f.module.rt.run(run).unwrap().state, RunState::Pending);
        let overview = op(&f, "flow.overview", json!({}));
        let details = op(&f, "flow.details", json!({"flow_id":flow}));
        assert!(overview["flows"][0].get("next_run_at_ms").is_none());
        assert!(details.get("next_run_at_ms").is_none());
        values.insert(format!("overview-{suffix}.json"), overview);
        values.insert(format!("details-{suffix}.json"), details);
        f.clock.advance(1_000);
    }
    values
}

fn register_persona<'a>(f: &'a Fixture, title: Option<&str>) -> impl Fn(&str) -> String + 'a {
    let package = "phone-persona";
    let caller = Caller::Module {
        module_id: "magic-context".into(),
    };
    let mut m = events_manifest(package);
    m["sinks"][0]["agent"] = json!("$self");
    let mut persona = json!({"id":"docs","digest":"d".repeat(64),
        "source":{"kind":"module","module":"magic-context"}});
    if let Some(title) = title {
        persona["title"] = json!(title);
    }
    let registered = f
        .module
        .handle(
            &caller,
            "package.register",
            json!({
                "script":"return 1;","manifest":m.to_string(),
                "persona":persona,
            }),
        )
        .unwrap();
    assert_eq!(registered["approval"], json!({"kind":"persona"}));
    move |agent_id| {
        f.module
            .handle(
                &caller,
                "flow.instance.ensure",
                json!({"package":package,"version":1,"agent_id":agent_id,"generation":1}),
            )
            .unwrap()["flow_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }
}

fn persona_vectors() -> BTreeMap<String, Value> {
    let f = setup("phone-vectors-persona");
    let ensure = register_persona(&f, None);
    let owner_disabled = ensure(OWNER);
    let switch_disabled = ensure(OTHER);

    let overview = op(&f, "flow.overview", json!({}));
    let binding = &overview["flows"][0]["persona"];
    let mut expected = json!({
        "package":"phone-persona","id":"docs","source_kind":"module","module":"magic-context","off":false,"reason":null,
    });
    assert_eq!(binding, &expected);
    let switched = op(
        &f,
        "flow.persona.switch",
        json!({"package":binding["package"],"persona_id":binding["id"],"on":false}),
    );
    assert_eq!(switched["changed"], true);
    assert_eq!(switched["instances"], 2);
    f.module
        .handle(
            &agent(OWNER),
            "flow.disable",
            json!({"flow_id":owner_disabled,"reason":"Paused by agent"}),
        )
        .unwrap();

    expected["off"] = json!(true);
    let overview = op(&f, "flow.overview", json!({}));
    let rows = overview["flows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let mut values = BTreeMap::new();
    for (id, by, reason, sample) in [
        (
            &switch_disabled,
            "persona",
            "persona_off",
            "details-persona-switch-disabled.json",
        ),
        (
            &owner_disabled,
            "owner",
            "Paused by agent",
            "details-persona-owner-disabled.json",
        ),
    ] {
        let row = rows
            .iter()
            .find(|row| row["flow_id"] == id.as_str())
            .unwrap();
        let detail = op(&f, "flow.details", json!({"flow_id":id}));
        for view in [row, &detail] {
            assert_eq!(view["state"], "disabled");
            assert_eq!(view["persona"], expected);
            let mut disabled = json!({"by":by,"reason":reason});
            if by == "persona" {
                disabled["causes"] = json!([{"code":"persona_off","group":"settings"}]);
            }
            assert_eq!(view["disabled"], disabled);
        }
        values.insert(sample.into(), detail);
    }
    values.insert("overview-persona-off.json".into(), overview);
    values
}

fn persona_title_vectors() -> BTreeMap<String, Value> {
    let f = setup("phone-vectors-persona-title");
    register_persona(&f, Some("Docs Helper"))(OWNER);
    let overview = op(&f, "flow.overview", json!({}));
    assert_eq!(overview["flows"][0]["persona"]["title"], "Docs Helper");
    let templates = op(&f, "flow.templates", json!({}));
    assert_eq!(
        templates["templates"][0]["made_by"],
        json!({"personas":["docs"],"persona_titles":{"docs":"Docs Helper"}})
    );
    BTreeMap::from([
        ("overview-persona-title.json".into(), overview),
        ("templates-persona-title.json".into(), templates),
    ])
}

fn managed_copy_manifest(package: &str, title: &str) -> Value {
    let mut m = manifest(package, Some(json!({"kind":"agent","id":"$self"})));
    m["title"] = json!(title);
    m
}

fn register_copy_package(f: &Fixture, caller: &Caller, m: &Value, persona: Option<&Value>) {
    let mut args = json!({"script":"return 1;","manifest":m.to_string()});
    if let Some(persona) = persona {
        args["persona"] = persona.clone();
    }
    let registered = f.module.handle(caller, "package.register", args).unwrap();
    if let Some(card_id) = registered["card_id"].as_str() {
        assert!(f.consent.decide(card_id, CardDecision::Approve, "operator"));
    }
}

fn ensure_copy(f: &Fixture, caller: &Caller, m: &Value, persona: Option<&Value>) -> Value {
    let mut args =
        json!({"package":m["id"],"version":m["version"],"agent_id":OWNER,"generation":1});
    if let Some(persona) = persona {
        args["persona"] = persona.clone();
    }
    f.module
        .handle(caller, "flow.instance.ensure", args)
        .unwrap()
}

fn own_copy(f: &Fixture, m: &Value, params: Value) -> Value {
    f.module
        .handle(
            &agent(OWNER),
            "flow.instantiate",
            json!({"template":m["id"],"version":m["version"],"params":params,"expires_in":"1h"}),
        )
        .unwrap()
}

fn managed_copy_views(f: &Fixture, copy: &Value) -> (Value, Value) {
    let overview = op(f, "flow.overview", json!({}));
    assert_eq!(overview["flows"].as_array().unwrap().len(), 1);
    assert_eq!(overview["flows"][0]["flow_id"], copy["flow_id"]);
    let detail = op(f, "flow.details", json!({"flow_id":copy["flow_id"]}));
    (overview, detail)
}

fn alfonso_persona(title: Option<&str>) -> Value {
    let mut persona = json!({"id":"alfonso","digest":"a".repeat(64),
        "source":{"kind":"module","module":"prefrontal"}});
    if let Some(title) = title {
        persona["title"] = json!(title);
    }
    persona
}

fn board_tidy_views(title: Option<&str>) -> (Value, Value) {
    let f = setup("phone-managed-board-tidy");
    let m = managed_copy_manifest("board-tidy", "Tidy the board");
    let persona = alfonso_persona(title);
    register_copy_package(&f, &Caller::Core, &m, Some(&persona));
    let reply = ensure_copy(&f, &Caller::Core, &m, Some(&persona));
    managed_copy_views(&f, &reply)
}

fn module_managed_views() -> (Value, Value) {
    let f = setup("phone-managed-module");
    let caller = Caller::Module {
        module_id: "magic-context".into(),
    };
    let m = managed_copy_manifest("module-notes", "File module notes");
    register_copy_package(&f, &caller, &m, None);
    let reply = ensure_copy(&f, &caller, &m, None);
    managed_copy_views(&f, &reply)
}

const COPY_AT: &str = "2026-05-01T00:30:00Z";

#[test]
fn phone_resume_admits_an_overdue_reminder_on_the_next_tick() {
    let f = setup("phone-resume-overdue-reminder");
    let mut m = managed_copy_manifest("remind-at", "Send a reminder");
    m["trigger"] = json!({"schedule":{"at":"$params.at","missed":"once"}});
    m["params"] = json!({"at":{"type":"timestamp","max_ahead":"1d"}});
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1h","fire_is_due":true});
    register_copy_package(&f, &Caller::Core, &m, None);
    let copy = own_copy(&f, &m, json!({"at":COPY_AT}));
    let flow_id = copy["flow_id"].as_str().unwrap();
    let params = json!({"flow_id":flow_id});
    let app = |method: &str| {
        f.module
            .handle(&Caller::OperatorApp, method, params.clone())
            .unwrap()
    };
    let scheduler = f.module.rt.scheduler().unwrap();
    let next_fire = || {
        f.module
            .handle(&Caller::Core, "flow.instance.live", json!({}))
            .unwrap()["instances"][0]["next_fire_at_ms"]
            .clone()
    };
    assert_eq!(app("flow.disable")["changed"], true);
    let due: jiff::Timestamp = COPY_AT.parse().unwrap();
    let resumed_at = due.as_millisecond() + 10 * 60_000;
    f.clock.set(resumed_at);
    assert!(scheduler.tick().unwrap().planned.is_empty());
    let before = app("flow.details");
    assert_eq!(before["state"], "disabled");
    assert_eq!(before["allowed_actions"], json!(["resume", "uninstall"]));
    assert_eq!(before["runs"], json!([]));
    assert!(before.get("next_run_at_ms").is_none());
    assert_eq!(next_fire(), Value::Null);

    let woken = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let listener = woken.clone();
    use std::sync::atomic::Ordering;
    f.module.rt.on_work(std::sync::Arc::new(move || {
        listener.store(true, Ordering::SeqCst);
    }));
    let resume = app("flow.enable");
    assert_eq!(
        resume,
        json!({"flow_id":flow_id,"state":"enabled","changed":true})
    );
    assert!(woken.load(Ordering::SeqCst));
    assert_eq!(next_fire(), due.as_millisecond());
    assert_eq!(app("flow.details")["next_run_at_ms"], due.as_millisecond());
    let report = scheduler.tick().unwrap();
    assert_eq!(
        report.new_runs().len(),
        1,
        "Resume must make the reminder due"
    );
    assert_eq!(report.admitted[0].trigger_id, format!("schedule:{COPY_AT}"));
    assert!(scheduler.tick().unwrap().admitted.is_empty());
    assert_eq!(next_fire(), Value::Null);
    let after = app("flow.details");
    assert_eq!(after["state"], "enabled");
    assert_eq!(after["allowed_actions"], json!(["pause", "uninstall"]));
    assert_eq!(after["runs"].as_array().unwrap().len(), 1);
    assert_eq!(after["runs"][0]["trigger"], "schedule");
    assert_eq!(after["runs"][0]["admitted_at_ms"], resumed_at);
    assert!(after.get("next_run_at_ms").is_none());

    let exchange = |method, result| json!({"request":{"method":method,"params":params},"response":{"result":result}});
    let scenario = json!({
        "before":exchange("flow.details", before),
        "resume":exchange("flow.enable", resume),
        "after":exchange("flow.details", after),
    });
    check_overdue_resume_vector(&scenario);
}

fn check_overdue_resume_vector(scenario: &Value) {
    const FILE: &str = "overdue-reminder.json";
    if let Some(record) = std::env::var_os("BASAL_RECORD_OVERDUE_RESUME_VECTOR") {
        let dir = std::path::PathBuf::from(record);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(FILE),
            serde_json::to_string_pretty(scenario).unwrap() + "\n",
        )
        .unwrap();
        return;
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flows-resume-overdue-v1-pretag")
        .join(FILE);
    let recorded: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(scenario["resume"], recorded["resume"]);
    for step in ["before", "after"] {
        assert_eq!(
            scenario[step]["request"], recorded[step]["request"],
            "{step}"
        );
        let actual = &scenario[step]["response"]["result"];
        let sample = &recorded[step]["response"]["result"];
        for field in ["flow_id", "state", "allowed_actions", "when"] {
            assert_eq!(actual[field], sample[field], "{step}.{field}");
        }
    }
    assert_eq!(recorded["before"]["response"]["result"]["runs"], json!([]));
    let actual = &scenario["after"]["response"]["result"]["runs"];
    let sample = &recorded["after"]["response"]["result"]["runs"];
    assert_eq!(sample.as_array().unwrap().len(), 1);
    for field in ["trigger", "admitted_at_ms"] {
        assert_eq!(actual[0][field], sample[0][field], "{field}");
    }
}

fn remind_at_views() -> (Value, Value) {
    let f = setup("phone-managed-remind-at");
    let mut m = managed_copy_manifest("remind-at", "Send a reminder");
    m["trigger"] = json!({"schedule":{"at":"$params.at"}});
    m["params"] = json!({"at":{"type":"timestamp","max_ahead":"1d"}});
    // The recorded sample ends an hour after the start. A template that allows
    // more would let the reminder live for a week after its time.
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1h"});
    // Bind the persona after approval; a parameterized template cannot gain
    // approval through the persona policy alone.
    register_copy_package(&f, &Caller::Core, &m, None);
    register_copy_package(
        &f,
        &Caller::Core,
        &m,
        Some(&alfonso_persona(Some("Alfonso"))),
    );
    let reply = own_copy(&f, &m, json!({"at":COPY_AT}));
    managed_copy_views(&f, &reply)
}

fn docs_proposals_manifest() -> Value {
    let mut m = managed_copy_manifest("docs-proposals", "Review docs proposals");
    m["params"] = json!({"limit":{"type":"integer","min":1,"max":5}});
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
    m
}

fn docs_proposals_views() -> (Value, Value) {
    let f = setup("phone-managed-docs-proposals");
    let m = docs_proposals_manifest();
    register_copy_package(&f, &Caller::Core, &m, None);
    let reply = own_copy(&f, &m, json!({"limit":2}));
    managed_copy_views(&f, &reply)
}

fn own_cron_views() -> (Value, Value) {
    let f = setup("phone-own-cron");
    let mut m = manifest("phone-own-cron", None);
    m["sinks"][0]["agent"] = json!(OWNER);
    m["trigger"] = json!({"schedule":{"cron":"30 9 * * 1-5","tz":"Europe/Madrid"}});
    let flow_id = install_approved(&f, &agent(OWNER), "return 1;", &m);
    managed_copy_views(&f, &json!({"flow_id":flow_id}))
}

fn first_match_views() -> (Value, Value) {
    let f = setup("phone-first-match");
    let mut m = managed_copy_manifest("phone-first-match", "Check for the first review");
    m["params"] = json!({"source":{"type":"enum","values":["plexus"]}});
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
    m["trigger"]["events"][0]["module"] = json!("$params.source");
    m["ends"] = json!("first_match");
    register_copy_package(&f, &Caller::Core, &m, None);
    let reply = own_copy(&f, &m, json!({"source":"plexus"}));
    managed_copy_views(&f, &reply)
}

#[test]
fn phone_when_projects_the_declared_cron() {
    let (overview, detail) = own_cron_views();
    for row in [&overview["flows"][0], &detail] {
        assert_eq!(row["owner"], OWNER);
        assert_eq!(row["trigger"], "cron 30 9 * * 1-5, Europe/Madrid");
        assert_eq!(
            row["when"],
            json!({"schedule":{"cron":"30 9 * * 1-5","tz":"Europe/Madrid"},"repeats":true})
        );
        assert!(row.get("ends").is_none());
        assert!(row.get("made_by").is_none());
    }
}

#[test]
fn phone_ends_and_when_project_the_effective_template() {
    let (overview, detail) = first_match_views();
    for row in [&overview["flows"][0], &detail] {
        assert_eq!(row["trigger"], "on plexus pull_request_review");
        assert_eq!(
            row["when"],
            json!({"events":[{"module":"plexus","name":"pull_request_review"}],"repeats":true})
        );
        assert_eq!(row["ends"], "first_match");
    }
}

#[test]
fn phone_ends_refuses_invalid_declarations_at_intake() {
    let f = setup("phone-ends-intake");
    let plain = manifest("phone-ends-intake", None);
    for (ends, code) in [
        (json!("first_match"), "ends_requires_template"),
        (json!("first_success"), "invalid_ends"),
        (json!(true), "invalid_ends"),
        (Value::Null, "invalid_ends"),
    ] {
        let mut m = plain.clone();
        m["ends"] = ends;
        for method in ["flow.install", "package.register"] {
            let err = f
                .module
                .handle(
                    &Caller::Operator,
                    method,
                    json!({"script":"return 1;","manifest":m.to_string()}),
                )
                .unwrap_err();
            assert_eq!(err.code, code, "{method}: {err:?}");
            assert_eq!(err.detail, Some(json!({"field":"ends"})));
        }
    }
}

#[test]
fn managed_by_persona_names_the_binding_and_omits_a_missing_title() {
    for title in [Some("Alfonso"), None] {
        let (overview, detail) = board_tidy_views(title);
        let mut manager = json!({"kind":"persona","persona_id":"alfonso"});
        if let Some(title) = title {
            manager["title"] = json!(title);
        }
        for row in [&overview["flows"][0], &detail] {
            assert_eq!(row["managed_by"], manager);
            assert_ne!(
                row["state"], "pending_approval",
                "a stored persona copy already serves an approved version"
            );
            assert_eq!(
                row["made_by"],
                json!({"kind":"module","module":"prefrontal"})
            );
            assert_eq!(row["persona"]["id"], "alfonso");
        }
    }
}

#[test]
fn managed_by_module_names_the_reconciler() {
    let (overview, detail) = module_managed_views();
    for row in [&overview["flows"][0], &detail] {
        let manager = json!({"kind":"module","module":"magic-context"});
        assert_eq!(row["managed_by"], manager);
        assert_ne!(
            row["state"], "pending_approval",
            "a stored module copy already serves an approved version"
        );
        assert_eq!(row["made_by"], manager);
        assert!(row.get("persona").is_none());
    }
}

#[test]
fn managed_by_revoked_legacy_copies_are_stored_not_projected() {
    for (kind, reconciler, persona) in [
        ("persona", Caller::Core, Some(alfonso_persona(None))),
        (
            "module",
            Caller::Module {
                module_id: "magic-context".into(),
            },
            None,
        ),
    ] {
        let f = setup("phone-managed-revoked");
        let package = "revoked-legacy";
        let m = managed_copy_manifest(package, "Revoked legacy copy");
        register_copy_package(&f, &reconciler, &m, persona.as_ref());
        let reply = ensure_copy(&f, &reconciler, &m, persona.as_ref());
        assert!(
            f.module
                .rt
                .store()
                .write(|tx| { basal_core::install::revoke(tx, package, 1, "revoked for test", T0) })
                .unwrap()
        );
        let (overview, detail) = managed_copy_views(&f, &reply);
        for row in [&overview["flows"][0], &detail] {
            assert_eq!(row["state"], "pending_approval");
            assert_eq!(row["managed_by"]["kind"], kind);
            assert_eq!(row["kind"], json!({"id":"revoked-legacy"}));
            assert!(row.get("projected").is_none());
        }
        if kind == "module" {
            let mut overview = overview;
            phone_vector_rows::strip_new_phone_fields(&mut overview);
            let sample = json!({
                "request":{"method":"flow.overview","params":{}},
                "response":{"result":overview},
            });
            let recording = std::env::var_os("BASAL_RECORD_KEY_WAIT_PHONE_VECTORS");
            let dir = recording
                .as_ref()
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| {
                    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("../../test-vectors/flows-phone-v1-key-wait-pretag")
                });
            let file = dir.join("overview-revoked-legacy-module.json");
            let text = serde_json::to_string_pretty(&sample).unwrap() + "\n";
            if recording.is_some() {
                std::fs::create_dir_all(dir).unwrap();
                std::fs::write(&file, &text).unwrap();
            }
            assert_eq!(std::fs::read_to_string(file).unwrap(), text);
        }
        let error = f
            .module
            .handle(
                &Caller::OperatorApp,
                "flow.uninstall",
                json!({"flow_id":reply["flow_id"]}),
            )
            .unwrap_err();
        assert_eq!(error.code, "managed_by_core");
        let removed = f
            .module
            .handle(
                &reconciler,
                "flow.instance.remove",
                json!({"package":package,"agent_id":OWNER,"generation":2}),
            )
            .unwrap();
        assert_eq!(removed["flow_id"], reply["flow_id"]);
        assert_eq!(removed["removed"], true);
    }
}

#[test]
fn managed_by_legacy_operator_owned_copy_names_core() {
    let f = setup("phone-managed-legacy-operator");
    let m = managed_copy_manifest("operator-notes", "File operator notes");
    register_copy_package(&f, &Caller::Operator, &m, None);
    let reply = ensure_copy(&f, &Caller::Core, &m, None);
    let flow_id = reply["flow_id"].as_str().unwrap();
    // Older stores recorded the ensure but not the copy's maker.
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute("UPDATE flows SET made_by=NULL WHERE flow_id=?1", [flow_id])?;
            Ok(())
        })
        .unwrap();
    let (overview, detail) = managed_copy_views(&f, &reply);
    for row in [&overview["flows"][0], &detail] {
        assert_eq!(
            row["managed_by"],
            json!({"kind":"module","module":"prefrontal"})
        );
        assert!(row.get("made_by").is_none());
    }
}

#[test]
fn managed_by_is_absent_on_an_agents_persona_bound_copy() {
    let (overview, detail) = remind_at_views();
    for row in [&overview["flows"][0], &detail] {
        assert_eq!(row["persona"]["id"], "alfonso");
        assert!(row.get("managed_by").is_none());
        assert_eq!(row["made_by"], json!({"kind":"agent","agent_id":OWNER}));
        assert_eq!(row["expires_at_ms"], T0 + 3_600_000);
        assert_eq!(
            row["when"],
            json!({"schedule":{"at":COPY_AT},"repeats":false})
        );
        assert!(row.get("ends").is_none());
    }
}

#[test]
fn managed_by_is_absent_when_a_package_has_never_been_ensured() {
    let (overview, detail) = docs_proposals_views();
    for row in [&overview["flows"][0], &detail] {
        assert_eq!(row["template"], "docs-proposals");
        assert!(row.get("managed_by").is_none());
        assert!(row.get("persona").is_none());
        assert_eq!(
            row["when"],
            json!({"events":[{"module":"plexus","name":"pull_request_review"}],"repeats":true})
        );
        assert!(row.get("ends").is_none());
    }
}

#[test]
fn managed_by_matches_the_current_ensure_reply_not_just_package_and_owner() {
    let f = setup("phone-managed-sibling");
    let template = docs_proposals_manifest();
    register_copy_package(&f, &Caller::Core, &template, None);
    let own = own_copy(&f, &template, json!({"limit":2}));
    // Instantiate requires parameters and ensure forbids them, so use two
    // revisions of the same package and keep the first copy pinned.
    let mut package = managed_copy_manifest("docs-proposals", "Review docs proposals");
    package["version"] = json!(2);
    package["changes"] = json!("Review docs proposals without parameters.");
    register_copy_package(&f, &Caller::Core, &package, None);
    let ensured = ensure_copy(&f, &Caller::Core, &package, None);
    assert_ne!(own["flow_id"], ensured["flow_id"]);
    let overview = || op(&f, "flow.overview", json!({"include_removed":true}));
    let details = |reply: &Value| op(&f, "flow.details", json!({"flow_id":reply["flow_id"]}));
    let check = |ensured_manager: Option<Value>| {
        let overview = overview();
        let rows = overview["flows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        for (copy, expected) in [(&own, None), (&ensured, ensured_manager)] {
            let row = rows
                .iter()
                .find(|row| row["flow_id"] == copy["flow_id"])
                .unwrap();
            for view in [row, &details(copy)] {
                assert_eq!(view["owner"], OWNER);
                assert_eq!(view.get("managed_by"), expected.as_ref());
            }
        }
    };
    check(Some(json!({"kind":"module","module":"prefrontal"})));

    let removed = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.remove",
            json!({
                "package":"docs-proposals","agent_id":OWNER,"generation":2
            }),
        )
        .unwrap();
    assert_eq!(removed["flow_id"], ensured["flow_id"]);
    assert_eq!(removed["removed"], true);
    check(None);
}

const PHONE_TEMPLATE: &str = "phone-template";

fn template_manifest(version: u32) -> String {
    let mut m = events_manifest(PHONE_TEMPLATE);
    m["version"] = json!(version);
    let declarations = if version == 1 {
        r#""tone":{"type":"enum","values":["short","long"]},"limit":{"type":"integer","min":1,"max":5}"#
    } else {
        r#""tone":{"type":"enum","values":["short","long"],"title":"Tone","labels":{"short":"Quick","long":"Detailed"}},"limit":{"type":"integer","min":1,"max":5,"title":"Limit"},"at":{"type":"timestamp","max_ahead":"1d","title":"When"}"#
    };
    if version > 1 {
        m["changes"] = json!("A new approved version for the catalog test.");
        m["display"] = json!({
            "icon":"bell",
            "name":["{tone} for {agent} at {at}","{tone} for {agent}","{tone} run"]
        });
    }
    m["sinks"][0]["agent"] = json!("$self");
    m["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});
    // The catalog must keep the declaration order of the stored bytes.
    let rest = m.to_string();
    format!(r#"{{"params":{{{declarations}}},{}"#, &rest[1..])
}

fn register_template(f: &Fixture, version: u32) {
    f.module
        .rt
        .register_approved_package_fixture("return 1;", &template_manifest(version))
        .unwrap();
}

fn instantiate(f: &Fixture, caller: &Caller, version: u32, limit: u32) -> Value {
    let mut params = json!({"template":PHONE_TEMPLATE,"version":version,
        "params":{"limit":limit,"tone":"short"},"expires_in":"1h"});
    if version > 1 {
        params["params"]["at"] = json!(COPY_AT);
    }
    if matches!(caller, Caller::Operator | Caller::Core) {
        params["agent_id"] = json!(OWNER);
    }
    f.module.handle(caller, "flow.instantiate", params).unwrap()
}

fn template_copy_rows(f: &Fixture, copy: &Value) -> [Value; 2] {
    let flow_id = &copy["flow_id"];
    let overview = op(f, "flow.overview", json!({}));
    let row = overview["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == *flow_id)
        .unwrap();
    [
        row.clone(),
        op(f, "flow.details", json!({"flow_id":flow_id})),
    ]
}

#[test]
fn template_family_titles_use_newest_titled_registration_and_preserve_explicit_display() {
    let f = setup("phone-copy-family-title");
    register_template(&f, 1);
    let old = instantiate(&f, &agent(OWNER), 1, 2);

    let mut second: Value = serde_json::from_str(&template_manifest(2)).unwrap();
    second["title"] = json!("Explicit running title");
    f.module
        .rt
        .register_package("return 1;", &second.to_string())
        .unwrap();
    let mut third = second.clone();
    third["version"] = json!(3);
    third["title"] = json!("Newest family title");
    f.module
        .rt
        .register_package("return 1;", &third.to_string())
        .unwrap();
    f.module
        .rt
        .register_package("return 1;", &template_manifest(4))
        .unwrap();

    for row in template_copy_rows(&f, &old) {
        assert_eq!(row["template"], PHONE_TEMPLATE);
        assert_eq!(row["version"], 1);
        assert_eq!(row["title"], "Newest family title");
        assert_eq!(
            row["name"],
            json!({"text":"Newest family title","parts":[{"text":"Newest family title"}]})
        );
    }
    let detail = op(&f, "flow.details", json!({"flow_id":old["flow_id"]}));
    assert!(detail["manifest"].get("title").is_none());

    f.module
        .rt
        .approve_package_fixture(PHONE_TEMPLATE, 2)
        .unwrap();
    let titled = instantiate(&f, &agent(OWNER), 2, 3);
    for row in template_copy_rows(&f, &titled) {
        assert_eq!(row["version"], 2);
        assert_eq!(row["title"], "Explicit running title");
    }
    for row in template_copy_rows(&f, &old) {
        assert_eq!(row["title"], "Newest family title");
        assert_eq!(
            row["name"],
            json!({"text":"Quick for Owner","parts":[{"text":"Quick for Owner"}]})
        );
    }
}

#[test]
fn template_family_titles_stay_in_the_package_and_follow_pending_title() {
    let f = setup("phone-copy-family-isolation");
    register_template(&f, 1);
    let copy = instantiate(&f, &agent(OWNER), 1, 2);
    let flow_id = copy["flow_id"].as_str().unwrap();
    for row in template_copy_rows(&f, &copy) {
        assert_eq!(row["title"], flow_id);
        assert!(row.get("name").is_none());
    }

    let mut second: Value = serde_json::from_str(&template_manifest(2)).unwrap();
    second["id"] = json!("other-phone-template");
    second["title"] = json!("Other owner's title");
    register_copy_package(&f, &Caller::Operator, &second, None);
    for row in template_copy_rows(&f, &copy) {
        assert_eq!(row["title"], flow_id);
        assert!(row.get("name").is_none());
    }

    second["id"] = json!(PHONE_TEMPLATE);
    second["title"] = json!("Family title");
    f.module
        .rt
        .register_package("return 1;", &second.to_string())
        .unwrap();
    let mut pending = second;
    pending["version"] = json!(3);
    pending["title"] = json!("Pending install title");
    f.module.rt.store().write(|tx| {
        tx.execute(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at)
             VALUES (?1,3,zeroblob(32),?2,'return 1;','operator','validated',?3)",
            params![flow_id, pending.to_string(), T0],
        )?;
        Ok(())
    }).unwrap();
    for row in template_copy_rows(&f, &copy) {
        assert_eq!(row["version"], 1);
        assert_eq!(row["title"], "Pending install title");
        assert_eq!(row["name"]["text"], "Family title");
    }
}

#[test]
fn copy_display_uses_latest_approval_and_the_older_copys_params() {
    let f = setup("phone-copy-display");
    register_template(&f, 1);
    let copy = instantiate(&f, &agent(OWNER), 1, 2);
    let flow_id = &copy["flow_id"];
    let details = || op(&f, "flow.details", json!({"flow_id":flow_id}));
    f.module
        .rt
        .register_package("return 1;", &template_manifest(2))
        .unwrap();
    let pending = details();
    assert!(pending.get("name").is_none());
    assert!(pending.get("icon").is_none());

    f.module
        .rt
        .approve_package_fixture(PHONE_TEMPLATE, 2)
        .unwrap();
    for row in [
        details(),
        op(&f, "flow.overview", json!({}))["flows"][0].clone(),
    ] {
        assert_eq!(row["flow_id"], *flow_id);
        assert_eq!(row["version"], 1);
        assert_eq!(row["params"], json!({"limit":2,"tone":"short"}));
        assert_eq!(row["icon"], "bell");
        assert_eq!(
            row["name"],
            json!({"text":"Quick for Owner","parts":[{"text":"Quick for Owner"}]})
        );
    }
}

#[test]
fn copy_display_tries_next_pattern_when_agent_lookup_fails() {
    let f = setup("phone-copy-display-agent");
    register_template(&f, 1);
    let copy = instantiate(&f, &agent(OWNER), 1, 2);
    register_template(&f, 2);
    f.catalog
        .fail_agent_registry(Some(WireError::NeverSent("synthetic outage".into())));
    let details = op(&f, "flow.details", json!({"flow_id":copy["flow_id"]}));
    assert_eq!(
        details["name"],
        json!({"text":"Quick run","parts":[{"text":"Quick run"}]})
    );
    let overview = op(&f, "flow.overview", json!({}));
    assert_eq!(overview["flows"][0]["name"], details["name"]);
}

#[test]
fn copy_display_uses_known_agents_id_when_the_profile_has_no_name() {
    let f = setup("phone-copy-display-unnamed-agent");
    let id = "agent_phone_unnamed";
    f.catalog.add_agent(id);
    register_template(&f, 1);
    let copy = instantiate(&f, &agent(id), 1, 2);
    register_template(&f, 2);
    let details = op(&f, "flow.details", json!({"flow_id":copy["flow_id"]}));
    assert_eq!(details["name"]["text"], "Quick for agent_phone_unnamed");
}

#[test]
fn instance_maker_is_recorded_on_creation_and_shown_for_its_owner() {
    let f = setup("phone-copy-maker");
    register_template(&f, 1);
    let copy = instantiate(&f, &agent(OWNER), 1, 2);
    let flow_id = copy["flow_id"].as_str().unwrap();
    assert_eq!(instantiate(&f, &Caller::Core, 1, 2)["new"], false);
    let maker: String = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT made_by FROM flows WHERE flow_id=?1",
                [flow_id],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&maker).unwrap(),
        json!({"kind":"agent","agent_id":OWNER})
    );
    // A recorded self-maker is sent too, so an app can tell "made by its
    // owner" apart from "not recorded".
    assert_eq!(
        op(&f, "flow.details", json!({"flow_id":flow_id}))["made_by"],
        json!({"kind":"agent","agent_id":OWNER})
    );
}

#[test]
fn operator_made_copy_names_the_person_not_connected_devices() {
    let f = setup("phone-copy-operator");
    register_template(&f, 1);
    let copy = instantiate(&f, &Caller::Operator, 1, 2);
    let detail = op(&f, "flow.details", json!({"flow_id":copy["flow_id"]}));
    assert_eq!(detail["owner"], OWNER);
    assert_eq!(detail["made_by"], json!({"kind":"operator"}));
    let overview = op(&f, "flow.overview", json!({}));
    assert_eq!(overview["flows"][0]["flow_id"], copy["flow_id"]);
    assert_eq!(overview["flows"][0]["made_by"], json!({"kind":"operator"}));
}

#[test]
fn migrated_existing_instance_omits_maker_even_after_ensure() {
    let f = setup("phone-copy-legacy-maker");
    let ensure = register_persona(&f, None);
    let flow_id = ensure(OWNER);
    // Restore the v64 shape on the populated fixture, then apply the same
    // additive migration a store open runs. The core test covers the full chain.
    let migration = basal_core::schema::MIGRATIONS
        .iter()
        .find(|m| m.version == 65)
        .unwrap();
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute_batch("ALTER TABLE flows DROP COLUMN made_by;")?;
            tx.execute_batch(migration.statements)?;
            Ok(())
        })
        .unwrap();
    let caller = Caller::Module {
        module_id: "magic-context".into(),
    };
    let ensured = f
        .module
        .handle(
            &caller,
            "flow.instance.ensure",
            json!({
                "package":"phone-persona","version":1,"agent_id":OWNER,"generation":2
            }),
        )
        .unwrap();
    assert_eq!(ensured["new"], false);
    let details = op(&f, "flow.details", json!({"flow_id":flow_id}));
    assert_eq!(details["params"], json!({}));
    assert!(details.get("made_by").is_none());
    assert_eq!(
        details["managed_by"],
        json!({"kind":"module","module":"magic-context"})
    );
}

#[test]
fn templates_lists_only_fixed_external_module_requirements() {
    let f = setup("phone-template-requirements");
    let mut fixed = events_manifest("fixed-modules");
    fixed["ops"] = json!([{"module":"plexus","op":"pull_request.get"}]);

    let mut parameterized = events_manifest("parameterized-module");
    parameterized["trigger"]["events"][0]["module"] = json!("$params.module");
    parameterized["ops"] = json!([{"module":"$params.module","op":"pull_request.get"}]);
    parameterized["params"] = json!({"module":{"type":"enum","values":["plexus","mock"]}});
    parameterized["template"] = json!({"max_per_agent":4,"max_lifetime":"1d"});

    let mut local = events_manifest("local-only");
    local["trigger"] = json!({"events":null,"schedule":{"interval":"1h","missed":"skip"}});
    local["ops"] = json!([
        {"module":"basal","op":"flow.details"},
        {"module":"prefrontal-core","op":"board.read"},
        {"module":"prefrontal","op":"board.read"}
    ]);
    local["private_content_providers"] = json!(["provider-only"]);
    local["llm"] = json!({});

    for manifest in [fixed, parameterized, local] {
        basal_core::test_support::seed_stored_version(
            &f.module.rt,
            "return 1;",
            &manifest.to_string(),
            true,
        )
        .unwrap();
    }

    let reply = op(&f, "flow.templates", json!({}));
    let rows = reply["templates"].as_array().unwrap();
    let requirements: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row["name"].as_str().unwrap(), &row["requires"]))
        .collect();
    assert_eq!(
        requirements,
        BTreeMap::from([
            ("fixed-modules", &json!({"modules":["plexus"]})),
            ("local-only", &json!({"modules":[]})),
            ("parameterized-module", &json!({"modules":[]})),
        ])
    );
}

#[test]
fn templates_lists_newest_approved_versions_and_live_copies_by_maker() {
    let f = setup("phone-templates-catalog");
    let ensure = register_persona(&f, None);
    ensure(OWNER);
    register_template(&f, 1);
    let first = instantiate(&f, &agent(OWNER), 1, 1);
    register_template(&f, 2);
    instantiate(&f, &agent(OWNER), 2, 2);
    let ended = instantiate(&f, &agent(OWNER), 2, 3);
    op(&f, "flow.instance.end", json!({"flow_id":ended["flow_id"]}));
    let reply = f
        .module
        .handle(&Caller::OperatorApp, "flow.templates", Value::Null)
        .unwrap();
    let rows = reply["templates"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["name"], "phone-persona");
    assert_eq!(rows[0]["made_by"], json!({"personas":["docs"]}));
    assert_eq!(rows[0]["copies"], 1);
    assert_eq!(rows[0]["params"], json!([]));
    assert!(rows[0].get("icon").is_none());
    assert_eq!(rows[1]["name"], PHONE_TEMPLATE);
    assert_eq!(rows[1]["version"], 2);
    assert_eq!(rows[1]["title"], Value::Null);
    assert_eq!(rows[1]["icon"], "bell");
    assert_eq!(rows[1]["made_by"], json!({"agents":true}));
    assert_eq!(rows[1]["copies"], 2);
    assert_eq!(
        rows[1]["params"],
        json!([
            {"name":"tone","type":"enum","required":true,"values":["short","long"],"title":"Tone","labels":{"short":"Quick","long":"Detailed"}},
            {"name":"limit","type":"integer","required":true,"min":1,"max":5,"title":"Limit"},
            {"name":"at","type":"timestamp","required":true,"max_ahead":"1d","title":"When"},
        ])
    );
    f.clock.set(first["expires_at"].as_i64().unwrap());
    assert_eq!(
        op(&f, "flow.templates", json!({}))["templates"][1]["copies"],
        0
    );
}

fn catalog_vectors() -> BTreeMap<String, Value> {
    let f = setup("phone-vectors-catalog");
    register_persona(&f, None)(OWNER);
    register_template(&f, 1);
    let older = instantiate(&f, &Caller::Core, 1, 2);
    let no_display = op(&f, "flow.details", json!({"flow_id":older["flow_id"]}));
    register_template(&f, 2);
    let timed = instantiate(&f, &Caller::Core, 2, 3);
    let timed_detail = op(&f, "flow.details", json!({"flow_id":timed["flow_id"]}));
    for (i, id) in ["phone-removed-older", "phone-removed-newer"]
        .into_iter()
        .enumerate()
    {
        seed(&f, id, None, OWNER);
        f.clock.set(T0 + i as i64 + 1);
        op(&f, "flow.uninstall", json!({"flow_id":id}));
    }
    // A reader that treats all limits as numbers can lose the entire list.
    // Record a duration and an integer together in the same reply.
    register_interval_template(&f);
    let templates = op(&f, "flow.templates", json!({}));
    let limits = |kind: &str| {
        let param = templates["templates"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|row| row["params"].as_array().unwrap())
            .find(|param| param["type"] == kind)
            .unwrap();
        json!([param["min"], param["max"]])
    };
    assert_eq!(limits("integer"), json!([1, 5]));
    assert_eq!(limits("duration"), json!(["5m", "1d"]));
    BTreeMap::from([
        ("details-copy-no-display.json".into(), no_display),
        ("details-copy-display.json".into(), timed_detail),
        (
            "overview-copies-and-removed.json".into(),
            op(
                &f,
                "flow.overview",
                json!({"include_removed":true,"removed_limit":1}),
            ),
        ),
        ("templates.json".into(), templates),
    ])
}

/// Pausing and resuming, each done twice, from a phone and from the desktop
/// app, and the refusals an app can get.
fn pause_vectors() -> BTreeMap<String, Value> {
    let mut values = BTreeMap::new();
    let f = setup("phone-vectors-pause");
    let flow = json!({"flow_id":"flow-phone-paused"});
    seed(&f, "flow-phone-paused", None, OWNER);
    for (caller, from) in [
        (Caller::Operator, "phone"),
        (Caller::OperatorApp, "desktop"),
    ] {
        let call = |method: &str| f.module.handle(&caller, method, flow.clone()).unwrap();
        for (method, name) in [("flow.disable", "pause"), ("flow.enable", "resume")] {
            values.insert(format!("{name}-{from}.json"), call(method));
            values.insert(format!("{name}-{from}-repeat.json"), call(method));
            if name == "pause" {
                values.insert(format!("details-paused-{from}.json"), call("flow.details"));
            }
        }
    }
    for (method, name) in [("flow.disable", "pause"), ("flow.enable", "resume")] {
        values.insert(
            format!("refusal-{name}-operator-carrier-required.json"),
            refusal(&f, &Caller::Local, method, flow.clone()),
        );
    }
    f.module
        .rt
        .observe_agent_identity(OWNER, basal_host::identity_watch::AgentIdentity::Retired)
        .unwrap();
    values.insert(
        "refusal-resume-agent-retired.json".into(),
        refusal(&f, &Caller::OperatorApp, "flow.enable", flow),
    );

    let f = setup("phone-vectors-pause-persona");
    let copy = register_persona(&f, None)(OWNER);
    op(
        &f,
        "flow.persona.switch",
        json!({"package":"phone-persona","persona_id":"docs","on":false}),
    );
    values.insert(
        "refusal-resume-persona-off.json".into(),
        refusal(
            &f,
            &Caller::OperatorApp,
            "flow.enable",
            json!({"flow_id":copy}),
        ),
    );
    values
}

fn vectors() -> BTreeMap<String, Value> {
    let f = setup("phone-vectors");
    seed(
        &f,
        "flow-phone-global",
        Some(json!({"kind":"global"})),
        "operator",
    );
    seed(&f, "flow-phone-owned", None, OWNER);
    seed(
        &f,
        "flow-phone-other",
        Some(json!({"kind":"agent","id":OTHER})),
        OTHER,
    );
    seed(
        &f,
        "flow-phone-workspace",
        Some(json!({"kind":"workspace","id":WORKSPACE})),
        "operator",
    );
    seed_run(
        &f,
        "flow-phone-owned",
        "run-phone-failed",
        1,
        "failed",
        Some(T0 + 2),
        json!({"kind":"schedule"}),
        Some("Synthetic failure\nsecond line"),
    );
    let mut values = BTreeMap::new();
    values.insert("overview.json".into(), op(&f, "flow.overview", json!({})));
    values.insert(
        "overview-by-agent.json".into(),
        op(&f, "flow.overview", json!({"agent_id":TARGET})),
    );
    f.catalog
        .fail_memberships(Some(WireError::NeverSent("synthetic outage".into())));
    values.insert(
        "overview-membership-unavailable.json".into(),
        op(&f, "flow.overview", json!({"agent_id":TARGET})),
    );
    f.catalog.fail_memberships(None);
    values.insert(
        "details.json".into(),
        op(&f, "flow.details", json!({"flow_id":"flow-phone-owned"})),
    );
    values.insert(
        "uninstall.json".into(),
        op(&f, "flow.uninstall", json!({"flow_id":"flow-phone-owned"})),
    );
    values.insert(
        "uninstall-repeat.json".into(),
        op(&f, "flow.uninstall", json!({"flow_id":"flow-phone-owned"})),
    );
    for method in ["flow.overview", "flow.details", "flow.uninstall"] {
        let short = method.strip_prefix("flow.").unwrap();
        values.insert(
            format!("refusal-{short}-not-permitted.json"),
            refusal(
                &f,
                &agent(OWNER),
                method,
                json!({"flow_id":"flow-phone-owned"}),
            ),
        );
        values.insert(
            format!("refusal-{short}-operator-carrier-required.json"),
            refusal(
                &f,
                &Caller::Local,
                method,
                json!({"flow_id":"flow-phone-owned"}),
            ),
        );
    }
    for method in ["flow.details", "flow.uninstall"] {
        values.insert(
            format!(
                "refusal-{}-not-found.json",
                method.strip_prefix("flow.").unwrap()
            ),
            refusal(
                &f,
                &Caller::Operator,
                method,
                json!({"flow_id":"flow-phone-unknown"}),
            ),
        );
    }
    values.insert(
        "refusal-enable-flow-removed.json".into(),
        refusal(
            &f,
            &Caller::Operator,
            "flow.enable",
            json!({"flow_id":"flow-phone-owned"}),
        ),
    );
    f.module.rt.store().write(|tx| {
        tx.execute("INSERT INTO flows(flow_id,owner,package,approved_version,created_at) VALUES ('flow-phone-managed',?1,'synthetic-package',1,?2)",params![TARGET,T0])?; Ok(())
    }).unwrap();
    values.insert(
        "refusal-uninstall-managed-by-core.json".into(),
        refusal(
            &f,
            &Caller::Operator,
            "flow.uninstall",
            json!({"flow_id":"flow-phone-managed"}),
        ),
    );
    values.insert(
        "refusal-details-invalid-params.json".into(),
        refusal(
            &f,
            &Caller::Operator,
            "flow.details",
            json!({"flow_id":"flow-phone-owned","runs":51}),
        ),
    );
    values.extend(pause_vectors());
    values.extend(held_vectors());
    values.extend(persona_vectors());
    values.extend(persona_title_vectors());
    values.extend(catalog_vectors());
    values.extend([
        (
            "overview-managed-by-persona.json".into(),
            board_tidy_views(Some("Alfonso")).0,
        ),
        (
            "overview-managed-by-module.json".into(),
            module_managed_views().0,
        ),
        ("overview-own-remind-at.json".into(), remind_at_views().0),
        (
            "overview-own-docs-proposals.json".into(),
            docs_proposals_views().0,
        ),
        ("overview-own-cron.json".into(), own_cron_views().0),
    ]);
    let (overview, details) = first_match_views();
    values.insert("overview-first-match.json".into(), overview);
    values.insert("details-first-match.json".into(), details);
    values
}

#[test]
fn phone_vectors_match_real_dispatch_and_sha256sums() {
    let mut values = vectors();
    cause_samples::pin_phone_changes("phone.json", &mut values);
    let files: BTreeMap<_, _> = values
        .into_iter()
        .map(|(name, value)| (name, serde_json::to_string_pretty(&value).unwrap() + "\n"))
        .collect();
    if std::env::var_os("BASAL_PRINT_PHONE_VECTORS").is_some() {
        println!("PHONE_VECTORS={}", serde_json::to_string(&files).unwrap());
        return;
    }
    let dir =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/flows-phone-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    // The SDK watch and catalog generators check these vectors and checksums
    // against their own real handler output.
    let other_names = [
        "details-catalog-approved.json",
        "details-catalog-no-growth.json",
        "details-catalog-template.json",
        "details-catalog-update-open.json",
        "details-catalog-update-vault-failed.json",
        "overview-catalog-update-open.json",
        "overview-catalog-update-vault-failed.json",
        "overview-watch.json",
        "templates-catalog-template.json",
    ];
    let existing_sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let other_sums: Vec<_> = existing_sums
        .lines()
        .filter(|line| {
            line.split_once("  ")
                .is_some_and(|(_, name)| other_names.contains(&name))
        })
        .collect();
    assert_eq!(
        other_sums.len(),
        other_names.len(),
        "each separately generated vector must have a checksum entry"
    );
    let mut sums = String::new();
    for (name, actual) in &files {
        if write {
            std::fs::write(dir.join(name), actual).unwrap();
        }
        let expected = std::fs::read_to_string(dir.join(name)).unwrap_or_default();
        assert_eq!(&expected, actual, "handler vector drift: {name}");
        sums.push_str(&format!(
            "{:x}  {name}\n",
            Sha256::digest(actual.as_bytes())
        ));
    }
    let mut lines: Vec<_> = sums.lines().chain(other_sums).collect();
    lines.sort_by_key(|line| line.split_once("  ").unwrap().1);
    sums = lines.join("\n") + "\n";
    if write {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        // The directory README documents the vectors; it is not a vector
        // and is not covered by SHA256SUMS.
        .filter(|name| name != "README.md")
        .collect();
    names.sort();
    let mut expected: Vec<_> = files
        .keys()
        .cloned()
        .chain(other_names.into_iter().map(str::to_owned))
        .chain(["SHA256SUMS".into()])
        .collect();
    expected.sort();
    assert_eq!(names, expected, "every vector must be exercised");
}

/// Three flows that came with their agent from another computer: one waits for
/// the answer to its card, one was declined, and one was approved and waits for a
/// key.
fn moved_view() -> Value {
    let f = setup("phone-moved");
    for (id, state, decided_by, disposition) in [
        ("flow-phone-moved-card", "pending", None, None),
        (
            "flow-phone-moved-declined",
            "declined",
            Some("operator"),
            None,
        ),
        (
            "flow-phone-moved-key",
            "pending",
            None,
            Some(basal_core::cards::WAITING_ON_KEYS),
        ),
    ] {
        seed(&f, id, None, OWNER);
        f.module
            .rt
            .store()
            .write(|tx| {
                tx.execute(
                    "UPDATE flows SET approved_version=NULL,state='disabled',disabled_by='move',
                         disabled_reason='moved_pending_approval',disabled_at=?2 WHERE flow_id=?1",
                    params![id, T0],
                )?;
                tx.execute(
                    "UPDATE installs SET state='validated',approved_at=NULL,approval_ref=NULL,
                         approval_kind=NULL WHERE flow_id=?1",
                    [id],
                )?;
                tx.execute(
                    r#"INSERT INTO agent_move_pending(flow_id,agent_id,cut_id,version,code_hash,restore,since)
                       VALUES (?1,?2,'cut-synthetic',1,zeroblob(32),'{"state":"enabled"}',?3)"#,
                    params![id, OWNER, T0],
                )?;
                tx.execute(
                    "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,
                         decided_by,created_at,attempt,disposition,send_result)
                     VALUES ('card-'||?1,?1,1,zeroblob(32),?2,'{}',?3,?4,?5,1,?6,'filed')",
                    params![id, OWNER, state, decided_by, T0, disposition],
                )?;
                Ok(())
            })
            .unwrap();
    }
    op(&f, "flow.overview", json!({}))
}

/// A page of removed flows with a copy whose time was up an hour ago.
fn expired_view() -> Value {
    let f = setup("phone-expired");
    register_template(&f, 1);
    instantiate(&f, &agent(OWNER), 1, 2);
    f.clock.set(T0 + 7_200_000);
    op(&f, "flow.overview", json!({"include_removed":true}))
}

#[test]
fn phone_moved_and_expired_vectors_match_real_dispatch() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flows-phone-v1-moved");
    let mut values = BTreeMap::from([
        ("overview-expired.json", expired_view()),
        ("overview-moved.json", moved_view()),
    ]);
    cause_samples::pin_phone_changes("phone-moved.json", &mut values);
    let mut files = values
        .into_iter()
        .map(|(name, value)| (name, serde_json::to_string_pretty(&value).unwrap() + "\n"))
        .collect::<Vec<_>>();
    let sums = files
        .iter()
        .map(|(name, text)| format!("{:x}  {name}\n", Sha256::digest(text)))
        .collect();
    files.push(("SHA256SUMS", sums));
    for (name, text) in files {
        if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
            std::fs::write(dir.join(name), &text).unwrap();
        }
        let stored = std::fs::read_to_string(dir.join(name)).unwrap();
        assert_eq!(stored, text, "handler vector drift: {name}");
    }
}

#[test]
fn phone_details_default_and_maximum_run_bounds() {
    let f = setup("phone-run-bounds");
    seed(&f, "flow-bounded", None, "operator");
    for n in 0..55 {
        seed_run(
            &f,
            "flow-bounded",
            &format!("run-bounded-{n}"),
            n,
            "succeeded",
            Some(T0 + n),
            Value::Null,
            None,
        );
    }
    let default = op(&f, "flow.details", json!({"flow_id":"flow-bounded"}));
    assert_eq!(default["runs"].as_array().unwrap().len(), 20);
    assert_eq!(default["runs"][0]["run_id"], "run-bounded-54");
    assert_eq!(default["runs"][19]["run_id"], "run-bounded-35");
    let max = op(
        &f,
        "flow.details",
        json!({"flow_id":"flow-bounded","runs":50}),
    );
    assert_eq!(max["runs"].as_array().unwrap().len(), 50);
    assert_eq!(max["runs"][49]["run_id"], "run-bounded-5");
    f.module
        .rt
        .store()
        .write(|tx| {
            tx.execute(
                "UPDATE installs SET approval_kind=NULL WHERE flow_id='flow-bounded'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        op(&f, "flow.details", json!({"flow_id":"flow-bounded"}))["installs"][0]["approval"],
        json!({"kind":"unknown"})
    );
}

#[test]
fn phone_operator_app_is_admitted_to_all_three_ops() {
    let f = setup("phone-dev-admit");
    seed(&f, "flow-dev", None, OWNER);
    let admitted = Caller::OperatorApp;
    // All three phone ops succeed for the admitted desktop caller, just as
    // for the operator.
    let overview = f
        .module
        .handle(&admitted, "flow.overview", json!({}))
        .expect("overview admitted");
    assert!(ids(&overview).contains(&"flow-dev"));
    let detail = f
        .module
        .handle(&admitted, "flow.details", json!({"flow_id":"flow-dev"}))
        .expect("details admitted");
    assert_eq!(detail["flow_id"], "flow-dev");
    let uninstall = f
        .module
        .handle(&admitted, "flow.uninstall", json!({"flow_id":"flow-dev"}))
        .expect("uninstall admitted");
    assert_eq!(uninstall["removed"], true);
    assert_eq!(uninstall["changed"], true);
    // A desktop uninstall is audited as `operator:local-direct`, matching
    // core's actor label for it, not as `operator`.
    let (removed_by, disabled_by): (Option<String>, Option<String>) = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok((
                c.query_row(
                    "SELECT removed_by FROM flows WHERE flow_id='flow-dev'",
                    [],
                    |r| r.get(0),
                )?,
                c.query_row(
                    "SELECT disabled_by FROM flows WHERE flow_id='flow-dev'",
                    [],
                    |r| r.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(removed_by.as_deref(), Some("operator:local-direct"));
    assert_eq!(disabled_by.as_deref(), Some("operator:local-direct"));
    // Repeating the uninstall reports no change, like the operator's.
    let again = f
        .module
        .handle(&admitted, "flow.uninstall", json!({"flow_id":"flow-dev"}))
        .expect("repeat admitted");
    assert_eq!(again["changed"], false);
    // Enabling an app-uninstalled flow still needs fresh approval.
    assert_eq!(
        f.module
            .handle(
                &Caller::Operator,
                "flow.enable",
                json!({"flow_id":"flow-dev"})
            )
            .unwrap_err()
            .code,
        "flow_removed"
    );
}

#[test]
fn phone_operator_app_removal_ends_when_a_new_version_is_approved() {
    let f = setup("phone-dev-reinstall");
    let mut m = manifest("flow-desktop", None);
    install_approved(&f, &Caller::Operator, "return 1;", &m);
    f.module
        .handle(
            &Caller::OperatorApp,
            "flow.uninstall",
            json!({"flow_id":"flow-desktop"}),
        )
        .unwrap();
    m["version"] = json!(2);
    m["changes"] = json!("Runs again after the desktop app removed it.");
    let pending = install(&f, &Caller::Operator, "return 2;", &m);
    assert!(f.consent.decide(
        pending["card_id"].as_str().unwrap(),
        basal_host::CardDecision::Approve,
        "operator"
    ));
    let detail = op(&f, "flow.details", json!({"flow_id":"flow-desktop"}));
    assert_eq!(detail["state"], "enabled");
    assert_eq!(detail["version"], 2);
    common::admit(&f, "flow-desktop", "after-reinstall");
}

#[test]
fn phone_operator_app_is_refused_other_operator_only_ops() {
    let f = setup("phone-dev-refuse");
    seed(&f, "flow-refuse", None, OWNER);
    let admitted = Caller::OperatorApp;
    let mut manifest = events_manifest("flow-dev-install");
    manifest["sinks"][0]["agent"] = json!("Target");
    // The app keeps the rights of a local caller (`flow.install`, `flow.list`),
    // but its stamp does not attest it as `reserved:callosum`. Other operator
    // operations refuse it just as they refuse a local caller.
    for (method, params) in [
        ("flow.health", Value::Null),
        (
            "flow.dry_run",
            json!({"flow_id":"flow-refuse","trigger":{"kind":"synthetic"}}),
        ),
        (
            "flow.reconcile",
            json!({"run_id":"r","position":0,"resolution":"cancel"}),
        ),
        ("flow.drain", Value::Null),
        ("flow.display", json!({"flow_id":"flow-refuse"})),
        ("flow.audience", json!({"flow_id":"flow-refuse"})),
        (
            "flow.private_content_providers",
            json!({"flow_id":"flow-refuse"}),
        ),
        (
            "package.register",
            json!({"script":"return 1;","manifest":manifest.to_string()}),
        ),
    ] {
        let err = f.module.handle(&admitted, method, params).unwrap_err();
        if method == "flow.audience" {
            assert_eq!(err.code, "flow_audience_caller_refused");
        } else {
            assert!(
                matches!(
                    err.code.as_str(),
                    "operator_attestation_required" | "not_permitted"
                ),
                "{method} as desktop: {err:?}"
            );
        }
    }
}

fn register_interval_template(f: &Fixture) {
    let mut m = manifest("synthetic-self", Some(json!({"kind":"agent","id":"$self"})));
    m["sinks"][0]["agent"] = json!("$audience");
    m["trigger"] = json!({"schedule":{"interval":"$params.every"}});
    m["params"] = json!({"every":{"type":"duration","min":"5m","max":"1d","title":"Check every"}});
    m["template"] = json!({"max_per_agent":2,"max_live":3,"max_lifetime":"1d"});
    common::register_approved_package(f, "return 1;", &m);
}

#[test]
fn phone_self_audience_template_instance_shows_owner_agent() {
    // A template whose manifest addresses its own agent as `$self` reaches
    // the app with the instance's agent id, never the placeholder. The
    // stored manifest keeps `$self`; only the projected audience changes.
    let f = setup("phone-self-audience");
    register_interval_template(&f);
    let flow_id = f
        .module
        .handle(
            &agent(TARGET),
            "flow.instantiate",
            json!({"template":"synthetic-self","version":1,"params":{"every":"15m"},"expires_in":"1h"}),
        )
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let overview = op(&f, "flow.overview", json!({}));
    let row = overview["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["flow_id"] == flow_id.as_str())
        .expect("instance is listed");
    assert_eq!(row["owner"], TARGET);
    assert_eq!(row["audience"], json!({"kind":"agent","id":TARGET}));
    // The `$params` slot in the trigger renders resolved too, so no
    // placeholder of either kind reaches the reader through this entry.
    assert_eq!(row["trigger"], "every 15 minutes");
    assert!(
        !serde_json::to_string(row).unwrap().contains("$self"),
        "overview row leaks a placeholder: {row}"
    );
    let detail = op(&f, "flow.details", json!({"flow_id":flow_id}));
    assert_eq!(detail["owner"], TARGET);
    assert_eq!(detail["audience"], json!({"kind":"agent","id":TARGET}));
    assert!(ids(&op(&f, "flow.overview", json!({"agent_id":TARGET}))).contains(&flow_id.as_str()));
}
