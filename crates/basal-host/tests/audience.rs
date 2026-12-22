use basal_host::core_host::{CoreHost, IntentContext, intent};
use basal_host::subc_catalog::{CORE, SubcCatalog};
use basal_host::transport::{Transport, WireError};
use basal_host::{CallRequest, Catalog, Dispatched, Host};
use basal_proto::{CallKind, JsonText, Primitive, Settlement};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

struct Wire {
    reply: Mutex<Option<Result<Value, WireError>>>,
    calls: Mutex<Vec<(String, String, Value)>>,
    query: bool,
}
impl Wire {
    fn new(reply: Result<Value, WireError>) -> Arc<Self> {
        Arc::new(Self {
            reply: Mutex::new(Some(reply)),
            calls: Mutex::new(Vec::new()),
            query: true,
        })
    }
}
impl Transport for Wire {
    fn catalog(&self) -> Result<Value, WireError> {
        Ok(json!({"modules":[{"module_id":"entorhinal","roles":[{
            "role":"management_surface", "operations":[{"name":"enumerate","kind":if self.query {"query"} else {"mutate"}}],
            "config_schema":{},"observability":[],"identity_scope":[],"concurrency":"serial"
        }]}]}))
    }
    fn management(&self, module: &str, op: &str, params: Value) -> Result<Value, WireError> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), op.into(), params));
        self.reply
            .lock()
            .unwrap()
            .take()
            .expect("one registry or sink call")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("unexpected tool call")
    }
}

#[test]
fn workspace_registry_uses_entorhinal_management_query_and_exact_id() {
    for (workspaces, exists) in [
        (
            json!([{"workspaceId":"team space","name":"Team","root":null}]),
            true,
        ),
        (json!([]), false),
        (json!([{"workspaceId":"other","name":"team space"}]), false),
    ] {
        let wire = Wire::new(Ok(
            json!({"workspaces":workspaces,"projects":[],"generation":1}),
        ));
        let catalog = SubcCatalog::new(wire.clone());
        assert_eq!(catalog.workspace_known("team space").unwrap(), exists);
        assert_eq!(
            *wire.calls.lock().unwrap(),
            vec![(
                "entorhinal".into(),
                "enumerate".into(),
                json!({"workspaceId":"team space"})
            )]
        );
    }
}

#[test]
fn unreadable_workspace_registry_fails_closed() {
    for reply in [
        Err(WireError::NeverSent("offline".into())),
        Ok(json!({})),
        Ok(json!({"workspaces":null})),
        Ok(json!({"workspaces":[{}]})),
        Ok(json!({"workspaces":[{"workspaceId":"team"},{}]})),
        Ok(json!({"result":{"workspaces":[{"workspaceId":"team"}]}})),
    ] {
        let catalog = SubcCatalog::new(Wire::new(reply));
        assert!(catalog.workspace_known("team").is_err());
    }
    let wire = Arc::new(Wire {
        reply: Mutex::new(None),
        calls: Mutex::new(Vec::new()),
        query: false,
    });
    assert!(
        SubcCatalog::new(wire.clone())
            .workspace_known("team")
            .is_err()
    );
    assert!(wire.calls.lock().unwrap().is_empty());
}

/// A `rootRecords` entry as Agents and Projects sends it.
fn root_record(root: &str, state: &str) -> Value {
    json!({"approval":{"journalSeq":(state == "approved").then_some(7),"state":state},"root":root})
}

fn project(id: &str, records: &[Value]) -> Value {
    let roots: Vec<_> = records.iter().map(|record| &record["root"]).collect();
    json!({"implicit":false,"name":id,"projectId":id,"refKind":"local","rootRecords":records,"roots":roots})
}

const SITE: &str = if cfg!(windows) {
    r"C:\fixture\site"
} else {
    "/fixture/site"
};
const DOCS: &str = if cfg!(windows) {
    r"C:\fixture\docs"
} else {
    "/fixture/docs"
};
const DRAFT: &str = if cfg!(windows) {
    r"C:\fixture\draft"
} else {
    "/fixture/draft"
};

#[test]
fn project_folders_are_the_approved_roots_of_an_unfiltered_enumerate() {
    let mut remote = project("project_remote", &[]);
    remote["refKind"] = json!("remote");
    remote["workspaceId"] = json!("team");
    let wire = Wire::new(Ok(json!({"generation":1,"workspaces":[],"projects":[
        project("project_site", &[root_record(SITE, "approved"), root_record(DOCS, "approved")]),
        project("project_draft", &[root_record(DRAFT, "unapproved")]),
        remote,
        {"projectId":"project_rootless","roots":[]},
    ]})));
    let catalog = SubcCatalog::new(wire.clone());
    assert_eq!(catalog.project_folders().unwrap(), [SITE, DOCS]);
    assert_eq!(
        *wire.calls.lock().unwrap(),
        vec![("entorhinal".into(), "enumerate".into(), json!({}))]
    );
    let none = SubcCatalog::new(Wire::new(Ok(json!({"projects":[]}))));
    assert_eq!(none.project_folders().unwrap(), [""; 0]);
}

#[test]
fn an_unreadable_or_malformed_project_list_is_an_error_not_an_empty_list() {
    assert!(
        SubcCatalog::new(Wire::new(Err(WireError::NeverSent("offline".into()))))
            .project_folders()
            .is_err()
    );
    let good = || project("project_site", &[root_record(SITE, "approved")]);
    let with = |field: &str, value: Value| {
        let mut row = good();
        row[field] = value;
        row
    };
    let without = |field: &str| {
        let mut row = good();
        row.as_object_mut().unwrap().remove(field);
        row
    };
    for row in [
        json!(null),
        without("projectId"),
        with("projectId", json!(" ")),
        without("roots"),
        with("roots", json!([7])),
        without("rootRecords"),
        with("rootRecords", json!(null)),
        with("rootRecords", json!([])),
        with("rootRecords", json!([{"approval":{"state":"approved"}}])),
        with("rootRecords", json!([{"root":SITE}])),
        with("rootRecords", json!([{"root":SITE,"approved":true}])),
        with("rootRecords", json!([root_record(SITE, "waiting")])),
        with(
            "rootRecords",
            json!([root_record("fixture/site", "approved")]),
        ),
    ] {
        // One bad row spoils the reply, wherever it is.
        let reply = json!({"generation":1,"workspaces":[],"projects":[good(), row]});
        let catalog = SubcCatalog::new(Wire::new(Ok(reply)));
        assert!(catalog.project_folders().is_err(), "{row}");
    }
    for reply in [json!({}), json!({"projects":null}), json!({"projects":{}})] {
        assert!(
            SubcCatalog::new(Wire::new(Ok(reply)))
                .project_folders()
                .is_err()
        );
    }
}

#[test]
fn workspace_display_name_uses_the_exact_enumerate_entry() {
    for (reply, expected) in [
        (
            json!({"workspaces":[{"workspaceId":"other","name":"Wrong"},{"workspaceId":"team","name":"Team display"}]}),
            Some("Team display"),
        ),
        (json!({"workspaces":[{"workspaceId":"team"}]}), None),
        (json!({"workspaces":[]}), None),
    ] {
        let catalog = SubcCatalog::new(Wire::new(Ok(reply)));
        assert_eq!(catalog.workspace_name("team").unwrap().as_deref(), expected);
    }
    let catalog = SubcCatalog::new(Wire::new(Err(WireError::NeverSent("offline".into()))));
    assert!(catalog.workspace_name("team").is_err());
}

#[test]
fn audience_agent_registry_resolves_names_and_ids_and_fails_closed() {
    for reference in ["SYNAPSE", "agent_owner"] {
        let wire = Wire::new(Ok(
            json!({"agents":[{"agent_id":"agent_owner","name":"SYNAPSE"}]}),
        ));
        let catalog = SubcCatalog::new(wire.clone());
        assert_eq!(
            catalog.agent_id(reference).unwrap().as_deref(),
            Some("agent_owner")
        );
        assert_eq!(
            *wire.calls.lock().unwrap(),
            vec![(CORE.into(), "agent.list".into(), json!({}))]
        );
    }
    // Failed or unreadable registry reads stay errors, so no caller can
    // mistake them for an answer that the agent does not exist.
    for reply in [
        Err(WireError::NeverSent("offline".into())),
        Ok(json!({})),
        Ok(json!({"agents":[{"name":"SYNAPSE"}]})),
    ] {
        assert!(
            SubcCatalog::new(Wire::new(reply))
                .agent_id("SYNAPSE")
                .is_err()
        );
    }
    let answered = Wire::new(Ok(
        json!({"agents":[{"agent_id":"agent_other","name":"ALF"}]}),
    ));
    assert_eq!(SubcCatalog::new(answered).agent_id("SYNAPSE"), Ok(None));
}

#[test]
fn core_audience_refusal_and_recipient_are_preserved() {
    for kind in [Primitive::SinkDigest, Primitive::SinkStatus] {
        let wire = Wire::new(Err(WireError::Refused {
            code: "sink_target_not_in_audience".into(),
            message: "recipient moved".into(),
        }));
        let host = CoreHost::new(wire.clone());
        let envelope = intent(
            kind,
            &json!({"agent":"outside","item":{},"value":"hello","action":"piggyback"}),
            IntentContext {
                identity: basal_host::core_host::FlowIdentity {
                    flow_id: "flow".into(),
                    flow_version: 1,
                    flow_install_id: "install-fixture".into(),
                    code_hash: "ab".repeat(32),
                    agent_id: None,
                },
                run_id: "run",
                position: 0,
                due_at: 1,
                created_at: 1,
            },
        );
        let request = CallRequest {
            flow_version: None,
            flow_id: "flow".into(),
            run_id: "run".into(),
            position: 0,
            kind: CallKind::Primitive(kind),
            args: JsonText::new(envelope.to_string()).unwrap(),
            idempotency_key: "key".into(),
            attempt: 1,
        };
        let Dispatched::Completed(outcome) = host.dispatch(&request).unwrap() else {
            panic!("not completed")
        };
        assert_eq!(outcome.settlement, Settlement::Rejected);
        assert_eq!(
            serde_json::from_str::<Value>(outcome.value.as_str()).unwrap(),
            json!({"code":"sink_target_not_in_audience","message":"recipient moved"})
        );
        let calls = wire.calls.lock().unwrap();
        assert_eq!(calls[0].0, CORE);
        assert_eq!(calls[0].1, kind.name());
        assert_eq!(calls[0].2["agent"], "outside");
    }
}
