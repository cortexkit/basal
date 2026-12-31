use std::path::PathBuf;

use basal_host::{MockCatalog, mock::MockHost};
use rusqlite::params;

use super::*;
use crate::{Clock, Durability, InstallGate, NoHooks, ids::code_hash, run_store_sql};

const NOW: i64 = 1_777_593_600_000;

struct Fixture {
    scratch: Option<ScratchRuntime>,
    root: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let root = crate::test_support::timestamp_scratch("preview", name);
        let config = Config {
            clock: Clock::manual(NOW),
            rate: crate::rate::RateLimits {
                max_runs: 1,
                ..Default::default()
            },
            auto_resume: false,
            install_gate: InstallGate::Off,
            ..Default::default()
        };
        let scratch = Runtime::scratch_for_dry_run(
            &root,
            Arc::new(MockHost::new()),
            Arc::new(MockCatalog::standard()),
            Arc::new(NoHooks),
            None,
            config,
        )
        .unwrap();
        Self {
            scratch: Some(scratch),
            root,
        }
    }

    fn rt(&self) -> &ScratchRuntime {
        self.scratch.as_ref().unwrap()
    }

    fn real(&self, catalog: Arc<MockCatalog>) -> Runtime {
        Runtime::new(
            Arc::new(Store::open(self.root.join("real.db"), Durability::throwaway()).unwrap()),
            Arc::new(MockHost::new()),
            catalog,
            Arc::new(NoHooks),
            None,
            Config {
                clock: Clock::manual(NOW),
                install_gate: InstallGate::Off,
                ..Default::default()
            },
        )
        .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        drop(self.scratch.take());
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn request() -> InstallRequest {
    // Keep deliberately noncanonical bytes, including order and whitespace.
    InstallRequest {
        script: "return   {self, params};\n".into(),
        manifest: r#"{
 "version": 1,
 "id": "preview",
 "purpose": "Replay a timed package.",
 "explanation": "Checks that a preview keeps source bytes while binding settings.",
 "trigger": { "schedule": { "at": "$params.at" } },
 "params": { "at": { "type": "timestamp", "max_ahead": "1d" } },
 "template": { "max_per_agent": 1, "max_lifetime": "1d" }
}"#
        .into(),
        author: "SYNAPSE".into(),
        loop_override: false,
    }
}

fn scheduled() -> InstallRequest {
    let mut request = request();
    let mut manifest: Value = serde_json::from_str(&request.manifest).unwrap();
    manifest.as_object_mut().unwrap().remove("params");
    manifest.as_object_mut().unwrap().remove("template");
    manifest["trigger"]["schedule"] = json!({"interval":"1h"});
    request.manifest = manifest.to_string();
    request
}

fn validation() -> Validation {
    Validation {
        warnings: Vec::new(),
        tool_policies: Default::default(),
        changes_elsewhere: false,
    }
}

fn assert_no_approval_effects(rt: &Runtime) {
    rt.store()
        .read(|c| {
            let counts: (i64, i64, i64) = c.query_row(
                "SELECT (SELECT count(*) FROM schedules), (SELECT count(*) FROM install_cards),
                    (SELECT count(*) FROM outbox)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            assert_eq!(counts, (0, 0, 0));
            Ok(())
        })
        .unwrap();
}

#[test]
fn original_source_and_preview_bindings_are_present_at_admission() {
    use crate::restore_at_rest::undo::{ReplacementUse, use_mark_tests as replacement};

    let f = Fixture::new("binding");
    let rt = f.rt();
    replacement::seed_unused(rt.store());
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER forbid_preview_patch
            BEFORE UPDATE OF self_input, params_input, grant_guards ON live_runs
            BEGIN SELECT RAISE(ABORT, 'inputs must be installed with the run'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    let request = request();
    let mut effective = Manifest::parse_stored(&request.manifest).unwrap();
    let values = json!({"at":"2026-04-30T00:00:00Z"});
    crate::templates::effective(&mut effective, &values);
    assert_eq!(
        effective.trigger.schedule.as_ref().unwrap().at.as_deref(),
        values["at"].as_str()
    );
    let prepared = rt
        .prepare_preview(
            &request,
            &effective,
            validation(),
            Some(PreviewBinding {
                agent_id: &request.author,
                params: &values,
                guards: &[],
                projects: None,
            }),
        )
        .unwrap();
    let trigger = JsonText::new(r#"{"kind":"schedule"}"#.to_owned()).unwrap();
    let Admission::Admitted { run_id } = prepared.admit_trigger("first", trigger.clone()).unwrap()
    else {
        panic!("the first preview fire must be admitted")
    };
    replacement::assert_use(rt.store(), ReplacementUse::Unused);
    assert_eq!(
        prepared.admit_trigger("first", trigger.clone()).unwrap(),
        Admission::Duplicate {
            run_id: run_id.clone()
        }
    );
    assert_eq!(
        prepared.admit_trigger("second", trigger).unwrap(),
        Admission::RateLimited
    );
    let run = rt.run(&run_id).unwrap();
    let hash = code_hash(&request.script, &request.manifest);
    assert_eq!(
        (&run.script, &run.manifest, run.code_hash),
        (&request.script, &request.manifest, hash)
    );
    assert_eq!(run.flow_version, Some(1));
    assert_eq!(run.admitted_at, NOW);
    assert_eq!(
        run.deadline_ms,
        Some(rt.config().limits.default_deadline.as_millis() as i64)
    );
    assert!(rt.staged_snapshot(&run_id).is_some());
    rt.store()
        .read(|c| {
            let approval = install::approved(c, prepared.flow_id())?.unwrap();
            assert_eq!(
                (approval.script, approval.manifest, approval.code_hash),
                (request.script, request.manifest, hash)
            );
            let live = run_store_sql::live(c, &run_id)?.unwrap();
            assert_eq!(live.self_input, json!({"agent_id":"SYNAPSE"}));
            assert_eq!(live.params_input, values);
            assert_eq!(live.grant_guards, json!([]));
            assert_eq!(live.template_incarnation, None);
            assert!(!live.end_instance);
            assert_eq!(live.admit_lsn, run_store_sql::meta(c)?.log_hwm);
            assert_eq!(
                c.query_row("SELECT count(*) FROM trigger_inbox", [], |r| r
                    .get::<_, i64>(0))?,
                1
            );
            Ok(())
        })
        .unwrap();
    assert_no_approval_effects(rt);
}

#[test]
fn ordinary_scheduled_preview_neither_creates_a_schedule_nor_binds_inputs() {
    for (name, trigger, author, expected_self) in [
        (
            "empty-window",
            None,
            "SYNAPSE",
            json!({"agent_id":"SYNAPSE"}),
        ),
        (
            "scheduled",
            Some(json!({"kind":"schedule"})),
            "SYNAPSE",
            json!({"agent_id":"SYNAPSE"}),
        ),
        (
            "synthetic",
            Some(json!({"kind":"synthetic"})),
            "SYNAPSE",
            json!({"agent_id":"SYNAPSE"}),
        ),
        (
            "unowned",
            Some(json!({"kind":"schedule"})),
            crate::decisions::LOCAL_AUTHOR,
            Value::Null,
        ),
    ] {
        let f = Fixture::new(name);
        let rt = f.rt();
        let mut request = scheduled();
        request.author = author.into();
        let manifest = Manifest::parse_stored(&request.manifest).unwrap();
        let prepared = rt
            .prepare_preview(&request, &manifest, validation(), None)
            .unwrap();
        rt.store().read(|c| {
            let approval: (String, String, u32) = c.query_row(
                "SELECT i.state, i.approval_ref, f.approved_version FROM installs i JOIN flows f USING(flow_id)
                 WHERE i.flow_id=?1", [prepared.flow_id()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            assert_eq!(approval, ("approved".into(), "dry-run".into(), 1));
            Ok(())
        }).unwrap();
        if let Some(trigger) = trigger {
            let admission = prepared
                .admit_trigger(name, JsonText::new(trigger.to_string()).unwrap())
                .unwrap();
            let live = rt
                .store()
                .read(|c| run_store_sql::live(c, admission.run_id().unwrap()))
                .unwrap()
                .unwrap();
            assert_eq!(
                (live.self_input, live.params_input, live.grant_guards),
                (expected_self, Value::Null, Value::Null)
            );
        }
        assert_no_approval_effects(rt);
        assert!(matches!(
            rt.prepare_preview(&request, &manifest, validation(), None),
            Err(PreviewPrepareError::Setup(_))
        ));
    }
}

#[test]
fn changed_version_or_hash_cannot_admit_a_prepared_preview() {
    for version in [1, 2] {
        let f = Fixture::new("changed-approval");
        let rt = f.rt();
        let request = scheduled();
        let mut manifest = Manifest::parse_stored(&request.manifest).unwrap();
        let prepared = rt
            .prepare_preview(&request, &manifest, validation(), None)
            .unwrap();
        rt.store().write(|tx| {
            let flow = prepared.flow_id();
            if version == 1 {
                let script = "return 2;";
                let hash = code_hash(script, &request.manifest);
                tx.execute("UPDATE installs SET script=?2, code_hash=?3 WHERE flow_id=?1 AND version=1", params![flow, script, hash.as_slice()])?;
            } else {
                // Retain the same bytes and hash so the version check is tested independently.
                manifest.version = version;
                let installed = install::record(tx, &manifest, &request, validation(), NOW)
                    .map_err(|e| CoreError::Invalid(e.to_string()))?;
                tx.execute("UPDATE installs SET state='superseded' WHERE flow_id=?1 AND version=1", [flow])?;
                install::write_install_approval(tx, flow, installed.version, NOW, ("fixture", ApprovalProvenance::Card))?;
                install::write_flow_approval(tx, flow, installed.version, &request.author, NOW)?;
            }
            Ok(())
        }).unwrap();
        // Verify that the changed approval is otherwise admissible, so a failed
        // ordinary gate cannot make the identity check appear to work.
        let error = prepared
            .admit_trigger("stale", JsonText::null())
            .unwrap_err();
        assert!(
            matches!(error, CoreError::Invalid(ref msg) if msg == "prepared preview approval changed"),
            "{error}"
        );
        rt.store()
            .read(|c| {
                let counts: (i64, i64, i64, i64) = c.query_row(
                    "SELECT (SELECT count(*) FROM live_runs), (SELECT count(*) FROM trigger_inbox),
                        (SELECT count(*) FROM run_snapshots), (SELECT count(*) FROM rate_windows)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )?;
                assert_eq!(counts, (0, 0, 0, 0));
                Ok(())
            })
            .unwrap();
        assert!(
            rt.admit_trigger(prepared.flow_id(), "current", JsonText::null())
                .unwrap()
                .run_id()
                .is_some()
        );
    }
}

#[test]
fn schedule_refusal_is_an_ordinary_approval_error_and_cleans_up() {
    let mut f = Fixture::new("schedule-refused");
    let request = scheduled();
    let manifest = Manifest::parse_stored(&request.manifest).unwrap();
    f.rt().config().clock.set(i64::MAX);
    let approval = f
        .rt()
        .prepare_preview(&request, &manifest, validation(), None);
    assert!(
        matches!(approval, Err(PreviewPrepareError::Approve(CoreError::Invalid(ref text))) if text.starts_with("time 9223372036854775807:"))
    );
    f.rt()
        .store()
        .read(|c| {
            assert_eq!(
                c.query_row("SELECT count(*) FROM installs", [], |r| r.get::<_, i64>(0))?,
                0
            );
            Ok(())
        })
        .unwrap();
    drop(f.scratch.take());
    assert_eq!(std::fs::read_dir(&f.root).unwrap().count(), 0);
}

#[test]
fn preparation_errors_distinguish_record_and_ordinary_approval() {
    for (statement, record_failure) in [
        ("INSERT ON installs", true),
        ("UPDATE OF approved_version ON flows", false),
    ] {
        for bound in [false, true] {
            let f = Fixture::new("failed-write");
            let rt = f.rt();
            rt.store()
                .write(|tx| {
                    tx.execute_batch(&format!(
                        "CREATE TRIGGER refuse_preview BEFORE {statement}
                       BEGIN SELECT RAISE(ABORT, 'fixture rejected write'); END;"
                    ))?;
                    Ok(())
                })
                .unwrap();
            let request = scheduled();
            let manifest = Manifest::parse_stored(&request.manifest).unwrap();
            let binding = bound.then_some(PreviewBinding {
                agent_id: &request.author,
                params: &Value::Null,
                guards: &[],
                projects: None,
            });
            match rt.prepare_preview(&request, &manifest, validation(), binding) {
                Err(PreviewPrepareError::Install(e)) if bound || record_failure => {
                    assert!(e.to_string().contains("fixture rejected write"), "{e}")
                }
                Err(PreviewPrepareError::Approve(e)) if !bound && !record_failure => {
                    assert!(e.to_string().contains("fixture rejected write"), "{e}")
                }
                _ => panic!("wrong error for {statement}, bound={bound}"),
            }
        }
    }
}

#[test]
fn real_approval_reenables_an_uninstalled_flow_and_records_the_new_owner() {
    let f = Fixture::new("real-approval");
    let rt = f.real(Arc::new(MockCatalog::standard()));
    let install = |request: &InstallRequest| {
        let manifest = Manifest::parse_stored(&request.manifest).unwrap();
        let installed = rt
            .store()
            .write(|tx| {
                install::record(
                    tx,
                    &manifest,
                    request,
                    validation(),
                    rt.config().clock.now_ms(),
                )
                .map_err(|e| CoreError::Invalid(e.to_string()))
            })
            .unwrap();
        rt.approve(
            &installed.flow_id,
            installed.version,
            &installed.code_hash,
            "fixture-card",
        )
        .unwrap();
    };
    let mut request = scheduled();
    request.author = "agent_47120287c700722b".into();
    install(&request);
    rt.uninstall_flow("preview").unwrap();
    assert!(!rt.flow("preview").unwrap().unwrap().enabled);
    rt.config().clock.advance(1);
    let mut manifest: Value = serde_json::from_str(&request.manifest).unwrap();
    manifest["version"] = json!(2);
    request.manifest = manifest.to_string();
    request.author = "agent_d1e7002e2c9b9f43".into();
    install(&request);
    assert!(rt.flow("preview").unwrap().unwrap().enabled);
    rt.store()
        .read(|c| {
            assert!(!crate::packages::removed(c, "preview")?);
            let (owner, first_approved_at): (String, i64) = c.query_row(
                "SELECT owner, first_approved_at FROM flows WHERE flow_id='preview'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((owner, first_approved_at), (request.author, NOW));
            let fact: String = c.query_row(
                "SELECT body FROM attribution_facts WHERE fact_id='basal:flow:preview:v2'",
                [],
                |r| r.get(0),
            )?;
            let fact: Value = serde_json::from_str(&fact).unwrap();
            assert_eq!(fact["supersedes"], "basal:flow:preview:v1");
            assert_eq!(fact["alfonso"], "agent_d1e7002e2c9b9f43");
            Ok(())
        })
        .unwrap();
}

#[test]
fn preview_and_real_copy_admission_bind_the_same_settings_when_present() {
    const OWNER: &str = "agent_47120287c700722b";
    for bound in [true, false] {
        let f = Fixture::new("copy-parity");
        let catalog = Arc::new(MockCatalog::standard());
        catalog.add_named_agent(OWNER, "Owner");
        let project = f.root.join("project");
        std::fs::create_dir(&project).unwrap();
        std::fs::write(project.join("file"), "contents").unwrap();
        catalog.set_project_folders(&[&project]);
        let real = f.real(catalog);
        let mut request = scheduled();
        request.author = OWNER.into();
        if bound {
            let mut manifest: Value = serde_json::from_str(&request.manifest).unwrap();
            manifest["params"] = json!({"path":{"type":"path","under":["$projects"]}});
            manifest["template"] = json!({"max_per_agent":1,"max_lifetime":"1d"});
            manifest["fs"] = json!({"read":["$params.path"]});
            request.manifest = manifest.to_string();
        }
        real.register_approved_package_fixture(&request.script, &request.manifest)
            .unwrap();
        let copy = if bound {
            real.instantiate(
                "preview",
                1,
                OWNER,
                &json!({"path": project.join("file")}),
                "1h",
            )
            .unwrap()
        } else {
            real.ensure_instance("preview", 1, OWNER, 1).unwrap()
        };
        let flow = copy["flow_id"].as_str().unwrap();
        let admitted = real.admit_trigger(flow, "real", JsonText::null()).unwrap();
        let real_run = real.run(admitted.run_id().unwrap()).unwrap();
        let crate::PreviewSelection::Package(selected) =
            real.select_package_preview(flow, None, false).unwrap()
        else {
            panic!("expected a package copy's preview selection")
        };
        let copy = selected.copy.unwrap();
        let values = copy
            .values
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .unwrap()
            .unwrap_or(Value::Null);
        let guards: Vec<TemplateRoot> = serde_json::from_str(&copy.guards).unwrap();
        assert_eq!(!guards.is_empty(), bound);
        let projects = bound.then(|| real.read_project_folders().unwrap());
        let request = InstallRequest {
            script: selected.script,
            manifest: selected.manifest,
            ..request
        };
        let mut effective = Manifest::parse_stored(&request.manifest).unwrap();
        crate::templates::effective(&mut effective, &values);
        let preview = f
            .rt()
            .prepare_preview(
                &request,
                &effective,
                validation(),
                Some(PreviewBinding {
                    agent_id: &copy.owner,
                    params: &values,
                    guards: &guards,
                    projects: projects.clone(),
                }),
            )
            .unwrap();
        let admitted = preview.admit_trigger("preview", JsonText::null()).unwrap();
        let preview_run = f.rt().run(admitted.run_id().unwrap()).unwrap();
        assert_eq!(preview_run.code_hash, real_run.code_hash);
        assert_eq!(preview_run.self_input, real_run.self_input);
        assert_eq!(preview_run.params_input, real_run.params_input);
        if let Some(projects) = projects {
            assert!(Arc::ptr_eq(
                &f.rt().recent_project_folders().unwrap(),
                &projects
            ));
            assert_eq!(preview_run.grant_guards, real_run.grant_guards);
        } else {
            assert_eq!(real_run.grant_guards.as_str(), "null");
            assert_eq!(preview_run.grant_guards.as_str(), "[]");
            assert_eq!(preview_run.params_input.as_str(), "null");
        }
    }
}
