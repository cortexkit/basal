use super::*;
use crate::module::{Hosts, ModuleConfig};
use crate::pool::{PoolConfig, ProcessSpawner};
use crate::process::WorkerLaunch;
use basal_core::{Config, Durability, NoHooks};
use basal_host::{MockCatalog, MockConsent, mock::MockHost};
use std::sync::Arc;
use subc_protocol::scope::ScopeKind;

pub(super) fn fixture(name: &str) -> (Module, std::path::PathBuf) {
    fixture_with_config(name, Config::default())
}

pub(super) fn fixture_with_config(name: &str, runtime: Config) -> (Module, std::path::PathBuf) {
    let dir = basal_testkit::harness::scratch(name);
    (fixture_at(&dir, runtime, Arc::new(MockConsent::new())), dir)
}

pub(super) fn fixture_at(
    dir: &std::path::Path,
    runtime: Config,
    consent: Arc<dyn basal_host::Consent>,
) -> Module {
    fixture_with_hosts(
        dir,
        runtime,
        Hosts {
            host: Arc::new(MockHost::new()),
            transport: Arc::new(crate::unconfigured::UnconfiguredTransport),
            catalog: Arc::new(MockCatalog::standard()),
            consent,
            hooks: Arc::new(NoHooks),
        },
    )
}

pub(super) fn fixture_with_hosts(dir: &std::path::Path, runtime: Config, hosts: Hosts) -> Module {
    let mut pool = PoolConfig::new(dir.join("unused-worker"), WorkerLaunch::Plain);
    pool.warm_spares = 0;
    let spawner = Arc::new(ProcessSpawner::new(&pool));
    Module::start(
        ModuleConfig {
            store_path: dir.join("store.db"),
            durability: Durability::throwaway(),
            runtime,
            pool,
            engine: Default::default(),
            dry_run: crate::dryrun::DryRunConfig::new(dir.join("dry-run")),
        },
        hosts,
        spawner,
    )
    .unwrap()
}

#[test]
fn catalog_status_requires_prefrontal_and_catalog_registration() {
    let (module, dir) = fixture("catalog-status-op");
    let method = "package.catalog_status";
    let report = json!({"package":"watch","version":1,"state":"fresh","observed_at_ms":20});
    for caller in [
        Caller::Operator,
        Caller::Local,
        Caller::OperatorApp,
        Caller::Module {
            module_id: "cerebellum".into(),
        },
        Caller::Agent {
            agent_id: "agent-watch".into(),
            scope_ref: "head/watch".into(),
            scope_kind: ScopeKind::Head,
        },
        Caller::Other("unverified".into()),
    ] {
        assert_eq!(
            module.handle(&caller, method, report.clone()).unwrap_err(),
            OpError::not_permitted(method, &caller)
        );
    }
    let send = |params| module.handle(&Caller::Core, method, params);
    let unknown = send(report.clone()).unwrap_err();
    assert_eq!(unknown.code, "version_unregistered");
    assert_eq!(unknown.detail, Some(json!({"retryable":true})));

    let manifest = |id| {
        json!({
            "id":id, "version":1, "purpose":"Test catalog reports",
            "explanation":"Exercises package catalog report intake without filing cards.",
            "trigger":{"schedule":{"interval":"1m"}}
        })
        .to_string()
    };
    module
        .rt
        .register_package("return 1;", &manifest("plain"))
        .unwrap();
    let mut plain = report.clone();
    plain["package"] = json!("plain");
    let error = send(plain).unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert!(error.detail.is_none());

    module
        .rt
        .register_package("return 1;", &manifest("watch"))
        .unwrap();
    module
        .rt
        .seed_legacy_package_catalog(
            "watch",
            1,
            "watch-v1",
            &json!({"name":"@example/watch","version":"1.0.0","abilities":[]}),
        )
        .unwrap();
    let mut approval = report.clone();
    approval["state"] = json!("approved");
    assert_eq!(send(approval).unwrap_err().code, "invalid_params");
    assert_eq!(send(report.clone()).unwrap(), json!({"applied":true}));
    assert_eq!(send(report).unwrap(), json!({"applied":false}));
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn catalog_status_round_trips_through_install_status_with_pinned_samples() {
    let (module, dir) = fixture("install-status-wire");
    let package = "example--hello-flow";
    let catalog_for = |semver: &str| {
        json!({
           "name": "@example/hello-flow", "version": semver, "abilities": []
        })
    };
    let manifest = json!({
        "id":package,"version":3,"purpose":"Verify status projection",
        "explanation":"Exercise status reads after local package registration.",
        "trigger":{"schedule":{"interval":"1m"}}
    });
    module
        .rt
        .register_package("return 1;", &manifest.to_string())
        .unwrap();
    module
        .rt
        .seed_legacy_package_catalog(
            package,
            3,
            "install-example--hello-flow-3",
            &catalog_for("1.0.0"),
        )
        .unwrap();
    // Keep the original published code identity while driving the approval
    // and status reports through Basal's writing paths.
    let hex = "6c998814b5e0e52d6baa0c55261ce4bbd8211a95fea9ed8686d61592989c3cc8";
    let hash: Vec<_> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    module
        .rt
        .store()
        .write(|tx| {
            let immutable: String = tx.query_row(
                "SELECT sql FROM sqlite_schema WHERE name='package_versions_no_update'",
                [],
                |row| row.get(0),
            )?;
            tx.execute_batch("DROP TRIGGER package_versions_no_update")?;
            for table in ["package_versions", "package_approvals"] {
                tx.execute(
                    &format!("UPDATE {table} SET code_hash=?1 WHERE package=?2 AND version=3"),
                    rusqlite::params![hash, package],
                )?;
            }
            tx.execute_batch(&immutable)?;
            Ok(())
        })
        .unwrap();
    module.rt.approve_package_fixture(package, 3).unwrap();
    let instance = module.rt.ensure_instance(package, 3, "ALF", 1).unwrap();
    let instance = instance["flow_id"].as_str().unwrap();

    let method = "flow.install_status";
    let read = |caller: &Caller, flow, version| {
        let mut p = json!({"flow_id":flow});
        if let Some(version) = version {
            p["version"] = json!(version);
        }
        module.handle(caller, method, p).inspect(|body| {
            assert!(body.get("pack").is_none(), "pack metadata in {body}");
        })
    };
    let read_current = || {
        let expected = read(&Caller::Core, package, None).unwrap();
        for caller in [
            Caller::Core,
            Caller::Operator,
            Caller::Module {
                module_id: "cerebellum".into(),
            },
        ] {
            for id in [package, instance] {
                for version in [None, Some(3)] {
                    assert_eq!(
                        read(&caller, id, version).unwrap(),
                        expected,
                        "{id} {version:?}"
                    );
                }
            }
        }
        expected
    };
    for caller in [
        Caller::Local,
        Caller::OperatorApp,
        Caller::Other("unverified".into()),
        Caller::Module {
            module_id: "another-module".into(),
        },
        Caller::Agent {
            agent_id: "ALF".into(),
            scope_ref: "head/alf".into(),
            scope_kind: ScopeKind::Head,
        },
    ] {
        assert_eq!(
            read(&caller, package, None).unwrap_err(),
            OpError::not_permitted(method, &caller)
        );
    }
    let send = |state, observed_at_ms, payload: Option<&Value>| {
        let mut p =
            json!({"package":package,"version":3,"state":state,"observed_at_ms":observed_at_ms});
        if let Some(catalog) = payload {
            p["catalog"] = catalog.clone();
        }
        assert_eq!(
            module
                .handle(&Caller::Core, "package.catalog_status", p)
                .unwrap(),
            json!({"applied":true})
        );
    };
    let bound = read_current();
    send(
        "stale",
        100,
        Some(&json!({"code":"catalog_status_stale","stale_since_ms":900100,"state":"held"})),
    );
    let held = read_current();
    send("fresh", 101, None);
    assert_eq!(read_current(), bound);
    send(
        "revoked",
        99,
        Some(&json!({"reason":"compromised","state":"revoked"})),
    );
    let revoked = read_current();
    let unknown = read(&Caller::Core, "missing", None).unwrap();
    assert_eq!(read(&Caller::Core, "missing", Some(3)).unwrap(), unknown);
    assert_eq!(read(&Caller::Core, instance, Some(4)).unwrap(), unknown);
    // Newer catalog versions awaiting cards are not pinned; an explicit
    // version names them. Pending keeps waiting, declined and expired
    // are final. The cards are filed through the real core paths, and
    // the replies below are read through the real handler as
    // `reserved:prefrontal` (Caller::Core).
    let manifest_for = |version: u32| {
        json!({
            "id": package, "version": version,
            "purpose": "Verify status projection",
            "explanation": "Exercise status reads after local package registration.",
            "changes": "Adds a scheduled readout for card-state coverage.",
            "trigger": {"schedule": {"interval": "1m"}}
        })
        .to_string()
    };
    for (version, install_id, semver) in [
        (4, "install-example--hello-flow-4", "1.0.1"),
        (5, "install-example--hello-flow-5", "1.0.2"),
        (6, "install-example--hello-flow-6", "1.0.3"),
    ] {
        module
            .rt
            .register_package("return 1;", &manifest_for(version))
            .unwrap();
        module
            .rt
            .seed_legacy_package_catalog(package, version, install_id, &catalog_for(semver))
            .unwrap();
    }
    let file_card = |version: u32, dedup: &str, request_id: &str| {
        let attempt = match module
            .rt
            .begin_install_filing(
                InstallKind::Package,
                package,
                version,
                "mock-consent",
                &Value::Null,
                FilingOrigin::Basal,
            )
            .unwrap()
        {
            Filing::Send(attempt) => attempt,
            other => panic!("expected a sendable card for {package} v{version}, got {other:?}"),
        };
        let binding = json!({"package": package});
        assert!(
            module
                .rt
                .store_install_request(
                    &attempt,
                    &json!({"binding": binding, "dedup_key": dedup}),
                    &[]
                )
                .unwrap()
        );
        assert!(module.rt.mark_install_sending(&attempt).unwrap().is_some());
        assert!(
            !module
                .rt
                .finish_install_send(&attempt, &Ok(request_id.to_owned()))
                .unwrap()
        );
        attempt
    };
    let answer_card = |attempt: &FilingAttempt, dedup: &str, request_id: &str, choice| {
        let answer = basal_host::consent::InstallAnswer {
            kind: InstallKind::Package,
            elicitation_id: request_id.to_owned(),
            dedup_key: Some(dedup.to_owned()),
            subject: package.to_owned(),
            version: attempt.card.version,
            code_hash: code_hash_hex(&attempt.card.code_hash),
            binding: json!({"package": package}),
            attempt: attempt.attempt,
            choice,
            presence_verified: false,
        };
        assert!(
            module
                .rt
                .answer_install_on(
                    &basal_host::DecisionPath::Consent("mock-consent".into()),
                    &answer
                )
                .unwrap()
        );
    };
    let pending_attempt = file_card(
        4,
        "pending-example--hello-flow-4",
        "mock-install:pending-4:1",
    );
    assert_eq!(pending_attempt.card.version, 4);
    let declined_attempt = file_card(
        5,
        "declined-example--hello-flow-5",
        "mock-install:declined-5:1",
    );
    answer_card(
        &declined_attempt,
        "declined-example--hello-flow-5",
        "mock-install:declined-5:1",
        basal_host::consent::InstallChoice::Declined,
    );
    let expired_attempt = file_card(
        6,
        "expired-example--hello-flow-6",
        "mock-install:expired-6:1",
    );
    answer_card(
        &expired_attempt,
        "expired-example--hello-flow-6",
        "mock-install:expired-6:1",
        basal_host::consent::InstallChoice::Expired,
    );
    let read_explicit = |version| {
        let expected = read(&Caller::Core, package, Some(version)).unwrap();
        for caller in [
            Caller::Operator,
            Caller::Module {
                module_id: "cerebellum".into(),
            },
        ] {
            assert_eq!(
                read(&caller, package, Some(version)).unwrap(),
                expected,
                "version {version} {caller:?}"
            );
        }
        expected
    };
    let vectors = [
        (
            "request.json",
            json!({"method":method,"params":{"flow_id":package}}),
        ),
        ("bound.json", bound),
        ("held.json", held),
        ("revoked.json", revoked),
        ("unknown.json", unknown),
        ("pending.json", read_explicit(4)),
        ("declined.json", read_explicit(5)),
        ("expired.json", read_explicit(6)),
    ];
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flow-install-status-v1");
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    let check_vector = |name, bytes: &str| {
        if write {
            std::fs::write(path.join(name), bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(path.join(name)).unwrap(),
                bytes,
                "{name}"
            );
        }
    };
    let mut checksums = String::new();
    for (name, value) in vectors {
        use std::fmt::Write;
        let bytes = format!("{value}\n");
        writeln!(checksums, "{:x}  {name}", Sha256::digest(bytes.as_bytes())).unwrap();
        check_vector(name, &bytes);
    }
    check_vector("SHA256SUMS", &checksums);
    drop(module);
    std::fs::remove_dir_all(dir).unwrap();
}
