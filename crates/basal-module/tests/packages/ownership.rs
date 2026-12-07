use super::{Caller, Fixture, OWNER, Value, json, manifest, setup};
use basal_host::consent::CardDecision;
use basal_module::caller::from_route;
use subc_protocol::Principal;

fn magic_context() -> Caller {
    reserved_module("magic-context")
}

fn reserved_module(module_id: &str) -> Caller {
    from_route(
        Some(&Principal::Reserved {
            module_id: module_id.into(),
        }),
        None,
    )
}

fn package_manifest(package: &str, version: u32) -> Value {
    let mut manifest = manifest(version);
    manifest["id"] = json!(package);
    manifest
}

fn registration(manifest: &Value) -> Value {
    json!({"script":"return 1;","manifest":manifest.to_string()})
}

fn register(f: &Fixture, caller: &Caller, manifest: &Value) {
    let reply = f
        .module
        .handle(caller, "package.register", registration(manifest))
        .unwrap();
    assert_eq!(reply["new"], true);
    assert!(f.consent.decide(
        reply["card_id"].as_str().unwrap(),
        CardDecision::Approve,
        "operator"
    ));
}

fn instance(package: &str, version: Option<u32>, generation: i64) -> Value {
    let mut params = json!({"package":package,"agent_id":OWNER,"generation":generation});
    if let Some(version) = version {
        params["version"] = json!(version);
    }
    params
}

fn owner(f: &Fixture, package: &str) -> String {
    f.module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT owner FROM package_owners WHERE package=?1",
                [package],
                |row| row.get(0),
            )?)
        })
        .unwrap()
}

#[test]
fn package_owners_reconcile_only_their_own_packages() {
    let f = setup("pkg-ownership");
    let magic = magic_context();
    let plexus = reserved_module("plexus");
    for (package, owning, others, label) in [
        (
            "mc-docs",
            &magic,
            [&Caller::Core, &plexus],
            "reserved:magic-context",
        ),
        (
            "core-docs",
            &Caller::Core,
            [&magic, &plexus],
            "reserved:prefrontal",
        ),
        (
            "github-bot",
            &plexus,
            [&Caller::Core, &magic],
            "reserved:plexus",
        ),
    ] {
        let manifest = package_manifest(package, 1);
        register(&f, owning, &manifest);
        assert_eq!(owner(&f, package), label);

        for other in others {
            for (op, params) in [
                ("package.register", registration(&manifest)),
                ("flow.instance.ensure", instance(package, Some(1), 100)),
                ("flow.instance.remove", instance(package, None, 100)),
            ] {
                let error = f.module.handle(other, op, params).unwrap_err();
                assert_eq!(
                    error.code, "package_owned_by_other_module",
                    "{package} {other:?} {op}"
                );
                assert_eq!(error.detail, Some(json!({"owner": label})), "{op}");
            }
        }
        f.module
            .handle(
                owning,
                "flow.instance.ensure",
                instance(package, Some(1), 1),
            )
            .unwrap();
        let removed = f
            .module
            .handle(owning, "flow.instance.remove", instance(package, None, 2))
            .unwrap();
        assert_eq!(removed["removed"], true);
    }

    let params = json!({"package":"mc-docs","version":1});
    let error = f
        .module
        .handle(&magic, "package.get", params.clone())
        .unwrap_err();
    assert_eq!(error.code, "not_permitted");
    assert!(
        f.module
            .handle(&Caller::Core, "package.get", params)
            .is_ok()
    );
}

#[test]
fn ownership_refusal_precedes_inspecting_agent_move_state() {
    let f = setup("pkg-ownership-moving");
    let magic = magic_context();
    register(&f, &Caller::Core, &package_manifest("core-docs", 1));
    f.module
        .rt
        .store()
        .write(|tx| {
            basal_core::agent_move::freeze(
                tx,
                OWNER,
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                f.clock.now_ms(),
            )?
            .map_err(|busy| basal_core::CoreError::Invalid(busy.reason))
        })
        .unwrap();
    for (op, params) in [
        ("flow.instance.ensure", instance("core-docs", Some(1), 1)),
        ("flow.instance.remove", instance("core-docs", None, 1)),
    ] {
        assert_eq!(
            f.module
                .handle(&Caller::Core, op, params.clone())
                .unwrap_err()
                .code,
            "agent_moving"
        );
        let error = f.module.handle(&magic, op, params).unwrap_err();
        assert_eq!(error.code, "package_owned_by_other_module", "{op}");
        assert_eq!(
            error.detail,
            Some(json!({"owner":"reserved:prefrontal"})),
            "{op}"
        );
    }
}

#[test]
fn unowned_packages_keep_the_core_generation_fence_but_refuse_modules() {
    let f = setup("pkg-ownership-unregistered");
    let magic = magic_context();
    let package = "unowned";
    for (op, params) in [
        ("flow.instance.ensure", instance(package, Some(1), 100)),
        ("flow.instance.remove", instance(package, None, 100)),
    ] {
        let error = f.module.handle(&magic, op, params).unwrap_err();
        assert_eq!(error.code, "package_unregistered", "{op}");
        assert_eq!(error.detail, None, "{op}");
    }
    let rows: i64 = f
        .module
        .rt
        .store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT (SELECT count(*) FROM package_owners WHERE package=?1) +
                    (SELECT count(*) FROM instance_generations WHERE package=?1) +
                    (SELECT count(*) FROM flows WHERE package=?1)",
                [package],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(rows, 0);
    let error = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            instance(package, Some(1), 1),
        )
        .unwrap_err();
    assert_eq!(error.code, "not_found");
    let removed = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.remove",
            instance(package, None, 2),
        )
        .unwrap();
    assert_eq!(removed["removed"], false);
    let stale = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.remove",
            instance(package, None, 1),
        )
        .unwrap_err();
    assert_eq!(stale.code, "generation_stale");
    assert_eq!(stale.detail, Some(json!({"current": 2})));
}

#[test]
fn operator_can_register_an_update_without_taking_ownership() {
    let f = setup("pkg-ownership-operator");
    let magic = magic_context();
    for (package, caller, label) in [
        ("core-docs", &Caller::Core, "reserved:prefrontal"),
        ("mc-docs", &magic, "reserved:magic-context"),
        ("operator-docs", &Caller::Operator, "operator"),
    ] {
        register(&f, caller, &package_manifest(package, 1));
        assert_eq!(owner(&f, package), label);
        let mut v2 = package_manifest(package, 2);
        basal_core::test_support::describe_test_upgrade(&f.module.rt, &mut v2, true);
        register(&f, &Caller::Operator, &v2);
        assert_eq!(owner(&f, package), label);
    }
    f.module
        .handle(
            &Caller::Core,
            "flow.instance.ensure",
            instance("operator-docs", Some(2), 1),
        )
        .unwrap();
    let removed = f
        .module
        .handle(
            &Caller::Core,
            "flow.instance.remove",
            instance("operator-docs", None, 2),
        )
        .unwrap();
    assert_eq!(removed["removed"], true);
}
