use super::{finish_local_check::check_flags, ordinary_denials::commit, *};
use crate::install::{Actor, InstallError};
use crate::packages::{PackageError, catalog_copies::CatalogEnsureOptions};
use crate::restore_at_rest::{
    FinishDecision, FinishOutcome, ReleaseChoice, finish, home_wait, review,
};
use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind};

const COPY: &str = "example--copy";
const TEMPLATE: &str = "example--template";
const PROVIDER: &str = "cingulate";
const NEW_AGENT: &str = "agent_fedcba9876543210";

fn ensure(
    rt: &Runtime,
    package: &str,
    generation: i64,
    covered: bool,
) -> Result<Value, PackageError> {
    rt.ensure_catalog_instance(
        PackageReconciler::Core,
        package,
        AGENT,
        generation,
        CatalogEnsureOptions {
            require_covered: covered.then_some(true),
            ..Default::default()
        },
    )
}

pub(super) fn unbounded(name: &str, version: u32) -> Root {
    let mut root = root(name, version);
    let mut manifest: Value = serde_json::from_str(&root.manifest).unwrap();
    manifest.as_object_mut().unwrap().remove("audience");
    manifest["board_read"] = json!([AGENT]);
    root.manifest = manifest.to_string();
    root
}

pub(super) fn release(f: TestRuntime, replacement: Option<Vec<Root>>) -> TestRuntime {
    let summary = prepare(f.rt.store(), INPUTS).unwrap();
    let f = f.reopen_serving();
    if let Some(roots) = replacement {
        apply(&f.rt, "installed", true, roots, false);
    }
    let store = f.rt.store();
    if summary.held_flow_ids.is_empty() {
        assert_eq!(
            finish(store, INPUTS.run_id, FinishDecision::NoReview).unwrap(),
            FinishOutcome::Recorded { receipt: None }
        );
    } else {
        let page = review::read_store(store).unwrap().unwrap();
        let findings = review::cleared(&page);
        let review::Join::Review(review) = page.join(&findings).unwrap() else {
            panic!("expected a current review");
        };
        assert!(matches!(
            finish(
                store,
                INPUTS.run_id,
                FinishDecision::Reviewed {
                    review_id: review.review_id(),
                    choice: ReleaseChoice::KeepAllOff,
                    findings: &findings,
                },
            )
            .unwrap(),
            FinishOutcome::Recorded { receipt: Some(_) }
        ));
    }
    f.reopen_serving()
}

fn check_installed(store: &Store) {
    // Model the later confirmation transaction; it has its own integration tests.
    exec(
        store,
        "UPDATE catalog_installs SET awaiting_local_check=0 WHERE installed=1",
    );
}

pub(super) fn confirm_owner(store: &Store) {
    store
        .write(|tx| {
            assert!(home_wait::contains(tx, AGENT)?);
            home_wait::clear_in_tx(tx, AGENT)
        })
        .unwrap();
}

#[test]
fn explicit_catalog_ensure_defers_before_replay_or_accepting_a_generation() {
    let f = catalog_runtime();
    commit(
        &f.rt,
        "copied",
        vec![root("copy", 1), unbounded("pending", 1), root("new", 1)],
    );
    let ensured = ensure(&f.rt, COPY, 1, false).unwrap();
    assert_eq!(ensured["state"], "ensured");
    let pending = ensure(&f.rt, "example--pending", 1, false).unwrap();
    assert_eq!(pending["state"], "pending");
    let f = release(f, None);
    let rt = &f.rt;
    let store = rt.store();
    check_flags(
        store,
        &[
            ("copy", 1, true, true),
            ("new", 1, true, true),
            ("pending", 1, true, true),
        ],
    );
    let before = snapshot(store, true);
    for (package, generation) in [
        (COPY, 1),
        (COPY, 2),
        ("example--pending", 1),
        ("example--pending", 2),
        ("example--new", 1),
    ] {
        assert!(
            matches!(
                ensure(rt, package, generation, false),
                Err(PackageError::Install(InstallError::CatalogCheckPending))
            ),
            "{package} generation {generation}"
        );
    }
    assert_eq!(snapshot(store, true), before);
    check_installed(store);
    let before = snapshot(store, true);
    assert!(matches!(
        ensure(rt, COPY, 1, false),
        Err(PackageError::Store(crate::CoreError::RestoreHomePending))
    ));
    assert_eq!(snapshot(store, true), before);
    confirm_owner(store);
    assert_eq!(ensure(rt, COPY, 1, false).unwrap(), ensured);
    assert_eq!(ensure(rt, "example--pending", 1, false).unwrap(), pending);
    assert_eq!(ensure(rt, COPY, 2, false).unwrap()["version"], 1);
    assert_eq!(
        ensure(rt, "example--pending", 2, false).unwrap()["state"],
        "pending"
    );
}

fn start(rt: &Runtime, version: Option<u32>, agent: &str) -> Value {
    rt.instantiate_selected(
        TEMPLATE,
        version,
        agent,
        &json!({}),
        "30m",
        crate::packages::InstanceMaker::Agent { agent_id: agent },
    )
    .unwrap()
    .0
}

#[test]
fn explicit_catalog_enable_distinguishes_installed_wait_and_unchecked_history() {
    assert_eq!(
        InstallError::CatalogPinNotInstalled.to_string(),
        "This automation uses a different version that is not installed here. Set it up again with the installed version."
    );
    for (pin, active) in [(1, 2), (2, 1)] {
        let f = catalog_runtime();
        f.catalog.add_agent(NEW_AGENT);
        commit(
            &f.rt,
            "copied",
            vec![root("copy", pin), template_root("template", pin)],
        );
        let copy = ensure(&f.rt, COPY, 1, false).unwrap();
        let watch = start(&f.rt, Some(pin), AGENT);
        let copy = copy["flow_id"].as_str().unwrap();
        let watch = watch["flow_id"].as_str().unwrap();
        let operator = Actor::Operator("test".into());
        let owner = Actor::Agent(AGENT.into());
        f.rt.disable_flow(copy, &operator, "stopped").unwrap();
        f.rt.disable_flow(watch, &owner, "stopped").unwrap();
        let f = release(
            f,
            Some(vec![
                root("copy", active),
                template_root("template", active),
            ]),
        );
        let rt = &f.rt;
        let store = rt.store();
        exec(store, "UPDATE catalog_installs SET awaiting_local_check=1");
        let before = snapshot(store, true);
        for flow in [copy, watch] {
            for actor in [&operator, &owner] {
                assert_eq!(
                    rt.enable_flow_as(flow, actor),
                    Err(InstallError::CatalogCheckPending)
                );
            }
        }
        assert_eq!(snapshot(store, true), before);
        check_installed(store);
        confirm_owner(store);
        let before = snapshot(store, true);
        for flow in [copy, watch] {
            for actor in [&operator, &owner] {
                assert_eq!(
                    rt.enable_flow_as(flow, actor),
                    Err(InstallError::CatalogPinNotInstalled)
                );
            }
            assert!(!rt.flow(flow).unwrap().unwrap().enabled);
        }
        assert!(matches!(
            ensure(rt, COPY, 1, false),
            Err(PackageError::Install(InstallError::CatalogPinNotInstalled))
        ));
        assert_eq!(snapshot(store, true), before);
        let served = ensure(rt, COPY, 2, true).unwrap();
        assert_eq!(served["state"], "ensured");
        assert_eq!(served["version"], active);
        assert!(!rt.flow(copy).unwrap().unwrap().enabled);
        let new_watch = start(rt, None, NEW_AGENT);
        assert_eq!(new_watch["version"], active);
        assert_ne!(new_watch["flow_id"], watch);
        assert_eq!(rt.flow(watch).unwrap().unwrap().approved_version, Some(pin));
    }
}

fn open_updates(store: &Store) -> Vec<(String, u32)> {
    store.read(|conn| {
        Ok(conn.prepare(
            "SELECT card_id,version,origin FROM catalog_copy_cards WHERE state='pending' ORDER BY card_id",
        )?.query_map([], |r| {
            assert_eq!(r.get::<_, String>(2)?, "update");
            Ok((r.get(0)?, r.get(1)?))
        })?.collect::<rusqlite::Result<_>>()?)
    }).unwrap()
}

// Set up the reply binding; the decisions themselves take the real answer path.
pub(super) fn filed(rt: &Runtime, card: &str, choice: InstallChoice) -> InstallAnswer {
    rt.store().write(|tx| {
        let (subject, version, code_hash, attempt) = tx.query_row(
            "UPDATE catalog_copy_cards SET provider=?2,request_id=?1,binding='{}',send_result='filed'
             WHERE card_id=?1 RETURNING flow_id,version,lower(hex(code_hash)),attempt",
            rusqlite::params![card, PROVIDER],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        Ok(InstallAnswer {
            kind: InstallKind::Flow, elicitation_id: card.into(), dedup_key: None,
            subject, version, code_hash, binding: json!({}), attempt, choice, presence_verified: true,
        })
    }).unwrap()
}

pub(super) fn answer(rt: &Runtime, answer: &InstallAnswer) {
    assert!(
        rt.answer_install_on(&basal_host::DecisionPath::Consent(PROVIDER.into()), answer)
            .unwrap()
    );
}

#[test]
fn explicit_catalog_ensure_shares_update_attempts_and_replays_the_successors_decline() {
    for update_first in [false, true] {
        let f = catalog_runtime();
        commit(&f.rt, "copied", vec![root("copy", 1)]);
        assert_eq!(ensure(&f.rt, COPY, 1, false).unwrap()["version"], 1);
        let f = release(f, Some(vec![unbounded("copy", 2)]));
        let rt = &f.rt;
        let store = rt.store();
        check_flags(store, &[("copy", 1, false, true), ("copy", 2, true, false)]);
        confirm_owner(store);
        let before = snapshot(store, true);
        assert!(matches!(
            ensure(rt, COPY, 2, true),
            Err(PackageError::CatalogCopyNotCovered {
                reason: "bound",
                ..
            })
        ));
        assert_eq!(snapshot(store, true), before);

        let prior = if update_first {
            store
                .write(|tx| {
                    assert!(crate::packages::catalog_copies::replace_approved_copies(
                        tx,
                        COPY,
                        300,
                        &rt.config().schedule
                    )?);
                    Ok(())
                })
                .unwrap();
            Some(open_updates(store).pop().unwrap().0)
        } else {
            None
        };
        let pending = ensure(rt, COPY, 2, false).unwrap();
        assert_eq!(pending["state"], "pending");
        let card = pending["card_id"].as_str().unwrap();
        assert_eq!(open_updates(store), [(card.into(), 2)]);
        assert!(prior.is_none_or(|prior| prior == card));

        let current = if update_first {
            card.to_owned()
        } else {
            let late = filed(rt, card, InstallChoice::Approved);
            commit(rt, "next", vec![unbounded("copy", 3)]);
            let [(next, version)] = open_updates(store).try_into().unwrap();
            assert_eq!(version, 3);
            answer(rt, &late);
            assert_eq!(
                rt.flow(&late.subject).unwrap().unwrap().approved_version,
                Some(1)
            );
            assert_eq!(open_updates(store), [(next.clone(), 3)]);
            next
        };
        let decline = filed(rt, &current, InstallChoice::Declined);
        answer(rt, &decline);
        let replay = ensure(rt, COPY, 2, false).unwrap();
        assert_eq!(replay["state"], "declined");
        assert_eq!(replay["card_id"], current);
        assert!(replay["seq"].as_i64() > pending["seq"].as_i64());
        let declined = snapshot(store, true);
        answer(rt, &decline);
        assert_eq!(ensure(rt, COPY, 2, false).unwrap(), replay);
        assert_eq!(snapshot(store, true), declined);

        let pending = ensure(rt, COPY, 3, false).unwrap();
        assert_eq!(pending["state"], "pending");
        let successor = pending["card_id"].as_str().unwrap();
        assert_ne!(successor, current);
        assert_eq!(open_updates(store), [(successor.into(), decline.version)]);
        let approve = filed(rt, successor, InstallChoice::Approved);
        answer(rt, &approve);
        assert_eq!(
            rt.flow(&approve.subject).unwrap().unwrap().approved_version,
            Some(approve.version)
        );
        assert!(open_updates(store).is_empty());
        let approved = snapshot(store, true);
        answer(rt, &approve);
        assert_eq!(snapshot(store, true), approved);
    }
}
