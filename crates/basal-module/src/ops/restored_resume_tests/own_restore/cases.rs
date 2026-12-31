use basal_core::{ActivationEnd, RunState, test_support::ScriptedWorker};
use basal_proto::{ActivationResult, JsonText, WorkerMessage};

use super::*;

fn run_once_at_due(f: &Fixture) {
    let rt = &f.module.rt;
    let now = f.config.clock.now_ms();
    let scheduler = rt.scheduler().unwrap();
    let due = scheduler
        .schedule(FLOW)
        .unwrap()
        .unwrap()
        .next_due
        .unwrap()
        .as_millisecond();
    assert!(due > now);
    f.config.clock.set(due - 1);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    f.config.clock.set(due);
    let tick = scheduler.tick().unwrap();
    let [id] = tick.new_runs()[..] else {
        panic!("expected one scheduled run: {tick:?}")
    };
    let run = rt.run(id).unwrap();
    assert_eq!(run.flow_id, FLOW);
    assert_eq!(run.script, f.saved["script"]);
    assert_eq!(run.manifest, f.saved["manifest"]);
    // The test peer stands in for the flow's registered execution route.
    rt.set_test_flow_head_ready(FLOW, 1, true);
    let mut worker = ScriptedWorker::new(vec![WorkerMessage::Finished {
        activation_id: 0,
        result: ActivationResult::Completed {
            value: JsonText::new("42").unwrap(),
        },
    }]);
    assert_eq!(
        rt.activate(id, &mut worker).unwrap(),
        ActivationEnd::Succeeded { value: "42".into() }
    );
    assert_eq!(rt.run(id).unwrap().state, RunState::Succeeded);
    assert!(scheduler.tick().unwrap().new_runs().is_empty());
    assert_eq!(rt.runs_for_flow(FLOW).unwrap().len(), 1);
}

#[tokio::test]
async fn switch_back_on_runs_keyless_and_confirmed_flows_without_cards() {
    for keyed in [false, true] {
        let f = Fixture::new(keyed)
            .stage(peer::RUN, true)
            .release(peer::RUN, Some((SWITCH, 1)))
            .await;
        assert!(f.enabled());
        assert_eq!(f.wait_origin(), None);
        assert_eq!(f.current_install_id(), f.copied_id);
        // The submit reuses the vault answer from the review it confirms.
        assert_eq!(
            f.vault.status_reads.lock().unwrap().len(),
            usize::from(keyed)
        );
        run_once_at_due(&f);
        assert!(f.provider.sends.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn unproven_keys_stay_paused_until_a_new_card_and_matching_grant() {
    for status in [
        Reply::Ended,
        Reply::Pending,
        Reply::Foreign,
        Reply::Unanswered,
    ] {
        let donor = Fixture::new(true);
        let copied_state = if status == Reply::Unanswered {
            donor.vault.status_unanswered.store(true, Ordering::SeqCst);
            Reply::Granted
        } else {
            donor.vault.set(&donor.copied, status);
            status
        };
        let f = donor
            .stage(peer::RUN, true)
            .release(peer::RUN, Some((SWITCH, 0)))
            .await;
        assert_eq!(
            f.wait_origin().as_deref(),
            Some("own_computer"),
            "{status:?}"
        );
        assert!(!f.enabled());
        assert!(
            f.module
                .rt
                .scheduler()
                .unwrap()
                .tick()
                .unwrap()
                .new_runs()
                .is_empty()
        );
        // A timeout supplies no answer for the submit to reuse.
        let reads = if status == Reply::Unanswered { 2 } else { 1 };
        let mut expected = vec![f.copied_id.as_str(); reads];
        assert_eq!(*f.vault.status_reads.lock().unwrap(), expected);
        let refused = f
            .module
            .handle(&agent(), "flow.install", f.saved.clone())
            .unwrap_err();
        assert_eq!(refused.code, "not_permitted");
        assert_eq!(
            refused.message,
            "This automation was brought back from a backup. Ask the person to press Resume under Automations."
        );

        f.refresh_home();
        let card = f.press_resume("new-card", OWN_REASON);
        // In the unanswered case the copied grant was live throughout.
        f.vault.status_unanswered.store(false, Ordering::SeqCst);
        let _ = apply_answer(
            &f.module.rt,
            &f.copied,
            COPIED_CARD,
            InstallChoice::Approved,
        );
        assert!(!f.enabled());
        assert_eq!(f.current_install_id(), install_id(&card));
        f.vault.set(&card, Reply::Granted);
        answer(&f.module.rt, &card, "new-card", InstallChoice::Approved);
        assert!(!f.enabled());
        assert_eq!(
            enable(&f.module, &Caller::OperatorApp).unwrap_err().code,
            "waiting_for_key"
        );
        assert_eq!(f.provider.sends.lock().unwrap().len(), 1);
        f.module.rt.poll_flow_install_keys().unwrap();
        assert!(f.enabled());
        assert_eq!(f.wait_origin(), None);
        assert_eq!(f.current_install_id(), install_id(&card));
        expected.push(install_id(&card));
        assert_eq!(*f.vault.status_reads.lock().unwrap(), expected);
        f.module.rt.drain_secret_revocations().unwrap();
        assert_eq!(
            f.vault.installs.lock().unwrap()[&f.copied_id].1,
            copied_state
        );
        run_once_at_due(&f);
    }
}

#[tokio::test]
async fn declined_expired_and_ended_attempts_allow_retry_with_fresh_ids() {
    let donor = Fixture::new(true);
    donor.vault.set(&donor.copied, Reply::Ended);
    let f = donor
        .stage(peer::RUN, true)
        .release(peer::RUN, Some((SWITCH, 0)))
        .await;
    f.refresh_home();
    for (receipt, choice, cause) in [
        (
            "declined-card",
            InstallChoice::Declined,
            "approval_declined",
        ),
        ("expired-card", InstallChoice::Expired, "approval_expired"),
        ("ended-card", InstallChoice::Approved, "key_not_granted"),
    ] {
        let card = f.press_resume(receipt, OWN_REASON);
        if choice == InstallChoice::Approved {
            f.vault.set(&card, Reply::Ended);
        }
        answer(&f.module.rt, &card, receipt, choice);
        if choice == InstallChoice::Approved {
            f.module.rt.poll_flow_install_keys().unwrap();
            assert_eq!(details(&f.module)["install_decline_reason"], "keys_ended");
        }
        assert!(!f.enabled());
        assert_eq!(details(&f.module)["causes"][0]["code"], cause);
    }
    f.press_resume("retry-after-ended", OWN_REASON);
    assert!(!f.enabled());
    assert_eq!(f.provider.sends.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn keep_all_off_rechecks_only_unproven_approvals_on_resume() {
    for (status, count) in [(Reply::Granted, 1), (Reply::Pending, 0)] {
        let donor = Fixture::new(true);
        donor.vault.set(&donor.copied, status);
        let f = donor
            .stage(peer::RUN, true)
            .release(peer::RUN, Some((KEEP, count)))
            .await;
        assert!(!f.enabled());
        f.refresh_home();
        if status == Reply::Granted {
            f.ordinary_resume();
        } else {
            assert_eq!(f.wait_origin().as_deref(), Some("own_computer"));
            f.press_resume("kept-off-card", OWN_REASON);
        }
    }
}

#[tokio::test]
async fn confirmed_key_does_not_create_a_wait_when_home_is_unconfirmed() {
    // A persona switch requires a package; the vault check is only for ordinary flows.
    let donor = Fixture::new(true);
    donor.vault.home_confirmed.store(false, Ordering::SeqCst);
    let f = donor
        .stage(peer::RUN, true)
        .release(peer::RUN, Some((SWITCH, 0)))
        .await;
    assert_eq!(f.wait_origin(), None);
    assert!(!f.enabled());
    assert_eq!(
        *f.vault.status_reads.lock().unwrap(),
        [f.copied_id.as_str()]
    );
    assert_eq!(
        enable(&f.module, &Caller::OperatorApp).unwrap_err().code,
        "restore_pending"
    );
    f.vault.home_confirmed.store(true, Ordering::SeqCst);
    f.refresh_home();
    f.ordinary_resume();
}

#[tokio::test]
async fn earlier_operator_pauses_do_not_create_waits_with_or_without_a_review() {
    for keyed in [false, true] {
        for reviewed in [false, true] {
            let donor = Fixture::new(keyed);
            let paused = donor
                .module
                .handle(
                    &Caller::OperatorApp,
                    "flow.disable",
                    json!({"flow_id":FLOW}),
                )
                .unwrap();
            assert_eq!(paused["changed"], true);
            if keyed {
                donor.vault.set(&donor.copied, Reply::Ended);
            }
            if reviewed {
                let control = request("reviewed-control", false);
                let installed = donor
                    .module
                    .rt
                    .install(&InstallRequest {
                        script: control["script"].as_str().unwrap().into(),
                        manifest: control["manifest"].as_str().unwrap().into(),
                        author: AGENT.into(),
                        loop_override: false,
                    })
                    .unwrap();
                donor
                    .module
                    .rt
                    .approve("reviewed-control", 1, &installed.code_hash, "operator")
                    .unwrap();
            }
            let f = donor
                .stage(peer::RUN, true)
                .release(peer::RUN, reviewed.then_some((SWITCH, 1)))
                .await;
            assert!(f.vault.status_reads.lock().unwrap().is_empty());
            f.refresh_home();
            f.ordinary_resume();
        }
    }
}

#[tokio::test]
async fn second_restore_waits_take_or_keep_the_other_computer_reason() {
    const SECOND: &str = "second-restore";
    for own_first in [true, false] {
        let donor = Fixture::new(true);
        donor.vault.set(&donor.copied, Reply::Ended);
        let f = donor
            .stage(peer::RUN, own_first)
            .release(peer::RUN, Some((KEEP, 0)))
            .await;
        assert_eq!(
            f.wait_origin().as_deref(),
            Some(if own_first {
                "own_computer"
            } else {
                "another_computer"
            })
        );
        let f = f.stage(SECOND, !own_first).release(SECOND, None).await;
        assert_eq!(f.wait_origin().as_deref(), Some("another_computer"));
        f.refresh_home();
        f.press_resume("card-after-two-restores", OTHER_REASON);
    }
}
