use basal_host::consent::{
    CarriedApproval, InstallAnswer, InstallChoice, InstallKind, PreparedStatement,
};
use basal_host::transport::WireError;
use serde_json::json;

use crate::cards::{CardRecord, CardState, Filing, FilingAttempt};
use crate::runtime_authorization_regressions::TestRuntime;
use crate::{Clock, InstallRequest, Runtime, agent_move};

const FLOW: &str = "weekly-report";
const AGENT: &str = "agent_0123456789abcdef";
const PROVIDER: &str = "cingulate";
const NOW: i64 = 1_800_000_000_000;
const DAY: i64 = 24 * 60 * 60 * 1000;
const CUT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn runtime() -> TestRuntime {
    let mut f = TestRuntime::new();
    f.catalog.add_agent(AGENT);
    std::sync::Arc::make_mut(&mut f.rt.config).clock = Clock::manual(NOW);
    f
}

fn install(rt: &Runtime, version: u32, key: bool) {
    let mut manifest = json!({"id":FLOW,"version":version,"purpose":"Report the week.",
        "explanation":"Reads the numbers of the week and reports them.",
        "trigger":{"schedule":{"interval":"1h"}}});
    if version > 1 {
        manifest["changes"] = json!("Reads more numbers.");
    }
    if key {
        manifest["secrets"] = json!([{"name":"key","methods":["GET"],
            "target":{"scheme":"https","host":"x.test","path":"/"}}]);
    }
    rt.install(&InstallRequest {
        script: "return 1;".into(),
        manifest: manifest.to_string(),
        author: AGENT.into(),
        loop_override: false,
    })
    .unwrap();
}

/// Stores the request for Approvals, with the vault's statement if the
/// automation uses a key.
fn prepare(rt: &Runtime, attempt: &FilingAttempt, key: bool) {
    let statement = PreparedStatement {
        request_id: format!("request-{}", attempt.attempt),
        carried: CarriedApproval::Statement {
            statement_b64url: "c3RhdGVtZW50".into(),
        },
        expires_at_ms: rt.config().clock.now_ms() + DAY,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: None,
    };
    let statements = if key { vec![statement] } else { Vec::new() };
    let request = json!({"dedup_key":dedup_key(attempt.card.version, attempt.attempt),
        "binding":{"attempt":attempt.attempt}});
    assert!(
        rt.store_install_request(attempt, &request, &statements)
            .unwrap()
    );
}

fn dedup_key(version: u32, attempt: u32) -> String {
    format!("{FLOW}:v{version}:a{attempt}")
}

fn send(rt: &Runtime, attempt: &FilingAttempt, result: Result<&str, WireError>) {
    assert!(rt.mark_install_sending(attempt).unwrap().is_some());
    rt.finish_install_send(attempt, &result.map(str::to_owned))
        .unwrap();
}

/// What `flow.install` does up to the vault's answer.
fn begin(rt: &Runtime, version: u32) -> FilingAttempt {
    let fields = json!({"wire_author":{"scope":"head"}});
    match rt
        .begin_install_filing(
            InstallKind::Flow,
            FLOW,
            version,
            PROVIDER,
            &fields,
            crate::cards::FilingOrigin::Basal,
        )
        .unwrap()
    {
        Filing::Send(attempt) => attempt,
        other => panic!("{other:?}"),
    }
}

/// An automation of an agent whose card is with Approvals.
fn filed(rt: &Runtime, version: u32, key: bool) -> CardRecord {
    install(rt, version, key);
    let attempt = begin(rt, version);
    prepare(rt, &attempt, key);
    send(rt, &attempt, Ok(&format!("card-{version}")));
    card(rt, version)
}

fn card(rt: &Runtime, version: u32) -> CardRecord {
    rt.cards(FLOW)
        .unwrap()
        .into_iter()
        .find(|card| card.version == version)
        .unwrap()
}

fn answer(rt: &Runtime, card: &CardRecord, choice: InstallChoice) -> InstallAnswer {
    let attempt = u32::try_from(card.attempt.unwrap()).unwrap();
    let answer = InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: format!("card-{}", card.version),
        dedup_key: Some(dedup_key(card.version, attempt)),
        subject: FLOW.into(),
        version: card.version,
        code_hash: crate::ids::hex(&card.code_hash),
        binding: json!({"attempt":attempt}),
        attempt,
        choice,
        presence_verified: true,
    };
    deliver(rt, &answer);
    answer
}

fn deliver(rt: &Runtime, answer: &InstallAnswer) {
    assert!(
        rt.answer_install_on(&basal_host::DecisionPath::Consent(PROVIDER.into()), answer)
            .unwrap()
    );
}

/// The attempts that the filing worker would take up.
fn to_file(rt: &Runtime) -> Vec<String> {
    rt.flow_card_renewals_to_file()
        .unwrap()
        .into_iter()
        .map(|(flow, version, _)| {
            let attempt = card(rt, version).attempt.unwrap();
            format!("{flow}:v{version}:a{attempt}")
        })
        .collect()
}

fn reserved(rt: &Runtime, version: u32) -> FilingAttempt {
    match rt.install_filing(InstallKind::Flow, FLOW, version).unwrap() {
        Filing::Send(attempt) => attempt,
        other => panic!("{other:?}"),
    }
}

/// The install ids that the vault is told to revoke, oldest first.
fn revoked(rt: &Runtime) -> Vec<String> {
    rt.store()
        .read(|c| {
            Ok(c.prepare(
                "SELECT json_extract(body,'$.request.flow_install_id') FROM outbox
                 WHERE kind='secret.revoke_flow_grants' ORDER BY seq",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
        })
        .unwrap()
}

/// What an earlier build wrote when a card expired.
fn expired_in_an_earlier_build(rt: &Runtime, card: &CardRecord) {
    let now = rt.config().clock.now_ms();
    rt.store()
        .write(|tx| crate::cards::finish_attempt(tx, InstallKind::Flow, card, "expired", None, now))
        .unwrap();
}

fn hold(rt: &Runtime) {
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at) VALUES (?1,'archived',?2,'archive',?3)",
                rusqlite::params![AGENT, CUT, NOW],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_restored_pin_with_an_expired_card_is_not_renewed() {
    let f = runtime();
    let rt = &f.rt;
    let old = filed(rt, 1, true);
    rt.config().clock.advance(DAY);
    expired_in_an_earlier_build(rt, &old);
    rt.store()
        .write(|tx| {
            tx.execute(
                "INSERT INTO restored_customs (flow_id,version,code_hash,revision,origin)
                 SELECT flow_id,version,code_hash,2,'another_computer' FROM installs WHERE flow_id=?1",
                [FLOW],
            )?;
            Ok(())
        })
        .unwrap();
    rt.store()
        .write(|tx| crate::flow_card_renewal::ask_again(tx, None, rt.config().clock.now_ms()))
        .unwrap();
    let expired = card(rt, 1);
    assert_eq!(
        (expired.state, expired.install_id),
        (CardState::Expired, old.install_id)
    );
    assert!(to_file(rt).is_empty());
}

#[test]
fn an_expired_card_with_keys_is_followed_by_a_new_attempt() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };

    let f = runtime();
    let rt = &f.rt;
    let old = filed(rt, 1, true);
    reset_marks(rt, &[AGENT]);
    rt.config().clock.advance(DAY);
    let expired = answer(rt, &old, InstallChoice::Expired);

    let new = card(rt, 1);
    assert_eq!((new.state, new.attempt), (CardState::Pending, Some(2)));
    assert_ne!(new.install_id, old.install_id);
    assert_eq!(new.card, old.card, "the texts of the install stay");
    assert_eq!(rt.install_status(FLOW, None).unwrap()["state"], "pending");
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);
    assert_eq!(revoked(rt), [old.install_id.unwrap()]);

    // Approvals sends an answer again until it is acknowledged.
    deliver(rt, &expired);
    assert_eq!(card(rt, 1), new);

    let attempt = rt
        .claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
        .unwrap()
        .unwrap();
    assert!(to_file(rt).is_empty(), "the vault is being asked");
    prepare(rt, &attempt, true);
    send(rt, &attempt, Ok("card-1"));
    assert!(to_file(rt).is_empty());
    assert_mark(rt, AGENT, State::Unused);
    answer(rt, &card(rt, 1), InstallChoice::Approved);
    assert_eq!(rt.install_status(FLOW, None).unwrap()["state"], "active");
    assert_mark(rt, AGENT, State::Used);
}

#[test]
fn restored_use_marks_only_a_new_explicit_filing_for_unchanged_bytes() {
    use crate::agent_move::restored_use::{
        State,
        tests::{assert_mark, reset_marks},
    };
    use crate::cards::FilingOrigin;

    let f = runtime();
    let rt = &f.rt;
    install(rt, 1, false);
    reset_marks(rt, &[AGENT]);
    let begin = || {
        rt.begin_install_filing(
            InstallKind::Flow,
            FLOW,
            1,
            PROVIDER,
            &json!({}),
            FilingOrigin::LocalRequest { author: AGENT },
        )
        .unwrap()
    };
    let Filing::Send(first) = begin() else {
        panic!("expected a new install attempt")
    };
    assert_mark(rt, AGENT, State::Used);
    prepare(rt, &first, false);
    send(rt, &first, Ok("first"));
    reset_marks(rt, &[AGENT]);
    let Filing::Filed(repeat) = begin() else {
        panic!("expected the existing attempt")
    };
    assert_eq!(repeat.attempt, first.attempt);
    assert_eq!(repeat.install_id, first.install_id);
    assert_mark(rt, AGENT, State::Unused);
}

#[test]
fn a_card_without_keys_or_with_a_decision_gets_no_successor() {
    for (key, choice, state) in [
        (false, InstallChoice::Expired, CardState::Expired),
        (true, InstallChoice::Declined, CardState::Declined),
    ] {
        let f = runtime();
        let rt = &f.rt;
        let old = filed(rt, 1, key);
        answer(rt, &old, choice);
        rt.recover_unprepared_install_attempts().unwrap();
        assert_eq!(card(rt, 1).state, state);
        assert_eq!(card(rt, 1).attempt, Some(1));
    }
}

#[test]
fn a_version_that_is_not_wanted_any_more_gets_no_new_card() {
    type Change = fn(&Runtime);
    let changes: [(&str, Change); 3] = [
        ("newer version", |rt| install(rt, 2, true)),
        ("uninstalled", |rt| {
            rt.uninstall_flow(FLOW).unwrap();
        }),
        ("retired", |rt| {
            rt.observe_agent_identity(AGENT, basal_host::identity_watch::AgentIdentity::Retired)
                .unwrap();
        }),
    ];
    for (what, change) in changes {
        // The change can come before the card expires, or after the next
        // attempt is reserved but before its card went out.
        for reserved_first in [false, true] {
            let f = runtime();
            let rt = &f.rt;
            let old = filed(rt, 1, true);
            rt.config().clock.advance(1);
            if reserved_first {
                answer(rt, &old, InstallChoice::Expired);
                assert_eq!(to_file(rt).len(), 1, "{what}");
                rt.config().clock.advance(1);
                change(rt);
                assert!(to_file(rt).is_empty(), "{what}");
                rt.replace_expired_flow_attempts(|_| true).unwrap();
                assert_eq!(card(rt, 1).state, CardState::Withdrawn, "{what}");
            } else {
                change(rt);
                rt.replace_expired_flow_attempts(|_| true).unwrap();
                answer(rt, &old, InstallChoice::Expired);
                assert_eq!(card(rt, 1).attempt, Some(1), "{what}");
            }
            let ended = card(rt, 1);
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(card(rt, 1), ended, "{what}");
            assert!(to_file(rt).is_empty(), "{what}");
        }
    }
}

#[test]
fn a_version_installed_after_the_automation_was_removed_is_asked_for_again() {
    let f = runtime();
    let rt = &f.rt;
    filed(rt, 1, true);
    rt.config().clock.advance(1);
    rt.uninstall_flow(FLOW).unwrap();
    rt.config().clock.advance(1);
    let new = filed(rt, 2, true);
    answer(rt, &new, InstallChoice::Expired);
    assert_eq!(to_file(rt), [dedup_key(2, 2)]);
}

#[test]
fn the_start_asks_again_once_for_a_card_that_expired_in_an_earlier_build() {
    for (days, renewed) in [(6, true), (8, false)] {
        let f = runtime();
        let rt = &f.rt;
        let old = filed(rt, 1, true);
        expired_in_an_earlier_build(rt, &old);
        rt.config().clock.advance(days * DAY);
        for _ in 0..2 {
            rt.recover_unprepared_install_attempts().unwrap();
            assert_eq!(card(rt, 1).attempt, Some(if renewed { 2 } else { 1 }));
            assert_eq!(to_file(rt).len(), usize::from(renewed));
        }
    }
}

#[test]
fn an_archived_agent_gets_its_new_card_when_it_comes_back() {
    let f = runtime();
    let rt = &f.rt;
    let old = filed(rt, 1, true);
    expired_in_an_earlier_build(rt, &old);
    hold(rt);
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(card(rt, 1).state, CardState::Expired);

    // The time that the agent was archived doesn't count.
    rt.config().clock.advance(30 * DAY);
    let now = rt.config().clock.now_ms();
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(card(rt, 1).state, CardState::Expired);
    rt.store()
        .write(|tx| agent_move::reopen(tx, AGENT, CUT, now))
        .unwrap();
    assert_eq!(card(rt, 1).state, CardState::Pending);
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);
}

#[test]
fn a_stop_while_a_new_card_is_being_filed_leaves_one_attempt_to_go_on_with() {
    let f = runtime();
    let rt = &f.rt;
    let old = filed(rt, 1, true);
    answer(rt, &old, InstallChoice::Expired);

    // Before the vault was asked: the same attempt goes on.
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);

    // While the vault was asked: what it prepared is revoked.
    let asked = rt
        .claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
        .unwrap()
        .unwrap();
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 3)]);
    assert!(revoked(rt).contains(&asked.install_id));

    // After the request was stored, and while it was being sent: the same
    // request goes out, so that Approvals can't show two cards.
    let attempt = rt
        .claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
        .unwrap()
        .unwrap();
    prepare(rt, &attempt, true);
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 3)]);
    let sent = rt.mark_install_sending(&attempt).unwrap().unwrap();
    rt.recover_unprepared_install_attempts().unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 3)]);
    assert_eq!(rt.mark_install_sending(&attempt).unwrap(), Some(sent));
}

#[test]
fn a_new_card_waits_for_the_vault_and_approvals() {
    let f = runtime();
    let rt = &f.rt;
    let old = filed(rt, 1, true);
    answer(rt, &old, InstallChoice::Expired);
    let claim = || {
        rt.claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
            .unwrap()
            .unwrap()
    };

    // The vault was not reached, so the same attempt can ask again.
    rt.retry_flow_card_renewal(&claim(), false).unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);
    // Nobody knows what the vault did.
    let unclear = claim();
    rt.retry_flow_card_renewal(&unclear, true).unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 3)]);
    assert!(revoked(rt).contains(&unclear.install_id));

    // Approvals was not reached: the stored request goes out later.
    let attempt = claim();
    prepare(rt, &attempt, true);
    send(
        rt,
        &attempt,
        Err(WireError::NeverSent("not running".into())),
    );
    assert_eq!(to_file(rt), [dedup_key(1, 3)]);
    assert!(reserved(rt, 1).request.is_some());
}

#[test]
fn a_key_that_is_gone_ends_the_attempts() {
    let f = runtime();
    let rt = &f.rt;
    let old = filed(rt, 1, true);
    answer(rt, &old, InstallChoice::Expired);
    let attempt = rt
        .claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
        .unwrap()
        .unwrap();
    rt.end_flow_card_renewal(&attempt, "not_found").unwrap();
    rt.recover_unprepared_install_attempts().unwrap();
    rt.replace_expired_flow_attempts(|_| true).unwrap();
    assert_eq!(card(rt, 1).state, CardState::Refused);
    assert!(to_file(rt).is_empty());
    let code: String = rt
        .store()
        .read(|c| Ok(c.query_row("SELECT answer_error FROM install_cards", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(code, "not_found");
}

#[test]
fn an_unconfirmed_card_is_replaced_when_its_statements_end() {
    let f = runtime();
    let rt = &f.rt;
    install(rt, 1, true);
    let attempt = begin(rt, 1);
    prepare(rt, &attempt, true);
    send(rt, &attempt, Err(WireError::TimedOut("no reply".into())));
    assert_eq!(rt.next_unconfirmed_flow_card_end_ms().unwrap(), Some(DAY));
    rt.replace_expired_flow_attempts(|_| true).unwrap();
    assert_eq!(card(rt, 1).attempt, Some(1));

    rt.config().clock.advance(DAY);
    // The person may have answered it in time.
    rt.replace_expired_flow_attempts(|_| false).unwrap();
    assert_eq!(card(rt, 1).attempt, Some(1));
    rt.replace_expired_flow_attempts(|_| true).unwrap();
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);
    assert_eq!(revoked(rt), [attempt.install_id]);
}

#[test]
fn a_card_that_approvals_has_forgotten_is_asked_for_again() {
    let path = basal_host::DecisionPath::Consent(PROVIDER.into());
    for key in [true, false] {
        let f = runtime();
        let rt = &f.rt;
        filed(rt, 1, key);
        // Basal was off for two days, and Approvals keeps an answer for one.
        rt.config().clock.advance(2 * DAY);
        assert!(rt.expire_install_on(&path, "card-1").unwrap());
        let attempt = if key { 2 } else { 1 };
        assert_eq!(card(rt, 1).attempt, Some(attempt));
        assert_eq!(card(rt, 1).state, CardState::Pending);
        assert_eq!(to_file(rt).len(), usize::from(key));
    }

    // An earlier build only noted that it couldn't read the answer.
    let f = runtime();
    let rt = &f.rt;
    filed(rt, 1, true);
    rt.config().clock.advance(2 * DAY);
    let now = rt.config().clock.now_ms();
    rt.store()
        .write(|tx| {
            tx.execute(
                "UPDATE install_cards SET answer_error='retained_answer_has_no_binding',answer_error_at=?1",
                [now],
            )?;
            Ok(())
        })
        .unwrap();
    for _ in 0..2 {
        rt.recover_unprepared_install_attempts().unwrap();
        assert_eq!(to_file(rt), [dedup_key(1, 2)]);
    }
}

/// A computer to which the automation has just moved. The person approved
/// version 1 on the other computer. With `newer`, the Fonso had also installed a
/// version 2 there that nobody approved.
fn moved_here(key: bool, newer: bool) -> (TestRuntime, agent_move::Staged) {
    let source = runtime();
    install(&source.rt, 1, key);
    let hash = source
        .rt
        .store()
        .read(|conn| {
            Ok(conn.query_row("SELECT code_hash FROM installs", [], |r| {
                r.get::<_, Vec<u8>>(0)
            })?)
        })
        .unwrap();
    source
        .rt
        .approve(FLOW, 1, &hash.try_into().unwrap(), "source-card")
        .unwrap();
    if newer {
        install(&source.rt, 2, key);
    }
    let bytes = source
        .rt
        .store()
        .write(|tx| {
            agent_move::freeze(tx, AGENT, CUT, NOW)?.unwrap();
            Ok(agent_move::encode(tx, AGENT, CUT)?.unwrap())
        })
        .unwrap();
    let staged = agent_move::stream::decode(&bytes).unwrap();
    let destination = runtime();
    arrive(&destination.rt, CUT, &staged);
    (destination, staged)
}

/// The Fonso arrives with `staged`, and the engine finds that nothing of it is
/// approved here.
fn arrive(rt: &Runtime, cut: &str, staged: &agent_move::Staged) {
    rt.store()
        .write(|tx| {
            agent_move::activate(tx, AGENT, cut, staged, NOW)?.unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(rt.check_due_moved_flows().unwrap().waiting, [FLOW]);
}

fn moved(rt: &Runtime) -> agent_move::waiting::Waiting {
    rt.waiting_after_move().unwrap().remove(0)
}

/// Asks for version 1, as the worker for moved flows does.
fn ask(rt: &Runtime, key: bool) -> FilingAttempt {
    assert!(rt.begin_look(&moved(rt)).unwrap());
    let attempt = begin(rt, 1);
    prepare(rt, &attempt, key);
    attempt
}

fn withdrawals(rt: &Runtime) -> Vec<String> {
    rt.store()
        .read(|c| {
            Ok(
                c.prepare("SELECT elicitation_id FROM decision_withdrawals ORDER BY 1")?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
            )
        })
        .unwrap()
}

/// The first card after a move is filed by the worker for moved flows, the next
/// one by the worker for expired cards. Only one of them asks at any time.
#[test]
fn the_expired_card_of_a_moved_version_is_asked_for_by_one_worker_only() {
    use crate::agent_move::waiting::{self, Due};

    for (key, newer, code, next) in [
        (true, false, waiting::NOT_READY, vec![dedup_key(1, 2)]),
        // The move brings along every version, also one that was declined.
        (true, true, waiting::NOT_READY, vec![dedup_key(1, 2)]),
        (false, false, waiting::CARD_ENDED, Vec::new()),
    ] {
        let (destination, _) = moved_here(key, newer);
        let rt = &destination.rt;
        assert_eq!(moved(rt).due, Due::Now);
        send(rt, &ask(rt, key), Ok("card-1"));
        assert_eq!(moved(rt).reason.code, waiting::WAITS_FOR_CARD);

        answer(rt, &card(rt, 1), InstallChoice::Expired);
        rt.check_due_moved_flows().unwrap();
        assert_eq!(
            (moved(rt).reason.code.as_str(), moved(rt).due),
            (code, Due::Never),
            "{key} {newer}"
        );
        assert_eq!(to_file(rt), next, "{key} {newer}");
    }
}

/// Nothing else wakes the worker for moved flows once it has no more to try.
#[test]
fn a_moved_version_is_looked_at_again_when_the_card_it_waited_for_ends() {
    use crate::agent_move::waiting::{self, Due};

    // The key is gone, so no card can follow the one that expired.
    let (destination, _) = moved_here(true, false);
    let rt = &destination.rt;
    send(rt, &ask(rt, true), Ok("card-1"));
    answer(rt, &card(rt, 1), InstallChoice::Expired);
    rt.check_due_moved_flows().unwrap();
    let attempt = rt
        .claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
        .unwrap()
        .unwrap();
    assert_eq!(moved(rt).due, Due::Never);
    rt.end_flow_card_renewal(&attempt, "not_found").unwrap();
    assert_eq!(rt.check_due_moved_flows().unwrap().waiting, [FLOW]);
    assert_eq!(moved(rt).due, Due::Now);

    // The person declines the newer version that was to replace this one.
    let (destination, _) = moved_here(false, false);
    let rt = &destination.rt;
    assert!(rt.begin_look(&moved(rt)).unwrap());
    let newer = filed(rt, 2, false);
    assert_eq!(moved(rt).reason.code, waiting::WAITS_FOR_CARD);
    answer(rt, &newer, InstallChoice::Declined);
    assert_eq!(rt.check_due_moved_flows().unwrap().waiting, [FLOW]);
    assert_eq!((moved(rt).version, moved(rt).due), (1, Due::Now));

    // A card that never got to the person says nothing new. If it led to another
    // look, the look would file the next one at once, for as long as Approvals is
    // off.
    let not_sent = WireError::NeverSent("not running".into());
    send(rt, &ask(rt, false), Err(not_sent));
    assert_eq!(card(rt, 1).state, CardState::Withdrawn);
    assert!(rt.check_due_moved_flows().unwrap().waiting.is_empty());
    assert_eq!(moved(rt).due, Due::Later);
    assert_eq!(
        moved(rt).reason.code,
        waiting::NOT_READY,
        "somebody has looked at it"
    );
}

#[test]
fn a_card_that_approvals_kept_through_a_move_away_and_back_is_not_withdrawn() {
    const BACK: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let (destination, staged) = moved_here(false, false);
    let rt = &destination.rt;
    send(rt, &ask(rt, false), Ok("card-1"));
    rt.release_agent(AGENT, BACK, "away", |_, _| Ok(()))
        .unwrap();
    // Approvals is off, so the withdrawal waits.
    assert_eq!(withdrawals(rt), ["card-1"]);

    arrive(rt, "cccccccccccccccccccccccccccccccc", &staged);
    let again = ask(rt, false);
    assert_eq!(again.attempt, 1, "the count begins anew");
    // Approvals finds the open card with the same content.
    send(rt, &again, Ok("card-1"));
    assert!(withdrawals(rt).is_empty());
    assert_eq!(moved(rt).reason.code, agent_move::waiting::WAITS_FOR_CARD);
}

#[test]
fn an_archive_withdraws_the_card_of_a_moved_version_and_the_return_asks_again() {
    use crate::agent_move::waiting::Due;

    for key in [false, true] {
        let (destination, _) = moved_here(key, false);
        let rt = &destination.rt;
        send(rt, &ask(rt, key), Ok("card-1"));
        rt.archive_agent(AGENT, CUT, "archive", |_, _| Ok(()))
            .unwrap();
        assert_eq!(withdrawals(rt), ["card-1"]);
        assert_eq!(card(rt, 1).state, CardState::Withdrawn);
        rt.check_due_moved_flows().unwrap();
        assert_eq!(moved(rt).due, Due::Never, "its agent isn't here");

        rt.store()
            .write(|tx| agent_move::reopen(tx, AGENT, CUT, NOW))
            .unwrap();
        // The end of every hold does this.
        rt.recheck_moved_flows(None, None).unwrap();
        assert_eq!(rt.check_due_moved_flows().unwrap().waiting, [FLOW]);
        assert_eq!(moved(rt).due, Due::Now);
        assert!(
            to_file(rt).is_empty(),
            "the worker for expired cards leaves it alone"
        );
        let again = ask(rt, key);
        assert_eq!(again.attempt, 2);
        send(rt, &again, Ok("card-2"));
        assert_eq!(card(rt, 1).state, CardState::Pending);
    }
}

fn freeze(rt: &Runtime) -> Result<(), agent_move::Busy> {
    rt.store()
        .write(|tx| agent_move::freeze(tx, AGENT, CUT, NOW))
        .unwrap()
}

/// The move is given up.
fn lift(rt: &Runtime) {
    let now = rt.config().clock.now_ms();
    rt.store()
        .write(|tx| agent_move::lift(tx, AGENT, CUT, now))
        .unwrap();
}

fn claim(rt: &Runtime) -> FilingAttempt {
    rt.claim_flow_card_renewal(&reserved(rt, 1), PROVIDER)
        .unwrap()
        .unwrap()
}

/// Vault and Approvals can be away for days. Until a new card reaches Approvals,
/// the person has nothing to answer that would let the Fonso leave.
#[test]
fn a_move_waits_only_for_a_card_that_the_person_can_answer() {
    let f = runtime();
    let rt = &f.rt;
    // An open card also keeps a Fonso from moving to this computer.
    let local = || rt.store().read(|c| agent_move::local(c, AGENT)).unwrap();
    let old = filed(rt, 1, true);
    let busy = freeze(rt).unwrap_err();
    assert_eq!(busy.code, "approval_open");
    for words in [
        "flow weekly-report version 1 waits",
        "Answer the card under Approvals, or uninstall the automation",
    ] {
        assert!(busy.reason.contains(words), "{}", busy.reason);
    }
    assert_eq!(local(), agent_move::Local::Advanced);
    answer(rt, &old, InstallChoice::Expired);

    // The vault is locked.
    rt.retry_flow_card_renewal(&claim(rt), false).unwrap();
    assert_eq!(local(), agent_move::Local::Unused);
    freeze(rt).unwrap();
    assert!(to_file(rt).is_empty());
    lift(rt);
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);

    // Approvals is off.
    let attempt = claim(rt);
    prepare(rt, &attempt, true);
    send(rt, &attempt, Err(WireError::NeverSent("off".into())));
    freeze(rt).unwrap();
    assert!(to_file(rt).is_empty());
    assert_eq!(rt.mark_install_sending(&attempt).unwrap(), None);
    lift(rt);
    assert_eq!(to_file(rt), [dedup_key(1, 2)]);

    // The card is under way, and then nobody knows whether it arrived.
    assert!(rt.mark_install_sending(&attempt).unwrap().is_some());
    assert_eq!(freeze(rt).unwrap_err().code, "approval_open");
    rt.finish_install_send(&attempt, &Err(WireError::TimedOut("no reply".into())))
        .unwrap();
    assert_eq!(freeze(rt).unwrap_err().code, "approval_open");
}

#[test]
fn a_new_card_goes_on_after_a_move_that_began_while_the_vault_was_asked() {
    type Outcome = fn(&Runtime, &FilingAttempt);
    let outcomes: [(&str, Outcome); 4] = [
        ("vault locked", |rt, attempt| {
            rt.retry_flow_card_renewal(attempt, false).unwrap();
        }),
        ("no clear answer", |rt, attempt| {
            rt.retry_flow_card_renewal(attempt, true).unwrap();
        }),
        ("key gone", |rt, attempt| {
            rt.end_flow_card_renewal(attempt, "not_found").unwrap();
        }),
        ("prepared", |rt, attempt| {
            let request = json!({"dedup_key":"late","binding":{}});
            assert!(!rt.store_install_request(attempt, &request, &[]).unwrap());
            rt.abandon_prepared_secret_install(FLOW, 1, &attempt.install_id)
                .unwrap();
        }),
    ];
    for (what, outcome) in outcomes {
        let f = runtime();
        let rt = &f.rt;
        let old = filed(rt, 1, true);
        answer(rt, &old, InstallChoice::Expired);
        let asked = claim(rt);
        freeze(rt).unwrap();
        outcome(rt, &asked);
        assert!(revoked(rt).contains(&asked.install_id), "{what}");
        assert!(to_file(rt).is_empty(), "{what}");
        lift(rt);
        assert_eq!(to_file(rt), [dedup_key(1, 3)], "{what}");
        claim(rt);
    }
}

/// Approvals refuses, for example, while it has too many open cards. Nobody else
/// would ask for the version again.
#[test]
fn a_refusal_of_approvals_does_not_end_the_attempts() {
    let f = runtime();
    let rt = &f.rt;
    let refusal = || WireError::Refused {
        code: "elicitation_too_many_open".into(),
        message: "try again later".into(),
    };
    let old = filed(rt, 1, true);
    answer(rt, &old, InstallChoice::Expired);
    let attempt = claim(rt);
    prepare(rt, &attempt, true);
    send(rt, &attempt, Err(refusal()));
    assert_eq!(to_file(rt), [dedup_key(1, 3)]);
    assert!(revoked(rt).contains(&attempt.install_id));

    // Whoever installs is told, and asks again.
    let f = runtime();
    let rt = &f.rt;
    install(rt, 1, true);
    let attempt = begin(rt, 1);
    prepare(rt, &attempt, true);
    send(rt, &attempt, Err(refusal()));
    assert_eq!(card(rt, 1).state, CardState::Refused);
    assert!(to_file(rt).is_empty());
}
