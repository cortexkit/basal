use std::sync::{Arc, Mutex};

use basal_host::consent::{CarriedApproval, PreparedStatement, VaultGrant};
use basal_host::flow_install_keys::{Identity, Key, Kind, Status};
use basal_host::transport::WireError;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, EventBody, EventDecl, EventOrigin, Host,
    TransportError,
};
use basal_proto::CallKind;

use super::{
    DONOR, DecisionPath, FinishDecision, Fixture, InstallAnswer, InstallChoice, InstallKind,
    MockCatalog, MockHost, NoHooks, Runtime, add_flow, finish, json, open_at, params, paused,
    prepare,
};
use crate::cards::{Filing, FilingAttempt, FilingOrigin};
use crate::events::{Notice, restore};
use crate::restore_at_rest::customs;
use crate::{Clock, Config, InstallRequest};
use serde_json::Value;

#[path = "resume_displacement_tests.rs"]
mod resume_displacement;
#[path = "resume_move_tests.rs"]
mod resume_move;

const FLOW: &str = "paused";
const PIN: u32 = 2;
const PROVIDER: &str = "approvals";
const END: i64 = 100_000;
const RECORD: &str = "fixture-grant-record";
// Unpadded base64url of the synthetic grant record with the ID above.
const RECORD_B64: &str = "eyJpZCI6ImZpeHR1cmUtZ3JhbnQtcmVjb3JkIiwia2luZCI6ImZsZWV0LWdyYW50L3YxIn0";

fn manifest(version: u32, trigger: Value, secrets: Value) -> Value {
    let mut manifest = json!({"id": FLOW, "version": version, "purpose": "Prepare a report.",
        "explanation": "Collects report inputs.", "changes": "Change the report inputs.",
        "trigger": trigger});
    if secrets
        .as_array()
        .is_some_and(|secrets| !secrets.is_empty())
    {
        manifest["secrets"] = secrets;
    }
    manifest
}

fn interval() -> Value {
    json!({"schedule":{"interval":"1h"}})
}

fn key_ref(name: &str) -> Value {
    json!({"name": name, "methods":["GET"], "target":{"scheme":"https","host":"x.test","path":"/"}})
}

fn fixture(name: &str, trigger: Value, secrets: Value, pause: &str) -> Fixture {
    let mut f = Fixture::new(name);
    let manifest = manifest(PIN, trigger, secrets).to_string();
    let script = "return 2;";
    let hash = crate::ids::code_hash(script, &manifest);
    let author = if pause == "agent:agent-a" {
        "agent-a"
    } else {
        "operator"
    };
    f.store().write(|tx| {
        paused(tx)?;
        add_flow(tx, "unrelated", "own", Some("operator:other"), false);
        tx.execute("UPDATE flows SET owner=?1,disabled_by=?2 WHERE flow_id=?3", params![author, pause, FLOW])?;
        tx.execute("UPDATE installs SET manifest=?1,script=?2,code_hash=?3,author=?4 WHERE flow_id=?5 AND version=?6",
            params![manifest, script, hash.as_slice(), author, FLOW, PIN])?;
        tx.execute("UPDATE install_cards SET code_hash=?1,author=?2 WHERE flow_id=?3 AND version=?4",
            params![hash.as_slice(), author, FLOW, PIN])?;
        tx.execute("DELETE FROM installs WHERE flow_id=?1 AND version=3", [FLOW])?;
        Ok(())
    }).unwrap();
    prepare(f.store(), DONOR).unwrap();
    drop(f.take_reopened());
    finish(&open_at(&f, DONOR), DONOR.run_id, FinishDecision::NoReview).unwrap();
    f
}

fn runtime(f: &Fixture, host: Arc<dyn Host>) -> Runtime {
    let catalog = MockCatalog::standard();
    catalog.set_event(
        "source",
        "changed",
        1,
        EventDecl {
            headers: Vec::new(),
            origin: EventOrigin::External,
            body: EventBody::Inline,
        },
    );
    Runtime::new(
        Arc::new(open_at(f, DONOR)),
        host,
        Arc::new(catalog),
        Arc::new(NoHooks),
        None,
        Config {
            clock: Clock::manual(DONOR.read_at_ms),
            ..Config::default()
        },
    )
    .unwrap()
}

fn reserve(rt: &Runtime) -> FilingAttempt {
    let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
    let validated = rt.validate_restored_resume(&target).unwrap();
    let Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Flow,
            FLOW,
            PIN,
            PROVIDER,
            &json!({"wire_author":{"operator":true}}),
            FilingOrigin::RestoredResume(&validated),
        )
        .unwrap()
    else {
        panic!("expected a new Resume");
    };
    attempt
}

fn file(
    rt: &Runtime,
    attempt: &FilingAttempt,
    statements: &[PreparedStatement],
    provider_id: &str,
) -> InstallAnswer {
    let card = &attempt.card;
    let code_hash = crate::ids::hex(&card.code_hash);
    let request = json!({"dedup_key":format!("flow-review:{}", card.version),"require_presence":true,
        "binding":{"flow_id":FLOW,"version":card.version,"attempt":attempt.attempt,"code_hash":code_hash}});
    assert!(
        rt.store_install_request(attempt, &request, statements)
            .unwrap()
    );
    let sent = rt.mark_install_sending(attempt).unwrap().unwrap();
    assert!(
        !rt.finish_install_send(attempt, &Ok(provider_id.into()))
            .unwrap()
    );
    InstallAnswer {
        kind: InstallKind::Flow,
        elicitation_id: provider_id.into(),
        dedup_key: Some(sent["dedup_key"].as_str().unwrap().into()),
        subject: FLOW.into(),
        version: card.version,
        code_hash,
        binding: sent["binding"].clone(),
        attempt: attempt.attempt,
        choice: InstallChoice::Approved,
        presence_verified: true,
    }
}

fn answer(rt: &Runtime, answer: &InstallAnswer) -> bool {
    rt.answer_install_on(&DecisionPath::Consent(PROVIDER.into()), answer)
        .unwrap()
}

fn waiting(rt: &Runtime, expect: Option<&str>) {
    rt.store()
        .read(|c| {
            assert!(c.query_row(
                "SELECT install_id IS ?1 FROM restored_customs WHERE flow_id=?2",
                params![expect, FLOW],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
    let flow = rt.flow(FLOW).unwrap().unwrap();
    assert_eq!(flow.approved_version, None);
    assert!(!flow.enabled);
}

fn floor(rt: &Runtime, flow: &str) -> i64 {
    rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT CAST(value AS INTEGER) FROM meta WHERE key=?1",
                [restore::key(flow)],
                |r| r.get(0),
            )?)
        })
        .unwrap()
}

fn pause(rt: &Runtime) -> (Option<String>, Option<String>, Option<i64>) {
    rt.store()
        .read(|c| {
            Ok(c.query_row(
                "SELECT disabled_by,disabled_reason,disabled_at FROM flows WHERE flow_id=?1",
                [FLOW],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
        .unwrap()
}

#[test]
fn pinned_approval_lifts_each_pause_and_counts_from_the_later_boundary() {
    for (paused_by, now) in [
        ("operator:person", 90_000),
        ("agent:agent-a", 2_000),
        ("operator:restore", 90_000),
    ] {
        let f = fixture("resume-pause", interval(), json!([]), paused_by);
        let rt = runtime(&f, Arc::new(MockHost::new()));
        if paused_by == "agent:agent-a" {
            rt.store()
                .write(|tx| crate::restore_at_rest::home_wait::clear_in_tx(tx, "agent-a"))
                .unwrap();
        }
        let prior_floor = floor(&rt, FLOW);
        let unrelated = floor(&rt, "unrelated");
        rt.config().clock.set(now);
        let attempt = reserve(&rt);
        let approved = file(&rt, &attempt, &[], "resume-approved");
        assert_eq!(pause(&rt).0.as_deref(), Some(paused_by));
        assert!(answer(&rt, &approved));
        assert!(answer(&rt, &approved));
        assert!(rt.flow(FLOW).unwrap().unwrap().enabled);
        assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(PIN));
        assert_eq!(pause(&rt), (None, None, None));
        let boundary = prior_floor.max(now);
        assert_eq!(floor(&rt, FLOW), boundary);
        assert_eq!(floor(&rt, "unrelated"), unrelated);
        let scheduler = rt.scheduler().unwrap();
        let schedule = scheduler.schedule(FLOW).unwrap().unwrap();
        let due = boundary + 3_600_000;
        assert_eq!(schedule.anchor.as_millisecond(), boundary);
        assert_eq!(schedule.next_due.unwrap().as_millisecond(), due);
        assert!(schedule.last_fired_due.is_none());
        rt.config().clock.set(due - 1);
        assert!(scheduler.tick().unwrap().admitted.is_empty());
        rt.config().clock.set(due);
        let tick = scheduler.tick().unwrap();
        assert_eq!(tick.new_runs().len(), 1);
        assert_eq!(tick.admitted[0].due.as_millisecond(), due);
        rt.store().read(|c| {
            let notices = c.prepare("SELECT body FROM flow_version_event_outbox WHERE flow_id=?1")?
                .query_map([FLOW], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(notices.len(), 1);
            let notice: Value = serde_json::from_str(&notices[0]).unwrap();
            assert_eq!(notice["install_id"], attempt.install_id);
            assert_eq!(notice["state"], "active");
            assert_eq!(notice["version"], PIN);
            assert_eq!(notice["at_ms"], now);
            assert!(!c.query_row("SELECT EXISTS(SELECT 1 FROM outbox WHERE kind IN (?1,'secret.revoke_flow_grants'))",
                [crate::owner_cards::KIND], |r| r.get::<_, bool>(0))?);
            Ok(())
        }).unwrap();
    }
}

#[test]
fn late_events_at_or_before_settlement_and_undated_events_are_refused() {
    let f = fixture(
        "resume-event-boundary",
        json!({"events":[{"module":"source","name":"changed","version":1}]}),
        json!([]),
        "operator:person",
    );
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let old = floor(&rt, FLOW);
    let now = old + 15_000;
    rt.config().clock.set(now);
    let approved = file(&rt, &reserve(&rt), &[], "event-resume");
    assert!(answer(&rt, &approved));
    rt.config().clock.set(now + 3_000);
    let report = rt
        .admit_events(
            &[
                ("undated", 0),
                ("before", now - 1),
                ("equal", now),
                ("fresh", now + 1),
            ]
            .map(|(key, published_at_ms)| Notice {
                subject: "ck.account.event.source.changed.v1".into(),
                event_key: key.into(),
                digest: "a".repeat(64),
                headers: Default::default(),
                published_at_ms,
            }),
        )
        .unwrap();
    assert_eq!(report.skipped_before_install, 3);
    assert_eq!(report.admitted, 1);
    assert_eq!(floor(&rt, FLOW), now);
    assert_eq!(floor(&rt, "unrelated"), old);
    rt.store()
        .read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT event_key FROM event_receipts WHERE flow_id=?1",
                    [FLOW],
                    |r| r.get::<_, String>(0)
                )?,
                "fresh"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_reminder_at_or_before_the_settlement_boundary_does_not_fire() {
    let now = 90_000;
    let f = fixture(
        "resume-expired-reminder",
        interval(),
        json!([]),
        "operator:restore",
    );
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let boundary = jiff::Timestamp::from_millisecond(now).unwrap();
    // Custom installs cannot newly declare a literal one-shot reminder. Check
    // the scheduler's boundary for a one-shot without bypassing admission rules.
    for due in [now - 1, now] {
        let at = jiff::Timestamp::from_millisecond(due).unwrap();
        let flow = crate::schedule::ScheduledFlow {
            flow_id: FLOW.into(),
            version: u64::from(PIN),
            spec: serde_json::from_value(json!({"at":at.to_string(),"missed":"once"})).unwrap(),
        };
        rt.store()
            .write(|tx| {
                crate::schedule::table::remove(tx, FLOW)?;
                crate::schedule::table::approve_restored(
                    tx,
                    &flow,
                    boundary,
                    &rt.config().schedule,
                )?;
                Ok(())
            })
            .unwrap();
        let scheduler = rt.scheduler().unwrap();
        assert!(
            scheduler
                .schedule(FLOW)
                .unwrap()
                .unwrap()
                .next_due
                .is_none()
        );
        assert!(scheduler.tick_at(boundary).unwrap().planned.is_empty());
    }
}

#[test]
fn settlement_failure_rolls_back_approval_pause_floor_and_schedule() {
    let f = fixture("resume-rollback", interval(), json!([]), "operator:person");
    let rt = runtime(&f, Arc::new(MockHost::new()));
    let pause_before = pause(&rt);
    let floor_before = floor(&rt, FLOW);
    let schedule_before = rt.scheduler().unwrap().schedule(FLOW).unwrap();
    rt.config().clock.set(floor_before + 1_000);
    let attempt = reserve(&rt);
    let approved = file(&rt, &attempt, &[], "faulted-resume");
    rt.store()
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_test_settlement BEFORE UPDATE OF state ON install_cards
            WHEN NEW.state='approved' BEGIN SELECT RAISE(ABORT, 'settlement fault'); END;",
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        rt.answer_install_on(&DecisionPath::Consent(PROVIDER.into()), &approved)
            .unwrap_err()
            .to_string()
            .contains("settlement fault")
    );
    waiting(&rt, Some(&attempt.install_id));
    assert_eq!(pause(&rt), pause_before);
    assert_eq!(floor(&rt, FLOW), floor_before);
    assert_eq!(
        rt.scheduler().unwrap().schedule(FLOW).unwrap(),
        schedule_before
    );
    assert_eq!(
        rt.cards(FLOW).unwrap()[0].state,
        crate::cards::CardState::Pending
    );
}

#[test]
fn either_card_can_be_approved_first_but_only_the_resume_can_lift_the_pause() {
    for pin_first in [true, false] {
        let f = fixture(
            "resume-approval-order",
            interval(),
            json!([]),
            "operator:person",
        );
        let rt = runtime(&f, Arc::new(MockHost::new()));
        let pin = file(&rt, &reserve(&rt), &[], "pin-card");
        rt.install(&InstallRequest {
            script: "return 3;".into(),
            manifest: manifest(3, interval(), json!([])).to_string(),
            author: "operator".into(),
            loop_override: false,
        })
        .unwrap();
        let Filing::Send(higher) = rt
            .begin_install_filing(
                InstallKind::Flow,
                FLOW,
                3,
                PROVIDER,
                &json!({}),
                FilingOrigin::LocalRequest { author: "operator" },
            )
            .unwrap()
        else {
            panic!("expected a higher card");
        };
        let higher = file(&rt, &higher, &[], "higher-card");
        if pin_first {
            assert!(answer(&rt, &pin));
            assert_eq!(rt.flow(FLOW).unwrap().unwrap().approved_version, Some(PIN));
            assert!(answer(&rt, &higher));
        } else {
            assert!(answer(&rt, &higher));
            assert!(answer(&rt, &pin));
        }
        let flow = rt.flow(FLOW).unwrap().unwrap();
        assert_eq!(flow.approved_version, Some(3));
        assert_eq!(flow.enabled, pin_first);
        assert!(rt.restored_resume_target(FLOW).unwrap().is_none());
        let status = rt.install_status(FLOW, Some(PIN)).unwrap();
        assert_eq!(
            status["state"],
            if pin_first { "active" } else { "pending" }
        );
    }
}

fn tracked(kind: Kind, name: &str) -> PreparedStatement {
    let carried = if kind == Kind::Grant {
        CarriedApproval::Grant {
            grant: VaultGrant {
                record_b64url: RECORD_B64.into(),
                payload_b64url: "fixture-payload".into(),
            },
        }
    } else {
        CarriedApproval::Statement {
            statement_b64url: "fixture-statement".into(),
        }
    };
    PreparedStatement {
        request_id: format!("fixture-{name}"),
        carried,
        expires_at_ms: END,
        requires_entry_card: false,
        requires_fleet_statement_card: false,
        fleet_key: Some(Key {
            kind,
            name: name.into(),
        }),
    }
}

type Poll = dyn FnMut(&Identity) -> Result<Status, WireError> + Send;

struct Vault(Mutex<Box<Poll>>);

impl Vault {
    fn new(poll: impl FnMut(&Identity) -> Result<Status, WireError> + Send + 'static) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Box::new(poll))))
    }
}

impl Host for Vault {
    fn classify(&self, _: &CallKind) -> CallClass {
        panic!("unexpected tool classification")
    }
    fn dispatch(&self, _: &CallRequest) -> Result<Dispatched, TransportError> {
        panic!("unexpected tool call")
    }
    fn now_ms(&self) -> f64 {
        panic!("unexpected host clock")
    }
    fn random(&self) -> f64 {
        panic!("unexpected host entropy")
    }
    fn attach(&self, _: Arc<dyn CompletionSink>) {}
    fn flow_install_key_status(&self, id: &Identity) -> Result<Status, WireError> {
        self.0.lock().unwrap()(id)
    }
}

fn grant(state: &str) -> Value {
    json!({"kind":"grant","name":"key","state":state,"record_id":RECORD})
}

fn fleet(items: Value) -> Status {
    serde_json::from_value(items).unwrap()
}

fn provider_ref(name: &str) -> Value {
    json!({"provider": name, "methods":["GET"], "target":{"scheme":"https","host":"x.test","path":"/"}})
}

#[test]
fn keyed_approval_waits_through_a_vault_outage_until_all_keys_are_confirmed() {
    let f = fixture(
        "resume-keys",
        interval(),
        json!([
            key_ref("key"),
            provider_ref("service"),
            provider_ref("login")
        ]),
        "operator:person",
    );
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observe = calls.clone();
    let rt = runtime(
        &f,
        Vault::new(move |id| {
            let mut calls = observe.lock().unwrap();
            calls.push(id.clone());
            if calls.len() == 1 {
                return Err(WireError::NeverSent("vault offline".into()));
            }
            let last = if calls.len() == 2 {
                "pending"
            } else {
                "granted"
            };
            Ok(fleet(
                json!([grant("granted"), {"kind":"connect","name":"service","state":"granted"},
            {"kind":"credential","name":"login","state":last}]),
            ))
        }),
    );
    let attempt = reserve(&rt);
    let statements = [
        tracked(Kind::Grant, "key"),
        tracked(Kind::Connect, "service"),
        tracked(Kind::Credential, "login"),
    ];
    let approved = file(&rt, &attempt, &statements, "keyed-resume");
    assert!(answer(&rt, &approved));
    assert!(answer(&rt, &approved));
    assert!(calls.lock().unwrap().is_empty());
    waiting(&rt, Some(&attempt.install_id));
    assert_eq!(rt.install_status(FLOW, None).unwrap()["waiting_on"], "keys");
    for now in [DONOR.read_at_ms, DONOR.read_at_ms + 2_000] {
        rt.config().clock.set(now);
        rt.poll_flow_install_keys().unwrap();
        waiting(&rt, Some(&attempt.install_id));
    }
    rt.config().clock.set(DONOR.read_at_ms + 10_000);
    rt.poll_flow_install_keys().unwrap();
    assert!(rt.flow(FLOW).unwrap().unwrap().enabled);
    rt.poll_flow_install_keys().unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    for identity in &*calls {
        assert_eq!(identity.flow_install_id, attempt.install_id);
        assert_eq!(identity.flow_version, PIN);
        assert_eq!(identity.flow_code_hash, approved.code_hash);
    }
}

#[test]
fn another_grant_for_the_same_name_neither_resumes_nor_declines() {
    let f = fixture(
        "resume-record-id",
        interval(),
        json!([key_ref("key"), provider_ref("service")]),
        "operator:person",
    );
    let mut replies = [
        ("granted", json!("older")),
        ("ended", json!("older")),
        ("granted", Value::Null),
        ("granted", json!(RECORD)),
    ]
    .into_iter();
    let rt = runtime(
        &f,
        Vault::new(move |_| {
            let (state, id) = replies.next().unwrap();
            let mut item = grant(state);
            item["record_id"] = id;
            Ok(fleet(json!([
                {"kind":"credential","name":"service","state":"granted"}, item
            ])))
        }),
    );
    let attempt = reserve(&rt);
    let statements = [
        tracked(Kind::Grant, "key"),
        tracked(Kind::Credential, "service"),
    ];
    let approval = file(&rt, &attempt, &statements, "resume-with-key");
    assert!(answer(&rt, &approval));
    for offset in [0, 10_000, 30_000] {
        rt.config().clock.set(DONOR.read_at_ms + offset);
        rt.poll_flow_install_keys().unwrap();
        waiting(&rt, Some(&attempt.install_id));
    }
    rt.config().clock.set(DONOR.read_at_ms + 70_000);
    rt.poll_flow_install_keys().unwrap();
    assert!(rt.flow(FLOW).unwrap().unwrap().enabled);
}

#[test]
fn incomplete_key_tracking_or_proven_unsupported_status_refuses_only_this_attempt() {
    for mode in ["missing", "mixed", "wrong_name", "unsupported"] {
        let f = fixture(
            mode,
            interval(),
            json!([key_ref("key"), provider_ref("service")]),
            "operator:person",
        );
        let rt = runtime(
            &f,
            Vault::new(move |_| {
                assert_eq!(
                    mode, "unsupported",
                    "an untrackable card must not ask the vault"
                );
                Err(WireError::Refused {
                    code: basal_host::flow_install_keys::UNSUPPORTED.into(),
                    message: "unsupported".into(),
                })
            }),
        );
        let attempt = reserve(&rt);
        let original_pause = pause(&rt);
        let mut second = tracked(
            Kind::Connect,
            if mode == "wrong_name" {
                "another"
            } else {
                "service"
            },
        );
        if mode == "mixed" {
            second.fleet_key = None;
        }
        let statements = if mode == "missing" {
            vec![]
        } else {
            vec![tracked(Kind::Grant, "key"), second]
        };
        let target = rt.restored_resume_target(FLOW).unwrap().unwrap();
        let manifest = crate::Manifest::parse_stored(&target.request().manifest).unwrap();
        assert_eq!(
            crate::restore_at_rest::restored_resume_tracks_keys(&manifest, &statements),
            mode == "unsupported"
        );
        let approved = file(&rt, &attempt, &statements, "untrackable-resume");
        assert!(answer(&rt, &approved));
        rt.poll_flow_install_keys().unwrap();
        terminal(&rt, &attempt, &original_pause, "pending");
    }
}

fn terminal(
    rt: &Runtime,
    attempt: &FilingAttempt,
    original_pause: &(Option<String>, Option<String>, Option<i64>),
    state: &str,
) {
    waiting(rt, None);
    assert_eq!(&pause(rt), original_pause);
    assert_eq!(rt.install_status(FLOW, None).unwrap()["state"], state);
    rt.store().read(|c| {
        let ids = c.prepare("SELECT json_extract(body,'$.request.flow_install_id') FROM outbox WHERE kind='secret.revoke_flow_grants'")?
            .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(ids, [attempt.install_id.as_str()]);
        Ok(())
    }).unwrap();
}

#[test]
fn terminal_decisions_leave_the_original_pause_and_never_renew() {
    for (mode, state) in [
        ("declined", "declined"),
        ("expired", "expired"),
        ("provider_refused", "pending"),
        ("presence_missing", "pending"),
        ("key_denied", "declined"),
        ("key_timeout", "declined"),
    ] {
        let f = fixture(mode, interval(), json!([key_ref("key")]), "operator:person");
        let rt = runtime(
            &f,
            Vault::new(move |_| match mode {
                "key_denied" => Ok(fleet(json!([grant("ended")]))),
                "key_timeout" => Err(WireError::NeverSent("vault offline".into())),
                _ => panic!("unexpected key status read"),
            }),
        );
        let attempt = reserve(&rt);
        let original_pause = pause(&rt);
        if mode == "provider_refused" {
            assert!(
                rt.store_install_request(
                    &attempt,
                    &json!({"binding":{},"dedup_key":"fixture"}),
                    &[tracked(Kind::Grant, "key")]
                )
                .unwrap()
            );
            assert!(rt.mark_install_sending(&attempt).unwrap().is_some());
            assert!(
                rt.finish_install_send(
                    &attempt,
                    &Err(WireError::Refused {
                        code: "fixture_refusal".into(),
                        message: "declined delivery".into()
                    })
                )
                .unwrap()
            );
        } else {
            let mut decision = file(
                &rt,
                &attempt,
                &[tracked(Kind::Grant, "key")],
                "terminal-resume",
            );
            decision.choice = match mode {
                "declined" => InstallChoice::Declined,
                "expired" => InstallChoice::Expired,
                _ => InstallChoice::Approved,
            };
            decision.presence_verified = mode != "presence_missing";
            assert!(answer(&rt, &decision));
            if mode == "key_timeout" {
                rt.config().clock.set(END);
            }
            rt.poll_flow_install_keys().unwrap();
            assert!(answer(&rt, &decision));
        }
        terminal(&rt, &attempt, &original_pause, state);
        rt.store()
            .write(|tx| crate::flow_card_renewal::ask_again(tx, None, rt.config().clock.now_ms()))
            .unwrap();
        assert!(rt.flow_card_renewals_to_file().unwrap().is_empty());
        let next = reserve(&rt);
        assert_ne!(next.install_id, attempt.install_id);
    }
}

#[test]
fn a_pause_changed_during_the_vault_read_wins_even_at_the_same_timestamp() {
    let f = fixture(
        "resume-pause-race",
        interval(),
        json!([key_ref("key")]),
        "operator:person",
    );
    let local = Arc::new(Mutex::new(std::sync::Weak::<Runtime>::new()));
    let seen = local.clone();
    let rt = Arc::new(runtime(
        &f,
        Vault::new(move |_| {
            let rt = seen.lock().unwrap().upgrade().unwrap();
            rt.store().write(|tx| {
            tx.execute("UPDATE flows SET disabled_by='operator:local-direct',disabled_reason='paused'
                WHERE flow_id=?1", [FLOW])?;
            Ok(())
        }).unwrap();
            Ok(fleet(json!([grant("granted")])))
        }),
    ));
    *local.lock().unwrap() = Arc::downgrade(&rt);
    let first = reserve(&rt);
    let approved = file(
        &rt,
        &first,
        &[tracked(Kind::Grant, "key")],
        "changed-pause-card",
    );
    let before = pause(&rt);
    assert!(answer(&rt, &approved));
    rt.poll_flow_install_keys().unwrap();
    let after = pause(&rt);
    assert_eq!(after.2, before.2);
    assert_eq!(after.0.as_deref(), Some("operator:local-direct"));
    assert!(answer(&rt, &approved));
    terminal(&rt, &first, &after, "pending");
}

#[test]
fn an_answer_for_a_displaced_install_cannot_displace_its_replacement() {
    let f = fixture(
        "resume-noop-race",
        interval(),
        json!([key_ref("key")]),
        "operator:person",
    );
    let local = Arc::new(Mutex::new(std::sync::Weak::<Runtime>::new()));
    let seen = local.clone();
    let next = Arc::new(Mutex::new(None));
    let capture = next.clone();
    let rt = Arc::new(runtime(
        &f,
        Vault::new(move |_| {
            let rt = seen.lock().unwrap().upgrade().unwrap();
            rt.store()
                .write(|tx| customs::displace_attempt(tx, FLOW, DONOR.read_at_ms))
                .unwrap();
            let second = reserve(&rt);
            let sent = file(
                &rt,
                &second,
                &[tracked(Kind::Grant, "key")],
                "replacement-card",
            );
            *capture.lock().unwrap() = Some((second.install_id, sent));
            Ok(fleet(json!([grant("granted")])))
        }),
    ));
    *local.lock().unwrap() = Arc::downgrade(&rt);
    let first = reserve(&rt);
    let approved = file(
        &rt,
        &first,
        &[tracked(Kind::Grant, "key")],
        "displaced-card",
    );
    let original = pause(&rt);
    assert!(answer(&rt, &approved));
    rt.poll_flow_install_keys().unwrap();
    let (second, _) = next.lock().unwrap().take().unwrap();
    assert_ne!(second, first.install_id);
    assert!(answer(&rt, &approved));
    assert_eq!(pause(&rt), original);
    waiting(&rt, Some(&second));
}
