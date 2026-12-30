//! Cards about an automation that a person removed: how they read, and that no
//! answer to one can enable a flow yet.

use std::sync::{Arc, Mutex};

use basal_host::catalog_snapshot::CatalogSnapshot;
use basal_host::cingulate_consent::CingulateConsent;
use basal_host::transport::{Transport, WireError};
use basal_host::{Consent, DecisionPath};
use sha2::{Digest, Sha256};

use super::*;
use crate::runtime_authorization_regressions::{TestRuntime, connection};

const HELD_AT: i64 = 1_777_593_600_000;
const FLOW: &str = "cortexkit--flow-watch-file_0123456789abcdef";

fn context(template: &str, params: Value, expires_at: Option<i64>) -> DecisionContext {
    DecisionContext::ResumeRemoved {
        disabled_at_ms: HELD_AT,
        agent_id: "agent-athena".into(),
        template: template.into(),
        incarnation: 2,
        params,
        expires_at,
        code_hash: "ab".repeat(32),
    }
}

fn saturated() -> DecisionContext {
    DecisionContext::Reenable {
        disabled_at_ms: 0,
        disabled_reason: DisabledReason::RunLimitSaturated,
        limit: 1,
        window_ms: 60_000,
        saturated_windows: 1,
    }
}

fn insert(conn: &Connection, flow: &str, instance: i64, card: &str) {
    conn.execute(
        "INSERT INTO decision_cards(dedup_key,kind,flow_id,version,instance,card,state,created_at,consent_path)
         VALUES (?1,'reenable',?2,1,?3,?4,'open',0,'consent:cingulate')",
        params![format!("resume-test:{flow}:{instance}"), flow, instance, card],
    )
    .unwrap();
}

/// A card as it comes back from the store.
fn stored(flow: &str, context: &DecisionContext) -> DecisionRecord {
    let conn = connection();
    insert(&conn, flow, 1, &context_json(context).to_string());
    let record = all(&conn).unwrap().remove(0);
    assert_eq!(&record.context().unwrap(), context);
    record
}

#[test]
fn the_stored_context_has_exactly_its_own_fields() {
    let context = context("watch-file", json!({"path":"/a"}), None);
    let good = context_json(&context);
    assert_eq!(
        good,
        json!({"disabled_reason":"removed_by_person","disabled_at_ms":HELD_AT,
            "agent_id":"agent-athena","template":"watch-file","incarnation":2,
            "params":{"path":"/a"},"expires_at":null,"code_hash":"ab".repeat(32)})
    );
    assert_eq!(context.kind().as_str(), "reenable");

    let read = |card: &Value| {
        let mut record = stored(FLOW, &context);
        record.card = card.to_string();
        record.context()
    };
    for name in good.as_object().unwrap().keys() {
        let mut short = good.clone();
        short.as_object_mut().unwrap().remove(name);
        assert!(read(&short).is_err(), "without {name}");
    }
    for name in ["limit", "window_ms", "saturated_windows", "note"] {
        let mut long = good.clone();
        long[name] = json!(1);
        assert!(read(&long).is_err(), "with {name}");
    }
}

#[test]
fn the_question_names_the_fonso_and_holds_no_text_of_the_settings() {
    let params = json!({"path":"/work/a.log","condition":"contains","text":"SECRET-TEXT",
        "every":"5m","note":"SECRET-NOTE"});
    let record = stored(FLOW, &context("watch-file", params, None));
    // A flow's shown name can hold its note and its other settings.
    let flow_name = "a.log contains “SECRET-TEXT”: SECRET-NOTE";
    let card = record
        .to_card_for(flow_name, Some("Athena"), false, &TimeZone::UTC, |_| None)
        .unwrap();
    assert_eq!(card.title, "Start a file watch again?");
    assert_eq!(
        card.prompt,
        "You removed a watch for this target. Athena wants to start one with the settings below."
    );
    assert_eq!(card.no_answer, None);
    assert_eq!(
        card.options,
        [
            option(REENABLE, "Resume", false),
            option(KEEP, "Keep it off", true)
        ]
    );
    let unnamed = record
        .to_card(flow_name, false, &TimeZone::UTC, |_| None)
        .unwrap();
    assert!(unnamed.prompt.contains(". agent-athena wants to start "));

    // The words of a card about a saturated limit stay as they were.
    let ordinary = stored("flow-x", &saturated())
        .to_card_for("flow-x", Some("Athena"), false, &TimeZone::UTC, |_| None)
        .unwrap();
    assert_eq!(ordinary.title, "flow-x was disabled");
    assert_eq!(
        ordinary.options,
        [
            option(REENABLE, "Re-enable the flow", false),
            option(KEEP, "Keep disabled", true)
        ]
    );
    assert!(!ordinary.prompt.contains("Athena"));
}

#[test]
fn a_reenable_card_keeps_the_words_it_was_made_with() {
    let stored_as = |change: &dyn Fn(&mut Value)| {
        let mut record = stored(FLOW, &saturated());
        let mut card: Value = serde_json::from_str(&record.card).unwrap();
        change(&mut card);
        record.card = card.to_string();
        // Its answer can be read whatever its words are.
        assert_eq!(record.context().unwrap(), saturated());
        record.to_card("flow-x", false, &TimeZone::UTC, |_| None)
    };
    let label = |card: DecisionCard| {
        assert_eq!(card.context, saturated());
        assert_eq!(card.options[0].id, REENABLE);
        assert_eq!(card.options[1], option(KEEP, "Keep disabled", true));
        card.options[0].label.clone()
    };
    assert_eq!(label(stored_as(&|_| {}).unwrap()), "Re-enable the flow");
    assert_eq!(
        label(stored_as(&|card| card["reenable_words"] = json!(2)).unwrap()),
        "Re-enable the automation"
    );
    for words in [
        json!(0),
        json!(1),
        json!(3),
        json!(-2),
        json!(2.5),
        json!("2"),
        json!("Re-enable the flow"),
        json!(true),
        json!([2]),
        Value::Null,
    ] {
        let refused = stored_as(&|card| card["reenable_words"] = words.clone());
        assert!(matches!(refused, Err(CoreError::Corrupt(_))), "{words}");
    }
}

#[test]
fn the_question_fits_each_kind_of_automation_and_the_phone() {
    const WATCH: &str = "a watch for this target";
    for (template, title, removed) in [
        ("watch-git", "a Git watch", WATCH),
        ("watch-github", "a GitHub watch", WATCH),
        ("github-ci-watch", "a CI failure watch", WATCH),
        ("github-repo-events", "a GitHub activity watch", WATCH),
        ("review-findings", "a review feedback watch", WATCH),
        ("remind-at", "a reminder", "this reminder"),
        ("daily-check-in", "a daily check-in", "this automation"),
        ("someone-elses-watch", "an automation", "this automation"),
    ] {
        for id in [template.to_owned(), format!("cortexkit--flow-{template}")] {
            assert_eq!(resume_title(&id), format!("Start {title} again?"));
            assert_eq!(
                resume_prompt(&id, "A\u{202e}B"),
                format!(
                    "You removed {removed}. A\\u{{202e}}B wants to start one with the settings below."
                )
            );
            assert!(resume_prompt(&id, &"界".repeat(300)).chars().count() <= 200);
        }
    }
}

#[test]
fn the_fonsos_name_is_looked_up_only_for_a_removed_automation() {
    let f = TestRuntime::new();
    f.catalog.add_named_agent("agent-athena", "Athena");
    let name = |context: &DecisionContext| f.rt.decision_agent_name(&stored(FLOW, context));
    let removed = context("watch-file", json!({}), None);
    assert_eq!(name(&removed).as_deref(), Some("Athena"));
    assert_eq!(name(&saturated()), None);
    f.catalog
        .fail_agent_registry(Some(WireError::NeverSent("offline".into())));
    assert_eq!(name(&removed), None);
}

fn answer(
    context: Option<DecisionContext>,
    choice: Option<&str>,
    dedup_key: Option<&str>,
) -> DecisionAnswer {
    DecisionAnswer {
        grant_context: context,
        elicitation_id: "card".into(),
        choice: choice.map(str::to_owned),
        presence_verified: true,
        dedup_key: dedup_key.map(str::to_owned),
        flow_id: FLOW.into(),
        version: 1,
        decision: DecisionKind::Reenable,
        run_id: None,
        call_key: None,
    }
}

/// Answers a card about a flow that the runtime itself stopped, which is the
/// state in which approving an ordinary re-enable card enables it. Returns the
/// outcome and whether the flow runs.
fn settle(card: &str, answer: &DecisionAnswer) -> (Answered, bool) {
    let f = TestRuntime::new();
    let path = DecisionPath::Consent("cingulate".into());
    f.rt.store()
        .write(|tx| {
            let manifest = json!({"id":FLOW,"version":1,"purpose":"test",
                "explanation":"Exercises the decision about a stopped automation in a test.",
                "trigger":{"events":[{"module":"mock","name":"changed","version":1}]}})
            .to_string();
            let hash = crate::ids::code_hash("return 1", &manifest);
            tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at) VALUES (?1,'agent-athena',1,0)", [FLOW])?;
            tx.execute(
                "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at)
                 VALUES (?1,1,?2,?3,'return 1','agent-athena','approval','approved',0)",
                params![FLOW, hash.as_slice(), manifest],
            )?;
            install::disable(tx, FLOW, &install::Actor::Runtime, "rate", 0).unwrap();
            insert(tx, FLOW, 1, card);
            Ok(())
        })
        .unwrap();
    assert!(
        f.rt.decisions_due()
            .unwrap()
            .iter()
            .all(|due| { !matches!(due.context(), Ok(DecisionContext::ResumeRemoved { .. })) })
    );
    let answered = f.rt.answer_decision_on(&path, answer).unwrap();
    (answered, f.rt.flow(FLOW).unwrap().unwrap().enabled)
}

#[test]
fn an_answer_about_a_removed_automation_cannot_undo_a_runtime_stop() {
    let removed = context("watch-file", json!({"path":"/a"}), None);
    let card = context_json(&removed).to_string();
    let other = context("watch-file", json!({"path":"/b"}), None);
    let ordinary = context_json(&saturated()).to_string();
    let key = format!("resume-test:{FLOW}:1");
    let key = Some(key.as_str());
    let same = || Some(removed.clone());
    let now = |state| (Answered::Now(state), false);
    let superseded = (Answered::Superseded, false);

    // The same answer enables the flow when its card is about a saturated limit.
    assert_eq!(
        settle(&ordinary, &answer(None, Some(REENABLE), key)),
        (Answered::Now(CardState::Applied), true)
    );
    for key in [key, None] {
        assert_eq!(
            settle(&card, &answer(same(), Some(REENABLE), key)),
            if key.is_some() {
                now(CardState::Stale)
            } else {
                (Answered::Superseded, false)
            }
        );
        assert_eq!(
            settle(&card, &answer(same(), Some(KEEP), key)),
            if key.is_some() {
                now(CardState::Declined)
            } else {
                (Answered::Superseded, false)
            }
        );
        assert_eq!(
            settle(&card, &answer(same(), None, key)),
            if key.is_some() {
                now(CardState::Expired)
            } else {
                (Answered::Superseded, false)
            }
        );
        // An approval of other settings, one without a context, and one that
        // reaches the flow's ordinary card.
        for (card, context) in [
            (&card, Some(other.clone())),
            (&card, None),
            (&ordinary, same()),
        ] {
            assert_eq!(
                settle(card, &answer(context, Some(REENABLE), key)),
                superseded
            );
        }
        let mut wrong_version = answer(same(), Some(REENABLE), key);
        wrong_version.version = 2;
        assert_eq!(settle(&card, &wrong_version), superseded);
        // A stored card that can't be read is never one about a saturated limit,
        // whatever the answer repeats.
        for broken in [
            "",
            "{}",
            r#"{"disabled_reason":"removed_by_person"}"#,
            r#"{"disabled_reason":"something_new","disabled_at_ms":0,"limit":1,"window_ms":1,"saturated_windows":1}"#,
            r#"{"disabled_reason":"run_limit_saturated","disabled_at_ms":0}"#,
        ] {
            for context in [None, same()] {
                assert_eq!(
                    settle(broken, &answer(context, Some(REENABLE), key)),
                    now(CardState::Stale),
                    "{broken}"
                );
            }
        }
    }
}

#[test]
fn an_unreadable_card_doesnt_keep_its_flow_from_being_switched() {
    let mut conn = connection();
    let tx = conn.transaction().unwrap();
    insert(&tx, FLOW, 1, "{}");
    let card = all(&tx).unwrap().remove(0);
    assert!(matches!(
        stands_at(&tx, &card, 1),
        Err(CoreError::Corrupt(_))
    ));
    close_stale_reenable(&tx, FLOW, 1).unwrap();
    assert_eq!(all(&tx).unwrap()[0].state, CardState::Stale);
}

#[test]
fn an_auto_disable_never_records_a_removed_automation() {
    let mut conn = connection();
    let tx = conn.transaction().unwrap();
    let removed = context("watch-file", json!({}), None);
    assert!(record_auto_disable(&tx, FLOW, &removed, 0).is_err());
    assert!(record_auto_disable(&tx, FLOW, &saturated(), 0).is_ok());
}

/// Records what a consent provider is asked for.
struct Provider {
    catalog: Value,
    requests: Mutex<Vec<Value>>,
}

impl Transport for Provider {
    fn catalog(&self) -> std::result::Result<Value, WireError> {
        Ok(self.catalog.clone())
    }
    fn cached_catalog_snapshot(&self) -> Option<Arc<CatalogSnapshot>> {
        CatalogSnapshot::from_value(self.catalog.clone()).ok()
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> std::result::Result<Value, WireError> {
        panic!("a decision card needs no tool")
    }
    fn management(
        &self,
        provider: &str,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, WireError> {
        assert_eq!((provider, method), ("cingulate", "consent.request"));
        self.requests.lock().unwrap().push(params);
        Ok(json!({"elicitation_id":"el"}))
    }
}

fn long_note() -> String {
    let note = format!("Tell Ayşe.{}", " All settings matter.".repeat(194));
    let note = format!("{note}{}", "!".repeat(4096 - note.len()));
    assert_eq!(note.len(), 4096);
    note
}

/// The requests that a consent provider gets for cards about removed
/// automations. `BASAL_WRITE_VECTORS=1` writes them anew.
#[test]
fn the_phone_fixture_vectors_for_a_removed_automation_are_what_the_provider_gets() {
    let directory = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/flow-decision-phone-v1.6-pretag"
    );
    let provider = Arc::new(Provider {
        catalog: json!({"modules":[{"module_id":"cingulate","capabilities":{"provides":
            ["consent/v1","card-presence/v1","card-no-answer/v1"]}}]}),
        requests: Mutex::default(),
    });
    let consent = CingulateConsent::new(provider.clone());
    let path = consent.decision_path().unwrap();
    let zone = crate::schedule::spec::zone("Europe/Madrid").unwrap();
    let ends = Some(HELD_AT + 30 * 86_400_000);
    let file = |condition: &str, text: &str| {
        json!({"path":"/work/basal/build.log","condition":condition,"text":text,"every":"15m",
            "note":"Check the build."})
    };
    let mut files = vec!["README.md".to_owned()];
    let write = std::env::var_os("BASAL_WRITE_VECTORS").is_some();
    for (name, flow, context, shown) in [
        (
            "decision-resume-file-request.json",
            FLOW,
            context(
                "cortexkit--flow-watch-file",
                file("contains", "BUILD FAILED"),
                ends,
            ),
            "contains",
        ),
        (
            "decision-resume-file-changed-condition-request.json",
            FLOW,
            context(
                "cortexkit--flow-watch-file",
                file("lacks", "BUILD RUNNING"),
                ends,
            ),
            "lacks",
        ),
        (
            "decision-resume-git-long-note-request.json",
            "watch-git_0123456789abcdef",
            context(
                "watch-git",
                json!({"repo":"/work/basal","ref":"main","condition":"commit_matching",
                    "pattern":"Release","every":"1h","note":long_note()}),
                None,
            ),
            "new commit",
        ),
        (
            "decision-resume-github-request.json",
            "cortexkit--flow-watch-github_0123456789abcdef",
            context(
                "cortexkit--flow-watch-github",
                json!({"repo":"cortexkit/basal","kind":"pr","number":412,"state":"merged",
                    "note":"Tag the release."}),
                None,
            ),
            "merged",
        ),
    ] {
        let mut record = stored(flow, &context);
        record.require_presence = consent.supports_card_presence("cingulate");
        let card = record
            .to_card_for(flow, Some("Athena"), false, &zone, |_| None)
            .unwrap();
        consent.raise_decision_on(&path, &card).unwrap();
        let request = provider.requests.lock().unwrap().pop().unwrap();
        assert_eq!(request["require_presence"], true);
        let facts = request["facts"].as_array().unwrap();
        assert_eq!(request["target"]["label"], facts[0]["value"]);
        assert_eq!(request["flow_decision"]["flow_id"], flow);
        assert_eq!(request["scope"]["flow_id"], flow);
        assert!(facts.iter().any(|fact| fact["value"] == shown), "{name}");
        let DecisionContext::ResumeRemoved { params, .. } = &context else {
            unreachable!()
        };
        assert_eq!(
            facts.last().unwrap(),
            &json!({"label":"Note for the Fonso","value":params["note"]})
        );

        let text = serde_json::to_string_pretty(&request).unwrap() + "\n";
        if write {
            std::fs::write(format!("{directory}/{name}"), &text).unwrap();
        } else {
            let committed = std::fs::read_to_string(format!("{directory}/{name}")).unwrap();
            assert_eq!(committed, text, "{name}");
        }
        files.push(name.into());
    }
    let sums: String = files
        .iter()
        .map(|name| {
            let bytes = std::fs::read(format!("{directory}/{name}")).unwrap();
            format!("{}  {name}\n", crate::ids::hex(&Sha256::digest(&bytes)))
        })
        .collect();
    if write {
        std::fs::write(format!("{directory}/SHA256SUMS"), sums).unwrap();
    } else {
        let committed = std::fs::read_to_string(format!("{directory}/SHA256SUMS")).unwrap();
        assert_eq!(committed, sums);
    }
}
