use super::*;
use crate::transport::WireError;
use std::{collections::VecDeque, sync::Mutex, time::Duration};

const HERE: &str = "agent_0000000000000040";
const AWAY: &str = "agent_0000000000000041";
const GONE: &str = "agent_ffffffffffffffff";

#[derive(Default)]
struct Registry {
    calls: Mutex<Vec<(&'static str, Value)>>,
    reply: Option<Value>,
    sharing: Option<Value>,
    scripted: Mutex<VecDeque<Result<Value, WireError>>>,
}

impl Transport for Registry {
    fn catalog(&self) -> Result<Value, WireError> {
        panic!("unexpected catalog read")
    }
    fn management(&self, _: &str, _: &str, _: Value) -> Result<Value, WireError> {
        panic!("unbounded read")
    }
    fn tool(&self, _: &str, _: &str, _: Value, _: &str) -> Result<Value, WireError> {
        panic!("tool call")
    }
    fn management_with_timeout(
        &self,
        module: &str,
        op: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, WireError> {
        assert_eq!(module, "entorhinal");
        assert!(!timeout.is_zero());
        let mut calls = self.calls.lock().unwrap();
        match op {
            "agent.where_many" => {
                assert!((1..=64).contains(&params["agentIds"].as_array().unwrap().len()));
                calls.push(("where", params));
                self.scripted
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| {
                        self.reply
                            .clone()
                            .ok_or_else(|| WireError::NeverSent("unavailable".into()))
                    })
            }
            "identity_log.status" => {
                assert_eq!(params, json!({}));
                calls.push(("status", params));
                self.sharing
                    .clone()
                    .ok_or_else(|| WireError::NeverSent("unavailable".into()))
            }
            _ => panic!("unexpected op {op}"),
        }
    }
}

fn end() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

#[test]
fn mixed_hub_reply_includes_only_the_current_local_claim() {
    let registry = Registry {
        reply: Some(json!({"agents":[
            {"agent_id":HERE,"cut_id":null,"epoch":1,"holder":"fedcba9876543210fedcba9876543210","holder_box":"fedcba9876543210fedcba9876543210","holder_name":null,"known":true,"read_at_ms":700,"stale":false,"status":"held_here"},
            {"agent_id":AWAY,"cut_id":null,"epoch":1,"holder":"0123456789abcdef0123456789abcdef","holder_box":"0123456789abcdef0123456789abcdef","holder_name":"Workshop machine","known":true,"read_at_ms":700,"stale":false,"status":"held_elsewhere"}
        ]})),
        ..Registry::default()
    };
    let homes = confirmed_here(&registry, [GONE, HERE, AWAY, HERE].into_iter(), end());
    assert_eq!(homes, BTreeMap::from([(HERE.to_owned(), 1)]));
    assert_eq!(
        locations(&registry, [GONE, HERE, AWAY, HERE].into_iter(), end()).legacy,
        BTreeMap::from([
            (HERE.to_owned(), Location::Here(1)),
            (AWAY.to_owned(), Location::Elsewhere(1)),
        ])
    );
    assert_eq!(
        *registry.calls.lock().unwrap(),
        [
            ("where", json!({"agentIds":[HERE,AWAY,GONE]})),
            ("where", json!({"agentIds":[HERE,AWAY,GONE]})),
        ]
    );
}

#[test]
fn malformed_cached_and_unverified_claims_never_count() {
    let good = json!({"agent_id":HERE,"known":true,"epoch":7,"stale":false,"status":"held_here"});
    for (field, bad) in [
        ("known", json!(false)),
        ("stale", json!(true)),
        ("status", json!("archived")),
        ("epoch", json!(0)),
        ("agent_id", json!(GONE)),
    ] {
        let mut row = good.clone();
        row[field] = bad;
        assert!(
            decode_locations(&[HERE], &json!({"agents":[row]}))
                .unwrap_or_default()
                .legacy
                .is_empty()
        );
        row.as_object_mut().unwrap().remove(field);
        assert!(
            decode_locations(&[HERE], &json!({"agents":[row]}))
                .unwrap_or_default()
                .legacy
                .is_empty()
        );
    }
    assert!(decode_locations(&[HERE], &json!({"agents":[good,good]})).is_none());
    assert!(decode_locations(&[HERE], &json!({"agents":{}})).is_none());
}

#[test]
fn replacement_fence_and_archive_provide_locations_but_not_home_claims() {
    let registry = Registry {
        reply: Some(json!({"agents":[
            {"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":4,"holder":null,"holder_box":null},
            {"agent_id":GONE,"known":true,"stale":false,"status":"archived","archive_id":"archive-example"}
        ]})),
        ..Registry::default()
    };
    assert_eq!(
        locations(&registry, [AWAY, GONE].into_iter(), end()).legacy,
        BTreeMap::from([
            (AWAY.to_owned(), Location::Elsewhere(4)),
            (
                GONE.to_owned(),
                Location::Archived("archive-example".into())
            ),
        ])
    );
    assert!(confirmed_here(&registry, [AWAY, GONE].into_iter(), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 2);
}

#[test]
fn stale_unknown_and_malformed_rows_never_prove_a_move() {
    let away =
        json!({"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":3});
    let archived = json!({"agent_id":GONE,"known":true,"stale":false,"status":"archived","archive_id":"archive-example"});
    for (good, bad_fields) in [
        (
            away,
            vec![
                ("known", json!(false)),
                ("known", json!("true")),
                ("stale", json!(true)),
                ("stale", json!("false")),
                ("status", json!("unknown")),
                ("epoch", json!(0)),
                ("epoch", json!(-1)),
                ("epoch", json!("3")),
            ],
        ),
        (
            archived,
            vec![
                ("known", json!(false)),
                ("stale", json!(true)),
                ("archive_id", json!("")),
                ("archive_id", json!(7)),
            ],
        ),
    ] {
        let id = good["agent_id"].as_str().unwrap();
        for (field, bad) in bad_fields {
            let mut row = good.clone();
            row[field] = bad;
            assert!(
                decode_locations(&[id], &json!({"agents":[row]}))
                    .unwrap()
                    .legacy
                    .is_empty()
            );
            row.as_object_mut().unwrap().remove(field);
            assert!(
                decode_locations(&[id], &json!({"agents":[row]}))
                    .unwrap()
                    .legacy
                    .is_empty()
            );
        }
    }
}

#[test]
fn malformed_batch_discards_even_valid_move_evidence() {
    let good = json!({"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":3,"cut_id":null,"holder":null});
    for invalid in [
        json!({"agent_id":AWAY,"known":false}),
        json!({"agent_id":GONE}),
        json!({"agent_id":7}),
        json!({}),
    ] {
        let registry = Registry {
            reply: Some(json!({"agents":[good,invalid]})),
            ..Registry::default()
        };
        let report = locations(&registry, [AWAY].into_iter(), end());
        assert!(report.legacy.is_empty());
        assert!(report.facts.is_empty());
        assert_eq!(report.batches[0].outcome, BatchOutcome::Undecodable);
        assert_eq!(registry.calls.lock().unwrap().len(), 1);
    }
}

#[test]
fn disconnected_reads_do_not_prove_a_location() {
    let registry = Registry::default();
    assert!(
        locations(&registry, [HERE, AWAY, GONE].into_iter(), end())
            .legacy
            .is_empty()
    );
    assert_eq!(registry.calls.lock().unwrap().len(), 1);
    assert!(matches!(
        registry.open_residence_watch(),
        Err(WireError::NeverSent(_))
    ));
}

#[test]
fn an_unclaimed_fonso_needs_a_separate_standalone_confirmation() {
    let mut registry = Registry {
        reply: Some(
            json!({"agents":[{"agent_id":HERE,"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false}]}),
        ),
        ..Registry::default()
    };
    for state in [
        None,
        Some(json!({})),
        Some(json!({"state":"enabled"})),
        Some(json!({"state":"disabled"})),
    ] {
        let disabled = state.as_ref().is_some_and(|s| s["state"] == "disabled");
        registry.sharing = state;
        let homes = confirmed_here(&registry, [HERE].into_iter(), end());
        assert_eq!(homes.get(HERE), disabled.then_some(&0));
        let locations = locations(&registry, [HERE].into_iter(), end());
        assert_eq!(
            locations.legacy.get(HERE),
            disabled.then_some(&Location::Here(0))
        );
        assert!(locations.facts.is_empty());
    }
    registry.reply.as_mut().unwrap()["agents"][0]["stale"] = json!(true);
    assert!(confirmed_here(&registry, [HERE].into_iter(), end()).is_empty());
    assert_eq!(registry.calls.lock().unwrap().len(), 17);
}

#[test]
fn bounded_batches_do_not_start_when_the_deadline_passed() {
    let registry = Registry {
        reply: Some(json!({"agents":[]})),
        ..Registry::default()
    };
    let ids = (0..129)
        .map(|id| format!("agent_{id:016x}"))
        .collect::<Vec<_>>();
    assert!(confirmed_here(&registry, ids.iter().map(String::as_str), Instant::now()).is_empty());
    assert!(registry.calls.lock().unwrap().is_empty());
    assert!(confirmed_here(&registry, ids.iter().map(String::as_str), end()).is_empty());
    let calls = registry.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    for (call, batch) in calls.iter().zip(ids.chunks(64)) {
        assert_eq!(*call, ("where", json!({"agentIds":batch})));
    }
}

#[test]
fn usable_facts_survive_other_rows_with_missing_or_malformed_facts() {
    let registry = Registry {
        sharing: Some(json!({"state":"disabled"})),
        reply: Some(json!({"agents":[
            {"agent_id":HERE,"known":true,"stale":false,"status":"held_here","epoch":3,
             "holder":"birch","cut_id":"cut-1","moving":{"side":"destination"}},
            {"agent_id":AWAY,"known":true,"stale":false,"status":"held_elsewhere","epoch":4,
             "holder":null,"cut_id":null},
            {"agent_id":"archived","known":true,"stale":false,"status":"archived",
             "archive_id":"archive-1","holder":null,"cut_id":"cut-2","moving":null},
            {"agent_id":"missing-cut","known":true,"stale":false,"status":"held_here","epoch":5,
             "holder":"birch"},
            {"agent_id":"bad-moving","known":true,"stale":false,"status":"held_here","epoch":6,
             "holder":"birch","cut_id":null,"moving":true},
            {"agent_id":"unclaimed","known":true,"stale":false,"status":"unclaimed","epoch":0,
             "holder":null,"cut_id":null}
        ]})),
        ..Registry::default()
    };
    let ids = [
        HERE,
        AWAY,
        GONE,
        "archived",
        "missing-cut",
        "bad-moving",
        "unclaimed",
    ];
    let report = locations(&registry, ids.into_iter(), end());
    assert_eq!(report.batches[0].outcome, BatchOutcome::Decoded);
    assert_eq!(
        report.facts,
        BTreeMap::from([
            (
                HERE.into(),
                LocationFacts {
                    location: Location::Here(3),
                    holder: Some("birch".into()),
                    cut_id: Some("cut-1".into()),
                    moving: true,
                }
            ),
            (
                AWAY.into(),
                LocationFacts {
                    location: Location::Elsewhere(4),
                    holder: None,
                    cut_id: None,
                    moving: false,
                }
            ),
            (
                "archived".into(),
                LocationFacts {
                    location: Location::Archived("archive-1".into()),
                    holder: None,
                    cut_id: Some("cut-2".into()),
                    moving: false,
                }
            ),
        ])
    );
    assert_eq!(
        confirmed_here(&registry, ids.into_iter(), end()),
        BTreeMap::from([
            (HERE.into(), 3),
            ("missing-cut".into(), 5),
            ("bad-moving".into(), 6),
            ("unclaimed".into(), 0)
        ])
    );
}

/// Rows as Fonsos and Projects serves them: an archived one, one that is moving
/// to this computer, and one whose archive is being restored here.
#[test]
fn served_archive_and_move_rows_have_usable_facts() {
    let facts = |row: Value| {
        let id = row["agent_id"].as_str().unwrap().to_owned();
        decode_locations(&[&id], &json!({"agents":[row]}))
            .unwrap()
            .facts
            .remove(&id)
    };
    let archive = "11111111111111111111111111111111";
    let archived = json!({"agent_id":HERE,"archive_id":archive,
        "archived_on":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","archived_on_name":"Computer A",
        "cut_id":archive,"epoch":2,"known":true,"read_at_ms":700,"stale":false,"status":"archived"});
    assert_eq!(
        facts(archived),
        Some(LocationFacts {
            location: Location::Archived(archive.into()),
            holder: None,
            cut_id: Some(archive.into()),
            moving: false,
        })
    );
    let holder = "0123456789abcdef0123456789abcdef";
    let mut moving = json!({"agent_id":AWAY,"cut_id":null,"epoch":1,"holder":holder,
        "holder_box":holder,"holder_name":"Workshop","known":true,
        "moving":{"cut_id":"aabb0123456789abcdef0123456789ab","peer":holder,
            "peer_name":"Workshop","side":"receiver","step":"staged"},
        "read_at_ms":700,"stale":false,"status":"held_elsewhere"});
    let expected = LocationFacts {
        location: Location::Elsewhere(1),
        holder: Some(holder.into()),
        cut_id: None,
        moving: true,
    };
    assert_eq!(facts(moving.clone()), Some(expected));
    moving.as_object_mut().unwrap().remove("holder");
    assert_eq!(
        facts(moving),
        None,
        "only an archived row may lack a holder"
    );

    let cut = "22222222222222222222222222222222";
    let restoring = json!({"agent_id":HERE,"cut_id":cut,"epoch":3,"holder":holder,
        "holder_box":holder,"holder_name":null,"known":true,"read_at_ms":700,"stale":false,
        "status":"held_here"});
    let restoring = facts(restoring).unwrap();
    assert_eq!(restoring.location, Location::Here(3));
    assert_eq!(restoring.cut_id.as_deref(), Some(cut));
    assert!(!restoring.moving);
}

#[test]
fn strict_cut_holder_and_moving_shapes_do_not_change_legacy_claims() {
    for (field, invalid) in [
        ("cut_id", json!("")),
        ("cut_id", json!(7)),
        ("holder", json!("")),
        ("holder", json!({})),
        ("moving", json!([])),
        ("moving", json!("move")),
    ] {
        let mut row = json!({"agent_id":HERE,"known":true,"stale":false,"status":"held_here",
                             "epoch":3,"cut_id":null,"holder":"birch"});
        row[field] = invalid;
        let decoded = decode_locations(&[HERE], &json!({"agents":[row]})).unwrap();
        assert!(decoded.facts.is_empty(), "accepted invalid {field}");
        assert_eq!(decoded.legacy.get(HERE), Some(&Location::Here(3)));
    }
}

#[test]
fn batch_outcomes_distinguish_unsupported_failed_undecodable_and_decoded() {
    let stale = json!({"agent_id":HERE,"known":true,"stale":true,"status":"held_here",
                       "epoch":3,"cut_id":null,"holder":"birch"});
    let registry = Registry {
        scripted: Mutex::new(VecDeque::from([
            Err(WireError::TimedOut("no reply".into())),
            Ok(json!({"agents":[stale,stale]})),
            Err(WireError::Refused {
                code: "unknown_op".into(),
                message: "not implemented".into(),
            }),
            Ok(json!({"agents":[]})),
            Ok(json!({"agents":[stale]})),
        ])),
        ..Registry::default()
    };
    for outcome in [
        BatchOutcome::Failed,
        BatchOutcome::Undecodable,
        BatchOutcome::Unsupported,
        BatchOutcome::Decoded,
        BatchOutcome::Decoded,
    ] {
        let report = locations(&registry, [HERE].into_iter(), end());
        assert!(report.facts.is_empty());
        assert!(report.legacy.is_empty());
        assert_eq!(
            report.batches,
            [LocationBatch {
                agent_ids: vec![HERE.into()],
                outcome
            }]
        );
    }
}

#[test]
fn failed_batch_does_not_hide_the_decoded_batch_next_to_it() {
    let ids = (0..65)
        .map(|id| format!("agent_{id:016x}"))
        .collect::<Vec<_>>();
    let last = &ids[64];
    let registry = Registry {
        scripted: Mutex::new(VecDeque::from([
            Err(WireError::TimedOut("no reply".into())),
            Ok(
                json!({"agents":[{"agent_id":last,"known":true,"stale":false,"status":"held_here",
                                  "epoch":3,"cut_id":null,"holder":"birch"}]}),
            ),
        ])),
        ..Registry::default()
    };
    let report = locations(&registry, ids.iter().map(String::as_str), end());
    assert_eq!(
        report.batches,
        [
            LocationBatch {
                agent_ids: ids[..64].to_vec(),
                outcome: BatchOutcome::Failed
            },
            LocationBatch {
                agent_ids: vec![last.clone()],
                outcome: BatchOutcome::Decoded
            },
        ]
    );
    assert_eq!(report.facts.len(), 1);
    assert_eq!(report.facts[last].location, Location::Here(3));
}
