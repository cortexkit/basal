use super::*;

const LOCAL: &str = "01010101010101010101010101010101";

fn recorded_pair() -> (Value, Value) {
    let first = br#"{"result":{"assignments":[{"address":"billing+uk@example.com","agent_id":"agent_0123456789abcdef","assignment_id":"00000000000000000000000000000004","computer_id":"01010101010101010101010101010101","module_id":"cerebellum","revision":"2","source":"apple_mail"}],"log_position":"11","next_cursor":{"agent_id":"agent_0123456789abcdef","assignment_id":"00000000000000000000000000000004"},"residence_revision":"0","sync_state":"current"}}"#;
    let second = br#"{"result":{"assignments":[{"address":"billing@example.com","agent_id":"agent_1123456789abcdef","assignment_id":"00000000000000000000000000000006","computer_id":"01010101010101010101010101010101","module_id":"plexus","revision":"1","source":"gmail"}],"log_position":"11","residence_revision":"0","sync_state":"current"}}"#;
    (
        crate::transport::decode_response(first, true).unwrap(),
        crate::transport::decode_response(second, true).unwrap(),
    )
}

#[test]
fn recorded_pages_and_caller_refusal() {
    let (a, b) = recorded_pair();
    let snapshot = read(vec![a, b]).unwrap();
    assert_eq!(snapshot.log_position, 11);
    assert_eq!(snapshot.residence_revision, 0);
    assert_eq!(snapshot.assignments.len(), 2);
    assert_eq!(snapshot.assignments[1].computer_id, LOCAL);
    // Requests made directly and within a flow received identical refusals.
    let denied = br#"{"error":{"code":"caller_forbidden","message":"This route may not perform that mail operation"}}"#;
    let error = crate::transport::decode_response(denied, true).unwrap_err();
    assert_eq!(error.refusal_code(), Some("caller_forbidden"));
}

fn read(pages: Vec<Value>) -> Result<Snapshot, Unavailable> {
    let mut pages = pages.into_iter();
    collect(LOCAL, Instant::now() + Duration::from_secs(10), |_, _| {
        pages.next().ok_or(Unavailable::Transport)
    })
}

#[test]
fn only_complete_current_snapshot_replaces_local_routes() {
    let (a, b) = recorded_pair();
    let cursor = a["next_cursor"].clone();
    let mut pages = [(json!({}), a), (json!({"cursor":cursor}), b)].into_iter();
    let snapshot = collect(
        LOCAL,
        Instant::now() + Duration::from_secs(10),
        |params, _| {
            let (expected, page) = pages.next().unwrap();
            assert_eq!(params, expected);
            Ok(page)
        },
    )
    .unwrap();
    assert_eq!(snapshot.log_position, 11);
    assert_eq!(snapshot.assignments.len(), 2);
    assert_eq!(snapshot.assignments[0].revision, 2);
    assert_eq!(snapshot.assignments[0].source.module_id(), "cerebellum");
    assert_eq!(snapshot.assignments[1].source.module_id(), "plexus");

    let mut empty = recorded_pair().1;
    empty["assignments"] = json!([]);
    assert!(read(vec![empty]).unwrap().assignments.is_empty());
}

#[test]
fn a_move_without_a_rule_edit_invalidates_a_partial_list() {
    let (mut first, mut second) = recorded_pair();
    assert_eq!(first["log_position"], second["log_position"]);
    first["residence_revision"] = json!("9007199254740992");
    second["residence_revision"] = json!("9007199254740993");
    assert_eq!(
        read(vec![first, second]).err(),
        Some(Unavailable::NotCurrent)
    );
}

#[test]
fn even_a_single_page_requires_a_canonical_residence_revision() {
    let mut page = recorded_pair().1;
    page.as_object_mut().unwrap().remove("residence_revision");
    assert_eq!(read(vec![page.clone()]).err(), Some(Unavailable::Invalid));
    for bad in [json!(null), json!(0), json!("00"), json!("+1")] {
        page["residence_revision"] = bad;
        assert_eq!(read(vec![page.clone()]).err(), Some(Unavailable::Invalid));
    }
    page["residence_revision"] = json!("18446744073709551615");
    assert_eq!(read(vec![page]).unwrap().residence_revision, u64::MAX);
}

#[test]
fn a_missing_page_or_changed_position_is_not_removal() {
    let (a, b) = recorded_pair();
    assert_eq!(read(vec![a.clone()]).err(), Some(Unavailable::Transport));
    for (field, value) in [
        ("sync_state", json!("stale")),
        ("sync_state", json!("offline")),
        ("log_position", json!("10")),
        ("next_cursor", a["next_cursor"].clone()),
        ("next_cursor", json!("opaque")),
        ("next_cursor", json!(null)),
        ("next_cursor", json!("")),
        ("log_position", json!(9)),
    ] {
        let mut bad = b.clone();
        bad[field] = value;
        assert!(read(vec![a.clone(), bad]).is_err(), "{field}");
    }
    assert_eq!(
        collect(LOCAL, Instant::now(), |_, _| panic!("expired before send")).err(),
        Some(Unavailable::Incomplete)
    );
}

#[test]
fn invalid_or_conflicting_routes_reject_the_whole_snapshot() {
    let (a, b) = recorded_pair();
    for (field, value) in [
        ("module_id", json!("cerebellum")),
        ("source", json!("other")),
        ("agent_id", json!("")),
        ("address", json!("BILLING+UK@example.com")),
        ("address", json!("bad\naddress")),
        (
            "assignment_id",
            a["assignments"][0]["assignment_id"].clone(),
        ),
        ("agent_id", json!("agent_0000000000000000")),
        ("computer_id", json!("another")),
        ("revision", json!("02")),
        ("revision", json!("18446744073709551616")),
    ] {
        let mut bad = b.clone();
        bad["assignments"][0][field] = value;
        assert_eq!(
            read(vec![a.clone(), bad]).err(),
            Some(Unavailable::Invalid),
            "{field}"
        );
    }
}

#[test]
fn a_foreign_computer_or_a_cursor_past_the_last_row_is_not_a_snapshot() {
    let (mut a, b) = recorded_pair();
    let deadline = Instant::now() + Duration::from_secs(10);
    let foreign = "02020202020202020202020202020202";
    assert_eq!(
        collect(foreign, deadline, |_, _| Ok(b.clone())).err(),
        Some(Unavailable::Invalid)
    );
    a["next_cursor"]["assignment_id"] = b["assignments"][0]["assignment_id"].clone();
    assert_eq!(read(vec![a, b]).err(), Some(Unavailable::Incomplete));
}
