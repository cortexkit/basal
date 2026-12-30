use super::*;

fn page() -> Value {
    // The served registry reply includes a management envelope. Exercise the
    // same unwrapping as the transport, not a second parser in the driver.
    let reply = br#"{"result":{"assignments":[{"address":"billing+uk@example.com","agent_id":"agent_0123456789abcdef","assignment_id":"00000000000000000000000000000004","computer_id":"01010101010101010101010101010101","module_id":"cerebellum","revision":"2","source":"apple_mail"}],"log_position":"9","sync_state":"current"}}"#;
    crate::transport::decode_response(reply, true).unwrap()
}

fn read(pages: Vec<Value>) -> Result<Snapshot, Unavailable> {
    let mut pages = pages.into_iter();
    collect(Instant::now() + Duration::from_secs(10), |_, _| {
        pages.next().ok_or(Unavailable::Transport)
    })
}

fn pair() -> (Value, Value) {
    let mut first = page();
    first["next_cursor"] = json!("opaque");
    let mut second = page();
    let row = &mut second["assignments"][0];
    row["assignment_id"] = json!("00000000000000000000000000000005");
    row["address"] = json!("repairs@example.com");
    row["module_id"] = json!("plexus");
    row["source"] = json!("gmail");
    (first, second)
}

#[test]
fn only_complete_current_snapshot_replaces_local_routes() {
    let (a, b) = pair();
    let mut pages = [(json!({}), a), (json!({"cursor":"opaque"}), b)].into_iter();
    let snapshot = collect(Instant::now() + Duration::from_secs(10), |params, _| {
        let (expected, page) = pages.next().unwrap();
        assert_eq!(params, expected);
        Ok(page)
    })
    .unwrap();
    assert_eq!(snapshot.log_position, 9);
    assert_eq!(snapshot.assignments.len(), 2);
    assert_eq!(snapshot.assignments[0].revision, 2);
    assert_eq!(snapshot.assignments[0].source.module_id(), "cerebellum");
    assert_eq!(snapshot.assignments[1].source.module_id(), "plexus");

    let mut empty = page();
    empty["assignments"] = json!([]);
    assert!(read(vec![empty]).unwrap().assignments.is_empty());
}

#[test]
fn a_missing_page_or_changed_position_is_not_removal() {
    let (a, b) = pair();
    assert_eq!(read(vec![a.clone()]).err(), Some(Unavailable::Transport));
    for (field, value) in [
        ("sync_state", json!("stale")),
        ("sync_state", json!("offline")),
        ("log_position", json!("10")),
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
        collect(Instant::now(), |_, _| panic!("expired before send")).err(),
        Some(Unavailable::Incomplete)
    );
}

#[test]
fn invalid_or_conflicting_routes_reject_the_whole_snapshot() {
    let (a, b) = pair();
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
        ("assignment_id", json!("00000000000000000000000000000001")),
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
