use super::*;
use std::collections::HashSet;

const RECORDINGS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/mail-source-v1/batches.json"
));

#[test]
fn all_apple_source_recordings_match_the_batch_contract() {
    let recordings: Vec<Value> = serde_json::from_str(RECORDINGS).unwrap();
    let mut cases = HashSet::new();
    let mut not_sent = 0;
    let source = Source::AppleMail;
    for frame in &recordings {
        let name = frame["case"].as_str().unwrap();
        assert!(cases.insert(name), "duplicate case: {name}");
        assert_eq!(frame["caller"], "automations", "{name}");
        assert_eq!(frame["request"]["method"], "mail.next_batch", "{name}");

        let recorded = &frame["request"]["params"];
        let revision = recorded["revision"].as_str().unwrap().parse().unwrap();
        let mut route = assignment(source, revision);
        route.assignment_id = recorded["assignment_id"].as_str().unwrap().into();
        let request = replay_request(recorded);
        let peer = Peer::new(source.module_id(), frame["reply"].clone());

        if name == "invalid-settlement" {
            // The source refused this frame because settle_previous requires
            // a null accepted_position. Automations builds only that legal form.
            assert!(recorded["accepted_position"].is_string());
            let mut legal = recorded.clone();
            legal["accepted_position"] = Value::Null;
            assert_eq!(params(&route, &request), Ok(legal), "{name}");
            let error = peer.reply.as_ref().unwrap_err();
            assert!(matches!(error, WireError::Refused { code, .. } if code == "invalid_request"));
            assert_eq!(wire_error(error.clone(), &request), Error::Refused);
            not_sent += 1;
            continue;
        }

        assert_eq!(params(&route, &request).as_ref(), Ok(recorded), "{name}");
        assert!(run(&peer, &route, &request) == expected(name), "{name}");
        peer.assert_call(source.module_id(), recorded.clone());
    }
    assert_eq!((cases.len() - not_sent, not_sent), (29, 1));
}

fn expected(name: &str) -> Result<Outcome, Error> {
    let changed = |revision, position: &str, batch_ref: &str| Outcome::Changed {
        revision,
        position: position.into(),
        batch_ref: batch_ref.into(),
    };
    Ok(match name {
        "frozen-batch" | "frozen-batch-repeated" => batch(
            "mp-AAAAAAAAAAAAAAAAAAAAAQ",
            "mb-AAAAAAAAAAAAAAAAAAAAAg",
            2,
            12_000,
        ),
        "batch-changed" => changed(2, "mp-AAAAAAAAAAAAAAAAAAAAAQ", "mb-AAAAAAAAAAAAAAAAAAAAAg"),
        "discard-changed-batch" | "discard-repeated" => batch(
            "mp-AAAAAAAAAAAAAAAAAAAAAw",
            "mb-AAAAAAAAAAAAAAAAAAAABA",
            1,
            13_000,
        ),
        "nothing-after-accepting" | "accepted-position-repeated" => {
            nothing(Some("mp-AAAAAAAAAAAAAAAAAAAAAw"), false)
        }
        "position-lost"
        | "settlement-history-lost"
        | "settlement-history-lost-with-mail-closed" => Outcome::PositionReset,
        "before-edit-accepted" => batch(
            "mp-AAAAAAAAAAAAAAAAAAAABQ",
            "mb-AAAAAAAAAAAAAAAAAAAABg",
            1,
            12_000,
        ),
        "unsettled-earlier-batch-accepted" | "different-earlier-tuple" => {
            changed(2, "mp-AAAAAAAAAAAAAAAAAAAABQ", "mb-AAAAAAAAAAAAAAAAAAAABg")
        }
        "settle-accepted-after-lost-reply" | "settle-accepted-repeated" => batch(
            "mp-AAAAAAAAAAAAAAAAAAAABw",
            "mb-AAAAAAAAAAAAAAAAAAAACA",
            1,
            14_000,
        ),
        "settlement-refused" => return Err(Error::SettlementRefused),
        "before-edit-discard" => batch(
            "mp-AAAAAAAAAAAAAAAAAAAACQ",
            "mb-AAAAAAAAAAAAAAAAAAAACg",
            1,
            12_000,
        ),
        "unsettled-earlier-batch-discard" => {
            changed(2, "mp-AAAAAAAAAAAAAAAAAAAACQ", "mb-AAAAAAAAAAAAAAAAAAAACg")
        }
        "settle-discarded" | "settle-discarded-repeated" => batch(
            "mp-AAAAAAAAAAAAAAAAAAAACw",
            "mb-AAAAAAAAAAAAAAAAAAAADA",
            2,
            14_000,
        ),
        "nothing-at-first-position" => nothing(None, false),
        "assignment-not-current" => return Err(Error::AssignmentNotCurrent),
        "mail-closed" | "permission-missing" | "sign-in-needed" | "clock-wrong" | "unknown"
        | "fonso-elsewhere" | "pending" => Outcome::Wait,
        _ => panic!("unexpected case: {name}"),
    })
}
