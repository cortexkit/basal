use basal_core::template_menu::{ListFacts, Offer};
use serde_json::{Value, json};

use super::list;
use crate::ops::FlowListText;

const HOUR: i64 = 60 * 60 * 1000;
const DAY: i64 = 24 * HOUR;
/// Noon, 60 days after the Unix epoch.
const NOW: i64 = 60 * DAY + 12 * HOUR;

fn text(flows: Value, list_text: &FlowListText) -> String {
    list(
        &json!({"flows":flows}),
        list_text,
        NOW,
        &jiff::tz::TimeZone::UTC,
    )
}

fn on(id: &str) -> Value {
    json!({"flow_id":id,"state":"enabled","approved_version":2,"last_run":null})
}

fn off(id: &str, by: &str, reason: &str, at: i64) -> Value {
    json!({"flow_id":id,"state":"disabled","approved_version":2,"last_run":null,
        "disabled":{"by":by,"reason":reason,"at":at}})
}

fn with(mut flow: Value, fields: Value) -> Value {
    for (key, value) in fields.as_object().unwrap() {
        flow[key] = value.clone();
    }
    flow
}

fn copy(package: &str, values: Value) -> ListFacts {
    ListFacts {
        package: Some(package.into()),
        values,
        ..ListFacts::default()
    }
}

#[test]
fn only_what_the_agent_should_notice_has_a_line_of_its_own() {
    let mut list_text = FlowListText {
        names: [
            ("report".to_owned(), "Morning report".to_owned()),
            ("feed_1".to_owned(), "News of acme/shop".to_owned()),
        ]
        .into(),
        notes: [("once_1".to_owned(), "Order filters".to_owned())].into(),
        ..FlowListText::default()
    };
    let once = ListFacts {
        next_due_ms: Some(NOW + 9 * HOUR),
        once: true,
        ..copy("remind-at", json!({"note":"Order filters"}))
    };
    list_text.facts = [
        ("once_1".to_owned(), once),
        ("feed_1".to_owned(), copy("feed", json!({}))),
        (
            "old-unapproved".to_owned(),
            ListFacts {
                off_since_ms: Some(DAY),
                ..ListFacts::default()
            },
        ),
    ]
    .into();
    let failed = json!({"last_run":{"state":"failed","ended_at":NOW - HOUR,"error_kind":"script","error":"TypeError: no items"}});
    let flows = json!([
        off("mine", "owner", "disabled by request", NOW - DAY),
        off("old", "operator", "too loud", NOW - 31 * DAY),
        off("recent", "operator", "too loud", NOW - 29 * DAY),
        with(off("off-failed", "auto", "too many runs", NOW), failed.clone()),
        {"flow_id":"old-unapproved","state":"unapproved","approved_version":null,"last_run":null},
        on("stock-check"),
        on("report"),
        with(on("digest"), failed.clone()),
        with(on("feed_1"), json!({"last_run":{"state":"cancelled","ended_at":NOW - HOUR}})),
        with(on("held"), json!({"install_hold":{"reason":"catalog_status_stale"}})),
        with(on("asks"), json!({"needs_reconcile":true})),
        with(on("newer"), json!({"pending_version":3})),
        // Long ago, but it still waits for the person.
        with(off("old-pending", "operator", "too loud", DAY), json!({"pending_version":3})),
        {"flow_id":"new","state":"unapproved","approved_version":null,"pending_version":1,"last_run":null},
        on("once_1"),
    ]);
    assert_eq!(
        text(flows, &list_text),
        "Yours (times in UTC):\n\
         - once_1: today at 21:00, \"Order filters\"\n\
         - asks: a run needs the person's decision\n\
         - held: on hold: catalog status stale\n\
         - new: waiting for approval\n\
         - newer: v3 waits for approval\n\
         - old-pending: off: too loud; v3 waits for approval\n\
         - digest: failed today at 11:00: TypeError: no items\n\
         - feed_1 (News of acme/shop): cancelled today at 11:00\n\
         - off-failed: off: too many runs\n\
         - recent: off: too loud\n\
         Running well: Morning report, stock-check.\n\
         Off: mine, old, old-unapproved.\n\
         Details of one: flow_ids."
    );
}

#[test]
fn at_most_ten_of_the_flows_that_are_off_are_named() {
    let flows: Vec<_> = (0..13)
        .map(|n| {
            off(
                &format!("off-{n:02}"),
                "owner",
                "disabled by request",
                NOW - n * DAY,
            )
        })
        .collect();
    assert_eq!(
        text(json!(flows), &FlowListText::default()),
        "Off: off-00, off-01, off-02, off-03, off-04, off-05, off-06, off-07, off-08, off-09 and 3 more.\n\
         Details of one: flow_ids."
    );
}

#[test]
fn flows_with_the_same_name_show_what_tells_them_apart() {
    let watch = |branch: &str| copy("watch", json!({"repo":"acme/shop","branch":branch}));
    let names = ["w1", "w2", "p1", "p2", "single"].map(|id| {
        let name = match id {
            "w1" | "w2" => "Tests of acme/shop",
            "p1" | "p2" => "Price check",
            _ => "Stock check",
        };
        (id.to_owned(), name.to_owned())
    });
    let long = "release/with-a-very-long-name";
    let list_text = FlowListText {
        names: names.into(),
        facts: [
            ("w1".to_owned(), watch("main")),
            ("w2".to_owned(), watch(long)),
            ("p1".to_owned(), ListFacts::default()),
            ("p2".to_owned(), ListFacts::default()),
        ]
        .into(),
        ..FlowListText::default()
    };
    let flows = json!(["w1", "w2", "p1", "p2", "single"].map(on));
    assert_eq!(
        text(flows, &list_text).lines().next().unwrap(),
        "Running well: Price check (p1), Price check (p2), Stock check, \
         Tests of acme/shop (branch main), Tests of acme/shop (branch release/with-a-very-long…)."
    );
}

#[test]
fn the_offers_and_the_flows_of_others_follow_also_without_flows() {
    let offer = |id: &str, words: Option<&str>, params: &[(&str, bool)]| Offer {
        id: id.into(),
        words: words.map(Into::into),
        params: params
            .iter()
            .map(|(name, needed)| ((*name).to_owned(), *needed))
            .collect(),
    };
    let list_text = FlowListText {
        others: vec!["Shipment news (Mango)".into(), "stock-news".into()],
        offers: vec![
            offer(
                "daily",
                Some("once a day"),
                &[("at", false), ("note", true)],
            ),
            offer("plain", None, &[]),
        ],
        ..FlowListText::default()
    };
    assert_eq!(
        text(json!([]), &list_text),
        "No automations.\n\
         Also write to you: Shipment news (Mango), stock-news.\n\
         Start with instantiate (* = needed):\n\
         - daily: once a day (at, note*)\n\
         - plain\n\
         Details of one: flow_ids."
    );
    assert_eq!(text(json!([]), &FlowListText::default()), "No automations.");
}

#[test]
fn a_flow_that_came_with_a_move_says_why_it_waits_however_long() {
    let why = "It came along when its Fonso moved here and doesn't run yet, because its approval card has no answer yet. The person finds the card under Approvals.";
    let list_text = FlowListText {
        waiting: [("watch".to_owned(), why.to_owned())].into(),
        ..FlowListText::default()
    };
    let line = |by: &str, reason: &str| {
        let mut flow = off("watch", by, reason, DAY);
        flow["state"] = json!("unapproved");
        flow["approved_version"] = Value::Null;
        text(json!([flow]), &list_text)
    };
    assert_eq!(
        line("move", why),
        format!("Yours:\n- watch: off: {why}\nDetails of one: flow_ids.")
    );
    assert_eq!(
        line("operator", "too loud"),
        "Off: watch.\nDetails of one: flow_ids."
    );
}

#[test]
fn the_details_of_a_flow_leave_nothing_out() {
    let note = format!("remind {}", "é".repeat(493));
    let values = json!({"at":"1970-03-03T13:00:00Z","note":note});
    let list_text = FlowListText {
        detailed: true,
        names: [("copy_1".to_owned(), "Order filters".to_owned())].into(),
        facts: [
            (
                "copy_1".to_owned(),
                ListFacts {
                    next_due_ms: Some(NOW + DAY),
                    ..copy("check-in", values.clone())
                },
            ),
            (
                "digest".to_owned(),
                ListFacts {
                    events: true,
                    ..ListFacts::default()
                },
            ),
        ]
        .into(),
        settable: [("copy_1".to_owned(), "check-in".to_owned())].into(),
        templates: vec!["Watch (watch): Watch it.".into()],
        ..FlowListText::default()
    };
    let flows = json!([
        with(
            on("copy_1"),
            json!({"expires_at":NOW + 2 * DAY,"pending_version":3})
        ),
        with(
            on("digest"),
            json!({"last_run":{"run_id":"run-9","state":"failed","ended_at":NOW - HOUR,"error_kind":"script","error":"TypeError: no items"}})
        ),
        with(
            off("mine", "owner", "disabled by request", NOW - DAY),
            json!({"last_run":{"run_id":"run-2","state":"succeeded","ended_at":NOW - 2 * HOUR}})
        ),
        with(on("gone"), json!({"over":"expired"})),
    ]);
    assert_eq!(
        text(flows, &list_text),
        format!(
            "Order filters (copy_1): on, next run tomorrow at 12:00. Version 2. Version 3 waits for approval. Made from check-in with params {values}. Ends 1970-03-04 at 12:00. No run yet. To change settings, instantiate check-in without expires_in; omitted params use their defaults.\n\
             digest: on, starts on events. Version 2. Last run failed today at 11:00 (run-9): script: TypeError: no items.\n\
             mine: off (you stopped it). Version 2. Last run succeeded today at 10:00 (run-2).\n\
             gone: ended (expired). Version 2. No run yet.\n\
             Times are in UTC.\n\
             Watch (watch): Watch it."
        )
    );
    let nothing = FlowListText {
        detailed: true,
        ..FlowListText::default()
    };
    assert_eq!(text(json!([]), &nothing), "No flows.");
}

#[test]
fn says_what_a_restore_did() {
    let paused = "This automation was brought back from a backup and stays off until it's resumed.";
    let returned = "This Fonso was on another computer and came back without the newer data. Resume it if it should run here.";
    let unapproved = with(
        off("package-copy", "restore", paused, NOW - HOUR),
        json!({"state":"unapproved","approved_version":null}),
    );
    let list = text(
        json!([
            off("restored", "restore", paused, NOW - HOUR),
            off("returned", "operator", returned, NOW - HOUR),
            unapproved,
        ]),
        &FlowListText::default(),
    );
    for line in [
        format!("- restored: off: {paused}"),
        format!("- returned: off: {returned}"),
        format!("- package-copy: off: {paused}"),
    ] {
        assert!(list.contains(&line), "{line} in {list}");
    }
    let missed = "It may already have been sent, so it was not sent again.";
    let details = text(
        json!([with(
            off("reminder", "operator", "missed", NOW),
            json!({"over":"expired","over_reason":missed}),
        )]),
        &FlowListText {
            detailed: true,
            ..FlowListText::default()
        },
    );
    assert!(
        details.starts_with(&format!("reminder: ended. {missed} Version 2.")),
        "{details}"
    );
}
