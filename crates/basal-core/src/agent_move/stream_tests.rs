use serde_json::json;

use super::*;
use crate::agent_move::tests::{AGENT, migrated, populate};

fn sample() -> Vec<u8> {
    let conn = migrated();
    populate(&conn);
    crate::agent_move::encode(&conn, AGENT, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .unwrap()
        .unwrap()
}

/// Rewrites one record of a stream through `edit`, keeping the framing.
fn edited(bytes: &[u8], index: usize, edit: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut edit = Some(edit);
    let mut out = Vec::new();
    for (i, body) in frames(bytes).unwrap().into_iter().enumerate() {
        let mut value: Value = serde_json::from_slice(body).unwrap();
        let body = if i == index {
            (edit.take().unwrap())(&mut value);
            canonical(&value)
        } else {
            body.to_vec()
        };
        out.extend((body.len() as u32).to_be_bytes());
        out.extend(body);
    }
    out
}

#[test]
fn the_header_comes_first_and_is_canonical() {
    let bytes = sample();
    let header = header(&bytes).unwrap();
    assert_eq!(header["format"], FORMAT);
    assert_eq!(header["agent"], AGENT);
    assert_eq!(
        header["counts"],
        json!({"flow":3,"generation":1,"history":1,"instance":1,"kv":1,"queued_event":1,"snapshot":1})
    );
    let first = frames(&bytes).unwrap()[0];
    assert_eq!(
        first,
        canonical(&serde_json::from_slice(first).unwrap()).as_slice()
    );
    // Encoding the same rows again gives the same bytes.
    assert_eq!(bytes, sample());
}

#[test]
fn an_unknown_format_is_incompatible_before_anything_else_is_read() {
    let bytes = edited(&sample(), 0, |h| h["format"] = json!("basal-flows/3"));
    assert_eq!(
        decode(&bytes),
        Err(DecodeError::Incompatible {
            found: "basal-flows/3".into()
        })
    );
    // Even a stream that is damaged past its header is judged by its header.
    let mut cut_short = bytes.clone();
    cut_short.truncate(cut_short.len() - 3);
    assert!(matches!(
        decode(&cut_short),
        Err(DecodeError::Incompatible { .. })
    ));
}

fn instance_frame(bytes: &[u8]) -> usize {
    frames(bytes)
        .unwrap()
        .iter()
        .position(|body| serde_json::from_slice::<Value>(body).unwrap()["kind"] == "instance")
        .unwrap()
}

fn with_instance_end(format: &str, expires_at: Option<Value>) -> Vec<u8> {
    let bytes = edited(&sample(), 0, |h| h["format"] = json!(format));
    edited(
        &bytes,
        instance_frame(&bytes),
        |instance| match expires_at {
            Some(end) => instance["expires_at"] = end,
            None => {
                instance.as_object_mut().unwrap().remove("expires_at");
            }
        },
    )
}

#[test]
fn both_move_formats_keep_finite_instance_ends() {
    let deadline = 123_456_789;
    for format in ["basal-flows/1", "basal-flows/2"] {
        let staged = decode(&with_instance_end(format, Some(json!(deadline)))).unwrap();
        assert_eq!(
            staged.of_kind("instance").next().unwrap()["expires_at"].as_i64(),
            Some(deadline)
        );
    }
}

#[test]
fn only_v2_decodes_a_null_instance_end_to_the_storage_bound() {
    let legacy = with_instance_end("basal-flows/1", Some(Value::Null));
    assert!(
        matches!(decode(&legacy), Err(DecodeError::Damaged(message)) if message.contains("expires_at"))
    );

    let ongoing = with_instance_end("basal-flows/2", Some(Value::Null));
    let staged = decode(&ongoing).unwrap();
    assert_eq!(
        staged.of_kind("instance").next().unwrap()["expires_at"].as_i64(),
        Some(crate::templates::NO_INSTANCE_END)
    );
}

#[test]
fn both_move_formats_refuse_missing_or_invalid_instance_ends() {
    for format in ["basal-flows/1", "basal-flows/2"] {
        for end in [
            None,
            Some(json!("never")),
            Some(json!(true)),
            Some(json!({})),
            Some(json!(1.5)),
            Some(json!(9223372036854775807_i64)),
            Some(json!(9223372036854775808_u64)),
        ] {
            let result = decode(&with_instance_end(format, end.clone()));
            assert!(
                matches!(result, Err(DecodeError::Damaged(ref message)) if message.contains("expires_at")),
                "{format} with {end:?}: {result:?}"
            );
        }
    }
}

#[test]
fn only_v2_accepts_an_original_creation_incarnation_on_an_instance() {
    let bytes = sample();
    let at = instance_frame(&bytes);
    let marked = edited(&bytes, at, |instance| {
        instance["creation_missing"] = json!(1)
    });
    let staged = decode(&marked).unwrap();
    assert_eq!(
        staged.of_kind("instance").next().unwrap()["creation_missing"],
        1
    );

    let v1 = edited(&marked, 0, |header| header["format"] = json!(FORMAT_V1));
    assert!(
        matches!(decode(&v1), Err(DecodeError::Damaged(message)) if message.contains("creation_missing"))
    );
    for bad in [
        Value::Null,
        json!(true),
        json!(false),
        json!(-1),
        json!(0),
        json!(2),
        json!(0.5),
        json!("1"),
        json!([]),
        json!({}),
    ] {
        let invalid = edited(&bytes, at, |instance| {
            instance["creation_missing"] = bad.clone()
        });
        assert!(
            matches!(decode(&invalid), Err(DecodeError::Damaged(message)) if message.contains("creation_missing")),
            "accepted {bad}"
        );
    }
    let invalid = edited(&bytes, 1, |flow| flow["creation_missing"] = json!(1));
    assert!(
        matches!(decode(&invalid), Err(DecodeError::Damaged(message)) if message.contains("creation_missing"))
    );
}

#[test]
fn a_stale_creation_marker_leaves_the_unmarked_v2_stream_unchanged() {
    let conn = migrated();
    populate(&conn);
    conn.execute("UPDATE template_instances SET incarnation=2", [])
        .unwrap();
    let encode = || {
        crate::agent_move::encode(&conn, AGENT, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .unwrap()
            .unwrap()
    };
    let bytes = encode();
    let staged = decode(&bytes).unwrap();
    assert!(
        !staged
            .of_kind("instance")
            .next()
            .unwrap()
            .contains_key("creation_missing")
    );
    conn.execute(
        "INSERT INTO meta(key,value) VALUES('creation_missing:remind-at_0011223344556677','1')",
        [],
    )
    .unwrap();
    assert_eq!(encode(), bytes);
}

#[test]
fn changed_version_bytes_no_longer_match_their_code_hash() {
    let bytes = edited(&sample(), 1, |flow| {
        flow["versions"][0]["script"] = json!("// another script\n");
    });
    assert!(matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("code hash")));
}

#[test]
fn a_member_this_build_does_not_know_is_refused() {
    let bytes = edited(&sample(), 1, |flow| flow["future_column"] = json!(1));
    assert!(matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("future_column")));
    let bytes = edited(&sample(), 1, |flow| {
        flow.as_object_mut().unwrap().remove("owner");
    });
    assert!(matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("owner")));
}

#[test]
fn a_truncated_stream_or_wrong_counts_are_damaged() {
    let bytes = sample();
    assert!(matches!(
        decode(&bytes[..bytes.len() - 1]),
        Err(DecodeError::Damaged(_))
    ));
    let bytes = edited(&sample(), 0, |h| h["counts"]["kv"] = json!(2));
    assert!(matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("kv")));
}

#[test]
fn a_stream_past_its_cap_is_refused() {
    let mut writer = Writer::new();
    let big = "x".repeat(1024 * 1024);
    let mut refused = None;
    for _ in 0..70 {
        if let Err(message) = writer.frame(&json!({"kind":"kv","value":big})) {
            refused = Some(message);
            break;
        }
    }
    assert!(refused.unwrap().contains("64 MiB"));
    assert!(writer.bytes.len() as u64 <= STREAM_CAP);
}

#[test]
fn records_of_another_agent_or_flow_are_refused() {
    // A flow owned by someone else.
    let bytes = edited(&sample(), 1, |flow| flow["owner"] = json!("agent_other"));
    assert!(matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("agent_other")));
    // A kv entry, instance or history row for a flow the stream doesn't carry.
    let records: Vec<Value> = frames(&sample())
        .unwrap()
        .into_iter()
        .map(|b| serde_json::from_slice(b).unwrap())
        .collect();
    for kind in ["kv", "instance", "history", "snapshot"] {
        let at = records.iter().position(|r| r["kind"] == kind).unwrap();
        let bytes = edited(&sample(), at, |r| r["flow_id"] = json!("f-elsewhere"));
        assert!(
            matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("f-elsewhere")),
            "{kind}"
        );
    }
    let at = records
        .iter()
        .position(|r| r["kind"] == "generation")
        .unwrap();
    let bytes = edited(&sample(), at, |r| r["agent_id"] = json!("agent_other"));
    assert!(matches!(decode(&bytes), Err(DecodeError::Damaged(m)) if m.contains("agent_other")));
}

/// An agent can have its own instance of a package beside the copy a persona
/// ensures. The copy itself still can't be defined twice.
#[test]
fn an_instance_beside_the_ensured_copy_of_its_package_is_read() {
    const INSTANCE_ID: &str = "remind-at_0011223344556677";
    let conn = migrated();
    populate(&conn);
    let copy = crate::packages::instance_id("remind-at", AGENT);
    conn.execute_batch(&format!(
        "INSERT INTO flows(flow_id,owner,package,created_at) VALUES ('{copy}','{AGENT}','remind-at',1);
         INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,event_seq,kv_epoch)
           VALUES ('{copy}','remind-at','{AGENT}','on',1,1,1);"
    ))
    .unwrap();
    let bytes = crate::agent_move::encode(&conn, AGENT, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .unwrap()
        .unwrap();
    let staged = decode(&bytes).unwrap();
    let mut ids = staged.flow_ids();
    ids.sort();
    let mut expected = vec!["f-alpha", "f-beta", INSTANCE_ID, copy.as_str()];
    expected.sort_unstable();
    assert_eq!(ids, expected);

    let records: Vec<Value> = frames(&bytes)
        .unwrap()
        .into_iter()
        .map(|b| serde_json::from_slice(b).unwrap())
        .collect();
    let at = |kind: &str| {
        records
            .iter()
            .position(|r| r["kind"] == kind && r["flow_id"] == INSTANCE_ID)
            .unwrap()
    };
    let twice = edited(&bytes, at("flow"), |r| r["flow_id"] = json!(copy));
    assert!(matches!(decode(&twice), Err(DecodeError::Damaged(m)) if m.contains("twice")));
    let no_instance = edited(&bytes, at("instance"), |r| r["flow_id"] = json!("f-alpha"));
    assert!(
        matches!(decode(&no_instance), Err(DecodeError::Damaged(m)) if m.contains("ordinary flow"))
    );
}
