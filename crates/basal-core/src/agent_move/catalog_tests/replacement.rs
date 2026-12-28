use super::*;
use crate::replacement_decision::ReplacementDecision;
use crate::replacement_stop;

const AT: i64 = 1200;

fn apply(rt: &Runtime) {
    let decision = ReplacementDecision::from_registration(Some("test-machine"), Some(10)).unwrap();
    rt.store().apply_replacement(decision.as_ref(), AT).unwrap();
}

fn stop(rt: &Runtime) -> Option<replacement_stop::Stop> {
    rt.store()
        .read(|c| replacement_stop::read(c, &instance_id(PACKAGE, AGENT)))
        .unwrap()
}

#[test]
fn stopped_catalog_intent_without_a_flow_exports_an_ordinary_pause() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    pending(rt, 1);
    let before = rt.store().read(|c| fingerprint(c, AGENT)).unwrap();
    apply(rt);
    let staged = cut(rt, CUT);
    assert_eq!(count(rt, "SELECT count(*) FROM flows"), 0);
    assert_eq!(rt.store().read(|c| fingerprint(c, AGENT)).unwrap(), before);
    let copy = staged.of_kind("catalog_copy").next().unwrap();
    assert_eq!(
        copy["flow"],
        json!({
            "created_at": AT, "disabled_by": "operator:operator", "disabled_reason": "paused", "disabled_at": AT,
        })
    );

    let installed = runtime();
    let rt = &installed.rt;
    roots(rt, 1, Some((1, 1, false)));
    receive(rt, &staged);
    assert_eq!(stop(rt), None, "no stop key crosses the stream");
    assert_eq!(
        text(
            rt,
            "SELECT state||':'||disabled_by||':'||removed FROM flows"
        ),
        ["disabled:operator:operator:1"]
    );
    approve(rt, 2, false);
    assert_eq!(
        text(
            rt,
            "SELECT state||':'||disabled_by||':'||removed FROM flows"
        ),
        ["disabled:operator:operator:0"]
    );
    assert_eq!(
        count(rt, "SELECT count(*) FROM schedules WHERE state='active'"),
        0
    );

    let absent = runtime();
    let rt = &absent.rt;
    assert_eq!(
        rt.store()
            .read(|c| copies_without_package(c, &staged))
            .unwrap(),
        [instance_id(PACKAGE, AGENT)]
    );
    receive(rt, &staged);
    assert_eq!(
        text(rt, "SELECT intent||':'||removed_by FROM catalog_copies"),
        ["off:catalog"]
    );
    assert_eq!(
        count(
            rt,
            "SELECT count(*) FROM flows WHERE removed=0 OR approved_version IS NOT NULL"
        ),
        0
    );
    assert_eq!(
        count(rt, "SELECT count(*) FROM schedules WHERE state='active'"),
        0
    );
    assert_eq!(stop(rt), None);
}

#[test]
fn staged_catalog_placeholder_keeps_its_persons_stop_and_new_replacement_key() {
    let source = runtime();
    let rt = &source.rt;
    roots(rt, 1, Some((1, 1, false)));
    approve(rt, 1, false);
    rt.store().write(|tx| {
        tx.execute("UPDATE flows SET state='disabled',disabled_by='operator:local',disabled_reason='paused',disabled_at=7", [])?;
        Ok(())
    }).unwrap();
    let staged = cut(rt, CUT);

    let destination = runtime();
    let rt = &destination.rt;
    roots(rt, 1, Some((1, 1, false)));
    rt.store().write(|tx| {
        tx.execute("INSERT INTO agent_move_cuts(cut_id,agent_id,side,step,refs,updated_at) VALUES (?1,?2,'receiver','imported','[]',1400)", params![CUT, AGENT])?;
        Ok(())
    }).unwrap();
    apply(rt);
    receive(rt, &staged);
    assert!(stop(rt).unwrap().replacement);
    assert_eq!(
        text(
            rt,
            "SELECT state||':'||disabled_by||':'||removed FROM flows"
        ),
        ["disabled:operator:local:1"]
    );
    // The placeholder already has disable fields for a subsequent cut.
    let onward = cut(rt, BACK);
    let flow = &onward.of_kind("catalog_copy").next().unwrap()["flow"];
    assert_eq!(flow["disabled_by"], "operator:local");
    assert_eq!(flow["disabled_at"], 7);
    rt.store().write(|tx| lift(tx, AGENT, BACK, AT)).unwrap();
    approve(rt, 2, false);
    assert_eq!(
        text(
            rt,
            "SELECT state||':'||disabled_by||':'||removed FROM flows"
        ),
        ["disabled:operator:local:0"]
    );
    assert_eq!(
        count(rt, "SELECT count(*) FROM schedules WHERE state='active'"),
        0
    );
    assert!(stop(rt).unwrap().replacement);
}

#[test]
fn fresh_catalog_arrival_replaces_a_stopped_first_use_intent() {
    let source = runtime();
    roots(&source.rt, 1, Some((1, 1, false)));
    approve(&source.rt, 1, false);
    let staged = cut(&source.rt, CUT);

    let destination = runtime();
    let rt = &destination.rt;
    roots(rt, 1, Some((1, 1, false)));
    pending(rt, 1);
    apply(rt);
    assert!(stop(rt).unwrap().replacement);
    assert_eq!(count(rt, "SELECT count(*) FROM flows"), 0);
    receive(rt, &staged);
    assert_eq!(stop(rt), None);
    approve(rt, 2, false);
    assert_eq!(
        text(rt, "SELECT state FROM flows WHERE removed=0"),
        ["enabled"]
    );
}
