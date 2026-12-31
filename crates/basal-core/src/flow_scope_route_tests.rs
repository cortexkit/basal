//! What the queries for one flow or one version choose, and what they read.
use super::*;

/// One flow for each way to hold or to lose a route. Every table that the
/// candidate query reads decides at least one of them. The clock stands at 10.
pub(super) const EVERY_KIND: &str = r#"
PRAGMA foreign_keys=OFF;

-- Flows with their own versions.
INSERT INTO flows(flow_id,approved_version,created_at,removed) VALUES
    ('own',1,0,0),('own-unapproved',NULL,0,0),('own-replaced',2,0,0),('own-idle',2,0,0),
    ('own-unanswered',2,0,0),('own-owed',2,0,0),('own-settled',2,0,0),('own-revoked',1,0,0),
    ('own-revoked-id',1,0,0),('own-removed',1,0,1);
INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,revoked_at,install_id)
    SELECT flow_id,1,zeroblob(32),'{}','','operator',
        CASE WHEN approved_version IS NOT NULL THEN 'ref' END,
        CASE approved_version WHEN 1 THEN 'approved' WHEN 2 THEN 'superseded' ELSE 'validated' END,
        0,CASE WHEN flow_id<>'own-unanswered' THEN 1 END,CASE WHEN flow_id='own-revoked' THEN 1 END,flow_id||'-1'
    FROM flows;
INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,install_id)
    SELECT flow_id,2,zeroblob(32),'{}','','operator','ref','approved',0,1,flow_id||'-2'
    FROM flows WHERE approved_version=2;
INSERT INTO revoked_install_ids(install_id) VALUES('own-revoked-id-1');

-- Instances of a registered package. Version 2 still waits for its approval.
INSERT INTO package_versions(package,version,script,manifest,code_hash,registered_at) VALUES
    ('pack',1,'','{}',zeroblob(32),0),('pack',2,'','{}',zeroblob(32),0);
INSERT INTO package_approvals(package,version,code_hash,state,install_id) VALUES
    ('pack',1,zeroblob(32),'approved','pack-1'),('pack',2,zeroblob(32),'pending','pack-2');
INSERT INTO flows(flow_id,owner,approved_version,created_at,package) VALUES
    ('instance','ALF',1,0,'pack'),('instance-bound','ALF',1,0,'pack'),('instance-expired','ALF',1,0,'pack'),
    ('instance-pending','ALF',2,0,'pack'),('instance-pending-idle','ALF',2,0,'pack'),('instance-revoked','ALF',1,0,'pack');
INSERT INTO instance_install_ids(flow_id,version,install_id)
    SELECT flow_id,approved_version,flow_id||'-1' FROM flows WHERE package='pack';
INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES
    ('instance-bound','{}','[]',11),('instance-expired','{}','[]',10);
INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES('instance-revoked',1,'test',1);

-- Instances of a Catalog template, and copies of a Catalog flow.
INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed) VALUES
    ('template',1,'t','i',zeroblob(32),'','{"params":{}}',1,'[]',1,0),('template',2,'t','i',zeroblob(32),'','{"params":{}}',1,'[]',1,1),
    ('gone',1,'g','i',zeroblob(32),'','{"params":{}}',1,'[]',1,0),('flow',1,'f','i',zeroblob(32),'','{}',1,'[]',1,1);
INSERT INTO flows(flow_id,owner,approved_version,created_at,package) VALUES
    ('template','ALF',NULL,0,'template'),('template-moved','ALF',NULL,0,'template'),('template-gone','ALF',NULL,0,'gone'),
    ('copy','ALF',1,0,'flow'),('copy-card','BEA',1,0,'flow'),('copy-off','CID',1,0,'flow'),
    ('copy-detached','DOT',1,0,'flow'),('copy-retired','EVE',1,0,'flow');
INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES
    ('template',2,'template-2'),('template-moved',1,'moved-1'),('template-moved',2,'moved-2'),('template-gone',1,'gone-1');
INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version) VALUES
    ('template','{}','[]',11,2),('template-moved','{}','[]',11,2),('template-gone','{}','[]',11,1);
INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_card_id,approved_via,serving_install_id,detach_generation) VALUES
    ('copy','flow','ALF','on',0,1,NULL,'catalog_install','copy-a',NULL),
    ('copy-card','flow','BEA','on',0,1,'card',NULL,'card-b',NULL),
    ('copy-off','flow','CID','off',0,1,'card',NULL,'off-a',NULL),
    ('copy-detached','flow','DOT','on',0,1,'card',NULL,'detached-b',7),
    ('copy-retired','flow','EVE','on',0,1,'card',NULL,'retired-a',NULL);
INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms) VALUES('EVE','retired',1);

-- Runs that still work on an older version or under an older install.
INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,
        admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
    SELECT 'live-'||value,value,1+(value='instance-pending'),1,'t','manual','{}',0,0,key,1,0,0,0,'{}','{}','[]',0
    FROM json_each('["own-replaced","own-unanswered","instance-pending","template-moved","copy-card","copy-detached"]');
INSERT INTO catalog_run_installs(run_id,flow_id,install_id) VALUES
    ('live-copy-card','copy-card','card-a'),('live-copy-detached','copy-detached','detached-a');
INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,
        result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
    SELECT 'ended-'||value,value,1,1,'t','manual','{}',0,key,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,1
    FROM json_each('["own-owed","own-settled"]');
INSERT INTO obligations(run_id,position,state,audit_at,detail,receipt_unknown,settled_at) VALUES
    ('ended-own-owed',0,'open',0,'{}',0,NULL),('ended-own-settled',0,'settled',0,'{}',1,1);
"#;

/// 200 more flows of their own, instances and Catalog copies, all with a run.
pub(super) const OTHER_FLOWS: &str = r#"
CREATE TEMP TABLE more AS
    WITH RECURSIVE more(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM more WHERE n<200) SELECT n FROM more;
INSERT INTO flows(flow_id,owner,approved_version,created_at,package)
    SELECT 'more-own-'||n,NULL,1,0,NULL FROM more
    UNION ALL SELECT 'more-instance-'||n,'A'||n,1,0,'pack' FROM more
    UNION ALL SELECT 'more-copy-'||n,'A'||n,1,0,'flow' FROM more;
INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,approval_ref,state,installed_at,approved_at,install_id)
    SELECT 'more-own-'||n,1,zeroblob(32),'{}','','operator','ref','approved',0,1,'more-own-'||n FROM more;
INSERT INTO instance_install_ids(flow_id,version,install_id)
    SELECT 'more-instance-'||n,1,'more-instance-'||n FROM more;
INSERT INTO catalog_copies(flow_id,package,agent_id,intent,intent_seq,version,approved_via,serving_install_id)
    SELECT 'more-copy-'||n,'flow','A'||n,'on',0,1,'catalog_install','more-copy-'||n FROM more;
INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,
        admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance)
    SELECT 'live-'||flow_id,flow_id,1,1,'t','manual','{}',0,0,100,1,0,0,0,'{}','{}','[]',0
    FROM flows WHERE flow_id GLOB 'more-*';
INSERT INTO catalog_run_installs(run_id,flow_id,install_id)
    SELECT 'live-more-copy-'||n,'more-copy-'||n,'more-copy-'||n FROM more;
"#;

#[test]
fn a_flow_keeps_exactly_the_routes_that_the_query_for_all_flows_gives_it() {
    let c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    let kept = |now: i64, flow: &str| {
        let all: std::collections::HashSet<_> = source::all(&c, now)
            .unwrap()
            .iter()
            .filter(|candidate| candidate.flow == flow)
            .map(source::Candidate::route_key)
            .collect();
        assert_eq!(source::route_keys(&c, now, flow).unwrap(), all, "{flow}");
        all.len()
    };
    let expected = [
        ("copy", 1),
        ("copy-card", 2),
        ("copy-detached", 1),
        ("copy-off", 0),
        ("copy-retired", 0),
        ("instance", 1),
        ("instance-bound", 1),
        ("instance-expired", 0),
        ("instance-pending", 1),
        ("instance-pending-idle", 0),
        ("instance-revoked", 0),
        ("own", 1),
        ("own-idle", 1),
        ("own-owed", 2),
        ("own-removed", 0),
        ("own-replaced", 2),
        ("own-revoked", 0),
        ("own-revoked-id", 0),
        ("own-settled", 1),
        ("own-unanswered", 1),
        ("own-unapproved", 0),
        ("template", 1),
        ("template-gone", 0),
        ("template-moved", 2),
    ];
    let flows: Vec<String> = c
        .prepare("SELECT flow_id FROM flows ORDER BY flow_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(flows, expected.map(|(flow, _)| flow));
    for (flow, routes) in expected {
        assert_eq!(kept(10, flow), routes, "{flow}");
    }
    // Once the bound instances have expired, their routes end too.
    for flow in ["instance-bound", "template", "template-moved"] {
        assert_eq!(kept(11, flow), 0, "{flow}");
    }
    assert_eq!(kept(10, "no-such-flow"), 0);
}

#[test]
fn a_version_has_exactly_the_candidate_that_the_query_for_all_flows_gives_it() {
    let c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    let flows: Vec<String> = c
        .prepare("SELECT flow_id FROM flows")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    // In the second round, every instance that can expire has expired.
    for (now, expected) in [(10, 18), (11, 14)] {
        let all = source::all(&c, now).unwrap();
        assert_eq!(all.len(), expected);
        // Each flow is asked for with its own Catalog installs and with those
        // of others, and without one.
        let mut installs: Vec<_> = all.iter().filter_map(|a| a.catalog_install()).collect();
        installs.extend(["off-a", "detached-b", "retired-a", "own-1"]);
        let installs: Vec<_> = installs.into_iter().map(Some).chain([None]).collect();
        let mut found = 0;
        for flow in &flows {
            for version in 1..=3 {
                for install in &installs {
                    let mut same = all.iter().filter(|a| {
                        a.flow == *flow && a.version == version && a.catalog_install() == *install
                    });
                    let one = source::one(&c, now, flow, version, *install).unwrap();
                    assert_eq!(one.as_ref(), same.next(), "{flow} {version} {install:?}");
                    assert_eq!(same.next(), None, "{flow} {version} {install:?}");
                    found += usize::from(one.is_some());
                }
            }
        }
        assert_eq!(found, all.len(), "every candidate can be asked for");
    }
    // A run is served by the install it was admitted under.
    let run = |run: &str| {
        source::for_run(&c, 10, "copy-card", 1, run)
            .unwrap()
            .map(|candidate| candidate.install)
    };
    assert_eq!(run("live-copy-card").as_deref(), Some("card-a"));
    assert_eq!(run("no-such-run"), None);
}

/// Counts SQLite's own steps, because the rows that a query throws away
/// inside SQLite never reach a counter in Rust.
#[test]
fn other_flows_add_no_step_to_the_queries_for_one() {
    let mut c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    let steps = Arc::new(AtomicU64::new(0));
    let counted = steps.clone();
    c.progress_handler(
        1,
        Some(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    let asked = [
        ("own-replaced", 1, None),
        ("own-owed", 1, None),
        ("instance-bound", 1, None),
        ("template-moved", 1, None),
        ("copy-card", 1, Some("card-a")),
    ];
    let measure = || {
        asked.map(|(flow, version, install)| {
            // Once to compile the statements, once to count.
            [false, true].map(|_| {
                steps.store(0, Ordering::Relaxed);
                assert!(
                    source::one(&c, 10, flow, version, install)
                        .unwrap()
                        .is_some()
                );
                let one = steps.swap(0, Ordering::Relaxed);
                assert!(!source::route_keys(&c, 10, flow).unwrap().is_empty());
                (one, steps.load(Ordering::Relaxed))
            })[1]
        })
    };
    let few = measure();
    assert!(few.iter().all(|(one, keys)| *one > 0 && *keys > 0));
    c.execute_batch(OTHER_FLOWS).unwrap();
    assert_eq!(source::all(&c, 10).unwrap().len(), 18 + 3 * 200);
    assert_eq!(measure(), few);

    // Grow the queried flow's history without adding any open obligations.
    c.execute_batch(
        "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,
              result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
         SELECT 'old-owed-'||n,'own-owed',1,1,'t','manual','{}',0,n,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,n
         FROM (WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<4000) SELECT n FROM seq)",
    )
    .unwrap();
    assert_eq!(measure(), few);
}

#[test]
fn dispatch_steps_do_not_grow_with_other_flows_open_obligations() {
    let mut c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    let cases = [
        ("own-replaced", 1, None),
        ("instance-pending", 2, None),
        ("template-moved", 1, Some("moved-1")),
        ("copy-card", 1, Some("card-a")),
        ("copy-detached", 1, Some("detached-a")),
    ];
    let steps = Arc::new(AtomicU64::new(0));
    let counted = steps.clone();
    c.progress_handler(
        1,
        Some(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    let measure = || {
        cases.map(|(flow, version, install)| {
            let run = format!("live-{flow}");
            let query = || source::catalog_dispatch(&c, 10, flow, version, &run).unwrap();
            let expected = install.map(|_| {
                source::for_run(&c, 10, flow, version, &run)
                    .unwrap()
                    .unwrap()
            });
            assert_eq!(query(), expected, "{flow}");
            assert_eq!(
                expected
                    .as_ref()
                    .map(|candidate| candidate.install.as_str()),
                install
            );
            steps.store(0, Ordering::Relaxed);
            assert_eq!(query(), expected, "{flow}");
            steps.load(Ordering::Relaxed)
        })
    };

    let few = measure();
    assert!(few.iter().all(|count| *count > 0));
    c.execute_batch(OTHER_FLOWS).unwrap();
    c.execute_batch(
        "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,
              result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
         SELECT 'closed-'||flow_id,flow_id,1,1,'t','manual','{}',0,1,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,1
         FROM flows WHERE flow_id GLOB 'more-*';
         INSERT INTO obligations(run_id,position,state,audit_at,detail,receipt_unknown,settled_at)
         SELECT run_id,0,'open',0,'{}',0,NULL FROM run_history WHERE run_id GLOB 'closed-more-*';",
    )
    .unwrap();
    assert_eq!(measure(), few);
}

#[test]
fn standing_projections_keep_independent_current_and_required_flags() {
    use crate::standing::{self, SCOPE_KEPT, SCOPE_SERVING};

    let c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    c.execute_batch(OTHER_FLOWS).unwrap();
    c.execute_batch(
        "UPDATE package_approvals SET catalog_held=1 WHERE package='pack' AND version=1",
    )
    .unwrap();
    let read = |sql: &str, flow: &str| {
        c.prepare_cached(sql)
            .unwrap()
            .query_map(rusqlite::params![10, flow], standing::scope_row)
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };

    let serving = read(SCOPE_SERVING, "copy-card");
    assert_eq!(serving.len(), 1);
    assert_eq!(serving[0].install, "card-b");
    assert!(serving[0].current);

    let kept = read(SCOPE_KEPT, "copy-card");
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].install, "card-a");
    assert!(kept[0].required && !kept[0].current);

    let all = standing::scope_all(&c, 10).unwrap();
    let mut matching = all.iter().filter(|row| row.flow == "more-copy-1");
    let both = matching.next().unwrap();
    assert!(both.current && both.required);
    assert!(matching.next().is_none());

    let held = read(SCOPE_SERVING, "instance");
    assert_eq!(held.len(), 1);
    assert!(held[0].held && held[0].approved && !held[0].revoked);

    assert!(read(SCOPE_SERVING, "instance-pending").is_empty());
    let pending = read(SCOPE_KEPT, "instance-pending");
    assert_eq!(pending.len(), 1);
    assert!(pending[0].required && !pending[0].approved);
}

#[test]
fn scope_reads_no_script_and_serving_reads_no_work() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let mut c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            column_name: "script",
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    assert_eq!(source::all(&c, 10).unwrap().len(), 18);
    assert!(source::one(&c, 10, "own", 1, None).unwrap().is_some());
    assert!(
        source::for_run(&c, 10, "copy-card", 1, "live-copy-card")
            .unwrap()
            .is_some()
    );
    assert_eq!(source::route_keys(&c, 10, "copy-card").unwrap().len(), 2);

    c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name: "live_runs" | "run_history" | "obligations" | "catalog_run_installs",
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    for flow in ["own", "instance", "template", "copy"] {
        let rows = c
            .prepare_cached(crate::standing::SCOPE_SERVING)
            .unwrap()
            .query_map(rusqlite::params![10, flow], crate::standing::scope_row)
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.len(), 1, "{flow}");
    }
}

#[test]
fn waiting_catalog_scope_keeps_work_identity_but_not_serving_authority() {
    use crate::standing::{self, SCOPE_SERVING};

    let c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    c.execute_batch(
        "UPDATE catalog_installs SET awaiting_local_check=1 WHERE installed=1;
         UPDATE catalog_run_installs SET install_id='card-b' WHERE run_id='live-copy-card';
         UPDATE live_runs SET flow_version=2 WHERE run_id='live-template-moved'",
    )
    .unwrap();
    let published = source::all(&c, 10).unwrap();
    let retained = standing::scope_all(&c, 10).unwrap();
    for (flow, version, run) in [
        ("copy-card", 1, "live-copy-card"),
        ("template-moved", 2, "live-template-moved"),
    ] {
        assert!(published.iter().all(|candidate| candidate.flow != flow));
        let row = retained.iter().find(|row| row.flow == flow).unwrap();
        assert!(row.required && !row.current && !row.approved);
        assert!(
            !source::for_run(&c, 10, flow, version, run)
                .unwrap()
                .unwrap()
                .approved
        );
        assert!(
            c.prepare_cached(SCOPE_SERVING)
                .unwrap()
                .query(rusqlite::params![10, flow])
                .unwrap()
                .next()
                .unwrap()
                .is_none()
        );
    }
    // Unrelated waiting history cannot block a checked pin and installed row.
    c.execute_batch("UPDATE catalog_installs SET awaiting_local_check=NOT installed")
        .unwrap();
    assert!(
        source::all(&c, 10)
            .unwrap()
            .iter()
            .any(|candidate| candidate.flow == "template-moved")
    );
}

#[test]
fn retained_catalog_copy_needs_a_checked_installed_row_for_authority() {
    use crate::standing;

    let c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    c.execute_batch(
        "UPDATE catalog_installs SET installed=0 WHERE package='flow';
         INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,
             manifest,state_epoch,op_kinds,generation,installed)
         SELECT package,2,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,2,1
         FROM catalog_installs WHERE package='flow' AND version=1",
    )
    .unwrap();
    let work = || {
        source::for_run(&c, 10, "copy-card", 1, "live-copy-card")
            .unwrap()
            .unwrap()
    };
    assert!(work().approved);

    for update in ["revoked_at=1", "installed=0"] {
        c.execute_batch(&format!(
            "UPDATE catalog_installs SET {update} WHERE package='flow' AND version=2"
        ))
        .unwrap();
        let candidate = work();
        assert!(candidate.required && !candidate.approved);
        assert_eq!(candidate.install, "card-a");
        assert!(
            source::route_keys(&c, 10, "copy-card")
                .unwrap()
                .contains(&candidate.route_key())
        );
        assert!(
            source::all(&c, 10)
                .unwrap()
                .iter()
                .all(|row| row.flow != "copy-card")
        );
        let rows = standing::scope_all(&c, 10).unwrap();
        let retained = rows.iter().find(|row| row.flow == "copy-card").unwrap();
        assert!(!retained.current);
    }
}

#[test]
fn catalog_current_reports_revoked_installed_version_without_changing_review_facts() {
    use crate::standing::{self, Source};

    let c = connection();
    c.execute_batch(EVERY_KIND).unwrap();
    c.execute_batch(
        "UPDATE flows SET approved_version=1 WHERE flow_id='template-moved';
         UPDATE template_instances SET current_version=1 WHERE flow_id='template-moved';
         UPDATE catalog_installs SET installed=0 WHERE package='flow';
         INSERT INTO catalog_installs(package,version,item_id,incarnation,code_hash,script,
             manifest,state_epoch,op_kinds,generation,installed)
         SELECT package,2,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,2,1
         FROM catalog_installs WHERE package='flow' AND version=1",
    )
    .unwrap();
    let cases = [
        ("copy-card", Source::CatalogCopy, "card-b"),
        ("template-moved", Source::CatalogTemplate, "moved-1"),
    ];
    let check = |revoked| {
        for (flow, expected_source, install) in cases {
            let current = standing::serving_current(&c, flow).unwrap().unwrap();
            assert_eq!(current.source, expected_source);
            assert_eq!(current.version, 1);
            assert_eq!(current.install.as_deref(), Some(install));
            assert_eq!(current.revoked, revoked);
            assert!(!current.held);
            let stored = standing::current_for_restore_review(&c, flow)
                .unwrap()
                .unwrap();
            assert!(!stored.revoked && !stored.held);
        }
    };
    check(false);
    c.execute_batch("UPDATE catalog_installs SET revoked_at=1 WHERE installed=1")
        .unwrap();
    check(true);
    c.execute_batch("UPDATE catalog_installs SET awaiting_local_check=1 WHERE installed=1")
        .unwrap();
    check(true);
    c.execute_batch("UPDATE catalog_installs SET installed=0 WHERE installed=1")
        .unwrap();
    for (flow, _, _) in cases {
        assert!(standing::serving_current(&c, flow).unwrap().is_none());
        assert!(
            standing::current_for_restore_review(&c, flow)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn a_flows_end_reads_the_routes_of_no_other_flow() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    seed(rt, "ending", "{}", true);
    for n in 0..20 {
        seed(rt, &format!("other-{n}"), "{}", true);
    }
    let daemon = ScopeDaemon::new(rt);
    let wire: Arc<dyn Transport> = daemon.clone();
    rt.start_flow_scope_authority(&wire);
    source::CANDIDATES_READ.with(|read| read.set(0));
    rt.release_unused_flow_routes_for("ending").unwrap();
    assert_eq!(source::CANDIDATES_READ.with(std::cell::Cell::get), 1);
}

/// A flow that runs every few minutes has tens of thousands of finished runs.
#[test]
fn a_flows_end_does_not_search_its_finished_runs() {
    let c = connection();
    let plan: Vec<String> = c
        .prepare(&format!("EXPLAIN QUERY PLAN {}", source::FLOW_ROUTES))
        .unwrap()
        .query_map(rusqlite::params![0, "flow"], |r| r.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let history: Vec<_> = plan
        .iter()
        .filter(|step| step.contains(" h ") || step.ends_with(" h"))
        .collect();
    assert_eq!(history.len(), 1, "{plan:?}");
    assert!(history[0].contains("(run_id=?)"), "{plan:?}");
    assert!(
        !plan
            .iter()
            .any(|step| step.starts_with("SCAN f") || step.starts_with("SCAN l")),
        "{plan:?}"
    );
}
