//! The routes that stay open when a run of a flow ends.
use super::*;

/// One flow for each way to hold or to lose a route. Every table that the
/// candidate query reads decides at least one of them. The clock stands at 10.
const EVERY_KIND: &str = r#"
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
