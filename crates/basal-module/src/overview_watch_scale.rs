use super::*;
use std::time::Instant;

/// Ended reminders and watches, which stay stored.
const ENDED: i64 = 10_000;

fn seed(f: &Fixture) {
    let store = f.module.rt.store();
    store.write(|tx| {
        let package = "scale-template";
        for n in 0..551 {
            let id = format!("scale-{n:03}");
            let template = n % 7 == 0;
            let removed_at = (n >= 182).then_some(T0 - n);
            let owner = if n % 2 == 0 { "agent_watch".to_owned() } else { format!("agent_scale_{}", n % 3) };
            let audience = if n % 41 == 0 {
                json!({"kind":"workspace","id":format!("workspace_{}", n % 3)})
            } else if n % 3 == 0 {
                json!({"kind":"global"})
            } else {
                json!({"kind":"agent","id":owner})
            };
            let mut manifest = json!({"id":id,"version":1,"title":"Synthetic flow","purpose":"Exercise phone overview at store scale.","explanation":"No external effects.","trigger":{"events":[{"module":"plexus","name":"pull_request_review","version":1}]},"audience":audience,"sinks":[{"agent":"$audience","digest_max":"piggyback"}],"ops":[]});
            if n % 37 == 1 {
                manifest.as_object_mut().unwrap().remove("audience");
                manifest["sinks"][0]["agent"] = json!("scale-agent-0");
            }
            if template {
                manifest["display"] = json!({"name":["Copy for {agent}"]});
            }
            let removed = removed_at.is_some();
            tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at,removed,removed_at,package) VALUES (?1,?2,'enabled',1,?3,?4,?5,?6)",
                rusqlite::params![id, owner, T0, removed, removed_at, template.then_some(package)])?;
            if n == 0 {
                let mut package_manifest = manifest.clone();
                package_manifest["id"] = json!(package);
                tx.execute("INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at) VALUES (?1,1,zeroblob(32),?2,'return 1;',?3)", rusqlite::params![package, package_manifest.to_string(), T0])?;
                tx.execute("INSERT INTO package_approvals(package,version,code_hash,state,install_id) VALUES (?1,1,zeroblob(32),'approved','scale-approval')", [package])?;
            }
            if template {
                tx.execute("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES (?1,'{}','[]',?2)", rusqlite::params![id, T0 + 60_000])?;
            }
            tx.execute("INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approved_at,approval_ref,approval_kind) VALUES (?1,1,zeroblob(32),?2,'return 1;',?3,'approved',?4,?4,'synthetic','card')",
                rusqlite::params![id, manifest.to_string(), owner, T0])?;
        }
        for n in 0..ENDED {
            let id = format!("ended-{n:05}");
            let owner = if n % 2 == 0 { "agent_watch" } else { "agent_scale_1" };
            tx.execute("INSERT INTO flows(flow_id,owner,state,approved_version,created_at,removed,removed_at,package) VALUES (?1,?2,'enabled',1,?3,1,?4,?5)",
                rusqlite::params![id, owner, T0, T0 - 1_000 - n, package])?;
            tx.execute("INSERT INTO template_instances(flow_id,params,grant_guards,expires_at) VALUES (?1,'{}','[]',?2)", rusqlite::params![id, T0])?;
        }
        // Give flow.list something to report in each of its fields.
        tx.execute_batch(
            r#"UPDATE installs SET install_check_error='synthetic check' WHERE flow_id LIKE '%3';
             INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,decided_at,attempt)
               SELECT 'card-'||flow_id,flow_id,1,code_hash,author,'{}','approved','operator',1,2,1 FROM installs WHERE flow_id LIKE '%5';
             INSERT INTO flow_grant_losses(flow_id,provider,grant_key,grant_label,echoable,run_id,version,state,next_poll_at,lost_at)
               SELECT flow_id,'plexus','grant-'||s.column1,'Read',1,'run',1,s.column2,0,0
               FROM installs, (VALUES (1,'polling'),(2,'stopped'),(3,'cleared')) s WHERE flow_id LIKE '%7';
             INSERT INTO instance_install_ids(flow_id,version,install_id)
               SELECT flow_id,1,'install-'||flow_id FROM flows WHERE package IS NOT NULL;
             INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
               SELECT flow_id,1,'synthetic',1 FROM flows WHERE package IS NOT NULL AND flow_id LIKE '%4';
             UPDATE package_approvals SET catalog_held=1,catalog='{"code":"catalog_unreachable","stale_since_ms":5}';"#,
        )?;
        // The three heaviest flows have 49,419, 20,000, and 16,000 runs.
        // The deadline streaks exercise health's scan past a single recent run.
        tx.execute_batch(
            "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
               SELECT flow_id,version,code_hash,script,manifest FROM installs ORDER BY flow_id;
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<530667),
             assigned AS (SELECT n, CASE WHEN n<=49419 THEN 1 WHEN n<=69419 THEN 2
                          WHEN n<=85419 THEN 3 ELSE 4+(n%549) END AS sid FROM seq)
             INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,admitted_at,admit_seq,ended_at,state,error_kind,result_size,call_counts,writes_sent,tokens_charged,cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
               SELECT printf('run-%06d',n),s.flow_id,1,sid,'test','schedule','{}',n,n,n+1,'failed','deadline',0,'{}',0,0,0,0,1,1,'done',0,0,n
               FROM assigned JOIN run_snapshots s ON s.snapshot_id=sid;
             INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,self_input,params_input,grant_guards,end_instance,history_lost)
               SELECT printf('live-%d',snapshot_id),flow_id,1,snapshot_id,'test','schedule','{}',1,600000,600000+snapshot_id,0,0,0,86400000,'null','null','[]',0,snapshot_id%2
               FROM run_snapshots WHERE snapshot_id<=6;",
        )?;
        Ok(())
    }).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "seeds production-sized SQLite history and prints timings"]
async fn overview_production_scale() {
    let catalog = MockCatalog::standard();
    for n in 0..3 {
        catalog.name_workspace(&format!("workspace_{n}"), &format!("Workspace {n}"));
        catalog.add_named_agent(&format!("agent_scale_{n}"), &format!("scale-agent-{n}"));
    }
    catalog.place_agent("agent_watch", "workspace_0");
    let f = Fixture::with_catalog(catalog);
    seed(&f);
    let mut harness = f.harness().await;
    let route = route(&mut harness, 1, Principal::Direct, "ckdesk", true).await;
    for (label, params, count) in [
        ("default", Value::Null, 183),
        ("include_removed", json!({"include_removed":true}), 233),
        ("agent_id", json!({"agent_id":"agent_watch"}), 0),
    ] {
        let start = Instant::now();
        let corr = request(&mut harness, route, "flow.overview", params).await;
        let frame = harness.read_reply(route, corr).await;
        let elapsed = start.elapsed();
        let answer: Value = serde_json::from_slice(&frame.body).unwrap();
        let reply = &answer["result"];
        let flows = reply["flows"]
            .as_array()
            .unwrap_or_else(|| panic!("{answer}"));
        if count != 0 {
            assert_eq!(flows.len(), count);
            assert_eq!(reply["removed_count"], 369 + ENDED);
        }
        assert!(flows.iter().any(|flow| flow["state"] == "needs_reconcile"));
        eprintln!(
            "overview {label}: {elapsed:.3?} ({} rows, sha256 {:x})",
            flows.len(),
            Sha256::digest(frame.body)
        );
    }
    let start = Instant::now();
    let reply = f
        .module
        .handle(&crate::caller::Caller::Operator, "flow.list", json!({}))
        .unwrap();
    let elapsed = start.elapsed();
    let bytes = reply.to_string();
    let flows = reply["flows"].as_array().unwrap();
    assert_eq!(flows.len() as i64, 552 + ENDED);
    for field in [
        "install_hold",
        "grant_losses",
        "install_checks",
        "install_cards",
    ] {
        let shown = |flow: &Value| !matches!(&flow[field], Value::Null) && flow[field] != json!([]);
        assert!(flows.iter().any(shown), "no flow shows {field}");
    }
    eprintln!(
        "list: {elapsed:.3?} ({} rows, {} bytes, sha256 {:x})",
        flows.len(),
        bytes.len(),
        Sha256::digest(&bytes)
    );
    let start = Instant::now();
    let watch = request(&mut harness, route, "flow.overview_watch", Value::Null).await;
    let initial = snapshot(&mut harness, watch).await;
    eprintln!("watch snapshot: {:.3?}", start.elapsed());
    cancel(&mut harness, route, watch).await;

    let start = Instant::now();
    let watch = request(&mut harness, route, "flow.overview_watch", Value::Null).await;
    let read = request(&mut harness, route, "flow.overview", Value::Null).await;
    for _ in 0..2 {
        let frame = next(&mut harness).await;
        let elapsed = start.elapsed();
        let answer: Value = serde_json::from_slice(&frame.body).unwrap();
        match frame.header.corr {
            corr if corr == watch => {
                assert_eq!(answer, initial);
                eprintln!("concurrent watch snapshot: {elapsed:.3?}");
            }
            corr if corr == read => {
                assert_eq!(answer["result"], initial["body"]);
                eprintln!("concurrent overview reply: {elapsed:.3?}");
            }
            corr => panic!("unexpected correlation {corr}"),
        }
    }
    cancel(&mut harness, route, watch).await;
    let start = Instant::now();
    assert_eq!(f.module.rt.flow_health().unwrap().len() as i64, 552 + ENDED);
    eprintln!("flow.health runtime: {:.3?}", start.elapsed());
    harness.shutdown().await;
}
