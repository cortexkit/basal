use basal_host::identity_watch::AgentIdentity;
use rusqlite::{Connection, params};

use super::live_versions;
use crate::{Result, runtime_authorization_regressions::TestRuntime};

const AGENT: &str = "retiring";
type Versions = Vec<(String, u32, bool)>;

fn retired_live_versions_sql(conn: &Connection) -> Result<Versions> {
    Ok(conn.prepare(
        "WITH busy(flow_id,version) AS (
            SELECT flow_id,flow_version FROM live_runs
            UNION SELECT h.flow_id,h.flow_version FROM run_history h JOIN obligations o USING(run_id) WHERE o.state<>'settled'
         )
         SELECT i.flow_id,i.version,COALESCE(f.approved_version=i.version,0)
         FROM installs i JOIN flows f USING(flow_id)
         WHERE i.author=?1 AND i.revoked_at IS NULL AND (i.state IN ('validated','approved') OR
             (i.state='superseded' AND (i.flow_id,i.version) IN (SELECT flow_id,version FROM busy)))
         UNION ALL
         SELECT i.flow_id,i.version,COALESCE(f.approved_version=i.version,0)
         FROM instance_install_ids i JOIN flows f USING(flow_id)
         WHERE f.package IS NOT NULL AND f.owner=?1 AND (f.approved_version=i.version OR
             ((i.flow_id,i.version) IN (SELECT flow_id,version FROM busy) AND NOT EXISTS (
                 SELECT 1 FROM instance_revocations r WHERE r.flow_id=i.flow_id AND r.version=i.version)))
         ORDER BY 1,2",
    )?.query_map([AGENT], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn flow(
    conn: &Connection,
    id: &str,
    owner: &str,
    packaged: bool,
    current: Option<u32>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO flows(flow_id,created_at,owner,package,approved_version) VALUES (?1,0,?2,?3,?4)",
        params![id, owner, packaged.then_some("registered"), current],
    )?;
    Ok(())
}

fn own(conn: &Connection, id: &str, version: u32, author: &str, state: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
         VALUES (?1,?2,zeroblob(32),'{}','return 0',?3,?4,0,?5)",
        params![id, version, author, state, (state != "validated").then_some("ref")],
    )?;
    Ok(())
}

fn pin(conn: &Connection, id: &str, version: u32) -> Result<()> {
    conn.execute(
        "INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES (?1,?2,?3)",
        params![id, version, format!("{id}-{version}")],
    )?;
    Ok(())
}

fn snapshot(conn: &Connection, id: &str, version: u32) -> Result<i64> {
    Ok(conn.query_row(
        "INSERT INTO run_snapshots(flow_id,flow_version,code_hash,script,manifest)
         VALUES (?1,?2,zeroblob(32),'return 1','{}') RETURNING snapshot_id",
        params![id, version],
        |r| r.get(0),
    )?)
}

fn retaining_run(conn: &Connection, id: &str, version: u32, settled: Option<bool>) -> Result<()> {
    let snap = snapshot(conn, id, version)?;
    let run = format!("{id}-{version}");
    if let Some(settled) = settled {
        conn.execute(
            "INSERT INTO run_history(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,
                 admitted_at,admit_seq,ended_at,state,result_size,call_counts,writes_sent,tokens_charged,
                 cost_microusd,broken,activation_count,script_started,phase,deadline_exempt,history_lost,commit_seq)
             VALUES (?1,?2,?3,?4,'t','manual','{}',0,?4,1,'failed',0,'{}',1,0,0,0,1,1,'closed',0,0,?4)",
            params![run, id, version, snap],
        )?;
        let (state, settled_at) = if settled {
            ("settled", Some(1))
        } else {
            ("open", None)
        };
        conn.execute(
            "INSERT INTO obligations(run_id,position,state,audit_at,detail,receipt_unknown,settled_at)
             VALUES (?1,0,?2,0,'{}',?3,?4)",
            params![run, state, settled, settled_at],
        )?;
    } else {
        conn.execute(
            "INSERT INTO live_runs(run_id,flow_id,flow_version,snapshot_id,trigger_id,trigger_kind,trigger,
                 attempt,admitted_at,admit_seq,admit_epoch,admit_segment,admit_offset,deadline_ms,
                 self_input,params_input,grant_guards,end_instance)
             VALUES (?1,?2,?3,?4,'t','manual','{}',0,0,?4,1,0,0,0,'{}','{}','[]',0)",
            params![run, id, version, snap],
        )?;
    }
    Ok(())
}

#[test]
fn retirement_reads_authored_and_owned_versions_with_retained_work_before_revoking() {
    let fixture = TestRuntime::new();
    let rt = &fixture.rt;
    rt.store().write(|tx| {
        flow(tx, "authored", "other", false, Some(1))?;
        own(tx, "authored", 1, AGENT, "approved")?;
        flow(tx, "another-author", AGENT, false, Some(1))?;
        own(tx, "another-author", 1, "other", "approved")?;
        flow(tx, "revoked-own", AGENT, false, Some(1))?;
        own(tx, "revoked-own", 1, AGENT, "approved")?;
        flow(tx, "own-work", AGENT, false, None)?;
        own(tx, "own-work", 1, AGENT, "superseded")?;
        own(tx, "own-work", 2, AGENT, "superseded")?;
        own(tx, "own-work", 3, AGENT, "validated")?;
        retaining_run(tx, "own-work", 1, None)?;
        retaining_run(tx, "own-work", 2, Some(true))?;

        flow(tx, "duplicate", AGENT, true, Some(1))?;
        own(tx, "duplicate", 1, AGENT, "approved")?;
        pin(tx, "duplicate", 1)?;
        flow(tx, "packaged-author", "other", true, Some(1))?;
        own(tx, "packaged-author", 1, AGENT, "approved")?;
        pin(tx, "packaged-author", 1)?;
        flow(tx, "instance", AGENT, true, Some(4))?;
        for version in 1..=5 {
            pin(tx, "instance", version)?;
            tx.execute(
                "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                 VALUES ('registered',?1,zeroblob(32),'{}','return 1',0)",
                [version],
            )?;
        }
        retaining_run(tx, "instance", 1, None)?;
        retaining_run(tx, "instance", 2, Some(false))?;
        retaining_run(tx, "instance", 3, None)?;
        retaining_run(tx, "instance", 5, Some(true))?;
        tx.execute_batch(
            "UPDATE installs SET revoked_at=1 WHERE flow_id='revoked-own';
             UPDATE flows SET removed=1 WHERE flow_id='own-work';
             UPDATE installs SET install_id='authored-id' WHERE flow_id='authored';
             INSERT INTO revoked_install_ids(install_id) VALUES ('authored-id'),('instance-2');
             INSERT INTO template_instances(flow_id,params,grant_guards,current_version,expires_at)
                 VALUES ('instance','{}','[]',4,0);
             INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
                 VALUES ('instance',3,'already revoked',1),('instance',4,'already revoked',1);",
        )?;
        Ok(())
    }).unwrap();

    rt.store()
        .read(|c| {
            let actual = live_versions(c, AGENT)?;
            assert_eq!(actual, retired_live_versions_sql(c)?);
            assert_eq!(
                actual,
                [
                    ("authored", 1, true),
                    ("duplicate", 1, true),
                    ("duplicate", 1, true),
                    ("instance", 1, false),
                    ("instance", 2, false),
                    ("instance", 4, true),
                    ("own-work", 1, false),
                    ("own-work", 3, false),
                    ("packaged-author", 1, true),
                ]
                .map(|(id, version, approved)| (id.to_owned(), version, approved))
            );
            Ok(())
        })
        .unwrap();

    rt.observe_agent_identity(AGENT, AgentIdentity::Retired)
        .unwrap();
    rt.store()
        .read(|c| {
            let revoked = c
                .prepare(
                    "SELECT flow_id,version FROM installs WHERE revoked_reason='agent_retired'
             UNION ALL SELECT flow_id,version FROM instance_revocations WHERE reason='agent_retired'
             ORDER BY 1,2",
                )?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                revoked,
                [
                    ("authored", 1),
                    ("duplicate", 1),
                    ("instance", 1),
                    ("instance", 2),
                    ("own-work", 1),
                    ("own-work", 3),
                    ("packaged-author", 1),
                ]
                .map(|(id, version)| (id.to_owned(), version))
            );
            let current: Option<u32> = c.query_row(
                "SELECT approved_version FROM flows WHERE flow_id='instance'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(
                current, None,
                "retirement clears even an already-revoked current instance"
            );
            Ok(())
        })
        .unwrap();
}
