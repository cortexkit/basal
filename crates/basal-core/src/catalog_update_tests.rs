use super::*;

#[test]
fn catalog_update_reconciles_after_a_local_hold_ends() {
    let scratch = crate::test_support::timestamp_scratch("catalog-update", "hold");
    let store =
        crate::Store::open(scratch.join("store.db"), crate::Durability::throwaway()).unwrap();
    let schedule = SchedulerConfig::default();
    store.write(|tx| {
        // The runtime adds these tables when it starts.
        tx.execute_batch(crate::run_store_sql::DDL)?;
        for version in [1, 2] {
            let manifest = json!({"id":"updates","version":version,"purpose":"Test version updates",
                "trigger":{"schedule":{"interval":"1h"}},"status":["agent"]}).to_string();
            tx.execute("INSERT INTO catalog_installs (package,version,item_id,incarnation,code_hash,script,manifest,state_epoch,op_kinds,generation,installed)
                VALUES ('updates',?1,'item','fixture',zeroblob(32),'return 1;',?2,0,'[]',?1,?1=2)", params![version, manifest])?;
        }
        tx.execute("INSERT INTO flows(flow_id,owner,approved_version,created_at,package) VALUES
            ('live','agent',1,0,'updates'),('off','off-agent',1,0,'updates'),('deferred','moving-agent',1,0,'updates')", [])?;
        tx.execute("INSERT INTO catalog_copies (flow_id,agent_id,package,intent,intent_seq,version,approved_card_id,serving_install_id,detach_deferred) VALUES
            ('live','agent','updates','on',1,1,'original','grant',NULL),
            ('off','off-agent','updates','off',1,1,'original','grant',NULL),
            ('deferred','moving-agent','updates','on',1,1,'original','grant','moving'),
            ('awaiting','new-agent','updates','on',1,NULL,NULL,NULL,NULL)", [])?;
        tx.execute("INSERT INTO agent_move_holds(agent_id,kind,cut_id,at) VALUES ('agent','frozen','cut',1000)", [])?;
        Ok(())
    }).unwrap();

    store
        .write(|tx| {
            assert!(!replace_approved_copies(tx, "updates", 2_000, &schedule)?);
            assert_eq!(
                tx.query_row("SELECT count(*) FROM catalog_copy_history", [], |r| r
                    .get::<_, u32>(0))?,
                0
            );
            assert_eq!(
                tx.query_row("SELECT count(*) FROM schedules", [], |r| r.get::<_, u32>(0))?,
                0
            );
            assert_eq!(
                tx.query_row(
                    "SELECT count(*) FROM catalog_copies WHERE version=1",
                    [],
                    |r| r.get::<_, u32>(0)
                )?,
                3
            );
            Ok(())
        })
        .unwrap();

    store.write(|tx| {
        agent_move::lift_with_schedule(tx, "agent", "cut", 3_000, &schedule)?;
        assert_eq!(tx.query_row("SELECT c.version,f.approved_version FROM catalog_copies c JOIN flows f USING(flow_id) WHERE flow_id='live'", [], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, u32>(1)?)))?, (2, 2));
        assert_eq!(tx.query_row("SELECT version FROM schedules WHERE flow_id='live' AND state='active'", [], |r| r.get::<_, u32>(0))?, 2);
        assert_eq!(tx.query_row("SELECT via,from_version FROM catalog_copy_history WHERE flow_id='live'", [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)))?, ("no_growth".into(), 1));
        Ok(())
    }).unwrap();
    drop(store);
    std::fs::remove_dir_all(scratch).unwrap();
}
