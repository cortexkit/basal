use rusqlite::{Connection, params};

// Keep both branches as exact probes of undo_denials_install_scope.
macro_rules! denied {
    ($id:expr, $version:expr) => {
        concat!(
            "EXISTS (SELECT 1 FROM undo_denials d WHERE d.install_id=",
            $id,
            " AND d.scope='all_versions' AND d.scope_version IS NULL
             UNION ALL SELECT 1 FROM undo_denials d WHERE d.install_id=",
            $id,
            " AND d.scope='one_version' AND d.scope_version=",
            $version,
            ")"
        )
    };
}
pub(crate) use denied;

pub(crate) const RUN_DENIED: &str = "Undo denied the run's installation";

macro_rules! run_denied {
    ($run:expr) => {
        concat!(
            "EXISTS (SELECT 1 FROM undo_denied_runs dr WHERE dr.run_id=",
            $run,
            ")"
        )
    };
}
pub(crate) use run_denied;

// Approval rows can later change installation for the very same version.
pub(crate) fn is_run_denied(conn: &Connection, run_id: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(concat!("SELECT ", run_denied!("?1")))?
        .query_row([run_id], |row| row.get(0))
}

/// A denial follows the installation identity, not the flow or approval row.
pub(crate) fn is_denied(
    conn: &Connection,
    install_id: &str,
    version: u32,
) -> rusqlite::Result<bool> {
    conn.prepare_cached(concat!("SELECT ", denied!("?1", "?2")))?
        .query_row(params![install_id, version], |row| row.get(0))
}

// Insert after the exchange receipt, using the removal's position in the validated effects.
#[cfg(test)]
pub(super) fn insert(
    tx: &rusqlite::Transaction<'_>,
    exchange_id: &str,
    position: i64,
    removal: &super::RemovalRecord,
) -> rusqlite::Result<()> {
    let (scope, version) = removal.scope.sql_fields();
    tx.prepare_cached(
        "INSERT INTO undo_denials(exchange_id,position,flow_id,install_id,scope,scope_version)
         VALUES (?1,?2,?3,?4,?5,?6)",
    )?
    .execute(params![
        exchange_id,
        position,
        removal.flow_id,
        removal.install_id,
        scope,
        version.map(std::num::NonZeroU32::get),
    ])?;
    // A Catalog pin takes precedence over current version-level identities.
    // Include old approvals and instance pins, not just the serving version.
    tx.prepare_cached(&format!(
        "WITH work AS (
            SELECT run_id,flow_version FROM live_runs WHERE flow_id=?3
            UNION ALL
            SELECT r.run_id,r.flow_version FROM run_history r WHERE r.flow_id=?3 AND (
                EXISTS(SELECT 1 FROM obligations o WHERE o.run_id=r.run_id AND o.state<>'settled')
                OR {pending}
            )
         )
         INSERT INTO undo_denied_runs(exchange_id,position,run_id)
         SELECT ?1,?2,w.run_id FROM work w
         LEFT JOIN catalog_run_installs c ON c.run_id=w.run_id AND c.flow_id=?3
         WHERE (?5 IS NULL OR w.flow_version=?5) AND CASE WHEN c.run_id IS NOT NULL
             THEN c.install_id=?4
             ELSE EXISTS(SELECT 1 FROM instance_install_ids p
                         WHERE p.flow_id=?3 AND p.version=w.flow_version AND p.install_id=?4)
               OR EXISTS(SELECT 1 FROM installs i
                         WHERE i.flow_id=?3 AND i.version=w.flow_version AND i.install_id=?4
                           AND (i.state='approved' OR i.approved_at IS NOT NULL)) END",
        pending = crate::run_readers::RETIREMENT_PENDING,
    ))?
    .execute(params![
        exchange_id,
        position,
        removal.flow_id,
        removal.install_id,
        version.map(std::num::NonZeroU32::get),
    ])?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn fixture_denial(
    tx: &rusqlite::Transaction<'_>,
    flow: &str,
    install_id: &str,
    version: u32,
    all_versions: bool,
) -> crate::Result<()> {
    use super::{RemovalDisposition, RemovalRecord, RemovalScope, RemovalSource};

    let version = std::num::NonZeroU32::new(version).unwrap();
    let scope = if all_versions {
        RemovalScope::AllVersions {}
    } else {
        RemovalScope::OneVersion { version }
    };
    let exchange = format!("undo-{flow}");
    tx.execute(
        "INSERT INTO undo_exchanges VALUES (?1,?1,10,20,zeroblob(32))",
        [&exchange],
    )?;
    insert(
        tx,
        &exchange,
        0,
        &RemovalRecord {
            source: RemovalSource::DenialOnly {
                install_id: install_id.into(),
                scope,
            },
            flow_id: flow.into(),
            install_id: install_id.into(),
            scope,
            version,
            catalog: false,
            retirement: false,
            disposition: RemovalDisposition::DenialOnly,
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        restore_at_rest::undo::{RemovalDisposition, RemovalRecord, RemovalScope, RemovalSource},
        runtime_authorization_regressions::connection,
    };

    #[test]
    fn undo_denial_records_every_disposition_without_coalescing_removals() {
        use RemovalDisposition::{Confirmed, DefiniteFailure, DenialOnly, Unknown, Waiting};

        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        tx.execute(
            "INSERT INTO undo_exchanges VALUES ('new','run',10,20,zeroblob(32))",
            [],
        )
        .unwrap();
        let version = std::num::NonZeroU32::new(1).unwrap();
        let scope = RemovalScope::OneVersion { version };
        for (disposition, position) in [Confirmed, Waiting, Unknown, DefiniteFailure, DenialOnly]
            .into_iter()
            .zip(0..5)
        {
            let source = if disposition == DenialOnly {
                RemovalSource::DenialOnly {
                    install_id: "old".into(),
                    scope,
                }
            } else {
                RemovalSource::LocalJob { seq: position + 1 }
            };
            insert(
                &tx,
                "new",
                position,
                &RemovalRecord {
                    source,
                    flow_id: "flow".into(),
                    install_id: "old".into(),
                    scope,
                    version,
                    catalog: false,
                    retirement: false,
                    disposition,
                },
            )
            .unwrap();
        }
        tx.commit().unwrap();
        let denials = conn.query_row("SELECT count(*) FROM undo_denials WHERE install_id='old' AND scope='one_version' AND scope_version=1", [], |r| r.get::<_, u32>(0)).unwrap();
        assert_eq!(denials, 5);
        assert!(is_denied(&conn, "old", 1).unwrap());
        assert!(!is_denied(&conn, "old", 2).unwrap());
        assert!(!is_denied(&conn, "new-install", 1).unwrap());
        let plan = conn
            .prepare(concat!("EXPLAIN QUERY PLAN SELECT ", denied!("?1", "?2")))
            .unwrap()
            .query_map(params!["old", 1], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            plan.iter()
                .filter(|line| line.starts_with("SEARCH d ")
                    && line.contains("undo_denials_install_scope")
                    && line.contains("scope_version=?"))
                .count(),
            2,
            "{plan:?}"
        );
    }
}
