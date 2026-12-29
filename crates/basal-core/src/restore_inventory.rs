//! Read-only inventory of current local automations before a store restore.
//!
//! The caller supplies an open SQLite connection and the time it wants
//! `template_instances.expires_at` judged against. This module runs `SELECT`
//! statements only: it opens no transaction, changes no rows, logs nothing and
//! makes no service lookups, so an offline command can use it on a stopped
//! store and the running module can use it through its store's read lock.

use std::fmt;

use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Row};
use sha2::{Digest, Sha256};

/// What a restore of this computer's automation store would put at risk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreLossInventory {
    /// Opaque ids of all current local automations, sorted and never truncated.
    pub ids: Vec<String>,
}

// Flow ids can contain private project names. Keep this domain fixed: the
// service compares the running module's answer with a later offline check.
fn restore_id(flow_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"basal/restore/automation/v1\0");
    digest.update(flow_id.as_bytes());
    format!("{:x}", digest.finalize())
}

/// Why a restore inventory check could not complete.
/// SQLite errors keep their typed `rusqlite::Error` (and its error code) so a
/// caller never has to classify a database failure from message text.
#[derive(Debug)]
pub enum RestoreInventoryError {
    /// A SQLite statement failed or a non-owner column had an unreadable type.
    Sqlite(rusqlite::Error),
    /// Rows were read, but a current automation's owner is missing, malformed
    /// or conflicts with its unresolved pending installs.
    IndeterminateOwnership,
    /// The outgoing store has a vault grant revocation that is still pending.
    PendingRevocation,
}

impl fmt::Display for RestoreInventoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(error) => write!(f, "restore inventory read failed: {error}"),
            Self::IndeterminateOwnership => {
                f.write_str("current automation ownership is indeterminate")
            }
            Self::PendingRevocation => f.write_str("a vault grant revocation is still pending"),
        }
    }
}

impl std::error::Error for RestoreInventoryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            Self::IndeterminateOwnership | Self::PendingRevocation => None,
        }
    }
}

impl From<rusqlite::Error> for RestoreInventoryError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

fn indeterminate_ownership() -> RestoreInventoryError {
    RestoreInventoryError::IndeterminateOwnership
}

/// Checks the outgoing store before replacement. Backoff does not settle a
/// revocation, and a copied row is not exempt merely because of its sequence.
pub fn check_pending_revocations(conn: &Connection) -> Result<(), RestoreInventoryError> {
    let is_table: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
                       WHERE name = 'outbox' AND type = 'table' AND rootpage > 0)",
        [],
        |row| row.get(0),
    )?;
    if !is_table {
        return Err(rusqlite::Error::InvalidQuery.into());
    }
    let pending = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM main.outbox
                        WHERE kind = 'secret.revoke_flow_grants'
                          AND delivered_at IS NULL AND failed_at IS NULL
                          AND bus_published_at IS NULL)",
        [],
        |row| row.get(0),
    )?;
    if pending {
        return Err(RestoreInventoryError::PendingRevocation);
    }
    Ok(())
}

/// Reads an owner/author column without coercing numbers or blobs to text.
fn owner_column(row: &Row<'_>, index: usize) -> Result<Option<String>, RestoreInventoryError> {
    match row.get::<_, SqlValue>(index)? {
        SqlValue::Null => Ok(None),
        SqlValue::Text(text) => Ok(Some(text)),
        _ => Err(indeterminate_ownership()),
    }
}

/// Reads every current local automation. A list of lost Fonsos alone would
/// miss local copies owned by archived Fonsos and can't prove a subset when
/// the service shows only the first 200 ids.
///
/// Current records are `flows` rows that are not removed, not move-away
/// tombstones, not held as moved to another computer, not retired (on the flow
/// or on its resolved Fonso owner), and not expired or revoked template
/// instances. Enabled, disabled and not-yet-approved automations all count,
/// including moved-in flows still waiting for local approval. Frozen or
/// archived agents still keep their local rows and count for review.
///
/// Ownership follows `agent_move_flow_agents` (`flows.owner`, otherwise the
/// single author of its versions), with the single author of unresolved
/// pending installs as the fallback when older unapproved versions left more
/// than one author behind. Unresolved pending authors must not disagree with
/// the resolved owner. A current flow whose owner cannot be determined is an
/// error, never assumed ownerless.
pub fn read_restore_loss_inventory(
    conn: &Connection,
    now_ms: i64,
) -> std::result::Result<RestoreLossInventory, RestoreInventoryError> {
    // Unresolved pending installs are validated, not revoked versions whose
    // card has not been decided any other way (the same condition `flow.list`
    // and the overview use to show a pending version).
    const PENDING: &str = "p.state='validated' AND p.revoked_at IS NULL
        AND NOT EXISTS (SELECT 1 FROM install_cards c
                        WHERE c.flow_id=p.flow_id AND c.version=p.version
                          AND c.state<>'pending')";
    let sql = format!(
        "SELECT f.flow_id, f.owner, a.agent_id,
                (SELECT COUNT(DISTINCT p.author) FROM installs p
                  WHERE p.flow_id=f.flow_id AND {PENDING}),
                (SELECT MIN(p.author) FROM installs p
                  WHERE p.flow_id=f.flow_id AND {PENDING})
         FROM flows f
         LEFT JOIN template_instances t ON t.flow_id=f.flow_id
         LEFT JOIN agent_move_flow_agents a ON a.flow_id=f.flow_id
         WHERE f.removed=0
           AND COALESCE(f.removed_by,'') NOT LIKE 'moved:%'
           AND f.agent_retirement IS NULL
           AND COALESCE(f.disabled_reason,'') <> 'agent_retired'
           AND (t.flow_id IS NULL OR
                (t.expires_at>?1 AND NOT (f.approved_version IS NULL
                     AND EXISTS(SELECT 1 FROM instance_revocations v
                                WHERE v.flow_id=f.flow_id))))
         ORDER BY f.flow_id"
    );

    let mut statement = conn.prepare(&sql)?;
    let mut rows = statement.query([now_ms])?;
    let mut holds = conn.prepare("SELECT kind FROM agent_move_holds WHERE agent_id=?1")?;
    let mut retired =
        conn.prepare("SELECT 1 FROM retired_agent_confirmations WHERE agent_id=?1")?;

    let mut ids = Vec::new();

    while let Some(row) = rows.next()? {
        let flow_id: String = row.get(0)?;
        let flow_owner: Option<String> = owner_column(row, 1)?;
        let view_owner: Option<String> = owner_column(row, 2)?;
        let pending_count: i64 = row.get(3)?;
        let pending_author: Option<String> = owner_column(row, 4)?;

        let owner = match (&flow_owner, &view_owner) {
            (Some(owner), view) => {
                if view.as_deref().is_some_and(|v| v != owner.as_str()) {
                    return Err(indeterminate_ownership());
                }
                owner.clone()
            }
            (None, Some(view_owner)) => view_owner.clone(),
            (None, None) => match (pending_count, &pending_author) {
                (1, Some(author)) => author.clone(),
                _ => return Err(indeterminate_ownership()),
            },
        };
        if owner.is_empty()
            || !(0..=1).contains(&pending_count)
            || (pending_count == 1 && pending_author.as_deref() != Some(owner.as_str()))
        {
            return Err(indeterminate_ownership());
        }

        if let Some(kind) = holds
            .query_row([&owner], |r| r.get::<_, String>(0))
            .optional()?
        {
            match kind.as_str() {
                // Moved to another computer: its automations live there now.
                "moved" => continue,
                // A move freeze in progress or an archive hold: the rows stay
                // here, and their Fonso's residence is uncertain until reopened.
                "frozen" | "archived" => {}
                _ => return Err(indeterminate_ownership()),
            }
        }

        let is_fonso = crate::agent_retirement::is_agent(&owner);
        if is_fonso
            && retired
                .query_row([&owner], |_| Ok(()))
                .optional()?
                .is_some()
        {
            continue;
        }

        ids.push(restore_id(&flow_id));
    }

    ids.sort_unstable();
    Ok(RestoreLossInventory { ids })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Durability, Store};
    use rusqlite::{Transaction, params};

    const NOW: i64 = 50_000;

    fn expected(flows: &[&str]) -> Vec<String> {
        let mut ids: Vec<_> = flows.iter().map(|id| restore_id(id)).collect();
        ids.sort_unstable();
        ids
    }

    struct Fixture {
        store: Option<Store>,
        dir: std::path::PathBuf,
    }

    impl Fixture {
        fn new(tag: &str) -> Self {
            let dir = crate::test_support::timestamp_scratch("restore-inventory", tag);
            let store = Store::open(dir.join("core.db"), Durability::throwaway()).unwrap();
            Self {
                store: Some(store),
                dir,
            }
        }

        fn store(&self) -> &Store {
            self.store.as_ref().unwrap()
        }

        fn read(
            &self,
            now_ms: i64,
        ) -> std::result::Result<RestoreLossInventory, RestoreInventoryError> {
            self.store()
                .read(|conn| Ok(read_restore_loss_inventory(conn, now_ms)))
                .expect("store connection available for test")
        }

        fn seed(&self, f: impl FnOnce(&Transaction)) {
            self.store()
                .write(|tx| {
                    f(tx);
                    Ok(())
                })
                .unwrap();
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.store.take();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn flow(
        tx: &Transaction,
        id: &str,
        owner: Option<&str>,
        approved_version: Option<i64>,
        disabled: bool,
        removed: bool,
        removed_by: Option<&str>,
    ) {
        tx.execute(
            "INSERT INTO flows(flow_id,owner,state,approved_version,created_at,disabled_by,removed,removed_by)
             VALUES (?1,?2,?3,?4,1,?5,?6,?7)",
            params![
                id,
                owner,
                if disabled { "disabled" } else { "enabled" },
                approved_version,
                if disabled { Some("operator:operator") } else { None },
                i64::from(removed),
                removed_by,
            ],
        )
        .unwrap();
    }

    fn install(tx: &Transaction, flow_id: &str, version: i64, author: &str, state: &str) {
        let approval_ref = if state == "validated" {
            None
        } else {
            Some("fixture-approval-ref")
        };
        tx.execute(
            "INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,state,installed_at,approval_ref)
             VALUES (?1,?2,zeroblob(32),'{}','return 1',?3,?4,1,?5)",
            params![flow_id, version, author, state, approval_ref],
        )
        .unwrap();
    }

    fn card(tx: &Transaction, flow_id: &str, version: i64, author: &str, state: &str) {
        tx.execute(
            "INSERT INTO install_cards(card_id,flow_id,version,code_hash,author,card,state,created_at,decided_by,decided_at)
             VALUES (?1,?2,?3,zeroblob(32),?4,'{}',?5,1,?6,?7)",
            params![
                format!("card-{flow_id}-{version}"),
                flow_id,
                version,
                author,
                state,
                if state == "pending" { None } else { Some("operator") },
                if state == "pending" { None } else { Some(2) },
            ],
        )
        .unwrap();
    }

    fn approved_flow(tx: &Transaction, id: &str, owner: &str) {
        flow(tx, id, Some(owner), Some(1), false, false, None);
        install(tx, id, 1, owner, "approved");
    }

    fn hold(tx: &Transaction, agent: &str, kind: &str) {
        tx.execute(
            "INSERT INTO agent_move_holds(agent_id,kind,cut_id,holder,at)
             VALUES (?1,?2,'cut-fixture',?3,1)",
            params![
                agent,
                kind,
                if kind == "frozen" {
                    None
                } else {
                    Some("fixture-destination")
                },
            ],
        )
        .unwrap();
    }

    #[test]
    fn pending_revocation_does_not_depend_on_retry_time_or_payload() {
        let f = Fixture::new("pending-revocation");
        f.seed(|tx| {
            tx.execute_batch(
                "INSERT INTO outbox(at,kind,flow_id,body,retry_at,delivered_at,failed_at,bus_published_at)
                 VALUES (1,'secret.revoke_flow_grants','private','not json',0,1,NULL,NULL),
                        (2,'secret.revoke_flow_grants','private','not json',0,NULL,1,NULL),
                        (3,'secret.revoke_flow_grants','private','not json',0,NULL,NULL,1),
                        (4,'flow.owner_notice','private','not json',0,NULL,NULL,NULL)",
            )
            .unwrap();
        });
        f.store()
            .read(|conn| {
                check_pending_revocations(conn).unwrap();
                Ok(())
            })
            .unwrap();

        f.seed(|tx| {
            tx.execute_batch(
                "INSERT INTO outbox(at,kind,flow_id,body,retry_at,bus_retry_at)
                 VALUES (5,'secret.revoke_flow_grants','private','not json',9223372036854775807,9223372036854775807)",
            )
            .unwrap();
        });
        f.store()
            .read(|conn| {
                let before = conn.total_changes();
                let error = check_pending_revocations(conn).unwrap_err();
                assert!(matches!(error, RestoreInventoryError::PendingRevocation));
                assert!(!error.to_string().contains("private"));
                assert_eq!(conn.total_changes(), before);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn pending_revocation_check_cannot_clear_a_missing_or_malformed_queue() {
        let conn = Connection::open_in_memory().unwrap();
        assert!(matches!(
            check_pending_revocations(&conn),
            Err(RestoreInventoryError::Sqlite(_))
        ));
        conn.execute_batch(
            "CREATE TABLE outbox(kind TEXT, delivered_at INTEGER, failed_at INTEGER)",
        )
        .unwrap();
        assert!(matches!(
            check_pending_revocations(&conn),
            Err(RestoreInventoryError::Sqlite(_))
        ));
        conn.execute_batch(
            "DROP TABLE outbox;
             CREATE VIEW outbox AS SELECT 'unrelated' AS kind, NULL AS delivered_at,
                NULL AS failed_at, NULL AS bus_published_at",
        )
        .unwrap();
        assert!(matches!(
            check_pending_revocations(&conn),
            Err(RestoreInventoryError::Sqlite(_))
        ));
    }

    #[test]
    fn ownerless_and_fonso_flows_include_pending_and_disabled() {
        let f = Fixture::new("separation");
        f.seed(|tx| {
            approved_flow(tx, "op-approved", "operator");
            approved_flow(tx, "local-approved", "local:unverified");

            flow(tx, "op-pending", None, None, false, false, None);
            install(tx, "op-pending", 1, "operator", "validated");
            card(tx, "op-pending", 1, "operator", "pending");

            flow(tx, "local-pending-no-card", None, None, false, false, None);
            install(
                tx,
                "local-pending-no-card",
                1,
                "local:unverified",
                "validated",
            );

            approved_flow(tx, "fonso-b-enabled", "agent_b");
            approved_flow(tx, "fonso-a-disabled", "agent_a");
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by='operator:operator',disabled_reason='paused'
                 WHERE flow_id='fonso-a-disabled'",
                [],
            )
            .unwrap();

            flow(tx, "fonso-c-pending", None, None, false, false, None);
            install(tx, "fonso-c-pending", 1, "agent_c", "validated");
            card(tx, "fonso-c-pending", 1, "agent_c", "pending");

            approved_flow(tx, "fonso-d-moved-in", "agent_d");
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by='move',disabled_reason='moved'
                 WHERE flow_id='fonso-d-moved-in'",
                [],
            )
            .unwrap();
        });

        let writes_before = f.store().write_transactions_for_test();
        let inventory = f.read(NOW).unwrap();
        assert_eq!(f.store().write_transactions_for_test(), writes_before);
        assert_eq!(
            inventory.ids,
            expected(&[
                "fonso-a-disabled",
                "fonso-b-enabled",
                "fonso-c-pending",
                "fonso-d-moved-in",
                "local-approved",
                "local-pending-no-card",
                "op-approved",
                "op-pending",
            ])
        );
    }

    #[test]
    fn non_current_rows_are_excluded_and_uncertain_residence_is_kept() {
        let f = Fixture::new("non-current");
        f.seed(|tx| {
            approved_flow(tx, "removed-operator", "operator");
            tx.execute(
                "UPDATE flows SET removed=1,removed_by='operator' WHERE flow_id='removed-operator'",
                [],
            )
            .unwrap();

            approved_flow(tx, "removed-moved-tombstone", "agent_old");
            tx.execute(
                "UPDATE flows SET removed=1,removed_by='moved:other-host' WHERE flow_id='removed-moved-tombstone'",
                [],
            )
            .unwrap();

            approved_flow(tx, "hold-moved", "agent_moved");
            hold(tx, "agent_moved", "moved");

            approved_flow(tx, "retired-column", "agent_ret1");
            tx.execute(
                "UPDATE flows SET agent_retirement='{\"agent_id\":\"agent_ret1\"}' WHERE flow_id='retired-column'",
                [],
            )
            .unwrap();

            approved_flow(tx, "retired-reason", "agent_ret2");
            tx.execute(
                "UPDATE flows SET state='disabled',disabled_by='core',disabled_reason='agent_retired'
                 WHERE flow_id='retired-reason'",
                [],
            )
            .unwrap();

            approved_flow(tx, "retired-confirmation", "agent_ret3");
            tx.execute(
                "INSERT INTO retired_agent_confirmations(agent_id,status,confirmed_at_ms)
                 VALUES ('agent_ret3','retired',1)",
                [],
            )
            .unwrap();

            approved_flow(tx, "instance-expired", "operator");
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                 VALUES ('instance-expired','{}','{}',?1)",
                [NOW],
            )
            .unwrap();
            approved_flow(tx, "instance-expired-old", "local:unverified");
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                 VALUES ('instance-expired-old','{}','{}',?1)",
                [NOW - 1],
            )
            .unwrap();

            flow(tx, "instance-revoked", Some("agent_rev"), None, true, false, None);
            tx.execute(
                "UPDATE flows SET disabled_by='core',disabled_reason='version_revoked',package='pkg-rev'
                 WHERE flow_id='instance-revoked'",
                [],
            )
            .unwrap();
            install(tx, "instance-revoked", 1, "agent_rev", "superseded");
            tx.execute(
                "INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
                 VALUES ('instance-revoked',1,'version_revoked',1)",
                [],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                 VALUES ('instance-revoked','{}','{}',?1)",
                [NOW + 10_000],
            )
            .unwrap();

            approved_flow(tx, "instance-live", "agent_live");
            tx.execute(
                "INSERT INTO template_instances(flow_id,params,grant_guards,expires_at)
                 VALUES ('instance-live','{}','{}',?1)",
                [NOW + 1],
            )
            .unwrap();

            approved_flow(tx, "frozen-hold", "agent_frozen");
            hold(tx, "agent_frozen", "frozen");
            approved_flow(tx, "archived-hold", "agent_archived");
            hold(tx, "agent_archived", "archived");

            flow(
                tx,
                "rehomed-after-retirement",
                Some("agent_live_after"),
                Some(2),
                false,
                false,
                None,
            );
            install(tx, "rehomed-after-retirement", 1, "agent_ret3", "superseded");
            install(tx, "rehomed-after-retirement", 2, "agent_live_after", "approved");
        });

        let inventory = f.read(NOW).unwrap();
        assert_eq!(
            inventory.ids,
            expected(&[
                "archived-hold",
                "frozen-hold",
                "instance-live",
                "rehomed-after-retirement",
            ])
        );
    }

    fn assert_indeterminate(
        result: std::result::Result<RestoreLossInventory, RestoreInventoryError>,
    ) {
        assert!(
            matches!(result, Err(RestoreInventoryError::IndeterminateOwnership)),
            "expected IndeterminateOwnership, got {result:?}"
        );
    }

    #[test]
    fn unresolved_pending_author_fallback_and_conflicting_owners() {
        let f = Fixture::new("fallback");
        f.seed(|tx| {
            flow(tx, "fallback-pending", None, None, false, false, None);
            install(tx, "fallback-pending", 1, "operator", "superseded");
            card(tx, "fallback-pending", 1, "operator", "rejected");
            install(tx, "fallback-pending", 2, "local:unverified", "validated");
            card(tx, "fallback-pending", 2, "local:unverified", "pending");

            flow(tx, "fonso-fallback-pending", None, None, false, false, None);
            install(tx, "fonso-fallback-pending", 1, "operator", "superseded");
            card(tx, "fonso-fallback-pending", 1, "operator", "rejected");
            install(
                tx,
                "fonso-fallback-pending",
                2,
                "agent_pending",
                "validated",
            );
            card(tx, "fonso-fallback-pending", 2, "agent_pending", "pending");
        });
        let inventory = f.read(NOW).unwrap();
        assert_eq!(
            inventory.ids,
            expected(&["fallback-pending", "fonso-fallback-pending"])
        );

        let ambiguous_authors = Fixture::new("ambiguous-authors");
        ambiguous_authors.seed(|tx| {
            flow(tx, "ambiguous", None, None, false, false, None);
            install(tx, "ambiguous", 1, "operator", "superseded");
            card(tx, "ambiguous", 1, "operator", "rejected");
            install(tx, "ambiguous", 2, "agent_x", "validated");
            card(tx, "ambiguous", 2, "agent_x", "rejected");
        });
        assert_indeterminate(ambiguous_authors.read(NOW));

        let two_pending = Fixture::new("two-pending");
        two_pending.seed(|tx| {
            flow(tx, "two-pending", None, None, false, false, None);
            install(tx, "two-pending", 1, "agent_x", "validated");
            card(tx, "two-pending", 1, "agent_x", "pending");
            install(tx, "two-pending", 2, "agent_y", "validated");
            card(tx, "two-pending", 2, "agent_y", "pending");
        });
        assert_indeterminate(two_pending.read(NOW));

        let operator_with_agent_pending = Fixture::new("operator-conflict");
        operator_with_agent_pending.seed(|tx| {
            approved_flow(tx, "conflict", "operator");
            install(tx, "conflict", 2, "agent_other", "validated");
            card(tx, "conflict", 2, "agent_other", "pending");
        });
        assert_indeterminate(operator_with_agent_pending.read(NOW));

        let empty_owner = Fixture::new("empty-owner");
        empty_owner.seed(|tx| {
            flow(tx, "empty-owner", Some(""), Some(1), false, false, None);
            install(tx, "empty-owner", 1, "operator", "approved");
        });
        assert_indeterminate(empty_owner.read(NOW));

        let orphan_flow = Fixture::new("orphan-flow");
        orphan_flow.seed(|tx| {
            flow(tx, "orphan", None, None, false, false, None);
        });
        assert_indeterminate(orphan_flow.read(NOW));

        let blob_owner = Fixture::new("blob-owner");
        blob_owner.seed(|tx| {
            approved_flow(tx, "blob-owner", "operator");
            tx.execute(
                "UPDATE flows SET owner=x'0102' WHERE flow_id='blob-owner'",
                [],
            )
            .unwrap();
        });
        assert_indeterminate(blob_owner.read(NOW));

        let unreadable = Fixture::new("missing-view");
        unreadable
            .store()
            .write(|tx| {
                tx.execute_batch("DROP VIEW agent_move_flow_agents")?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            unreadable.read(NOW),
            Err(RestoreInventoryError::Sqlite(_))
        ));
    }

    #[test]
    fn plain_connection_with_query_only_works_and_lists_are_untruncated() {
        let dir = crate::test_support::timestamp_scratch("restore-inventory", "query-only");
        let store = Store::open(dir.join("core.db"), Durability::throwaway()).unwrap();
        store
            .write(|tx| {
                let mut stmt = tx.prepare(
                    "INSERT INTO flows(flow_id,owner,state,approved_version,created_at)
                     VALUES (?1,'operator','enabled',1,1)",
                )?;
                for i in 0..1005 {
                    stmt.execute([format!("flow_{i:04}")])?;
                }
                Ok(())
            })
            .unwrap();
        drop(store);

        let conn = crate::sqlite::open(dir.join("core.db")).unwrap();
        conn.pragma_update(None, "query_only", true).unwrap();
        let changes_before = conn.total_changes();
        let inventory = read_restore_loss_inventory(&conn, NOW).unwrap();
        assert_eq!(conn.total_changes(), changes_before);
        assert_eq!(inventory.ids.len(), 1005);
        assert!(inventory.ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(inventory.ids.contains(&restore_id("flow_0000")));
        assert!(inventory.ids.contains(&restore_id("flow_1004")));
        drop(conn);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
