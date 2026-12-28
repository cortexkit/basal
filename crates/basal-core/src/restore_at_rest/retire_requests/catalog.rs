use rusqlite::Transaction;

pub(super) fn mark_retired_attempts(tx: &Transaction<'_>) -> crate::Result<()> {
    // Keep the installed version even if the last attempt was for an older one.
    // Recovery can otherwise file for the installed version without a provider.
    tx.execute(
        "WITH winners AS (
           SELECT (SELECT MAX(n.rowid) FROM catalog_copy_cards n
                   WHERE n.flow_id=c.flow_id AND n.intent_seq=c.intent_seq) AS attempt_rowid,
                  'backup_restored' || COALESCE(':' || i.version, '') AS mark
           FROM catalog_copies c
           LEFT JOIN catalog_installs i ON i.package=c.package AND i.installed=1 AND i.revoked_at IS NULL
         )
         UPDATE catalog_copy_cards AS a SET disposition=w.mark FROM winners w
         WHERE a.rowid=w.attempt_rowid AND a.state<>'approved' AND a.disposition IS NOT w.mark",
        [],
    )?;
    Ok(())
}
