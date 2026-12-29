use rusqlite::Transaction;

pub(super) fn mark_retired_attempts(tx: &Transaction<'_>) -> crate::Result<()> {
    // A cut-off attempt copied from a backup is no longer evidence that this
    // computer should ask again. A late answer may already have made it stale.
    tx.execute(
        "UPDATE catalog_copy_cards SET rejected_reason=NULL
         WHERE state IN ('superseded','stale') AND rejected_reason=?1",
        [crate::catalog_copy_cards::SUPERSEDED_FOR_CHECK],
    )?;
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
