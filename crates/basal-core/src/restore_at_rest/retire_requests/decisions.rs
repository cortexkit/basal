use rusqlite::Transaction;

pub(super) fn retire(tx: &Transaction<'_>, now: i64) -> crate::Result<()> {
    // Keep decision history, but detach even answered cards: answer matching
    // requires the provider path as well as a card identity.
    tx.execute(
        "UPDATE decision_cards SET state='stale', answered_at=?1, choice=NULL, consent_path=NULL
         WHERE state='open'",
        [now],
    )?;
    tx.execute_batch(
        "UPDATE decision_cards SET consent_path=NULL WHERE consent_path IS NOT NULL;
         DELETE FROM decision_withdrawals;
         DELETE FROM decision_answer_cursors;",
    )?;
    Ok(())
}
