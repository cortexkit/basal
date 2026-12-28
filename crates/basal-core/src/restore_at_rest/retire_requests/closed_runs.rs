use rusqlite::Transaction;
use serde_json::{Value, json};

use crate::model::StoredClass;
use crate::run_store_sql::{self, Receipt, SettleResult};
use crate::{CoreError, Result, classify_cost, install, reconcile};

pub(super) fn retire(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let open: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM obligations WHERE state='open')",
        [],
        |row| row.get(0),
    )?;
    if open {
        return Err(CoreError::Corrupt(
            "open obligations remain in the restored store".into(),
        ));
    }

    // Settlement deletes the obligation. Finish reading these rows before
    // changing the table, and carry only the fields needed for retirement.
    let unknown = {
        let mut stmt = tx.prepare(
            "SELECT run_id,position,handle,detail FROM obligations
             WHERE state='unknown' ORDER BY run_id,position",
        )?;
        let mut rows = stmt.query([])?;
        let mut unknown = Vec::new();
        while let Some(row) = rows.next()? {
            let detail: String = row.get(3)?;
            unknown.push((
                row.get::<_, String>(0)?,
                crate::store::read_unsigned(row, 1)?,
                row.get::<_, Option<String>>(2)?,
                call_class(&detail)?,
            ));
        }
        unknown
    };
    for (run_id, position, handle, class) in unknown {
        let settled = run_store_sql::settle_obligation(
            tx,
            &run_id,
            position,
            handle.as_deref(),
            Receipt::Unknown,
            now,
        )
        .map_err(|error| match error {
            CoreError::Corrupt(_) => {
                CoreError::Corrupt("invalid restored obligation receipt data".into())
            }
            other => other,
        })?;
        match settled {
            SettleResult::Settled => {}
            SettleResult::Duplicate => {
                return Err(CoreError::Corrupt(
                    "duplicate restored obligation settlement".into(),
                ));
            }
            SettleResult::Conflict => {
                return Err(CoreError::Corrupt(
                    "conflicting restored obligation settlement".into(),
                ));
            }
            SettleResult::Missing => {
                return Err(CoreError::Corrupt(
                    "missing restored obligation settlement".into(),
                ));
            }
        }
        classify_cost::settle(tx, "flow", &run_id, position, None, None)?;
        let mut detail = json!({"reason": "backup_restored"});
        if let Some(class) = class {
            detail["class"] = json!(class.as_str());
        }
        reconcile::audit(
            tx,
            install::RUNTIME_ACTOR,
            "obligation.settled_unobserved",
            Some(&run_id),
            Some(position),
            &detail.to_string(),
        )?;
    }
    Ok(())
}

fn call_class(detail: &str) -> Result<Option<StoredClass>> {
    let detail: Value = serde_json::from_str(detail)
        .map_err(|_| CoreError::Corrupt("invalid restored obligation detail".into()))?;
    let Some(class) = detail.pointer("/identity/class") else {
        return Ok(None);
    };
    class
        .as_str()
        .and_then(|class| StoredClass::parse(class).ok())
        .map(Some)
        .ok_or_else(|| CoreError::Corrupt("invalid restored obligation call class".into()))
}
