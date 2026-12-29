//! The durable core-scope handshake is separate from worker dispatch. Recovery
//! may repeat an idempotent open to learn a lost epoch, but never a tool call.

use basal_host::run_scope::{self, Close, Open, Opened};
use basal_host::transport::{Transport, WireError};
use rusqlite::{Connection, OptionalExtension, named_params};
use serde_json::{Value, json};

use crate::{CoreError, Store};

/// What a `codemode_scopes` row says of its scope at `:now`, as an SQL
/// expression. The end of a program, startup and retention all decide by it:
///
/// - `refused`: core never opened the scope, so there is nothing to close;
/// - `closed`: core confirmed the close;
/// - `expired`: core has ended the scope by itself at its fixed expiry. Nothing
///   is asked of core any more, and the row still doesn't say `closed`;
/// - `owed`: core may still hold the scope open.
///
/// The expiry is known only from the request that Basal sent. A row from before
/// Basal stored that request stays owed, and so does one whose open was
/// answered with an expiry that hasn't passed.
pub(super) const STATE: &str = "CASE
    WHEN refused<>0 THEN 'refused'
    WHEN closed<>0 THEN 'closed'
    WHEN json_type(request,'$.expires_at_ms')='integer'
        AND json_extract(request,'$.expires_at_ms')<=:now
        AND (opened IS NULL OR (json_type(opened,'$.expires_at_ms')='integer'
            AND json_extract(opened,'$.expires_at_ms')<=:now))
        THEN 'expired'
    ELSE 'owed' END";

/// The local runs whose scope is still to be closed. An owed copied scope has
/// to expire on its own; its authority belongs to the source computer/store.
pub(super) fn owed(conn: &Connection, now_ms: i64) -> crate::error::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT run_id FROM codemode_scopes WHERE
         NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id = codemode_scopes.run_id)
         AND {STATE}='owed'"
    ))?;
    Ok(stmt
        .query_map(named_params! {":now": now_ms}, |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Closes the scope of a run, if that is still owed.
pub fn close(
    store: &Store,
    transport: &dyn Transport,
    id: &str,
    now_ms: i64,
) -> crate::error::Result<()> {
    super::store::check_restore_binding(store)?;
    let saved = store.read(|conn| {
        Ok(conn
            .query_row(
                &format!(
                    "SELECT request,opened,{STATE}='owed' FROM codemode_scopes WHERE run_id=:run_id
                     AND NOT EXISTS (SELECT 1 FROM restored_programs WHERE run_id=:run_id)"
                ),
                named_params! {":run_id": id, ":now": now_ms},
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, bool>(2)?,
                    ))
                },
            )
            .optional()?)
    })?;
    let Some((request, opened, true)) = saved else {
        return Ok(());
    };
    let opened: Opened = match opened {
        Some(opened) => {
            serde_json::from_str(&opened).map_err(|e| CoreError::Corrupt(e.to_string()))?
        }
        None => {
            let request: Open =
                serde_json::from_str(&request).map_err(|e| CoreError::Corrupt(e.to_string()))?;
            let opened = run_scope::open(transport, &request)
                .map_err(|e| CoreError::Invalid(format!("recovering run scope: {e}")))?;
            store.write(|tx| {
                tx.execute(
                    "UPDATE codemode_scopes SET opened=?2 WHERE run_id=?1",
                    rusqlite::params![id, serde_json::to_string(&opened).unwrap()],
                )?;
                Ok(())
            })?;
            opened
        }
    };
    let closed = run_scope::close(
        transport,
        &Close {
            run_id: id.into(),
            epoch: opened.scope.epoch,
        },
    )
    .map_err(|e| CoreError::Invalid(format!("closing run scope: {e}")))?;
    if !closed.closed && !closed.already_closed {
        return Err(CoreError::Invalid(
            "core did not confirm that the run scope closed".into(),
        ));
    }
    store.write(|tx| {
        tx.execute("UPDATE codemode_scopes SET closed=1 WHERE run_id=?1", [id])?;
        // Retention may have pruned the run while this close was owed.
        super::retention::delete_settled_scope(tx, id, now_ms)
    })
}

/// prefrontal's route refusals explain why it denied a run scope: a code
/// such as not_granted, a message and optional JSON details such as an expiry
/// ceiling or an availability reason. Keep unfamiliar codes and details as data
/// for the caller because core defines them; basal must not invent a new policy
/// meaning or derive authority from them.
/// Why a program could not start, for the agent that sent it. `from` is what
/// Basal asked, and no program has started when it could not answer.
pub fn error_value(from: &str, error: WireError) -> Value {
    let unavailable = |why: String| {
        json!({"code":"codemode_unavailable",
            "message":format!("The program did not start, so nothing ran: {why}")})
    };
    match error {
        WireError::Refused { code, message } => json!({"code":code,"message":message}),
        WireError::RefusedDetails {
            code,
            message,
            detail,
        } => json!({"code":code,"message":message,"detail":detail}),
        WireError::RouteRefused {
            code,
            message,
            detail,
        } => with_detail(&code, &message, detail),
        WireError::Typed(refusal) => {
            let message = refusal
                .message
                .as_deref()
                .unwrap_or_else(|| refusal.message());
            with_detail(refusal.reason.as_str(), message, refusal.detail.clone())
        }
        WireError::NeverSent(cause) | WireError::Unknown(cause) | WireError::ScopeCut(cause) => {
            tracing::warn!(%cause, from, "a program could not start");
            unavailable(format!(
                "the connection to {from} failed. Try again in a moment."
            ))
        }
        WireError::TimedOut(cause) => {
            tracing::warn!(%cause, from, "a program could not start");
            unavailable(format!(
                "{from} did not answer in time. Try again in a moment."
            ))
        }
        WireError::Unreadable(cause) => unavailable(format!(
            "Basal could not read the answer of {from} ({cause}). Trying again won't help until one of them is updated."
        )),
        WireError::CatalogWaiting => unavailable(error.to_string()),
    }
}

fn with_detail(code: &str, message: &str, detail: Option<Value>) -> Value {
    let mut error = json!({"code":code,"message":message});
    if let Some(detail) = detail {
        error["detail"] = detail;
    }
    error
}
