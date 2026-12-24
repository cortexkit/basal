use basal_proto::{CallKind, Primitive};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};

use super::*;

fn refused(code: &str, message: &str) -> Prepared {
    Prepared::Refused {
        class: StoredClass::Local,
        value: crate::kv::rejection(code, message).value,
        notify: false,
    }
}

pub(super) fn prepare(
    store: &Store,
    live: &LiveRun,
    view: &super::PrepareView,
    call: &HostCall,
    limits: crate::kv::KvLimits,
) -> Result<Prepared> {
    let args: Value =
        serde_json::from_str(call.args.as_str()).map_err(|e| CoreError::Invalid(e.to_string()))?;
    let Some(key) = args
        .get("key")
        .and_then(Value::as_str)
        .filter(|k| !k.is_empty())
    else {
        return Ok(refused(
            "invalid_arguments",
            "kv calls need a nonempty string key",
        ));
    };
    if key.len() > limits.max_key_bytes {
        return Ok(refused("kv_limit", "kv key is too large"));
    }
    let setting = matches!(call.kind, CallKind::Primitive(Primitive::KvSet));
    let own = view.overlay.get(key);
    // Read the revocation fence and values together, so a call cannot see
    // values from a snapshot newer than the one that authorized it.
    let (stored, mut others) = match store.read(|conn| {
        if let Some(reason) = crate::install::revocation(conn, &live.flow_id, live.flow_version)? {
            return Ok(Err(reason));
        }
        let mut stored = None;
        let mut others = 0usize;
        if setting {
            // SQLite takes the size from the row's header, so large values are
            // not read. This run's own writes replace what is stored.
            let mut stmt =
                conn.prepare_cached("SELECT key,octet_length(value) FROM kv WHERE flow_id=?1")?;
            let mut rows = stmt.query([&live.flow_id])?;
            while let Some(row) = rows.next()? {
                let other: String = row.get(0)?;
                if other != key && !view.overlay.contains_key(&other) {
                    let bytes: usize = crate::store::read_unsigned(row, 1)?;
                    others = others.saturating_add(other.len()).saturating_add(bytes);
                }
            }
        } else if own.is_none() {
            stored = conn
                .prepare_cached("SELECT value FROM kv WHERE flow_id=?1 AND key=?2")?
                .query_row([live.flow_id.as_str(), key], |r| r.get::<_, String>(0))
                .optional()?;
        }
        Ok(Ok((stored, others)))
    })? {
        Ok(read) => read,
        Err(reason) => {
            return Ok(Prepared::Revoked {
                class: StoredClass::Local,
                reason,
            });
        }
    };
    let current = own.cloned().unwrap_or(stored);
    let (value, effect) = match call.kind {
        CallKind::Primitive(Primitive::KvGet) => (
            JsonText::new(current.unwrap_or_else(|| "null".into()))
                .map_err(|e| CoreError::Corrupt(e.to_string()))?,
            None,
        ),
        CallKind::Primitive(Primitive::KvSet) => {
            let value = args
                .get("value")
                .cloned()
                .unwrap_or(Value::Null)
                .to_string();
            if value.len() > limits.max_value_bytes {
                return Ok(refused("kv_limit", "kv value is too large"));
            }
            for (other, pending) in &view.overlay {
                if let Some(pending) = pending.as_ref().filter(|_| other != key) {
                    others = others
                        .saturating_add(other.len())
                        .saturating_add(pending.len());
                }
            }
            let bytes = others.saturating_add(key.len()).saturating_add(value.len());
            if bytes > limits.max_flow_bytes {
                return Ok(refused("kv_limit", "flow kv is too large"));
            }
            (
                JsonText::new("true").expect("boolean JSON"),
                Some(KvEffect::Set {
                    key: key.into(),
                    value: JsonText::new(value).map_err(|e| CoreError::Invalid(e.to_string()))?,
                }),
            )
        }
        CallKind::Primitive(Primitive::KvDelete) => (
            JsonText::new(json!(current.is_some()).to_string()).expect("boolean JSON"),
            Some(KvEffect::Delete { key: key.into() }),
        ),
        _ => {
            return Err(CoreError::Invalid(
                "KV authorization for a non-KV call".into(),
            ));
        }
    };
    Ok(Prepared::Local { value, effect })
}
