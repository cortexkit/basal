//! Transactional lifecycle outbox. Bodies remain here for authorized retrieval;
//! the bus carries only their digest and routing labels.
use crate::{Result, Runtime};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const EVENTS: [&str; 5] = [
    "flow_instance_created",
    "flow_instance_extended",
    "flow_instance_ended",
    "flow_instance_expired",
    "flow_instance_rescheduled",
];
pub const BODY_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const FLOW_VERSION_CHANGED: &str = "flow_version_changed";

const VERSION_BODY: &str = "SELECT body,published_at FROM flow_version_event_outbox
     WHERE event_key=?1 AND ?2 IS NULL AND ?3='flow_version_changed'";
const TEMPLATE_BODY: &str = "SELECT body,published_at FROM template_event_outbox
     WHERE flow_id=?1 AND seq=?2 AND event_name=?3";

/// The flow id and number in an [`OutboxEvent::event_key`] of an instance.
/// Only the exact spelling counts: `flow:01` is not the key `flow:1`.
fn split_event_key(event_key: &str) -> Option<(&str, i64)> {
    let (flow_id, seq) = event_key.rsplit_once(':')?;
    let number: i64 = seq.parse().ok()?;
    (number.to_string() == seq).then_some((flow_id, number))
}

#[derive(Debug, Clone)]
pub struct OutboxEvent {
    pub flow_id: String,
    pub seq: i64,
    pub event_name: String,
    pub agent_id: String,
    pub body: String,
    version_key: Option<String>,
}
impl OutboxEvent {
    pub fn event_key(&self) -> String {
        self.version_key
            .clone()
            .unwrap_or_else(|| format!("{}:{}", self.flow_id, self.seq))
    }
}

pub(crate) fn enqueue_version(
    tx: &Transaction<'_>,
    id: (&str, u32),
    identity: (&str, &str, &[u8]),
    state: &str,
    now: i64,
) -> Result<()> {
    let (flow_id, version) = id;
    let (kind, install_id, hash) = identity;
    let hash = crate::model::digest(hash.to_vec())?;
    // An earlier approval of this version may already have reached the bus
    // from a newer copy of the database. Keep its event key distinct.
    let floor = if crate::restore_at_rest::notice_store_id(tx)?.is_some() {
        now.max(1)
    } else {
        1
    };
    let seq: i64 = tx.query_row(
        "INSERT INTO flow_version_event_sequences(flow_id,version,seq) VALUES(?1,?2,?3)
         ON CONFLICT(flow_id,version) DO UPDATE SET seq=MAX(seq+1,excluded.seq) RETURNING seq",
        params![flow_id, version, floor],
        |r| r.get(0),
    )?;
    let body = json!({
        "kind":kind, "flow_id":flow_id, "version":version, "code_hash":crate::ids::hex(&hash),
        "install_id":install_id, "state":state, "at_ms":now, "seq":seq,
    });
    tx.execute(
        "INSERT INTO flow_version_event_outbox(flow_id,version,seq,body,retry_at) VALUES(?1,?2,?3,?4,?5)",
        params![flow_id, version, seq, body.to_string(), now],
    )?;
    Ok(())
}

pub(crate) fn next_fire_at_ms(
    c: &rusqlite::Connection,
    flow_id: &str,
    now: i64,
) -> Result<Option<i64>> {
    // Disabled schedules can retain their stored due time. Show only an
    // enabled, unexpired instance's next admissible fire.
    Ok(c.query_row(
        "SELECT s.next_due_ms FROM schedules s JOIN flows f USING(flow_id) \
             JOIN template_instances t USING(flow_id) WHERE s.flow_id=?1 \
             AND s.state='active' AND f.state='enabled' AND f.removed=0 \
             AND t.expires_at>?2 AND f.approved_version IS NOT NULL \
             AND NOT EXISTS(SELECT 1 FROM instance_revocations r \
                 WHERE r.flow_id=f.flow_id AND r.version=f.approved_version)",
        params![flow_id, now],
        |r| r.get(0),
    )
    .optional()
    .map_err(|error| instance_error(flow_id, error))?
    .flatten())
}

/// What a failed query on one instance's rows means. A stored value that this
/// build can't use is a fault of that instance alone, so it becomes
/// [`crate::CoreError::Corrupt`]. Anything else is a failure of the store.
fn instance_error(flow_id: &str, error: rusqlite::Error) -> crate::CoreError {
    use rusqlite::Error;
    let of_this_instance = match &error {
        Error::FromSqlConversionFailure(..)
        | Error::IntegralValueOutOfRange(..)
        | Error::InvalidColumnType(..) => true,
        // An event with the instance's next number is stored already.
        Error::SqliteFailure(code, _) => {
            code.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
        }
        _ => false,
    };
    if of_this_instance {
        crate::CoreError::Corrupt(format!("template instance {flow_id}: {error}"))
    } else {
        error.into()
    }
}

fn snapshot(
    c: &rusqlite::Connection,
    flow_id: &str,
    now: i64,
    approved_manifest: Option<&crate::manifest::Manifest>,
) -> Result<Value> {
    let next_fire = next_fire_at_ms(c, flow_id, now)?;
    let (package, version, agent, expires_at, seq) = c
        .query_row(
            "SELECT f.package,t.current_version,f.owner,t.expires_at,t.seq
         FROM template_instances t JOIN flows f USING(flow_id) WHERE flow_id=?1",
            [flow_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<u32>>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            },
        )
        .map_err(|error| instance_error(flow_id, error))?;
    let version = version.ok_or_else(|| {
        crate::CoreError::Corrupt(format!(
            "template instance {flow_id} has no materialized version"
        ))
    })?;
    let fire_is_due = match approved_manifest {
        Some(manifest) => manifest.fire_is_due(),
        None => {
            // Revocation clears run approval but not the materialized version.
            let text: Option<String> = c
                .query_row(
                    "SELECT manifest FROM package_versions WHERE package=?1 AND version=?2
                     UNION ALL SELECT manifest FROM catalog_installs WHERE package=?1 AND version=?2",
                    params![package, version],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|error| instance_error(flow_id, error))?;
            match text {
                Some(text) => crate::manifest::Manifest::parse_stored(&text)
                    .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?
                    .fire_is_due(),
                // An instance that moved here can wait for a template this
                // computer never got. It must still be listed, end and expire.
                None => false,
            }
        }
    };
    Ok(
        json!({"flow_id":flow_id,"template":package,"version":version,"agent_id":agent,
        "expires_at":crate::templates::instance_deadline(expires_at),"seq":seq,"next_fire_at_ms":next_fire,"fire_is_due":fire_is_due}),
    )
}

/// The caller's state change, sequence increment and immutable body commit in
/// one transaction. A failed insert therefore rolls back the state change too.
pub(crate) fn enqueue(tx: &Transaction<'_>, flow_id: &str, event: &str, now: i64) -> Result<()> {
    enqueue_with_manifest(tx, flow_id, event, now, None)
}

/// [`enqueue`] for a change that stands whether or not its event can be worded,
/// such as the end of an instance. If one of its stored values can't be used,
/// the event is left out, and the log and the audit say why. Otherwise that one
/// instance would fail the pass that serves all the others, now and after every
/// restart. A failure of the store is still an error.
pub(crate) fn enqueue_if_readable(
    tx: &Transaction<'_>,
    flow_id: &str,
    event: &str,
    now: i64,
) -> Result<()> {
    use crate::run_admission::{fire, fire_audit, fire_error};
    match fire(tx, || enqueue(tx, flow_id, event, now)) {
        Err(error) if fire_error(&error) => {
            tracing::warn!(target: "events", flow_id, event, %error, "an automation started from a template has unreadable data; its event is left out");
            fire_audit(tx, "instance.corrupt", flow_id, "", &error, now)
        }
        outcome => outcome,
    }
}

pub(crate) fn enqueue_with_manifest(
    tx: &Transaction<'_>,
    flow_id: &str,
    event: &str,
    now: i64,
    approved_manifest: Option<&crate::manifest::Manifest>,
) -> Result<()> {
    // Agent Coordination drops an event whose number isn't above the last one
    // it applied. The time of day as floor keeps the numbers above that one
    // after an older copy of this store was put back.
    crate::overview_changes::only_counting(|| {
        tx.execute(
            "UPDATE template_instances SET seq=MAX(seq+1,?2) WHERE flow_id=?1",
            params![flow_id, now],
        )
    })
    .map_err(|error| instance_error(flow_id, error))?;
    let mut body = snapshot(tx, flow_id, now, approved_manifest)?;
    if event == "flow_instance_expired" {
        let text: String = tx
            .query_row(
                "SELECT params FROM template_instances WHERE flow_id=?1",
                [flow_id],
                |r| r.get(0),
            )
            .map_err(|error| instance_error(flow_id, error))?;
        body["params"] =
            serde_json::from_str(&text).map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
    }
    tx.execute("INSERT INTO template_event_outbox(flow_id,seq,event_name,body,retry_at) VALUES (?1,?2,?3,?4,?5)", params![flow_id, body["seq"].as_i64(), event, body.to_string(), now])
        .map_err(|error| instance_error(flow_id, error))?;
    Ok(())
}

pub(crate) fn enqueue_rescheduled(tx: &Transaction<'_>, flow_id: &str, now: i64) -> Result<()> {
    enqueue_schedule_change(tx, flow_id, now, true)
}

/// Announces the reminder's date after a disabled-to-enabled transition. A
/// reader could have seen a paused snapshot with no date even if the last
/// event had the same date. An already-enabled retry never calls this.
pub(crate) fn enqueue_after_resume(tx: &Transaction<'_>, flow_id: &str, now: i64) -> Result<()> {
    enqueue_schedule_change(tx, flow_id, now, false)
}

fn enqueue_schedule_change(
    tx: &Transaction<'_>,
    flow_id: &str,
    now: i64,
    deduplicate: bool,
) -> Result<()> {
    // A consumed one-shot is reported by its ended event. Disabled, revoked
    // and expired instances also have no next fire to announce.
    let Some(next_fire) = next_fire_at_ms(tx, flow_id, now)? else {
        return Ok(());
    };
    let Some(approved) = crate::packages::approved(tx, flow_id)? else {
        return Ok(());
    };
    let manifest = crate::manifest::Manifest::parse_stored(&approved.manifest)
        .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
    if !manifest.wait_sink() {
        return Ok(());
    }
    if deduplicate {
        // Pending bodies count too: a retry publishes the same immutable snapshot,
        // not another change. Older acknowledged bodies may already be pruned.
        let previous: Option<String> = tx
            .query_row(
                "SELECT body FROM template_event_outbox WHERE flow_id=?1 ORDER BY seq DESC LIMIT 1",
                [flow_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(previous) = previous {
            let previous: Value = serde_json::from_str(&previous)
                .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
            if previous["next_fire_at_ms"].as_i64() == Some(next_fire) {
                return Ok(());
            }
        }
    }
    // Reuse the approved manifest already parsed for the wait grant check.
    enqueue_with_manifest(
        tx,
        flow_id,
        "flow_instance_rescheduled",
        now,
        Some(&manifest),
    )
}

pub(crate) fn prune(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let cutoff = now.saturating_sub(BODY_RETENTION_MS);
    tx.execute(
        "DELETE FROM template_event_outbox WHERE published_at IS NOT NULL AND published_at<?1",
        [cutoff],
    )?;
    tx.execute(
        "DELETE FROM flow_version_event_outbox WHERE published_at IS NOT NULL AND published_at<?1",
        [cutoff],
    )?;
    Ok(())
}

impl Runtime {
    pub fn live_instances(&self) -> Result<Value> {
        let now = self.config().clock.now_ms();
        self.store().read(|c| {
            let mut stmt = c.prepare("SELECT t.flow_id,t.params FROM template_instances t JOIN flows f USING(flow_id) WHERE f.removed=0 AND t.current_version IS NOT NULL ORDER BY t.flow_id")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut instances = Vec::with_capacity(rows.len());
            for (id, params) in &rows {
                let instance = snapshot(c, id, now, None).and_then(|mut instance| {
                    // Bound values are needed to rebuild parameterized scopes, but
                    // only expiry events include them in their immutable bodies.
                    instance["params"] = serde_json::from_str(params)
                        .map_err(|e| crate::CoreError::Corrupt(e.to_string()))?;
                    Ok(instance)
                });
                match instance {
                    Ok(instance) => instances.push(instance),
                    // An instance whose version can't be read can't run, so the
                    // reader misses nothing. An error would hide all the others.
                    Err(error) if crate::run_admission::fire_error(&error) => {
                        tracing::warn!(target: "events", flow_id = %id, %error, "leaving an unreadable automation out of the list of live instances");
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(json!({"instances":instances}))
        })
    }

    pub fn pending_template_events(&self, limit: usize) -> Result<Vec<OutboxEvent>> {
        let now = self.config().clock.now_ms();
        let rows = self.store().read(|c| {
            let mut stmt = c.prepare("SELECT flow_id,seq,event_name,body FROM template_event_outbox WHERE published_at IS NULL AND (retry_at<=?1 OR retry_at>?3) ORDER BY retry_at,flow_id,seq LIMIT ?2")?;
            Ok(stmt.query_map(params![now, crate::store::sqlite_integer(limit)?, crate::clock::set_before_put_back(now, crate::bus_outbox::RETRY_MAX)], |r| {
                Ok(OutboxEvent {flow_id:r.get(0)?,seq:r.get(1)?,event_name:r.get(2)?,agent_id:String::new(),body:r.get(3)?,version_key:None})
            })?.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        rows.into_iter().map(|mut event| {
            // Decode after releasing the read snapshot: malformed rows need a
            // write transaction to advance their retry, just like failed sends.
            match serde_json::from_str::<Value>(&event.body) {
                Ok(value) => {
                    event.agent_id = value["agent_id"].as_str().unwrap_or_default().into();
                    Ok(event)
                }
                Err(error) => {
                    if self.retry_template_row(&event)? {
                        tracing::warn!(target: "events", flow_id=%event.flow_id, seq=event.seq, "malformed lifecycle outbox row; retaining it with durable backoff");
                    }
                    Err(crate::CoreError::Corrupt(error.to_string()))
                }
            }
        }).collect()
    }

    pub fn pending_version_events(&self, limit: usize) -> Result<Vec<OutboxEvent>> {
        let now = self.config().clock.now_ms();
        self.store().read(|c| {
            // Do not pass a backed-off row. A parent change must reach the bus
            // before the instance changes written after it.
            let mut stmt = c.prepare_cached(
                "SELECT flow_id,seq,body,event_key,retry_at FROM flow_version_event_outbox
                 WHERE published_at IS NULL ORDER BY position LIMIT ?1",
            )?;
            let mut rows = stmt.query([limit as i64])?;
            let mut events = Vec::new();
            while let Some(row) = rows.next()? {
                if !crate::clock::timer_due(row.get(4)?, now, crate::bus_outbox::RETRY_MAX) {
                    break;
                }
                events.push(OutboxEvent {
                    flow_id: row.get(0)?,
                    seq: row.get(1)?,
                    body: row.get(2)?,
                    version_key: Some(row.get(3)?),
                    event_name: FLOW_VERSION_CHANGED.into(),
                    agent_id: String::new(),
                });
            }
            Ok(events)
        })
    }

    pub fn claim_check_event_published(&self, event: &OutboxEvent) -> Result<()> {
        self.store().write(|tx| {
            let now = self.config().clock.now_ms();
            if let Some(key) = &event.version_key {
                tx.execute("UPDATE flow_version_event_outbox SET published_at=?2 WHERE event_key=?1 AND published_at IS NULL", params![key,now])?;
            } else {
                tx.execute("UPDATE template_event_outbox SET published_at=?3 WHERE flow_id=?1 AND seq=?2 AND published_at IS NULL", params![event.flow_id,event.seq,now])?;
            }
            Ok(())
        })
    }

    pub fn claim_check_event_retry(&self, event: &OutboxEvent) -> Result<()> {
        if let Some(key) = &event.version_key {
            return self.store().write(|tx| {
                let attempts = tx.query_row(
                    "SELECT attempts FROM flow_version_event_outbox WHERE event_key=?1",
                    [key], |r| r.get(0),
                )?;
                tx.execute("UPDATE flow_version_event_outbox SET attempts=attempts+1,retry_at=?2 WHERE event_key=?1 AND published_at IS NULL",
                    params![key,self.claim_check_retry_at(attempts)])?;
                Ok(())
            });
        }
        self.retry_template_row(event).map(|_| ())
    }

    fn claim_check_retry_at(&self, attempts: u32) -> i64 {
        let delay = (250i64 * (1i64 << attempts.min(7))).min(30_000);
        self.config().clock.now_ms().saturating_add(delay)
    }

    fn retry_template_row(&self, event: &OutboxEvent) -> Result<bool> {
        self.store().write(|tx| {
            let attempts: u32 = tx.query_row("SELECT attempts FROM template_event_outbox WHERE flow_id=?1 AND seq=?2", params![event.flow_id,event.seq], |r|r.get(0))?;
            tx.execute("UPDATE template_event_outbox SET attempts=attempts+1,retry_at=?3 WHERE flow_id=?1 AND seq=?2 AND published_at IS NULL", params![event.flow_id,event.seq,self.claim_check_retry_at(attempts)])?;
            Ok(attempts == 0)
        })
    }

    /// Authorization belongs to the module operation, before this lookup.
    /// Pending bodies are readable too: a notice can arrive before its ack is
    /// recorded locally, and a crash can leave that recording incomplete.
    pub fn claim_check_event_body(
        &self,
        event_name: &str,
        event_key: &str,
    ) -> Result<Option<Value>> {
        self.store().read(|c| {
            let versions = event_name == FLOW_VERSION_CHANGED;
            // The two outboxes have different keys; a version key has no number.
            let (query, key, seq) = if versions {
                (VERSION_BODY, event_key, None)
            } else {
                let Some((flow_id, seq)) = split_event_key(event_key) else {
                    return Ok(None);
                };
                (TEMPLATE_BODY, flow_id, Some(seq))
            };
            Ok(c.query_row(query, params![key, seq, event_name], |r| {
                let body: String = r.get(0)?;
                let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
                Ok(json!({"body":body,"digest":digest,"event_key":event_key,"event_name":event_name,"published_at":r.get::<_,Option<i64>>(1)?}))
            }).optional()?)
        })
    }
}

#[cfg(test)]
mod body_lookup_tests {
    use super::*;

    #[test]
    fn an_event_body_is_found_by_its_key_without_a_scan() {
        let conn = crate::runtime_authorization_regressions::connection();
        for query in [TEMPLATE_BODY, VERSION_BODY] {
            let plan: Vec<String> = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
                .unwrap()
                .query_map(params!["flow", 1, "flow_instance_ended"], |r| r.get(3))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(
                plan.iter().all(|step| step.starts_with("SEARCH")),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn numbers_go_on_rising_after_an_older_store_was_put_back() {
        let f = crate::runtime_authorization_regressions::TestRuntime::new();
        f.rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "INSERT INTO flows(flow_id,created_at,owner,package,approved_version)
                       VALUES ('watch',0,'agent_a','watch',1);
                     INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                       VALUES ('watch','{}','[]',9000,1);",
                )?;
                let seq = || -> Result<i64> {
                    Ok(tx.query_row("SELECT seq FROM template_instances", [], |r| r.get(0))?)
                };
                // Two changes in one millisecond.
                enqueue(tx, "watch", "flow_instance_created", 1000)?;
                assert_eq!(seq()?, 1000);
                enqueue(tx, "watch", "flow_instance_extended", 1000)?;
                assert_eq!(seq()?, 1001);
                // The older copy of the store has neither of them.
                tx.execute_batch(
                    "UPDATE template_instances SET seq=0; DELETE FROM template_event_outbox;",
                )?;
                enqueue(tx, "watch", "flow_instance_ended", 2000)?;
                assert_eq!(seq()?, 2000);
                // The clock was put back: still one more than the last.
                enqueue(tx, "watch", "flow_instance_created", 500)?;
                assert_eq!(seq()?, 2001);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn only_the_exact_key_finds_a_body() {
        let f = crate::runtime_authorization_regressions::TestRuntime::new();
        f.rt.store()
            .write(|tx| {
                tx.execute_batch(
                    "INSERT INTO flows(flow_id,created_at,owner,package,approved_version)
                       VALUES ('watch:a',0,'agent_a','watch',1);
                     INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,current_version)
                       VALUES ('watch:a','{}','[]',10,1);",
                )?;
                enqueue(tx, "watch:a", "flow_instance_ended", 1)
            })
            .unwrap();
        let body = |name: &str, key: &str| f.rt.claim_check_event_body(name, key).unwrap();
        let event = &f.rt.pending_template_events(1).unwrap()[0];
        assert_eq!(event.event_key(), "watch:a:1");
        let found = body("flow_instance_ended", "watch:a:1").unwrap();
        assert_eq!(found["body"], event.body);
        assert_eq!(found["event_key"], "watch:a:1");
        for key in [
            "watch:a:01",
            "watch:a:+1",
            "watch:a: 1",
            "watch:a",
            "watch",
            "a:1",
            "",
        ] {
            assert_eq!(body("flow_instance_ended", key), None, "{key:?}");
        }
        assert_eq!(body("flow_instance_created", "watch:a:1"), None);
        assert_eq!(body(FLOW_VERSION_CHANGED, "watch:a:1"), None);
    }
}
