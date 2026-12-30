//! Durable owner-notice episodes for the bus outbox. Only error codes leave basal.
use crate::{Result, ops};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

const KIND: &str = "flow.owner_notice";

/// A second failure this long after the first one is told at once. A flow that
/// runs once a day would otherwise fail for three days before anyone hears.
const LONG_STREAK_MS: i64 = 12 * 60 * 60 * 1000;

/// Prefrontal refuses a notice with a longer `error_kind`.
pub(crate) const MAX_ERROR_KIND_BYTES: usize = 128;

#[derive(Default)]
struct Streak {
    count: u64,
    since: Option<i64>,
    latest: Option<Failure>,
    /// What a `failing` notice says about [`goes_on`]. `None` leaves it out.
    repeats: Option<bool>,
}
struct Failure {
    run_id: String,
    version: u32,
    kind: Option<String>,
    started: bool,
}

fn streak(conn: &Connection, flow: &str) -> Result<Streak> {
    let mut result = Streak::default();
    let sql = {
        "SELECT run_id,state,error_kind,ended_at,flow_version,script_started FROM run_history WHERE flow_id=?1 ORDER BY admit_seq DESC,run_id DESC"
    };
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt.query_map([flow], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, i64>(3)?,
            r.get::<_, u32>(4)?,
            r.get::<_, bool>(5)?,
        ))
    })?;
    for row in rows {
        let (run_id, state, kind, at, version, started) = row?;
        if state == "succeeded" {
            break;
        }
        if counted(conn, &run_id, &state, kind.as_deref())? {
            result.count += 1;
            result.since = Some(at);
            if result.latest.is_none() {
                result.latest = Some(Failure {
                    run_id,
                    version,
                    kind,
                    started,
                });
            }
        }
    }
    Ok(result)
}

fn sanitize(code: &str) -> String {
    code.bytes()
        .take(MAX_ERROR_KIND_BYTES)
        .map(|b| {
            if b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.:-".contains(&b) {
                char::from(b)
            } else {
                '_'
            }
        })
        .collect()
}

/// The flow's owner for a health notice, read from basal's own `flows.owner`
/// record in the same transaction that writes the outbox row. This is a routing
/// hint, never a commit gate: with no stored owner (or no flow row) it returns
/// `None` and the caller leaves `owner` out of the body, so prefrontal falls
/// back to its own install-table lookup as before. Unlike sink writes, an agent-authored workspace or
/// global flow still names its authoring agent here. The stored owner is already
/// the stable agent id for agent flows (agents install only for themselves, and
/// an operator install in an agent's name stores that stable id); template and
/// package instances store the agent the instance runs for.
fn owner(tx: &Transaction, flow: &str) -> Result<Option<Value>> {
    let owner: Option<String> = tx
        .query_row("SELECT owner FROM flows WHERE flow_id=?1", [flow], |r| {
            r.get(0)
        })
        .optional()?
        .flatten();
    Ok(match owner.as_deref() {
        Some(crate::decisions::OPERATOR_ACTOR) => Some(json!({"kind": "operator"})),
        Some(crate::decisions::LOCAL_AUTHOR) => Some(json!({"kind": "local"})),
        Some(agent) => Some(json!({"kind": "agent", "agent_id": agent})),
        None => None,
    })
}

fn payload(
    flow: &str,
    episode: i64,
    kind: &str,
    streak: &Streak,
    run: &Failure,
    at: i64,
    owner: Option<Value>,
) -> Value {
    let mut body = serde_json::Map::with_capacity(12);
    body.insert(
        "notice_id".into(),
        Value::String(format!("{flow}:{episode}:{kind}")),
    );
    body.insert("flow_id".into(), Value::String(flow.to_owned()));
    if let Some(owner) = owner {
        body.insert("owner".into(), owner);
    }
    body.insert("version".into(), json!(run.version));
    body.insert("kind".into(), Value::String(kind.to_owned()));
    body.insert("consecutive_failures".into(), json!(streak.count));
    body.insert(
        "error_kind".into(),
        json!(if kind == "recovered" {
            None
        } else {
            run.kind.as_deref().map(sanitize)
        }),
    );
    body.insert(
        "phase".into(),
        json!(if kind == "failing" {
            Some(if run.started { "script" } else { "preamble" })
        } else {
            None
        }),
    );
    body.insert("failing_since_ms".into(), json!(streak.since));
    body.insert("run_id".into(), Value::String(run.run_id.clone()));
    body.insert("at_ms".into(), json!(at));
    if let Some(repeats) = streak.repeats {
        body.insert("repeats".into(), Value::Bool(repeats));
    }
    Value::Object(body)
}

fn enqueue(tx: &Transaction, flow: &str, body: Value, now: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO outbox(at,kind,flow_id,body) VALUES (?1,?2,?3,?4)",
        params![now, KIND, flow, body.to_string()],
    )?;
    Ok(())
}

/// The number of the flow's next episode. It is part of the notice's id, and
/// Agent Coordination drops an id it has seen before. So the time of day is the
/// floor: a number isn't given out twice after an older store was put back.
fn next_episode(tx: &Transaction, flow: &str, now: i64) -> Result<i64> {
    tx.execute(
        "INSERT INTO flow_owner_notice_latches(flow_id,episode) VALUES (?1,MAX(1,?2))
         ON CONFLICT(flow_id) DO UPDATE SET episode=MAX(episode+1,?2)",
        params![flow, now],
    )?;
    Ok(tx.query_row(
        "SELECT episode FROM flow_owner_notice_latches WHERE flow_id=?1",
        [flow],
        |r| r.get(0),
    )?)
}

/// `tells_repeats` says that prefrontal takes the member `repeats`. An older one
/// refuses a notice with it. `delivered` says that the run got a message through
/// that wakes a Fonso. `secret_use_notice_code` is `not_found` or
/// `credential_replaced` if the vault refused a declared key with either code.
/// `refused_call` names the module and the code if the run failed with the refusal
/// of one of its calls; it is told in place of `script`, and only here: the stored
/// run keeps `script`.
pub(crate) fn finish_run_staged(
    tx: &Transaction,
    run_id: &str,
    now: i64,
    tells_repeats: bool,
    delivered: bool,
    secret_use_notice_code: Option<&str>,
    refused_call: Option<&str>,
) -> Result<()> {
    finish(
        tx,
        run_id,
        now,
        tells_repeats,
        delivered,
        secret_use_notice_code,
        refused_call,
    )
}

fn counted(conn: &Connection, id: &str, state: &str, kind: Option<&str>) -> Result<bool> {
    ops::counted_failure_staged(conn, id, state, kind)
}

/// The failures to tell the owner about now, if any, after `run_id` ended.
fn to_tell(
    tx: &Transaction,
    run_id: &str,
    flow: &str,
    state: &str,
    kind: Option<&str>,
    now: i64,
    delivered: bool,
) -> Result<Option<Streak>> {
    let one_time = repeats(tx, run_id, flow)? == Some(false);
    // Only something after the message didn't settle in time, such as ending the
    // watch. The owner has what the run was for.
    if one_time && delivered && kind == Some("deadline") {
        return Ok(None);
    }
    if counted(tx, run_id, state, kind)? {
        let streak = streak(tx, flow)?;
        let lasts_long = streak
            .since
            .is_some_and(|since| since <= now.saturating_sub(LONG_STREAK_MS));
        let tell = streak.count >= 3 || (streak.count == 2 && lasts_long) || one_time;
        return Ok(tell.then_some(streak));
    }
    // A run that ended because something it needs wasn't ready doesn't count
    // against the flow: the next run finds it ready. If there is no next run,
    // the owner has lost it all the same. The same holds for a run that still
    // waited for its start when its instance reached its end, and for one whose
    // log was lost. An instance that
    // somebody ended is marked as removed.
    let lost = match state {
        "failed" => matches!(kind, Some("readiness_rejection" | "deadline")),
        "cancelled" => match kind {
            Some(crate::run_decisions::HISTORY_LOST) => !crate::packages::removed(tx, flow)?,
            Some("removed") => {
                crate::templates::expired(tx, flow, now)? && !crate::packages::removed(tx, flow)?
            }
            _ => false,
        },
        _ => false,
    };
    if !(one_time && lost) {
        return Ok(None);
    }
    let (since, latest) = tx.query_row(
        "SELECT ended_at,flow_version,error_kind,script_started FROM run_history WHERE run_id=?1",
        [run_id],
        |r| {
            Ok((
                r.get(0)?,
                Failure {
                    run_id: run_id.into(),
                    version: r.get(1)?,
                    kind: r.get(2)?,
                    started: r.get(3)?,
                },
            ))
        },
    )?;
    Ok(Some(Streak {
        count: 1,
        since: Some(since),
        latest: Some(latest),
        repeats: None,
    }))
}

/// Whether the flow does something by itself that makes up for this failed run.
/// A one-time schedule doesn't come again. An event is used up with the run it
/// started, and an instance that listens to events alone, such as one that waits
/// for a merge, may never get another. `None` for any other flow that starts on
/// events alone, because its next event may be about something else, and if the
/// manifest can't be read: a notice must never keep a run from ending.
fn repeats(tx: &Transaction, run_id: &str, flow: &str) -> Result<Option<bool>> {
    let manifest: Option<String> = tx
        .query_row(
            "SELECT s.manifest FROM run_history h JOIN run_snapshots s USING(snapshot_id)
             WHERE h.run_id=?1",
            [run_id],
            |r| r.get(0),
        )
        .optional()?;
    trigger_repeats(tx, manifest, flow)
}

/// Whether nothing makes up for a run that hasn't ended yet, or has ended, by
/// the same rule as [`repeats`].
pub(crate) fn comes_once(conn: &Connection, run_id: &str, flow: &str) -> Result<bool> {
    let manifest: Option<String> = conn
        .query_row(
            "SELECT manifest FROM run_snapshots WHERE snapshot_id=COALESCE(
                 (SELECT snapshot_id FROM live_runs WHERE run_id=?1),
                 (SELECT snapshot_id FROM run_history WHERE run_id=?1))",
            [run_id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(trigger_repeats(conn, manifest, flow)? == Some(false))
}

fn trigger_repeats(
    conn: &Connection,
    manifest: Option<String>,
    flow: &str,
) -> Result<Option<bool>> {
    let Some(manifest) = manifest.and_then(|text| serde_json::from_str::<Value>(&text).ok()) else {
        return Ok(None);
    };
    let trigger = &manifest["trigger"];
    if !trigger["schedule"].is_null() {
        return Ok(Some(trigger["schedule"]["at"].is_null()));
    }
    if trigger["events"].is_array() {
        return Ok(crate::templates::is_instance(conn, flow)?.then_some(false));
    }
    Ok(Some(true))
}

/// [`repeats`] for the notice. A flow that would run again, but is disabled,
/// removed or past its end, gives `None`: its trigger doesn't say what comes next.
/// What came only once is lost either way.
pub(crate) fn goes_on(
    tx: &Transaction,
    run_id: &str,
    flow: &str,
    now: i64,
) -> Result<Option<bool>> {
    let repeats = repeats(tx, run_id, flow)?;
    if repeats == Some(true)
        && (crate::install::is_disabled(tx, flow)?
            || crate::packages::removed(tx, flow)?
            || crate::templates::expired(tx, flow, now)?)
    {
        return Ok(None);
    }
    Ok(repeats)
}

fn finish(
    tx: &Transaction,
    run_id: &str,
    now: i64,
    tells_repeats: bool,
    delivered: bool,
    secret_use_notice_code: Option<&str>,
    refused_call: Option<&str>,
) -> Result<()> {
    let (flow, state, version, kind): (String, String, u32, Option<String>) = tx.query_row(
        "SELECT flow_id,state,flow_version,error_kind FROM run_history WHERE run_id=?1",
        [run_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO flow_owner_notice_latches(flow_id) VALUES (?1)",
        [&flow],
    )?;
    let failing: Option<i64> = tx.query_row(
        "SELECT failing_episode FROM flow_owner_notice_latches WHERE flow_id=?1",
        [&flow],
        |r| r.get(0),
    )?;
    if state == "succeeded" {
        if let Some(episode) = failing {
            let run = Failure {
                run_id: run_id.into(),
                version,
                kind: None,
                started: true,
            };
            let since = tx.query_row(
                "SELECT failing_since_ms FROM flow_owner_notice_latches WHERE flow_id=?1",
                [&flow],
                |r| r.get(0),
            )?;
            let owner = owner(tx, &flow)?;
            enqueue(
                tx,
                &flow,
                payload(
                    &flow,
                    episode,
                    "recovered",
                    &Streak {
                        since,
                        ..Streak::default()
                    },
                    &run,
                    now,
                    owner,
                ),
                now,
            )?;
            tx.execute(
                "UPDATE flow_owner_notice_latches SET failing_episode=NULL WHERE flow_id=?1",
                [&flow],
            )?;
        }
    } else if failing.is_none() {
        // Once this episode's notice is queued nothing more is sent until a
        // success, so later failures skip the history scan. A flow that keeps
        // failing would otherwise rescan its whole streak on every run, inside
        // the write transaction.
        let told = match secret_use_notice_code {
            // Tell the owner about the first failure so they can check the
            // request and its permission. The script's error alone would not
            // name the vault refusal.
            Some(code) if counted(tx, run_id, &state, kind.as_deref())? => {
                let mut streak = streak(tx, &flow)?;
                if let Some(latest) = &mut streak.latest {
                    latest.kind = Some(code.into());
                }
                Some(streak)
            }
            _ => {
                let mut told = to_tell(tx, run_id, &flow, &state, kind.as_deref(), now, delivered)?;
                if let Some(refused) = refused_call
                    && let Some(latest) = told.as_mut().and_then(|streak| streak.latest.as_mut())
                    && latest.run_id == run_id
                    && latest.kind.as_deref() == Some("script")
                {
                    latest.kind = Some(refused.into());
                }
                told
            }
        };
        if let Some(mut streak) = told {
            if tells_repeats {
                streak.repeats = goes_on(tx, run_id, &flow, now)?;
            }
            let episode = next_episode(tx, &flow, now)?;
            let owner = owner(tx, &flow)?;
            enqueue(
                tx,
                &flow,
                payload(
                    &flow,
                    episode,
                    "failing",
                    &streak,
                    streak.latest.as_ref().expect("counted failure"),
                    now,
                    owner,
                ),
                now,
            )?;
            tx.execute("UPDATE flow_owner_notice_latches SET failing_episode=?2,failing_since_ms=?3 WHERE flow_id=?1", params![flow,episode,streak.since])?;
        }
    }
    Ok(())
}

pub(crate) fn auto_disabled_committed(tx: &Transaction, flow: &str, now: i64) -> Result<()> {
    // Rate limits count admissions, including runs outside the terminal failure streak.
    let latest = tx.query_row(
        "SELECT run_id,flow_version,error_kind,script_started FROM run_history WHERE flow_id=?1 ORDER BY admit_seq DESC,run_id DESC LIMIT 1",
        [flow],
        |r| Ok(Failure { run_id: r.get(0)?, version: r.get(1)?, kind: r.get(2)?, started: r.get(3)? }),
    ).optional()?;
    let Some(latest) = latest else {
        tracing::warn!(target: "owner_notice", flow_id = flow, code = "run_missing", "cannot enqueue an auto-disabled owner notice without an admitted run");
        return Ok(());
    };
    let episode = next_episode(tx, flow, now)?;
    let streak = streak(tx, flow)?;
    let owner = owner(tx, flow)?;
    enqueue(
        tx,
        flow,
        payload(flow, episode, "auto_disabled", &streak, &latest, now, owner),
        now,
    )
}

/// Tells the owner that a run ended because nobody decided about it. Each such
/// run is an episode of its own. It says nothing about whether the flow fails,
/// so the failing latch stays as it is.
pub(crate) fn undecided(tx: &Transaction, run_id: &str, now: i64) -> Result<()> {
    let (flow, run) = tx.query_row(
        "SELECT flow_id,flow_version,error_kind,script_started FROM run_history WHERE run_id=?1",
        [run_id],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                Failure {
                    run_id: run_id.into(),
                    version: r.get(1)?,
                    kind: r.get(2)?,
                    started: r.get(3)?,
                },
            ))
        },
    )?;
    let episode = next_episode(tx, &flow, now)?;
    let owner = owner(tx, &flow)?;
    let body = payload(
        &flow,
        episode,
        crate::undecided::UNDECIDED,
        &Streak::default(),
        &run,
        now,
        owner,
    );
    enqueue(tx, &flow, body, now)
}

/// Query SQLite for the latest run without accessing a run actor.
pub(crate) fn auto_disabled(tx: &Transaction, flow: &str, now: i64) -> Result<()> {
    let latest = tx.query_row(
        "SELECT l.run_id,i.flow_version,NULL FROM live_runs l JOIN run_identities i USING(run_id)
         WHERE l.flow_id=?1 ORDER BY l.admit_seq DESC,l.run_id DESC LIMIT 1",
        [flow],
        |r| Ok(Failure { run_id: r.get(0)?, version: r.get(1)?, kind: r.get(2)?, started: false }),
    ).optional()?;
    let latest = match latest {
        Some(latest) => Some(latest),
        None => tx
            .query_row(
                "SELECT run_id,flow_version,error_kind FROM run_history WHERE flow_id=?1
             ORDER BY admit_seq DESC,run_id DESC LIMIT 1",
                [flow],
                |r| {
                    Ok(Failure {
                        run_id: r.get(0)?,
                        version: r.get(1)?,
                        kind: r.get(2)?,
                        started: false,
                    })
                },
            )
            .optional()?,
    };
    if let Some(latest) = latest {
        let episode = next_episode(tx, flow, now)?;
        let owner = owner(tx, flow)?;
        enqueue(
            tx,
            flow,
            payload(
                flow,
                episode,
                "auto_disabled",
                &Streak::default(),
                &latest,
                now,
                owner,
            ),
            now,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_bounded_ascii_without_detail_text() {
        let code = sanitize(&format!("bad CODE/é{}", "x".repeat(200)));
        assert_eq!(code.len(), 128);
        assert!(
            code.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.:-".contains(&b))
        );
        assert_eq!(sanitize("event_not_visible"), "event_not_visible");
    }

    #[test]
    fn request_bytes_match_committed_vectors() {
        let owner = json!({"kind": "agent", "agent_id": "agent-example"});
        let cases = [("failing-preamble", "failing", false, Some("event_not_visible")),
            ("failing-script", "failing", true, Some("script")),
            ("auto-disabled", "auto_disabled", true, Some("script")),
            ("recovered", "recovered", true, None)]
            .into_iter().map(|(name,kind,started,code)| {
                let run = Failure {run_id: if kind == "recovered" { "run-4" } else { "run-3" }.into(),version:2,kind:code.map(str::to_owned),started};
                let streak = Streak { count:if kind == "recovered" {0} else {3}, since:Some(1000),..Streak::default()};
                json!({"name":name,"request":payload("flow-example",1,kind,&streak,&run,3000,Some(owner.clone())).to_string()})
            });
        let undecided = Failure {
            run_id: "run-5".into(),
            version: 2,
            kind: Some("undecided".into()),
            started: true,
        };
        let undecided = [("undecided", Some(owner.clone())), ("undecided-without-owner", None)]
            .map(|(name, owner)| {
                json!({"name":name,"request":payload("flow-example",2,"undecided",&Streak::default(),&undecided,86_403_000,owner).to_string()})
            });
        let cases = cases.chain(undecided).collect::<Vec<_>>();
        let generated = json!({"schema_version":1,"cases":cases});
        let committed: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/owner-notice/vectors.json"
        ))
        .unwrap();
        assert_eq!(generated, committed, "owner notice request bytes drifted");
    }

    #[test]
    fn a_failing_notice_can_say_whether_the_flow_runs_again() {
        for (name, count, since, repeats, error) in [
            ("failing-repeats.json", 3, 1000, true, "script"),
            (
                "failing-refused-call.json",
                3,
                1000,
                true,
                "script:plexus.sign_in_needed",
            ),
            ("failing-used-up.json", 1, 3000, false, "script"),
        ] {
            let run = Failure {
                run_id: "run-3".into(),
                version: 2,
                kind: Some(error.into()),
                started: true,
            };
            let streak = Streak {
                count,
                since: Some(since),
                latest: None,
                repeats: Some(repeats),
            };
            let owner = json!({"kind": "agent", "agent_id": "agent-example"});
            let body = payload(
                "flow-example",
                1,
                "failing",
                &streak,
                &run,
                3000,
                Some(owner),
            );
            crate::owner_cards::samples::check(name, &body.to_string());
        }
    }
}
