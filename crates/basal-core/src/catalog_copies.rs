//! Catalog ensure records intent and reserves cards without authorizing a flow.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use super::{
    PackageError, PackageReconciler, check_instance_id, check_instance_owner, instance_id,
    is_registered, refused,
};
use crate::bus_outbox::{CopyState, enqueue_copy_changed};
use crate::{
    CoreError, Runtime, agent_move, agent_retirement as identity, catalog_consumer,
    catalog_copy_cards, catalog_use, manifest::Manifest,
};

type EnsureResult<T> = Result<T, PackageError>;

impl Runtime {
    pub fn catalog_owns_package(&self, package: &str) -> crate::Result<bool> {
        self.store()
            .read(|conn| Ok(catalog_consumer::owns(conn, package)?))
    }

    pub fn ensure_catalog_instance(
        &self,
        caller: PackageReconciler<'_>,
        package: &str,
        agent: &str,
        generation: i64,
        has_version: bool,
        has_persona: bool,
    ) -> EnsureResult<Value> {
        self.check_package_instance_owner(caller, package)?;
        if !matches!(caller, PackageReconciler::Core) {
            return Err(refused("package_unregistered"));
        }
        let seen = identity::before_read(self, agent)?;
        let known = self.catalog().agent_id(agent);
        let ensure = |tx: &Transaction<'_>, reconfirmed: bool| {
            check_instance_owner(tx, package, caller)?;
            match agent_move::hold(tx, agent)? {
                Some(agent_move::Hold::Frozen { .. }) => return Err(refused("agent_moving")),
                Some(agent_move::Hold::Moved { .. }) => return Err(refused("agent_moved")),
                Some(agent_move::Hold::Archived { .. }) => return Err(refused("agent_archived")),
                None => {}
            }
            if !reconfirmed {
                match &known {
                    Ok(id) if id.as_deref() == Some(agent) => {}
                    Ok(_) => return Err(refused("agent_unknown")),
                    Err(_) => return Err(refused(basal_host::catalog::AGENT_REGISTRY_UNAVAILABLE)),
                }
            }
            if has_version {
                return Err(invalid("version", "catalog ensure must omit version"));
            }
            if is_registered(tx, package)? {
                return Err(invalid("version", "non-catalog ensure requires version"));
            }
            if has_persona {
                return Err(invalid("persona", "catalog ensure must omit persona"));
            }
            if generation < 0 {
                return Err(invalid("generation", "generation must be nonnegative"));
            }
            let id = instance_id(package, agent);
            ensure_copy(
                tx,
                &id,
                package,
                agent,
                generation,
                self.config().clock.now_ms(),
            )
        };
        identity::write(
            self,
            agent,
            seen,
            |r| refused(r.code()),
            |tx, reconfirmed| match ensure(tx, reconfirmed) {
                Err(PackageError::Store(error)) => Err(error),
                outcome => Ok(outcome),
            },
        )?
    }
}

fn invalid(field: &'static str, message: &'static str) -> PackageError {
    PackageError::InvalidField { field, message }
}

#[derive(Default)]
struct CopyIntent {
    on: bool,
    seq: i64,
    version: Option<u32>,
    first_use_code: Option<String>,
    declined: Option<(String, i64)>,
}

impl CopyIntent {
    fn read(conn: &Connection, package: &str, agent: &str) -> rusqlite::Result<Self> {
        Ok(conn.query_row(
            "SELECT intent='on',intent_seq,version,first_use_code,declined_card_id,declined_generation
             FROM catalog_copies WHERE package=?1 AND agent_id=?2",
            params![package, agent],
            |r| Ok(Self {
                on: r.get(0)?,
                seq: r.get(1)?,
                version: r.get(2)?,
                first_use_code: r.get(3)?,
                declined: r.get::<_, Option<String>>(4)?.zip(r.get(5)?),
            }),
        ).optional()?.unwrap_or_default())
    }
}

fn replay(
    conn: &Connection,
    package: &str,
    agent: &str,
    id: &str,
    incoming: i64,
    requested: &str,
    declined: Option<&(String, i64)>,
) -> EnsureResult<Option<Value>> {
    let Some((current, operation, reply)) = conn.query_row(
        "SELECT generation,operation,reply FROM catalog_ensure_generations WHERE package=?1 AND agent_id=?2",
        params![package, agent],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?)),
    ).optional()? else {
        return Ok(None);
    };
    let stale = || PackageError::Refused {
        code: "generation_stale",
        current: Some(current),
    };
    if incoming <= current && reply.is_none() {
        return Err(stale());
    }
    if incoming == current && operation != requested {
        return Err(refused("generation_conflict"));
    }
    // A decline is the one decision that replaces a reserved ensure's reply.
    if let Some((card, generation)) = declined
        && incoming <= *generation
    {
        return Ok(Some(
            json!({"flow_id":id,"generation":incoming,"state":"declined","card_id":card}),
        ));
    }
    if incoming < current {
        return Err(stale());
    }
    if incoming == current {
        return reply
            .map(|text| {
                serde_json::from_str(&text).map_err(|e| CoreError::Corrupt(e.to_string()).into())
            })
            .transpose();
    }
    Ok(None)
}

fn record(
    tx: &Transaction<'_>,
    package: &str,
    agent: &str,
    generation: i64,
    operation: &str,
    reply: &Value,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO catalog_ensure_generations (package,agent_id,generation,operation,reply) VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(package,agent_id) DO UPDATE SET generation=excluded.generation,operation=excluded.operation,reply=excluded.reply",
        params![package, agent, generation, operation, reply.to_string()],
    )?;
    Ok(())
}

pub(super) fn turn_off(
    tx: &Transaction<'_>,
    package: &str,
    agent: &str,
    generation: i64,
    now: i64,
) -> EnsureResult<(Value, bool)> {
    if generation < 0 {
        return Err(invalid("generation", "generation must be nonnegative"));
    }
    let id = instance_id(package, agent);
    if let Some(reply) = replay(tx, package, agent, &id, generation, "remove", None)? {
        return Ok((reply, false));
    }
    let has_intent = tx.execute(
        "UPDATE catalog_copies SET intent='off',intent_seq=intent_seq+1,
         first_use_code=NULL,update_version=NULL,update_code=NULL,
         declined_card_id=NULL,declined_generation=NULL WHERE flow_id=?1 AND package=?2 AND agent_id=?3",
        params![id, package, agent],
    )? != 0;
    if has_intent {
        let open = tx.prepare("SELECT card_id FROM catalog_copy_cards WHERE flow_id=?1 AND state='pending' ORDER BY version,attempt")?
            .query_map([&id], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for card in open {
            catalog_copy_cards::supersede_catalog_attempt(tx, &card, now)?;
        }
        enqueue_copy_changed(tx, &id, CopyState::NotInstalled, now)?;
    }
    let removed = tx.execute(
        "UPDATE flows SET removed=1,removed_at=?4 WHERE flow_id=?1 AND package=?2 AND owner=?3 AND removed=0",
        params![id, package, agent, now],
    )? != 0;
    if removed {
        catalog_use::append(tx, catalog_use::Change::Clear, &id, package, agent)?;
    }
    let reply = json!({"flow_id":id,"generation":generation,"removed":removed});
    record(tx, package, agent, generation, "remove", &reply)?;
    Ok((reply, removed))
}

struct Installed {
    version: u32,
    hash: [u8; 32],
    manifest: String,
    revoked: bool,
}

impl Installed {
    fn read(conn: &Connection, package: &str) -> rusqlite::Result<Option<Self>> {
        conn.query_row(
            "SELECT version,code_hash,manifest,revoked_at IS NOT NULL FROM catalog_installs
             WHERE package=?1 AND installed=1",
            [package],
            |r| {
                Ok(Self {
                    version: r.get(0)?,
                    hash: r.get(1)?,
                    manifest: r.get(2)?,
                    revoked: r.get(3)?,
                })
            },
        )
        .optional()
    }
}

pub(crate) fn announce_package_drop(
    tx: &Transaction<'_>,
    package: &str,
    now: i64,
) -> crate::Result<()> {
    let copies = tx
        .prepare("SELECT flow_id FROM catalog_copies WHERE package=?1 ORDER BY flow_id")?
        .query_map([package], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for flow in copies {
        enqueue_copy_changed(tx, &flow, CopyState::NotInstalled, now)?;
    }
    Ok(())
}

pub(crate) fn retry_refused_first_use(
    tx: &Transaction<'_>,
    package: &str,
    now: i64,
) -> crate::Result<bool> {
    let copies = tx
        .prepare(
            "UPDATE catalog_copies SET first_use_code=NULL
         WHERE package=?1 AND first_use_code IS NOT NULL AND intent='on'
         AND detach_generation IS NULL AND detach_deferred IS NULL AND removed_by IS NULL
         RETURNING flow_id,agent_id,intent_seq",
        )?
        .query_map([package], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if copies.is_empty() {
        return Ok(false);
    }
    let Some(target) = Installed::read(tx, package)? else {
        return Ok(false);
    };
    let manifest = Manifest::parse_stored(&target.manifest)
        .map_err(|error| CoreError::Corrupt(error.to_string()))?;
    if target.revoked || manifest.has_provider_secrets() || manifest.params.is_some() {
        return Ok(false);
    }
    let mut reserved = false;
    for (flow, agent, seq) in copies {
        if agent_move::hold(tx, &agent)?.is_some() {
            continue;
        }
        catalog_copy_cards::reserve(
            tx,
            catalog_copy_cards::Reservation {
                flow_id: &flow,
                agent: &agent,
                version: target.version,
                hash: &target.hash,
                intent_seq: seq,
                origin: "replacement",
                ensure_generation: None,
                now,
            },
        )?;
        reserved = true;
    }
    Ok(reserved)
}

fn record_intent(
    tx: &Transaction<'_>,
    id: &str,
    package: &str,
    agent: &str,
    seq: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq) VALUES (?1,?2,?3,'on',?4)
         ON CONFLICT(package,agent_id) DO UPDATE SET intent='on',intent_seq=excluded.intent_seq,
             first_use_code=NULL,declined_card_id=NULL,declined_generation=NULL
         WHERE catalog_copies.intent='off'",
        params![id, package, agent, seq],
    )?;
    Ok(())
}

fn ensure_copy(
    tx: &Transaction<'_>,
    id: &str,
    package: &str,
    agent: &str,
    generation: i64,
    now: i64,
) -> EnsureResult<Value> {
    let intent = CopyIntent::read(tx, package, agent)?;
    if let Some(reply) = replay(
        tx,
        package,
        agent,
        id,
        generation,
        "ensure",
        intent.declined.as_ref(),
    )? {
        return Ok(reply);
    }
    let installed = Installed::read(tx, package)?;
    if let Some(target) = &installed {
        let approved_revoked: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_installs WHERE package=?1 AND version=?2 AND revoked_at IS NOT NULL)",
            params![package, intent.version], |r| r.get(0),
        )?;
        if target.revoked || approved_revoked {
            return Err(refused("version_revoked"));
        }
    }

    let seq = intent.seq + i64::from(!intent.on);
    let active_version = if let Some(version) = intent.version.filter(|_| intent.on) {
        // Turning a copy back on can leave its old approval and values in
        // place while the new first-use card waits. Only a live flow is ensured.
        let live = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM flows WHERE flow_id=?1 AND package=?2 AND owner=?3
               AND approved_version=?4 AND removed=0)",
            params![id, package, agent, version],
            |r| r.get::<_, bool>(0),
        )?;
        live.then_some(version)
    } else {
        None
    };
    let reply = match (installed, active_version) {
        (None, _) => {
            record_intent(tx, id, package, agent, seq)?;
            json!({"flow_id":id,"generation":generation,"state":"not_installed"})
        }
        (Some(_), Some(version)) => {
            json!({"flow_id":id,"generation":generation,"state":"ensured","version":version})
        }
        (Some(target), None) => {
            if let Some(code) = intent.first_use_code.filter(|_| intent.on) {
                return Err(PackageError::CatalogFirstUseRefused(code));
            }
            let manifest = Manifest::parse_stored(&target.manifest)
                .map_err(|error| CoreError::Corrupt(error.to_string()))?;
            if manifest.has_provider_secrets() {
                return Err(refused("connect_ref_required"));
            }
            if manifest.params.is_some() {
                return Err(refused("package_has_params"));
            }
            check_instance_id(tx, id, package, agent)?;
            record_intent(tx, id, package, agent, seq)?;
            let card = reserve_card(tx, id, agent, &target, seq, generation, now)?;
            json!({"flow_id":id,"generation":generation,"state":"pending","card_id":card})
        }
    };

    record(tx, package, agent, generation, "ensure", &reply)?;
    Ok(reply)
}

fn reserve_card(
    tx: &Transaction<'_>,
    id: &str,
    agent: &str,
    target: &Installed,
    seq: i64,
    generation: i64,
    now: i64,
) -> EnsureResult<String> {
    let last = tx
        .query_row(
            "SELECT card_id,state='pending' AND intent_seq=?3 AND origin<>'update'
         FROM catalog_copy_cards WHERE flow_id=?1 AND version=?2 ORDER BY attempt DESC LIMIT 1",
            params![id, target.version, seq],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()?;
    if let Some((card, true)) = last {
        tx.execute("UPDATE catalog_copy_cards SET ensure_generation=?2 WHERE card_id=?1 AND origin='ensure' AND ensure_generation IS NULL", params![card, generation])?;
        return Ok(card);
    }
    Ok(catalog_copy_cards::reserve(
        tx,
        catalog_copy_cards::Reservation {
            flow_id: id,
            agent,
            version: target.version,
            hash: &target.hash,
            intent_seq: seq,
            origin: "ensure",
            ensure_generation: Some(generation),
            now,
        },
    )?)
}
