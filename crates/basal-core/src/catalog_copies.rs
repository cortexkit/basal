//! Catalog ensure records intent and reserves cards without authorizing a flow.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use super::{
    PackageError, PackageReconciler, check_instance_id, check_instance_owner, instance_id,
    is_registered, refused,
};
use crate::{
    CoreError, Runtime, agent_move, agent_retirement as identity, cards, catalog_consumer,
    manifest::Manifest,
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
    intent: &CopyIntent,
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
    if incoming == current && operation != "ensure" {
        return Err(refused("generation_conflict"));
    }
    // A decline is the one decision that replaces a reserved ensure's reply.
    if let Some((card, generation)) = &intent.declined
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

fn ensure_copy(
    tx: &Transaction<'_>,
    id: &str,
    package: &str,
    agent: &str,
    generation: i64,
    now: i64,
) -> EnsureResult<Value> {
    let intent = CopyIntent::read(tx, package, agent)?;
    if let Some(reply) = replay(tx, package, agent, id, generation, &intent)? {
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
        (None, _) => json!({"flow_id":id,"generation":generation,"state":"not_installed"}),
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
            let card = reserve_card(tx, id, agent, &target, seq, now)?;
            json!({"flow_id":id,"generation":generation,"state":"pending","card_id":card})
        }
    };

    tx.execute(
        "INSERT INTO catalog_copies (flow_id,package,agent_id,intent,intent_seq) VALUES (?1,?2,?3,'on',?4)
         ON CONFLICT(package,agent_id) DO UPDATE SET intent='on',intent_seq=excluded.intent_seq,
            first_use_code=NULL,declined_card_id=NULL,declined_generation=NULL
         WHERE catalog_copies.intent='off'",
        params![id, package, agent, seq],
    )?;
    tx.execute(
        "INSERT INTO catalog_ensure_generations (package,agent_id,generation,operation,reply) VALUES (?1,?2,?3,'ensure',?4)
         ON CONFLICT(package,agent_id) DO UPDATE SET generation=excluded.generation,operation=excluded.operation,reply=excluded.reply",
        params![package, agent, generation, reply.to_string()],
    )?;
    Ok(reply)
}

fn reserve_card(
    tx: &Transaction<'_>,
    id: &str,
    agent: &str,
    target: &Installed,
    seq: i64,
    now: i64,
) -> EnsureResult<String> {
    let last = tx
        .query_row(
            "SELECT attempt,card_id,state='pending' AND intent_seq=?3 AND origin<>'update'
         FROM catalog_copy_cards WHERE flow_id=?1 AND version=?2 ORDER BY attempt DESC LIMIT 1",
            params![id, target.version, seq],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()?;
    let attempt = match last {
        Some((_, card, true)) => return Ok(card),
        Some((attempt, _, false)) => attempt + 1,
        None => 1,
    };
    let card = format!(
        "{}:a{attempt}",
        cards::card_id(id, target.version, &target.hash)
    );
    tx.execute(
        "INSERT INTO catalog_copy_cards (flow_id,version,attempt,card_id,origin,code_hash,install_id,intent_seq,state,author,created_at)
         VALUES (?1,?2,?3,?4,'ensure',?5,?6,?7,'pending',?8,?9)",
        params![id, target.version, attempt, card, target.hash.as_slice(), cards::mint_install_id()?, seq, agent, now],
    )?;
    Ok(card)
}
