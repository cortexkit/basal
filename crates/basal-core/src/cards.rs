//! Install cards: the consent step between installing a version and
//! approving it.
//!
//! The attempt and its install identity are recorded before filing a card.
//! Approval and card settlement commit in the same transaction.

use basal_host::consent::{InstallAnswer, InstallChoice, InstallKind, PreparedStatement};
use basal_host::transport::WireError;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};

pub use crate::catalog_copy_cards::supersede_catalog_attempt;
use crate::error::{CoreError, Result};
use crate::install::{self, InstallError};
use crate::owner_cards::CardOutcome;
use crate::runtime::Runtime;
use crate::schedule::SchedulerConfig;
use crate::secret_install_wait::{self, AnswerPhase};

mod restored_resume;
mod undo_denial;

use crate::restore_at_rest::undo::{ended_attempts, regrant};
use undo_denial::denied_card;
pub(crate) use undo_denial::{retire_denied_card, retire_denied_flow_card, retire_denied_send};

/// Where a card stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardState {
    /// Install request saved locally; no approval or rejection yet.
    Pending,
    /// Approved: the version it shows is the flow's approved version (or was,
    /// until a newer one was approved).
    Approved,
    Rejected,
    Declined,
    Expired,
    Refused,
    Withdrawn,
    Superseded,
    /// An approval that arrived after a newer version of the flow had
    /// already been approved. Approving it would roll the flow back, so it
    /// changed nothing.
    Stale,
}

impl CardState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Declined => "declined",
            Self::Expired => "expired",
            Self::Refused => "refused",
            Self::Withdrawn => "withdrawn",
            Self::Superseded => "superseded",
            Self::Stale => "stale",
        }
    }

    fn parse(text: &str) -> Result<Self> {
        match text {
            "pending" => Ok(Self::Pending),
            "approved" => Ok(Self::Approved),
            "rejected" => Ok(Self::Rejected),
            "declined" => Ok(Self::Declined),
            "expired" => Ok(Self::Expired),
            "refused" => Ok(Self::Refused),
            "withdrawn" => Ok(Self::Withdrawn),
            "superseded" => Ok(Self::Superseded),
            "stale" => Ok(Self::Stale),
            other => Err(CoreError::Corrupt(format!("card state {other:?}"))),
        }
    }
}

/// One card as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CardRecord {
    pub card_id: String,
    pub flow_id: String,
    pub version: u32,
    pub code_hash: [u8; 32],
    /// The agent (or the operator) that installed the version.
    pub author: String,
    /// The card's fields as JSON, exactly as raised.
    pub card: String,
    pub state: CardState,
    pub rejected_reason: Option<String>,
    pub disposition: Option<String>,
    pub decided_by: Option<String>,
    /// The attempt number for this version. Absent on legacy unfiled cards.
    pub attempt: Option<i64>,
    /// Stable request identity. Legacy rows acquire one before being resent.
    pub install_id: Option<String>,
}

pub const WAITING_ON_KEYS: &str = crate::secret_install_wait::WAITING;
pub use crate::secret_install_wait::connect_needed;

pub fn key_decline_reason(reason: &str) -> Option<&str> {
    matches!(
        reason,
        crate::secret_install_wait::ENDED | crate::secret_install_wait::DEADLINE
    )
    .then_some(reason)
}

/// The decision on a card.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Approve,
    Reject,
}

/// What applying a decision did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decided {
    /// The decision was applied now and left the card in this state.
    Applied(CardState),
    /// The card had been decided before; nothing changed. A repeated
    /// delivery of the same decision lands here, and so does a contradictory
    /// one: the first decision stands.
    AlreadyDecided(CardState),
}

/// The card id for a version: derived from what the card shows, so the same
/// version always maps to the same card, and a different code hash (which
/// can only be a different version) never does.
pub fn card_id(flow_id: &str, version: u32, code_hash: &[u8; 32]) -> String {
    let hex: String = code_hash[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("card:{flow_id}:v{version}:{hex}")
}

const COLUMNS: &str = "card_id, flow_id, version, code_hash, author, card, state, decided_by, attempt, rejected_reason, disposition, install_id";

fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<CardRecord>> {
    let card_id: String = row.get(0)?;
    let flow_id: String = row.get(1)?;
    let version: i64 = row.get(2)?;
    let hash: Vec<u8> = row.get(3)?;
    let author: String = row.get(4)?;
    let card: String = row.get(5)?;
    let state: String = row.get(6)?;
    let decided_by: Option<String> = row.get(7)?;
    Ok((|| {
        Ok(CardRecord {
            card_id,
            flow_id,
            version: u32::try_from(version)
                .map_err(|_| CoreError::Corrupt(format!("card version {version}")))?,
            code_hash: crate::model::digest(hash)?,
            author,
            card,
            state: CardState::parse(&state)?,
            decided_by,
            attempt: row.get(8)?,
            rejected_reason: row.get(9)?,
            disposition: row.get(10)?,
            install_id: row.get(11)?,
        })
    })())
}

/// The card with this id, if any.
pub fn load(conn: &Connection, card_id: &str) -> Result<Option<CardRecord>> {
    conn.query_row(
        &format!("SELECT {COLUMNS} FROM install_cards WHERE card_id = ?1"),
        [card_id],
        from_row,
    )
    .optional()?
    .transpose()
}

/// Every card of a flow, oldest version first.
pub fn for_flow(conn: &Connection, flow_id: &str) -> Result<Vec<CardRecord>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLUMNS} FROM install_cards WHERE flow_id = ?1 ORDER BY version"
    ))?;
    let rows = stmt
        .query_map([flow_id], from_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter().collect()
}

/// Records the card for an installed version, or returns the one already
/// recorded for it. The card text of an existing card is kept: it is what
/// was raised, and the decision refers to it.
pub fn record(
    tx: &Transaction,
    flow_id: &str,
    version: u32,
    code_hash: &[u8; 32],
    author: &str,
    card: &str,
    now_ms: i64,
) -> Result<CardRecord> {
    let id = card_id(flow_id, version, code_hash);
    let install_id = || -> Result<String> {
        let current: Option<String> = tx.query_row(
            "SELECT install_id FROM installs WHERE flow_id=?1 AND version=?2",
            params![flow_id, version],
            |row| row.get(0),
        )?;
        if let Some(current) = current {
            return Ok(current);
        }
        let minted = mint_proven_install_id(tx)?;
        tx.execute(
            "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2",
            params![flow_id, version, minted],
        )?;
        Ok(minted)
    };
    if let Some(mut existing) = load(tx, &id)? {
        if existing.install_id.is_none() {
            let install_id = install_id()?;
            tx.execute(
                "UPDATE install_cards SET install_id=?2 WHERE card_id=?1",
                params![id, install_id],
            )?;
            existing.install_id = Some(install_id);
        }
        return Ok(existing);
    }
    crate::restore_at_rest::home_wait::refuse_owner(tx, author)?;
    if crate::restore_at_rest::home_wait::blocks_approval(tx, flow_id, version)? {
        return Err(CoreError::RestoreHomePending);
    }
    let install_id = install_id()?;
    tx.execute(
        "INSERT INTO install_cards (card_id, flow_id, version, code_hash, author, card, state, \
         created_at, install_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8)",
        params![
            id,
            flow_id,
            i64::from(version),
            code_hash.as_slice(),
            author,
            card,
            now_ms,
            install_id
        ],
    )?;
    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
    load(tx, &id)?.ok_or_else(|| CoreError::Store(format!("card {id} vanished after insert")))
}

pub(crate) fn mint_install_id(tx: &Transaction<'_>) -> Result<String> {
    mint_with_proof(tx, false)
}

/// A fresh installation ID can prove local issuance even before any restore.
pub(crate) fn mint_proven_install_id(tx: &Transaction<'_>) -> Result<String> {
    mint_with_proof(tx, true)
}

fn mint_with_proof(tx: &Transaction<'_>, prove_pristine: bool) -> Result<String> {
    let restored = crate::restore_at_rest::is_restored(tx)?;
    let id = random_identifier()?;
    if restored || prove_pristine {
        tx.execute(
            "INSERT INTO local_install_ids(install_id,origin) VALUES (?1,?2)",
            params![id, if restored { "restored" } else { "pristine" }],
        )?;
    }
    Ok(id)
}

pub(crate) fn lacks_install_id_proof(tx: &Transaction<'_>, id: &str) -> Result<bool> {
    if !crate::restore_at_rest::is_restored(tx)? {
        return Ok(false);
    }
    Ok(!has_local_install_id(tx, id)?)
}

pub(crate) fn has_local_install_id(tx: &Transaction<'_>, id: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM local_install_ids WHERE install_id=?1)",
        [id],
        |row| row.get(0),
    )?)
}

pub(crate) fn random_identifier() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|e| CoreError::Store(format!("install id entropy unavailable: {e}")))?;
    Ok(crate::ids::hex(&bytes))
}

/// Applies a decision to a pending card. Approval approves the card's
/// version, bound to its code hash, in the same transaction, so a crash can
/// never leave a card approved without its version approved or the reverse.
/// An approval also publishes an event for the version. Nobody is told of a
/// rejection: the author sees it only in the state of the card, in `flow.list` or
/// in the reply to another install of the version.
pub fn decide(
    tx: &Transaction,
    card_id: &str,
    decision: Decision,
    decided_by: &str,
    now_ms: i64,
    schedule: &SchedulerConfig,
) -> std::result::Result<Decided, InstallError> {
    let Some(card) = load(tx, card_id)? else {
        return Err(InstallError::NoSuchCard(card_id.to_owned()));
    };
    if card.state != CardState::Pending {
        return Ok(Decided::AlreadyDecided(card.state));
    }
    if retire_denied_card(tx, &card, now_ms)? {
        return Ok(Decided::AlreadyDecided(
            load(tx, card_id)?.map_or(CardState::Withdrawn, |current| current.state),
        ));
    }
    if regrant::has_guard(tx, &card.flow_id, card.version)? {
        return Err(InstallError::StaleVersion {
            flow_id: card.flow_id,
            version: card.version,
            approved: card.version,
        });
    }
    // This older decision path has no provider or binding proof. It must not
    // apply even a rejection to a waiting pin's local Resume attempt.
    if crate::restore_at_rest::customs::pin(tx, &card.flow_id)? == Some(card.version) {
        install::refuse_restored_install(tx, &card.flow_id, card.version)?;
    }
    let owner = crate::agent_move::restored_use::flow_owner(tx, &card.flow_id)?;
    let state = match decision {
        Decision::Reject => CardState::Rejected,
        Decision::Approve => match install::approve(
            tx,
            &card.flow_id,
            card.version,
            &card.code_hash,
            (card_id, install::ApprovalProvenance::Card),
            install::ApprovalProof::Card,
            now_ms,
            schedule,
        ) {
            Ok(_) => CardState::Approved,
            Err(InstallError::StaleVersion { .. }) => CardState::Stale,
            Err(e) => return Err(e),
        },
    };
    if matches!(state, CardState::Rejected | CardState::Stale) {
        ended_attempts::retain_flow(tx, &card.flow_id, Some(card.version))?;
    }
    if state == CardState::Stale {
        enqueue_withdrawals(
            tx,
            InstallKind::Flow,
            "card_id=?1 AND state='pending'",
            [card_id],
        )?;
    }
    let changed = tx.execute(
        "UPDATE install_cards SET state = ?2, decided_by = ?3, decided_at = ?4 \
         WHERE card_id = ?1 AND state = 'pending'",
        params![card_id, state.as_str(), decided_by, now_ms],
    )?;
    if changed != 0 && matches!(state, CardState::Approved | CardState::Rejected) {
        crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
        crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
    }
    Ok(Decided::Applied(state))
}

impl Runtime {
    /// Records (or finds) the card for an installed version.
    pub fn record_card(
        &self,
        flow_id: &str,
        version: u32,
        code_hash: &[u8; 32],
        author: &str,
        card: &str,
    ) -> Result<CardRecord> {
        let now = self.config().clock.now_ms();
        self.store()
            .write(|tx| record(tx, flow_id, version, code_hash, author, card, now))
    }

    pub fn card(&self, card_id: &str) -> Result<Option<CardRecord>> {
        self.store().read(|c| load(c, card_id))
    }

    pub fn cards(&self, flow_id: &str) -> Result<Vec<CardRecord>> {
        self.store().read(|c| for_flow(c, flow_id))
    }

    /// Applies a card's decision. A store failure is returned as
    /// [`InstallError::Store`] and leaves the card pending, so the consent
    /// plane can deliver the decision again.
    pub fn decide_card(
        &self,
        card_id: &str,
        decision: Decision,
        decided_by: &str,
    ) -> std::result::Result<Decided, InstallError> {
        let now = self.config().clock.now_ms();
        let schedule = self.config().schedule.clone();
        let mut outcome = None;
        self.store()
            .write(|tx| {
                // A refusal is a decision about the card, not a store
                // failure: report it without rolling anything back.
                match decide(tx, card_id, decision, decided_by, now, &schedule) {
                    Err(InstallError::Store(e)) => Err(e),
                    other => {
                        outcome = Some(other);
                        Ok(())
                    }
                }
            })
            .map_err(InstallError::Store)?;
        self.shared.signal.bump();
        if matches!(&outcome, Some(Ok(Decided::Applied(CardState::Approved)))) {
            let flow = self
                .store()
                .read(|c| {
                    Ok(c.query_row(
                        "SELECT flow_id FROM install_cards WHERE card_id=?1",
                        [card_id],
                        |r| r.get::<_, String>(0),
                    )?)
                })
                .map_err(InstallError::Store)?;
            self.release_unused_flow_routes_for(&flow)
                .map_err(InstallError::Store)?;
        }
        outcome.unwrap_or_else(|| {
            Err(InstallError::Store(CoreError::Store(
                "the card decision produced no outcome".into(),
            )))
        })
    }
}

#[derive(Clone, Debug)]
pub struct FilingAttempt {
    pub kind: InstallKind,
    pub card: CardRecord,
    pub attempt: u32,
    pub install_id: String,
    pub provider: String,
    pub request: Option<Value>,
}

#[derive(Clone, Debug)]
pub enum Filing {
    Approved {
        card: Option<CardRecord>,
        approval: Value,
    },
    Declined(Option<CardRecord>),
    Filed(FilingAttempt),
    Send(FilingAttempt),
    New,
    Idle,
    DeferredPersonaOff {
        attempt: Option<i64>,
    },
}

/// Who asked to file a new install attempt. Resends do not record local use.
#[derive(Clone, Copy)]
pub enum FilingOrigin<'a> {
    Basal,
    LocalRequest { author: &'a str },
    RestoredResume(&'a crate::restore_at_rest::ValidatedRestoredResume<'a>),
    RestoredPackageEnsure,
}

pub(crate) fn table(kind: InstallKind) -> (&'static str, &'static str) {
    match kind {
        InstallKind::Flow => ("install_cards", "flow_id"),
        InstallKind::Package => ("package_cards", "package"),
        InstallKind::CatalogCopy => ("catalog_copy_cards", "flow_id"),
    }
}

/// Queue the withdrawal of each attempt that `condition` selects and whose card has
/// an id at its provider. That includes a card that has to be sent again after an
/// older store was put back: its old id can still be open there. Withdrawing a
/// settled card has no effect. The queue keeps the id even if the attempt's row is
/// replaced.
pub(crate) fn enqueue_withdrawals(
    tx: &Transaction<'_>,
    kind: InstallKind,
    condition: &str,
    bindings: impl rusqlite::Params,
) -> Result<()> {
    let (table, _) = table(kind);
    tx.execute(
        &format!(
            "INSERT OR IGNORE INTO decision_withdrawals(consent_path,elicitation_id)
            SELECT 'consent:' || provider,request_id FROM {table}
            WHERE provider IS NOT NULL AND request_id IS NOT NULL
                AND ({condition})"
        ),
        bindings,
    )?;
    Ok(())
}

fn catalog_columns() -> String {
    COLUMNS.replace("author, card", "COALESCE(author,''), COALESCE(card,'null')")
}

pub(crate) fn catalog_card(conn: &Connection, card_id: &str) -> Result<Option<CardRecord>> {
    conn.query_row(
        &format!(
            "SELECT {} FROM catalog_copy_cards WHERE card_id=?1",
            catalog_columns()
        ),
        [card_id],
        from_row,
    )
    .optional()?
    .transpose()
}

pub(crate) fn card_for(
    conn: &Connection,
    kind: InstallKind,
    id: &str,
    version: u32,
) -> Result<Option<CardRecord>> {
    let (table, key) = table(kind);
    // `from_row` reads the subject identically for a flow and for a package.
    let columns = if kind == InstallKind::CatalogCopy {
        catalog_columns()
    } else {
        COLUMNS.replace("flow_id", key)
    };
    conn.query_row(
        &format!("SELECT {columns} FROM {table} WHERE {key}=?1 AND version=?2 ORDER BY attempt DESC LIMIT 1"),
        params![id, version],
        from_row,
    )
    .optional()?
    .transpose()
}

#[derive(Debug)]
struct VersionFiling {
    hash: [u8; 32],
    author: String,
    install_id: Option<String>,
    approval: Option<Value>,
    head: Option<u32>,
    revoked: bool,
    declined: bool,
    attempt: Option<i64>,
}

fn version_filing(
    conn: &Connection,
    kind: InstallKind,
    id: &str,
    version: u32,
) -> std::result::Result<VersionFiling, InstallError> {
    let sql = match kind {
        InstallKind::Flow => {
            "SELECT i.code_hash,i.author,i.install_id,i.approval_kind,i.approval_rule,\
             f.approved_version,i.revoked_at IS NOT NULL,i.state='approved' OR i.approved_at IS NOT NULL, i.state='superseded',0,NULL \
            FROM installs i JOIN flows f USING(flow_id) WHERE i.flow_id=?1 AND i.version=?2"
        }
        InstallKind::Package => {
            // Package versions are approved independently, with no head.
            "SELECT code_hash,'operator',install_id,
             CASE WHEN approval_kind='policy' AND approval_rule='persona' AND EXISTS (
                 SELECT 1 FROM package_personas p WHERE p.package=a.package AND p.version=a.version
             ) THEN 'persona' ELSE approval_kind END,approval_rule,\
               NULL,state='revoked',state='approved',0,state='declined',attempt \
             FROM package_approvals a WHERE package=?1 AND version=?2"
        }
        InstallKind::CatalogCopy => {
            unreachable!("catalog versions have no package or flow approval")
        }
    };
    let row = conn
        .query_row(sql, params![id, version], |row| {
            let approved = row.get::<_, bool>(7)?;
            let superseded = row.get::<_, bool>(8)?;
            let head = row.get::<_, Option<u32>>(5)?;
            let hash: Vec<u8> = row.get(0)?;
            let author = row.get(1)?;
            let install_id = row.get(2)?;
            let approval_kind: Option<String> = row.get(3)?;
            let approval_rule: Option<String> = row.get(4)?;
            let revoked = row.get(6)?;
            let declined = row.get(9)?;
            let attempt = row.get(10)?;
            Ok(crate::model::digest(hash).map(|hash| VersionFiling {
                hash,
                author,
                install_id,
                approval: approved.then(|| match approval_kind.as_deref() {
                    Some("persona") => json!({"kind":"persona"}),
                    Some("policy") => json!({"kind":"policy","rule":approval_rule}),
                    Some("card") => json!({"kind":"card"}),
                    Some("import") => json!({"kind":"import"}),
                    _ => json!({"kind":"unknown"}),
                }),
                head: head.or(superseded.then_some(version)),
                revoked,
                declined,
                attempt,
            }))
        })
        .optional()?
        .ok_or_else(|| InstallError::NoSuchVersion {
            flow_id: id.into(),
            version,
        })??;
    Ok(row)
}

pub(crate) fn filing(
    conn: &Connection,
    kind: InstallKind,
    id: &str,
    version: u32,
) -> std::result::Result<Filing, InstallError> {
    if kind == InstallKind::CatalogCopy {
        return match card_for(conn, kind, id, version)? {
            Some(card) => Ok(crate::catalog_copy_cards::filing(conn, card)?),
            None => Ok(Filing::Idle),
        };
    }
    if kind == InstallKind::Package && crate::packages::superseded_by(conn, id)?.is_some() {
        return Ok(Filing::Idle);
    }
    let stored = version_filing(conn, kind, id, version)?;
    if stored.revoked {
        return Err(InstallError::Revoked {
            flow_id: id.into(),
            version,
        });
    }
    if kind == InstallKind::Flow {
        install::refuse_restored_install(conn, id, version)?;
    }
    if let Some(install_id) = &stored.install_id
        && crate::restore_at_rest::undo::denial::is_denied(conn, install_id, version)?
    {
        // This identity can neither return a prior approval nor file a card.
        return Ok(Filing::Idle);
    }
    let record = card_for(conn, kind, id, version)?;
    if let Some(approval) = stored.approval {
        return Ok(Filing::Approved {
            card: record,
            approval,
        });
    }
    let floor = if kind == InstallKind::Flow {
        install::version_floor(conn, id)?.max(stored.head)
    } else {
        stored.head
    };
    if let Some(approved) = floor.filter(|head| *head >= version)
        && !(approved == version
            && kind == InstallKind::Flow
            && regrant::permits_filing(
                conn,
                id,
                version,
                &stored.hash,
                stored.install_id.as_deref(),
            )?)
    {
        return Err(InstallError::StaleVersion {
            flow_id: id.into(),
            version,
            approved,
        });
    }
    if stored.declined {
        return Ok(Filing::Declined(record));
    }
    if record.as_ref().is_some_and(|card| {
        card.state == CardState::Declined
            || (card.state == CardState::Rejected && card.rejected_reason.is_none())
    }) {
        return Ok(Filing::Declined(record));
    }
    let off = match kind {
        InstallKind::Flow => None,
        InstallKind::Package => crate::persona_off::version_is_off(conn, id, version)?,
        InstallKind::CatalogCopy => unreachable!(),
    };
    let defer = |filing| match filing {
        Filing::New | Filing::Send(_) if off == Some(true) => Filing::DeferredPersonaOff {
            attempt: stored.attempt,
        },
        other => other,
    };
    let Some(card) = record.filter(|card| card.state == CardState::Pending) else {
        return Ok(defer(Filing::New));
    };
    let renewal =
        kind == InstallKind::Flow && crate::flow_card_renewal::is_renewal(conn, id, version)?;
    Ok(defer(pending_filing(conn, kind, card, renewal, off)?))
}

fn pending_filing(
    conn: &Connection,
    kind: InstallKind,
    card: CardRecord,
    renewal: bool,
    off: Option<bool>,
) -> std::result::Result<Filing, InstallError> {
    let (table, key) = table(kind);
    let (provider, request, sending, sent): (Option<String>, Option<String>, bool, Option<String>) = conn.query_row(
        &format!("SELECT provider,request,sending,send_result FROM {table} WHERE {key}=?1 AND version=?2"),
        params![card.flow_id, card.version], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let (Some(provider), Some(attempt), Some(install_id)) =
        (provider, card.attempt, card.install_id.clone())
    else {
        return Ok(Filing::New);
    };
    // A reserved renewal keeps its attempt: whoever files it first, the worker
    // or another install of this version, prepares its request.
    if request.is_none() && !renewal && (off.is_none() || sending || sent.is_some()) {
        return Ok(Filing::New);
    }
    let attempt = FilingAttempt {
        kind,
        card,
        attempt: u32::try_from(attempt)
            .map_err(|_| CoreError::Corrupt("install attempt out of range".into()))?,
        install_id,
        provider,
        request: request
            .map(|raw| serde_json::from_str(&raw).map_err(|e| CoreError::Corrupt(e.to_string())))
            .transpose()?,
    };
    Ok(match (sending, sent.as_deref()) {
        (false, Some("filed")) => Filing::Filed(attempt),
        (false, Some("never_sent")) if renewal => Filing::Send(attempt),
        (false, Some("never_sent" | "refused")) => Filing::New,
        _ => Filing::Send(attempt),
    })
}

/// Only Resume and recovery of an exact stored request may use this filing
/// result. Ordinary install retries still refuse the pin.
pub(crate) fn restored_resume_filing(
    conn: &Connection,
    flow: &str,
    version: u32,
) -> std::result::Result<Filing, InstallError> {
    use crate::restore_at_rest::customs;
    let link: Option<Option<String>> = conn
        .query_row(
            "SELECT install_id FROM restored_customs WHERE flow_id=?1 AND version=?2",
            params![flow, version],
            |r| r.get(0),
        )
        .optional()?;
    let Some(link) = link else {
        return Ok(Filing::Idle);
    };
    let Some(id) = link else {
        return Ok(Filing::New);
    };
    if crate::restore_at_rest::undo::denial::is_denied(conn, &id, version)? {
        return Ok(Filing::Idle);
    }
    let Some(card) = card_for(conn, InstallKind::Flow, flow, version)?.filter(|card| {
        card.install_id.as_deref() == Some(id.as_str()) && card.state == CardState::Pending
    }) else {
        return Ok(Filing::Idle);
    };
    if !customs::is_linked(conn, flow, version, &id)? {
        return Ok(Filing::Idle);
    }
    // Key-waiting cards remain confirmed even after putting back an older store.
    let waiting = card.waiting_on_keys();
    let filing = pending_filing(conn, InstallKind::Flow, card, false, None)?;
    Ok(match filing {
        Filing::Send(attempt) if waiting => Filing::Filed(attempt),
        Filing::New => {
            let unsent: bool = conn.query_row(
                "SELECT request IS NULL AND sending=0 AND send_result IS NULL
                 FROM install_cards WHERE flow_id=?1 AND version=?2",
                params![flow, version],
                |r| r.get(0),
            )?;
            if unsent { Filing::New } else { Filing::Idle }
        }
        other => other,
    })
}

pub(crate) fn refuse_waiting_flow_filing(
    conn: &Connection,
    id: &str,
    version: u32,
    author: &str,
    filing: &Filing,
) -> Result<()> {
    if !matches!(filing, Filing::New | Filing::Send(_)) {
        return Ok(());
    }
    use crate::restore_at_rest::home_wait;
    home_wait::refuse_flow_install(conn, id, author)?;
    // The operator can resend exact bytes with a different author, but the
    // stored version's approval still goes to its recorded author.
    let recorded: String = conn.query_row(
        "SELECT author FROM installs WHERE flow_id=?1 AND version=?2",
        params![id, version],
        |r| r.get(0),
    )?;
    if recorded != author {
        home_wait::refuse_owner(conn, &recorded)?;
    }
    Ok(())
}

/// [`filing`], except that an automation's card which Approvals hasn't
/// confirmed counts as withdrawn once the vault's statements for its keys have
/// passed `statements_expires_at_ms`. Approvals refuses the stored request from
/// then on, so sending it again could never succeed.
/// The next attempt ends this one and queues its clean-up at the vault.
fn filing_at(
    conn: &Connection,
    kind: InstallKind,
    id: &str,
    version: u32,
    now: i64,
) -> std::result::Result<Filing, InstallError> {
    let filing = filing(conn, kind, id, version)?;
    if kind == InstallKind::Flow && matches!(filing, Filing::Send(_)) {
        let ended: bool = conn.query_row(
            "SELECT statements_expires_at_ms IS NOT NULL AND statements_expires_at_ms<=?3
             FROM install_cards WHERE flow_id=?1 AND version=?2",
            params![id, version, now],
            |row| row.get(0),
        )?;
        if ended {
            return Ok(Filing::New);
        }
    }
    Ok(filing)
}

/// Called when an older copy of a store was put back: of this one, or of
/// Approvals' own (`went_back` is its provider then). A card that was open in an
/// older copy of this store can have been answered since, and Approvals doesn't
/// send an answer again that a newer store confirmed. An older store of
/// Approvals doesn't have the cards that were filed after its copy was made. So
/// every open card has to be sent once more: Approvals finds a card that is
/// still open by its `dedup_key` and asks anew for one that isn't. A card is left
/// alone if the person has approved it and only the saved secrets it needs are
/// still missing.
///
/// Approvals' answers are read from their start again after its store went back,
/// and an old answer can carry the key of a newer card (see [`matched_card`]).
/// So such a card gives up its key until it is sent, and only its known id counts.
///
/// `gone` limits this to the card with that id at Approvals, which has said
/// that it doesn't have it any more.
pub(crate) fn ask_again_after_restore(
    tx: &Transaction<'_>,
    went_back: Option<&str>,
    gone: Option<&str>,
) -> Result<()> {
    for kind in [
        InstallKind::Flow,
        InstallKind::Package,
        InstallKind::CatalogCopy,
    ] {
        let (table, _) = table(kind);
        tx.execute(
            &format!(
                "UPDATE {table} SET send_result='unknown',
                     dedup_key=CASE WHEN ?2 IS NULL THEN dedup_key END
                 WHERE state='pending' AND send_result='filed' AND request IS NOT NULL
                 AND disposition IS NOT ?1 AND (?2 IS NULL OR provider=?2)
                 AND (?3 IS NULL OR request_id=?3)"
            ),
            params![crate::secret_install_wait::WAITING, went_back, gone],
        )?;
    }
    // A decision card counts as due while Approvals has only an older revision.
    tx.execute(
        "UPDATE decision_cards SET raised_revision=revision-1
         WHERE state='open' AND raised_revision>=revision
         AND (?1 IS NULL OR consent_path='consent:' || ?1)
         AND (?2 IS NULL OR elicitation_id=?2)",
        params![went_back, gone],
    )?;
    Ok(())
}

/// The ids at `provider` of the open cards that it has confirmed: exactly those
/// that [`ask_again_after_restore`] would mark.
pub(crate) fn confirmed(conn: &Connection, provider: &str) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    for kind in [
        InstallKind::Flow,
        InstallKind::Package,
        InstallKind::CatalogCopy,
    ] {
        let (table, _) = table(kind);
        let mut statement = conn.prepare(&format!(
            "SELECT request_id FROM {table}
             WHERE state='pending' AND send_result='filed' AND request IS NOT NULL
               AND disposition IS NOT ?1 AND provider=?2 AND request_id IS NOT NULL
             ORDER BY created_at,card_id"
        ))?;
        let rows = statement.query_map(
            params![crate::secret_install_wait::WAITING, provider],
            |row| row.get::<_, String>(0),
        )?;
        for id in rows {
            ids.push(id?);
        }
    }
    let mut statement = conn.prepare(
        "SELECT elicitation_id FROM decision_cards
         WHERE state='open' AND raised_revision>=revision AND consent_path='consent:' || ?1
           AND elicitation_id IS NOT NULL
         ORDER BY seq",
    )?;
    let rows = statement.query_map([provider], |row| row.get::<_, String>(0))?;
    for id in rows {
        ids.push(id?);
    }
    Ok(ids)
}

/// A card that may be with Approvals although nothing here confirms it: the
/// reply to a send got lost, Basal stopped while it was sending, or an older
/// store was put back.
pub(crate) const ARRIVAL_UNKNOWN: &str = "(sending=1 OR send_result='unknown')";

impl Runtime {
    /// The provider that may already have the open card of this version (see
    /// [`ARRIVAL_UNKNOWN`]). Its answers have to be read before the card is sent
    /// again or replaced.
    pub fn provider_with_unconfirmed_card(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
    ) -> Result<Option<String>> {
        let (table, key) = table(kind);
        self.store().read(|conn| {
            Ok(conn
                .query_row(
                    &format!(
                        "SELECT provider FROM {table} WHERE {key}=?1 AND version=?2
                         AND state='pending' AND provider IS NOT NULL AND {ARRIVAL_UNKNOWN}
                         ORDER BY attempt DESC LIMIT 1"
                    ),
                    params![id, version],
                    |row| row.get(0),
                )
                .optional()?)
        })
    }

    /// Flow and package cards to send again since an older store was put back:
    /// their arrival is unknown, but they have an id at Approvals. A card that
    /// never got one waits for the next install, as before. Approvals refuses
    /// a card whose vault statements have ended. `replace_expired_flow_attempts`
    /// expires it and reserves a successor only for ordinary installs.
    pub fn restored_cards_to_send(&self) -> Result<Vec<(InstallKind, String, u32, String)>> {
        let now = self.config().clock.now_ms();
        self.store().read(|conn| {
            let mut cards = Vec::new();
            for kind in [InstallKind::Flow, InstallKind::Package] {
                let (table, key) = table(kind);
                let mut statement = conn.prepare(&format!(
                    "SELECT {key},version,card_id,install_id FROM {table} WHERE state='pending'
                     AND send_result='unknown' AND request_id IS NOT NULL AND request IS NOT NULL
                     AND (statements_expires_at_ms IS NULL OR statements_expires_at_ms>?1)
                     ORDER BY created_at,card_id"
                ))?;
                let rows = statement.query_map([now], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, u32>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                })?;
                for row in rows {
                    let (flow, version, mut card, identity) = row?;
                    if kind == InstallKind::Flow {
                        use crate::restore_at_rest::{customs, home_wait};
                        if home_wait::blocks_approval(conn, &flow, version)? {
                            continue;
                        }
                        if customs::pin(conn, &flow)? == Some(version) {
                            let Some(id) = identity else {
                                continue;
                            };
                            if !customs::is_linked(conn, &flow, version, &id)? {
                                continue;
                            }
                            card = format!("resume:{id}");
                        }
                    }
                    cards.push((kind, flow, version, card));
                }
            }
            Ok(cards)
        })
    }

    pub fn install_filing(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
    ) -> std::result::Result<Filing, InstallError> {
        let now = self.config().clock.now_ms();
        self.store()
            .read(|conn| Ok(filing_at(conn, kind, id, version, now)))?
    }

    /// Recover the existing stored request, never a new Resume reservation.
    pub fn recover_install_filing(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
    ) -> std::result::Result<Filing, InstallError> {
        let now = self.config().clock.now_ms();
        if kind == InstallKind::Flow {
            self.retire_denied_card_before_filing(id, version, now)?;
        }
        self.store().read(|conn| {
            let current = if kind == InstallKind::Flow
                && crate::restore_at_rest::customs::pin(conn, id)? == Some(version)
            {
                restored_resume_filing(conn, id, version)
            } else {
                filing_at(conn, kind, id, version, now)
            };
            Ok(current)
        })?
    }

    /// Recheck a local install request before preparing or sending its card.
    /// Returning an existing result without filing is allowed during a wait.
    pub fn local_flow_install_filing(
        &self,
        id: &str,
        version: u32,
        author: &str,
    ) -> std::result::Result<Filing, InstallError> {
        let now = self.config().clock.now_ms();
        self.store().read(|conn| {
            Ok(
                filing_at(conn, InstallKind::Flow, id, version, now).and_then(|current| {
                    refuse_waiting_flow_filing(conn, id, version, author, &current)?;
                    Ok(current)
                }),
            )
        })?
    }

    fn retire_denied_card_before_filing(&self, id: &str, version: u32, now: i64) -> Result<()> {
        if self
            .store()
            .read(|conn| undo_denial::pending_denied(conn, id, version))?
        {
            self.store()
                .write(|tx| retire_denied_flow_card(tx, id, version, now))?;
        }
        Ok(())
    }

    /// Reserve the attempt before work that could prepare a vault grant. A
    /// pending attempt without a stored request was interrupted before filing.
    pub fn begin_install_filing(
        &self,
        kind: InstallKind,
        id: &str,
        version: u32,
        provider: &str,
        card_text: &Value,
        origin: FilingOrigin<'_>,
    ) -> std::result::Result<Filing, InstallError> {
        let now = self.config().clock.now_ms();
        use crate::restore_at_rest::customs::resume;
        if let FilingOrigin::RestoredResume(validated) = origin {
            let target = validated.target();
            if kind != InstallKind::Flow || id != target.flow_id() || version != target.version() {
                return Err(CoreError::Invalid(
                    "Resume does not name its validated flow version".into(),
                )
                .into());
            }
            let filing = self.store().write(|tx| {
                match resume::preflight(tx, target) {
                    Ok(Filing::New) => {}
                    // This press must not send a different press's request.
                    Ok(_) => return Ok(Ok(Filing::Idle)),
                    Err(InstallError::Store(error)) => return Err(error),
                    Err(error) => return Ok(Err(error)),
                }
                let dedup_key = resume_dedup_key(id);
                if tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM install_cards
                     WHERE flow_id=?1 AND version<>?2 AND dedup_key=?3 AND state='pending')",
                    params![id, version, dedup_key], |r| r.get::<_, bool>(0),
                )? {
                    return Ok(Ok(Filing::Idle));
                }
                // The provider deduplicates all Resume cards for this flow.
                // Keep provider ids and answer bindings on old versions; only
                // the new card should be found first by the shared lookup key.
                tx.execute(
                    "UPDATE install_cards SET dedup_key=NULL
                     WHERE flow_id=?1 AND version<>?2 AND dedup_key=?3 AND state<>'pending'",
                    params![id, version, dedup_key],
                )?;
                resume::prepare_in_tx(tx, validated, now)?;
                let attempt = reserve_install_attempt(tx, kind, (id, version), provider, card_text, now, true)?;
                tx.execute(
                    "UPDATE restored_customs SET install_id=?2,revision=revision+1 WHERE flow_id=?1",
                    params![id, attempt.install_id],
                )?;
                Ok(Ok(Filing::Send(attempt)))
            })?;
            self.shared.signal.bump();
            return filing;
        }
        self.store().write(|tx| {
            if kind == InstallKind::Flow {
                retire_denied_flow_card(tx, id, version, now)?;
            }
            let mut current = match filing_at(tx, kind, id, version, now) {
                Ok(current) => current,
                Err(InstallError::Store(error)) => return Err(error),
                Err(error) => return Ok(Err(error)),
            };
            if kind == InstallKind::CatalogCopy {
                if matches!(current, Filing::Idle)
                    && let Some(card) = card_for(tx, kind, id, version)?
                    && card.state == CardState::Pending
                    && crate::catalog_copy_cards::rotate_denied_attempt(tx, &card, now)?
                {
                    current = match card_for(tx, kind, id, version)? {
                        Some(card) => crate::catalog_copy_cards::filing(tx, card)?,
                        None => Filing::Idle,
                    };
                }
                if let Filing::Send(attempt) = &current
                    && attempt.request.is_none()
                {
                    tx.execute(
                        "UPDATE catalog_copy_cards SET provider=?2,card=?3 WHERE card_id=?1",
                        params![attempt.card.card_id, provider, card_text.to_string()],
                    )?;
                    return Ok(filing(tx, kind, id, version));
                }
                return Ok(Ok(current));
            }
            let local_author = match (kind, origin) {
                (InstallKind::Flow, FilingOrigin::LocalRequest { author }) => Some(author),
                _ => None,
            };
            if let Some(author) = local_author {
                refuse_waiting_flow_filing(tx, id, version, author, &current)?;
            } else if kind == InstallKind::Flow
                && matches!(current, Filing::New | Filing::Send(_))
                && crate::restore_at_rest::home_wait::blocks_approval(tx, id, version)?
            {
                return Ok(Ok(Filing::Idle));
            }
            if !matches!(current, Filing::New) {
                return Ok(Ok(current));
            }
            // An open card can expire between ensure's refusal and reservation.
            // Apply the wait even if ensure originally saw a pending card.
            if matches!(origin, FilingOrigin::RestoredPackageEnsure)
                && (kind != InstallKind::Package
                    || !crate::packages::ensure_can_file_restore_card(tx, id, version, now)?)
            {
                return Ok(Ok(Filing::Idle));
            }
            // A move waits for open cards, so none may open once it has begun.
            let regrant = if kind == InstallKind::Flow {
                crate::agent_move::refuse_held_flow(tx, id)?;
                // Recovery and background filing don't open a regrant card.
                regrant::has_guard(tx, id, version)?
            } else {
                false
            };
            if regrant && local_author.is_none() {
                return Ok(Ok(Filing::Idle));
            }
            let owner = if local_author.is_some() {
                crate::agent_move::restored_use::flow_owner(tx, id)?
            } else {
                None
            };
            let attempt =
                reserve_install_attempt(tx, kind, (id, version), provider, card_text, now, false)?;
            crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), local_author)?;
            Ok(Ok(Filing::Send(attempt)))
        })?
    }
}

fn reserve_install_attempt(
    tx: &Transaction<'_>,
    kind: InstallKind,
    (id, version): (&str, u32),
    provider: &str,
    card_text: &Value,
    now: i64,
    resume: bool,
) -> Result<FilingAttempt> {
    let (table, key) = table(kind);
    let old = card_for(tx, kind, id, version)?;
    if kind == InstallKind::Flow && old.is_some() {
        ended_attempts::retain_flow(tx, id, Some(version))?;
    }
    let mut stored =
        version_filing(tx, kind, id, version).map_err(|e| CoreError::Corrupt(e.to_string()))?;
    if !resume
        && kind == InstallKind::Flow
        && let Some(old_id) = old.as_ref().and_then(|card| card.install_id.as_deref())
        && (stored.install_id.as_deref() == Some(old_id) || stored.install_id.is_none())
    {
        crate::secret_revocation::end_attempt(tx, id, version, old_id, now)?;
        stored =
            version_filing(tx, kind, id, version).map_err(|e| CoreError::Corrupt(e.to_string()))?;
    }
    let install_id = match stored.install_id {
        Some(id) if !resume && !lacks_install_id_proof(tx, &id)? => id,
        _ => {
            let install_id = match kind {
                InstallKind::Flow => mint_proven_install_id(tx)?,
                InstallKind::Package => mint_install_id(tx)?,
                InstallKind::CatalogCopy => unreachable!(),
            };
            let sql = match kind {
                InstallKind::Flow => {
                    "UPDATE installs SET install_id=?3 WHERE flow_id=?1 AND version=?2"
                }
                InstallKind::Package => {
                    "UPDATE package_approvals SET install_id=?3 WHERE package=?1 AND version=?2"
                }
                InstallKind::CatalogCopy => unreachable!(),
            };
            tx.execute(sql, params![id, version, install_id])?;
            install_id
        }
    };
    let previous = old
        .as_ref()
        .and_then(|card| card.attempt)
        .max(stored.attempt)
        .unwrap_or(0);
    let attempt = previous
        .checked_add(1)
        .and_then(|attempt| u32::try_from(attempt).ok())
        .ok_or_else(|| CoreError::Corrupt("install attempt overflow".into()))?;
    let card_id = card_id(id, version, &stored.hash);
    if !resume
        && old
            .as_ref()
            .is_some_and(|card| card.state == CardState::Pending)
    {
        enqueue_withdrawals(tx, kind, "card_id=?1", [&card_id])?;
    }
    tx.execute(&format!("INSERT INTO {table}({key},version,card_id,code_hash,author,card,state,created_at,attempt,install_id,provider) \
                 VALUES(?1,?2,?3,?4,?5,?6,'pending',?7,?8,?9,?10) \
                 ON CONFLICT({key},version) DO UPDATE SET card=excluded.card,state='pending',created_at=excluded.created_at,\
                 attempt=excluded.attempt,install_id=excluded.install_id,provider=excluded.provider,\
                 decided_by=NULL,decided_at=NULL,rejected_reason=NULL,disposition=NULL,request_id=NULL,dedup_key=NULL,\
                 binding=NULL,request=NULL,statements=NULL,statements_expires_at_ms=NULL,sending=0,send_result=NULL"),
                params![id,version,card_id,stored.hash.as_slice(),stored.author,card_text.to_string(),now,attempt,install_id,provider])?;
    if kind == InstallKind::Flow {
        tx.execute("UPDATE install_cards SET retry_at=NULL,retry_failures=NULL,checked_at=NULL WHERE flow_id=?1 AND version=?2", params![id,version])?;
        if resume {
            tx.execute("UPDATE install_cards SET answer_error=NULL,answer_error_at=NULL,code_hash=?3,author=?4
                                WHERE flow_id=?1 AND version=?2", params![id,version,stored.hash.as_slice(),stored.author])?;
        }
    } else {
        tx.execute(
            "UPDATE package_approvals SET attempt=?3 WHERE package=?1 AND version=?2",
            params![id, version, attempt],
        )?;
    }
    let card = card_for(tx, kind, id, version)?
        .ok_or_else(|| CoreError::Corrupt("recorded install card missing".into()))?;
    Ok(FilingAttempt {
        kind,
        card,
        attempt,
        install_id,
        provider: provider.into(),
        request: None,
    })
}

impl Runtime {
    pub fn store_install_request(
        &self,
        attempt: &FilingAttempt,
        request: &Value,
        statements: &[PreparedStatement],
    ) -> Result<bool> {
        let (table, key) = table(attempt.kind);
        let stamped;
        let request = if let Some(store_id) = self.store().consent_restore_store()? {
            let mut request = request.clone();
            let binding = request
                .get_mut("binding")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| {
                    CoreError::Invalid("install request has no binding object".into())
                })?;
            binding.insert("restore_store".into(), Value::String(store_id.into()));
            stamped = request;
            &stamped
        } else {
            request
        };
        let expires = statements
            .iter()
            .map(|statement| statement.expires_at_ms)
            .min();
        let had_statements = !statements.is_empty();
        let statements = crate::secret_install_wait::store_statements(statements)?;
        self.store().write(|tx| {
            if retire_denied_send(tx, attempt, self.config().clock.now_ms())? || !current_attempt(tx, attempt)? {
                return Ok(false);
            }
            let stamped;
            let request = if attempt.kind == InstallKind::Flow
                && crate::restore_at_rest::customs::is_linked(tx, &attempt.card.flow_id, attempt.card.version, &attempt.install_id)?
            {
                let mut request = request.clone();
                let binding = request.get_mut("binding").and_then(Value::as_object_mut)
                    .ok_or_else(|| CoreError::Invalid("install request has no binding object".into()))?;
                binding.insert("install_id".into(), Value::String(attempt.install_id.clone()));
                // Approvals replaces an open card when the same key carries a
                // new binding, even if an older store reused the attempt count.
                request["dedup_key"] = json!(resume_dedup_key(&attempt.card.flow_id));
                stamped = request;
                &stamped
            } else {
                request
            };
            let dedup = request["dedup_key"].as_str()
                .ok_or_else(|| CoreError::Invalid("install request has no dedup key".into()))?;
            if attempt.kind == InstallKind::CatalogCopy {
                return Ok(tx.execute("UPDATE catalog_copy_cards SET dedup_key=?2,binding=?3,request=?4,statements=?5,
                    statements_expires_at_ms=?6,had_statements=?7 WHERE card_id=?1 AND request IS NULL",
                    params![attempt.card.card_id,dedup,request["binding"].to_string(),request.to_string(),statements,expires,had_statements])? == 1);
            }
            Ok(tx.execute(&format!("UPDATE {table} SET dedup_key=?5,binding=?6,request=?7,statements=?8,statements_expires_at_ms=?9 \
                WHERE {key}=?1 AND version=?2 AND attempt=?3 AND install_id=?4 AND request IS NULL"),
                params![attempt.card.flow_id,attempt.card.version,attempt.attempt,attempt.install_id,dedup,request["binding"].to_string(),request.to_string(),statements,expires])? == 1)
        })
    }

    /// Marks and returns the persisted request. An existing mark is proof of
    /// possible delivery, not proof that the previous process sent nothing.
    pub fn mark_install_sending(&self, attempt: &FilingAttempt) -> Result<Option<Value>> {
        let (table, key) = table(attempt.kind);
        let restore_store = self.store().consent_restore_store()?;
        let now = self.config().clock.now_ms();
        self.store().write(|tx| {
            if retire_denied_send(tx, attempt, now)? || !current_attempt(tx, attempt)? {
                return Ok(None);
            }
            if attempt.kind == InstallKind::Flow
                && crate::restore_at_rest::customs::is_linked(tx, &attempt.card.flow_id, attempt.card.version, &attempt.install_id)?
                && tx.query_row(
                    "SELECT COALESCE(statements_expires_at_ms<=?3,0) FROM install_cards WHERE flow_id=?1 AND version=?2",
                    params![attempt.card.flow_id,attempt.card.version,now], |r| r.get::<_,bool>(0),
                )?
            {
                return Ok(None);
            }
            let request = tx.query_row(&format!("UPDATE {table} SET send_result=CASE WHEN sending=1 THEN 'unknown' ELSE send_result END,sending=1,\
                dedup_key=COALESCE(json_extract(request,'$.dedup_key'),dedup_key) \
                WHERE {key}=?1 AND version=?2 AND attempt=?3 AND install_id=?4 AND request IS NOT NULL AND send_result IS NOT 'filed' RETURNING request"),
                params![attempt.card.flow_id,attempt.card.version,attempt.attempt,attempt.install_id], |row| row.get::<_,String>(0))
                .optional()?;
            let Some(request) = request else {
                return Ok(None);
            };
            let request: Value = serde_json::from_str(&request)
                .map_err(|error| CoreError::Corrupt(error.to_string()))?;
            let mark = request["binding"].get("restore_store");
            let matches_store = match (restore_store, mark) {
                (Some(expected), Some(Value::String(actual))) => expected == actual,
                (None, None) => true,
                _ => false,
            };
            if !matches_store {
                // Roll back the sending mark. A copied request must not be sent
                // or repaired: the provider may already have its original bytes.
                return Err(CoreError::Corrupt("install request belongs to a different restore store".into()));
            }
            Ok(Some(request))
        })
    }

    pub fn finish_install_send(
        &self,
        attempt: &FilingAttempt,
        result: &std::result::Result<String, WireError>,
    ) -> Result<bool> {
        let (table, key) = table(attempt.kind);
        let now = self.config().clock.now_ms();
        let (sent, request_id) = match result {
            Ok(id) => ("filed", Some(id.as_str())),
            Err(WireError::NeverSent(_)) => ("never_sent", None),
            Err(error) if error.refusal_code().is_some() => ("refused", None),
            Err(_) => ("unknown", None),
        };
        let ended = self.store().write(|tx| {
            // A send marked before the persona was switched off still settles.
            if retire_denied_send(tx, attempt, now)? || !current_card_attempt(tx, attempt)? {
                if let Some(id) = request_id {
                    note_late_receipt(tx, attempt, id)?;
                }
                return Ok(false);
            }
            // A resend's refusal (for example, when its vault statements have
            // expired) cannot disprove a card already accepted on an earlier send.
            // The id of that card stays while the resend has no answer, so that
            // `restored_cards_to_send` lists it again.
            let actual = tx.query_row(&format!("UPDATE {table} SET sending=0,send_result=CASE WHEN send_result='unknown' AND ?5<>'filed' THEN 'unknown' ELSE ?5 END,request_id=CASE WHEN ?5='refused' THEN NULL ELSE COALESCE(?6,request_id) END \
                WHERE {key}=?1 AND version=?2 AND attempt=?3 AND install_id=?4 AND sending=1 RETURNING send_result"),
                params![attempt.card.flow_id,attempt.card.version,attempt.attempt,attempt.install_id,sent,request_id],
                |row| row.get::<_,String>(0)).optional()?;
            if let Some("never_sent" | "refused") = actual.as_deref() {
                let renewal = attempt.kind == InstallKind::Flow
                    && crate::flow_card_renewal::is_renewal(
                        tx,
                        &attempt.card.flow_id,
                        attempt.card.version,
                    )?;
                if actual.as_deref() == Some("never_sent")
                    && (renewal || attempt.kind == InstallKind::CatalogCopy)
                {
                    // The worker can still send this precise request under its reserved id.
                    return Ok(false);
                }
                if renewal {
                    // Nobody else asks for this version. Approvals refuses, for
                    // example, while it has too many open cards or doesn't list
                    // yet what it can show, and a later attempt can pass.
                    crate::flow_card_renewal::replace(tx, &attempt.card, now)?;
                    return Ok(true);
                }
                let state = if sent == "refused" { "refused" } else { "withdrawn" };
                finish_attempt(tx, attempt.kind, &attempt.card, state, None, now)?;
                return Ok(true);
            }
            if actual.as_deref() == Some("filed")
                && let Some(id) = request_id
            {
                // After a move away and back, Approvals can still have the card
                // of the first stay open. It then takes this one for the same card
                // and answers with the old id, whose withdrawal may still be
                // waiting to be sent.
                tx.execute(
                    "DELETE FROM decision_withdrawals WHERE consent_path=?1 AND elicitation_id=?2",
                    params![format!("consent:{}", attempt.provider), id],
                )?;
            }
            if actual.is_none()
                && let Some(id) = request_id
            {
                // An answer that came during the send has ended it already.
                withdraw_second_card(tx, attempt, id)?;
            }
            Ok(false)
        })?;
        self.shared.signal.bump();
        Ok(ended)
    }
}

/// Approvals has confirmed a card whose attempt ended here while it was being
/// sent. Ending it could queue no withdrawal without the card's id, so do that
/// now, or the person would see this card beside its successor. The attempt
/// stays ended. An attempt that is only held back, because its agent is archived
/// or moving, stays open and keeps the id, so that it isn't sent again. An
/// attempt that got its answer meanwhile keeps that answer and its id.
fn note_late_receipt(tx: &Transaction<'_>, attempt: &FilingAttempt, id: &str) -> Result<()> {
    ended_attempts::note_receipt(tx, attempt, id)?;
    let (table, key) = table(attempt.kind);
    let exact = format!("{key}=?1 AND version=?2 AND attempt=?3 AND install_id=?4");
    let card = &attempt.card;
    tx.execute(
        &format!(
            "UPDATE {table} SET sending=0,send_result='filed',request_id=?5
             WHERE {exact} AND state IN ('pending','superseded','stale','withdrawn')"
        ),
        params![
            card.flow_id,
            card.version,
            attempt.attempt,
            attempt.install_id,
            id
        ],
    )?;
    enqueue_withdrawals(
        tx,
        attempt.kind,
        &format!("{exact} AND state IN ('superseded','stale','withdrawn')"),
        params![
            card.flow_id,
            card.version,
            attempt.attempt,
            attempt.install_id
        ],
    )?;
    withdraw_second_card(tx, attempt, id)
}

/// Withdraw the card `id` if this attempt was settled by an answer to another
/// one. Approvals makes a second card when an attempt is sent again after the
/// person has answered the first. The attempt itself stays as it is. If it has no
/// id, `id` can be the very card that was answered; withdrawing that one has no
/// effect.
fn withdraw_second_card(tx: &Transaction<'_>, attempt: &FilingAttempt, id: &str) -> Result<()> {
    let (table, key) = table(attempt.kind);
    tx.execute(
        &format!(
            "INSERT OR IGNORE INTO decision_withdrawals(consent_path,elicitation_id)
             SELECT 'consent:' || provider,?5 FROM {table}
             WHERE {key}=?1 AND version=?2 AND attempt=?3 AND install_id=?4
               AND provider IS NOT NULL AND request_id IS NOT ?5"
        ),
        params![
            attempt.card.flow_id,
            attempt.card.version,
            attempt.attempt,
            attempt.install_id,
            id
        ],
    )?;
    Ok(())
}

pub(crate) fn current_attempt(conn: &Connection, attempt: &FilingAttempt) -> Result<bool> {
    if attempt.kind == InstallKind::CatalogCopy {
        return crate::catalog_copy_cards::may_file(conn, &attempt.card.card_id);
    }
    if attempt.kind == InstallKind::Package
        && crate::persona_off::version_is_off(conn, &attempt.card.flow_id, attempt.card.version)?
            == Some(true)
    {
        return Ok(false);
    }
    if attempt.kind == InstallKind::Flow {
        if crate::restore_at_rest::undo::denial::is_denied(
            conn,
            &attempt.install_id,
            attempt.card.version,
        )? {
            return Ok(false);
        }
        let id = &attempt.card.flow_id;
        let version = attempt.card.version;
        use crate::restore_at_rest::customs;
        if customs::pin(conn, id)? == Some(version) {
            if !customs::resume::may_send(conn, id, version)? {
                return Ok(false);
            }
        } else if !crate::flow_card_renewal::may_go_out(conn, id, version)? {
            return Ok(false);
        }
    }
    current_card_attempt(conn, attempt)
}

/// Whether this attempt is still open, also if it must not be sent now.
pub(crate) fn current_card_attempt(conn: &Connection, attempt: &FilingAttempt) -> Result<bool> {
    let (cards, key) = table(attempt.kind);
    let (versions, pending) = match attempt.kind {
        InstallKind::Flow => ("installs", "v.state='validated' AND v.revoked_at IS NULL"),
        InstallKind::Package => ("package_approvals", "v.state='pending'"),
        InstallKind::CatalogCopy => {
            return crate::catalog_copy_cards::current(conn, &attempt.card.card_id);
        }
    };
    let restored = if attempt.kind == InstallKind::Flow {
        "AND NOT EXISTS(SELECT 1 FROM restored_customs w WHERE w.flow_id=c.flow_id AND w.version=c.version
            AND (w.install_id IS NOT c.install_id OR w.code_hash IS NOT c.code_hash
                 OR NOT EXISTS(SELECT 1 FROM local_install_ids l WHERE l.install_id=c.install_id)))
         AND NOT EXISTS(SELECT 1 FROM undo_ended_attempts e WHERE e.provider=c.provider
             AND e.dedup_key=c.dedup_key AND e.attempt=c.attempt AND e.install_id=c.install_id)"
    } else {
        ""
    };
    Ok(conn.query_row(&format!("SELECT EXISTS(SELECT 1 FROM {cards} c JOIN {versions} v USING({key},version) \
        WHERE c.{key}=?1 AND c.version=?2 AND c.attempt=?3 AND c.install_id=?4 AND c.state='pending' AND {pending} \
        AND c.install_id=v.install_id AND c.code_hash=v.code_hash {restored})"),
        params![attempt.card.flow_id,attempt.card.version,attempt.attempt,attempt.install_id], |row| row.get(0))?)
}

/// End an open attempt without an approval: declined, expired, refused,
/// withdrawn or superseded. This tells nobody: a caller that ends the card of a
/// Fonso's own automation for good does that (see [`crate::owner_cards`]).
pub(crate) fn finish_attempt(
    tx: &Transaction<'_>,
    kind: InstallKind,
    card: &CardRecord,
    state: &str,
    answer_error: Option<&str>,
    now: i64,
) -> Result<()> {
    if kind == InstallKind::CatalogCopy {
        return crate::catalog_copy_cards::finish(tx, card, state, answer_error, now);
    }
    if kind == InstallKind::Flow {
        if retire_denied_card(tx, card, now)? {
            return Ok(());
        }
        ended_attempts::retain_flow(tx, &card.flow_id, Some(card.version))?;
    }
    if state == "withdrawn" {
        enqueue_withdrawals(tx, kind, "card_id=?1 AND state='pending'", [&card.card_id])?;
    }
    let (table, key) = table(kind);
    tx.execute(&format!("UPDATE {table} SET state=?3,decided_at=?4,decided_by='basal',sending=0,\
        request=NULL,statements=NULL,statements_expires_at_ms=NULL,answer_error=COALESCE(?5,answer_error),\
        answer_error_at=CASE WHEN ?5 IS NOT NULL THEN ?4 ELSE answer_error_at END WHERE {key}=?1 AND version=?2"),
        params![card.flow_id,card.version,state,now,answer_error])?;
    if kind == InstallKind::Flow
        && let Some(id) = &card.install_id
    {
        crate::secret_revocation::end_attempt(tx, &card.flow_id, card.version, id, now)?;
        crate::restore_at_rest::customs::end_link(tx, &card.flow_id, card.version, id)?;
    }
    if kind == InstallKind::Flow {
        // A version that came with a move can have waited for this card, so
        // Basal looks at it again. It doesn't for a card that never got to the
        // person: the look itself filed that one, and would follow at once upon
        // each of its own failures.
        let decided: bool = tx.query_row(
            "SELECT COALESCE(send_result='filed',0) OR retry_at IS NOT NULL
             FROM install_cards WHERE flow_id=?1 AND version=?2",
            params![card.flow_id, card.version],
            |row| row.get(0),
        )?;
        if decided {
            crate::agent_move::recheck(tx, Some(&card.flow_id), None, now)?;
        }
    }
    Ok(())
}

pub(crate) fn withdraw_package_cards(tx: &Transaction<'_>, package: &str, now: i64) -> Result<()> {
    let columns = COLUMNS.replace("flow_id", "package");
    let pending = tx.prepare(&format!(
        "SELECT {columns} FROM package_cards WHERE package=?1 AND state='pending' ORDER BY version"
    ))?.query_map([package], from_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
    for card in pending {
        finish_attempt(tx, InstallKind::Package, &card?, "withdrawn", None, now)?;
    }
    Ok(())
}

/// An exported card or an answer can approve a package version without
/// materializing a flow or touching any instance's schedule.
pub fn approve_package(
    tx: &Transaction<'_>,
    package: &str,
    version: u32,
    hash: &[u8; 32],
    provenance: (&str, install::ApprovalProvenance<'_>),
    proof: install::ApprovalProof,
    now_ms: i64,
) -> Result<bool> {
    let kind = match (proof, provenance.1) {
        (install::ApprovalProof::Card, install::ApprovalProvenance::Card) => "card",
        (install::ApprovalProof::Card, install::ApprovalProvenance::Import) => "import",
        _ => return Err(CoreError::Invalid("packages require card proof".into())),
    };
    let changed = tx.execute("UPDATE package_approvals SET state='approved',approval_ref=?4,approval_kind=?5,approval_rule=NULL \
        WHERE package=?1 AND version=?2 AND code_hash=?3 AND state='pending'",
        params![package,version,hash.as_slice(),provenance.0,kind])? == 1;
    if changed {
        if provenance.1 == install::ApprovalProvenance::Import {
            crate::agent_move::recheck(tx, None, Some(package), now_ms)?;
        } else {
            crate::packages::approval_events(tx, package, version, now_ms)?;
        }
    }
    Ok(changed)
}

/// Find the card that an answer names by its id at Approvals. The dedup key is
/// enough only while the reply to the last send is missing, because the card can
/// have an id then that isn't known here. A known id decides alone: the attempts
/// of a version are counted from 1 again after its agent moved back or an older
/// store was put back, so an old answer can carry the key of a new card.
fn matched_card(
    conn: &Connection,
    provider: &str,
    answer: &InstallAnswer,
) -> Result<Option<CardRecord>> {
    let (table, key) = table(answer.kind);
    let columns = COLUMNS.replace("flow_id", key);
    let found = conn
        .query_row(
            &format!(
                "SELECT {columns} FROM {table} WHERE provider=?1 AND \
        (request_id=?2 OR (dedup_key=?3 AND send_result IS NOT 'filed')) \
        ORDER BY request_id IS ?2 DESC LIMIT 1"
            ),
            params![provider, answer.elicitation_id, answer.dedup_key],
            from_row,
        )
        .optional()?
        .transpose()?;
    if found.is_some() {
        return Ok(found);
    }
    // If the provider omits the dedup key, recover the subject from the body
    // and verify the stored binding. A supplied but retired key can only
    // identify an older answer to ignore, never authorize the current attempt.
    let found = conn
        .query_row(
            &format!(
                "SELECT {columns} FROM {table} WHERE provider=?1 AND {key}=?2 AND version=?3 \
        AND (attempt>?4 OR (?5 IS NULL AND send_result IS NOT 'filed'))"
            ),
            params![
                provider,
                answer.subject,
                answer.version,
                answer.attempt,
                answer.dedup_key
            ],
            from_row,
        )
        .optional()?
        .transpose()?;
    Ok(found.filter(|card| crate::ids::hex(&card.code_hash) == answer.code_hash))
}

fn matched_open_attempt(
    conn: &Connection,
    provider: &str,
    answer: &InstallAnswer,
    card: &CardRecord,
) -> Result<Option<(String, bool)>> {
    if card.state != CardState::Pending || card.attempt != Some(i64::from(answer.attempt)) {
        return Ok(None);
    }
    let Some(install_id) = card.install_id.as_deref() else {
        return Ok(None);
    };
    let attempt = FilingAttempt {
        kind: answer.kind,
        card: card.clone(),
        attempt: answer.attempt,
        install_id: install_id.into(),
        provider: provider.into(),
        request: None,
    };
    // An answer to a sent card remains valid while the persona is off.
    if !current_card_attempt(conn, &attempt)? {
        return Ok(None);
    }
    let (table, key) = table(answer.kind);
    Ok(conn.query_row(&format!("SELECT binding, json_type(request, '$.require_presence') IS 'true' FROM {table} WHERE {key}=?1 AND version=?2 AND provider=?3 AND (sending=1 OR send_result IN ('filed','unknown'))"),
        params![card.flow_id,card.version,provider], |row| Ok((row.get::<_,Option<String>>(0)?, row.get(1)?)))
        .optional()?.and_then(|(binding, presence)| binding.map(|binding| (binding, presence))))
}

fn equal_binding(binding: &str, card: &CardRecord, answer: &InstallAnswer) -> Result<bool> {
    let stored = serde_json::from_str::<Value>(binding)
        .map_err(|error| CoreError::Corrupt(error.to_string()))?;
    Ok(stored == answer.binding
        && card.flow_id == answer.subject
        && card.version == answer.version
        && crate::ids::hex(&card.code_hash) == answer.code_hash)
}

fn resume_dedup_key(flow: &str) -> String {
    format!("flow_resume:{flow}")
}

/// A stable Resume dedup key can find a new card while its provider id is
/// unknown. An answer to a different local identity doesn't decide that card.
fn older_resume_answer(
    conn: &Connection,
    card: &CardRecord,
    answer: &InstallAnswer,
) -> Result<bool> {
    let Some(id) = &card.install_id else {
        return Ok(false);
    };
    if (answer.binding["install_id"].as_str() == Some(id) && card.version == answer.version)
        || !crate::restore_at_rest::customs::is_linked(conn, &card.flow_id, card.version, id)?
    {
        return Ok(false);
    }
    Ok(conn.query_row(
        "SELECT request_id IS NOT ?3 FROM install_cards WHERE flow_id=?1 AND version=?2",
        params![card.flow_id, card.version, answer.elicitation_id],
        |r| r.get(0),
    )?)
}

impl Runtime {
    /// A crash before storing the request could have left one or more grants
    /// prepared in the vault. No such attempt can have sent a consent card.
    pub fn recover_unprepared_install_attempts(&self) -> Result<()> {
        self.store().write(|tx| {
            let now = self.config().clock.now_ms();
            undo_denial::recover(tx, now)?;
            for kind in [InstallKind::Flow, InstallKind::Package] {
                let (table, key) = table(kind);
                let columns = COLUMNS.replace("flow_id", key);
                let records = tx.prepare(&format!("SELECT {columns} FROM {table} WHERE provider IS NOT NULL AND state='pending' AND request IS NULL AND sending=0"))?
                    .query_map([], from_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
                for record in records {
                    let card = record?;
                    if kind == InstallKind::Package
                        && crate::persona_off::version_is_off(tx, &card.flow_id, card.version)?.is_some()
                    {
                        // Persona package cards prepare no vault grants. The filer
                        // can resume the reservation without minting a new attempt.
                        continue;
                    }
                    if kind == InstallKind::Flow
                        && crate::flow_card_renewal::recover(tx, &card, now)?
                    {
                        continue;
                    }
                    finish_attempt(tx, kind, &card, "withdrawn", None, now)?;
                }
            }
            crate::catalog_copy_cards::recover(tx, None, now)?;
            crate::packages::catalog_copies::ask_again(tx, None, now)?;
            crate::flow_card_renewal::ask_again(tx, None, now)?;
            crate::packages::catalog_copies::announce_missed_declines(tx, None, now)?;
            // Pick up cards ended before withdrawals were queued. Restarts within the
            // window can enqueue the same id again; a settled card is a no-op on the provider.
            const BACKFILL_MS: i64 = 7 * 24 * 60 * 60 * 1000;
            for kind in [InstallKind::Flow, InstallKind::Package, InstallKind::CatalogCopy] {
                enqueue_withdrawals(
                    tx, kind, "state IN ('superseded','stale','withdrawn') AND decided_at >= ?1",
                    [now.saturating_sub(BACKFILL_MS)],
                )?;
            }
            Ok(())
        })?;
        self.shared.signal.bump();
        Ok(())
    }

    pub fn expire_install_on(
        &self,
        path: &basal_host::DecisionPath,
        elicitation_id: &str,
    ) -> Result<bool> {
        let basal_host::DecisionPath::Consent(provider) = path;
        let now = self.config().clock.now_ms();
        let matched = self.store().write(|tx| {
            if crate::flow_card_renewal::lapse_forgotten(tx, provider, elicitation_id, now)? {
                return Ok(true);
            }
            for table in ["install_cards", "package_cards"] {
                if tx.execute(&format!("UPDATE {table} SET answer_error=COALESCE(answer_error,'retained_answer_has_no_binding'), \
                    answer_error_at=COALESCE(answer_error_at,?3) WHERE provider=?1 AND request_id=?2"), params![provider,elicitation_id,now])? != 0 {
                    return Ok(true);
                }
            }
            crate::catalog_copy_cards::expire_retained(tx, provider, elicitation_id, now)
        })?;
        if matched {
            self.shared.signal.bump();
        }
        Ok(matched)
    }

    pub fn answer_install_on(
        &self,
        path: &basal_host::DecisionPath,
        answer: &InstallAnswer,
    ) -> Result<bool> {
        self.apply_install_answer(path, answer, AnswerPhase::Person)
    }

    pub(crate) fn apply_install_answer(
        &self,
        path: &basal_host::DecisionPath,
        answer: &InstallAnswer,
        phase: AnswerPhase<'_>,
    ) -> Result<bool> {
        let basal_host::DecisionPath::Consent(provider) = path;
        let now = self.config().clock.now_ms();
        if self.handle_ended_install_answer(provider, answer, phase, now)? {
            return Ok(true);
        }
        // Standalone flows and catalog copies both use flow_install. Resolve
        // the retained catalog attempt before trying the standalone table.
        if matches!(answer.kind, InstallKind::Flow | InstallKind::CatalogCopy) {
            let matched = self.answer_catalog_copy(provider, answer, phase)?;
            if matched || answer.kind == InstallKind::CatalogCopy {
                return Ok(matched);
            }
        }
        let (table, key) = table(answer.kind);
        let initial = self.store().read(|conn| {
            let Some(card) = matched_card(conn, provider, answer)? else {
                return Ok(None);
            };
            let target = if answer.kind == InstallKind::Flow {
                crate::restore_at_rest::customs::resume::linked_target(conn, &card)?
            } else {
                None
            };
            Ok(Some((card, target)))
        })?;
        let Some((initial, restored)) = initial else {
            return self.handle_ended_install_answer(provider, answer, phase, now);
        };
        if !(phase.applies_to(&initial)
            || (answer.kind == InstallKind::Flow
                && self.store().read(|conn| denied_card(conn, &initial))?))
        {
            return Ok(true);
        }
        if let Some(target) = restored {
            return self.answer_restored_resume(provider, answer, phase, &target);
        }
        let bound_approval = answer.kind == InstallKind::Flow
            && answer.choice == InstallChoice::Approved
            && phase.decline_reason().is_none()
            && self.store().read(|conn| {
                let Some((binding, require_presence)) =
                    matched_open_attempt(conn, provider, answer, &initial)?
                else {
                    return Ok(false);
                };
                Ok((!require_presence || answer.presence_verified)
                    && equal_binding(&binding, &initial, answer)?
                    && !denied_card(conn, &initial)?
                    && !crate::restore_at_rest::home_wait::blocks_approval(
                        conn,
                        &initial.flow_id,
                        initial.version,
                    )?)
            })?;
        let gate_keys =
            bound_approval && self.gate_fleet_keys(phase, answer.kind, &initial, answer)?;
        let targets = if bound_approval && !gate_keys {
            self.store().read(|conn| {
                let attempt = matched_open_attempt(conn, provider, answer, &initial)?;
                if let Some((binding, require_presence)) = attempt
                    && (!require_presence || answer.presence_verified)
                    && equal_binding(&binding, &initial, answer)?
                {
                    return crate::grant_loss::retirement_lookups(
                        conn,
                        &initial.flow_id,
                        initial.version,
                    );
                }
                Ok(Default::default())
            })?
        } else {
            Default::default()
        };
        let resolved = crate::grant_loss::resolve_agents(self.catalog(), &targets);
        // An answer that was applied before tells nobody anything new.
        let teller = (answer.kind == InstallKind::Flow && initial.state == CardState::Pending)
            .then(|| self.card_teller(&initial))
            .flatten();
        let (matched, changed, approved) = self.store().write(|tx| {
            let (ended, queued) = ended_attempts::answer(tx, provider, answer, phase, now)?;
            if ended { return Ok((true, queued, false)); }
            let tell = |card: &CardRecord, outcome| match &teller {
                Some(teller) => teller.tell(tx, card, outcome, now),
                None => Ok(()),
            };
            let Some(card) = matched_card(tx, provider, answer)? else { return Ok((false, false, false)); };
            if answer.kind == InstallKind::Flow && retire_denied_card(tx, &card, now)? {
                ended_attempts::answer(tx, provider, answer, phase, now)?;
                return Ok((true, true, false));
            }
            if !phase.applies_to(&card) { return Ok((true, false, false)); }
            if answer.kind == InstallKind::Flow && let Some(id) = &card.install_id
                && crate::restore_at_rest::customs::is_linked(tx, &card.flow_id, card.version, id)? {
                return Ok((true, false, false));
            }
            let Some((binding, require_presence)) = matched_open_attempt(tx, provider, answer, &card)? else { return Ok((true, false, false)); };
            if !equal_binding(&binding, &card, answer)? {
                finish_attempt(tx, answer.kind, &card, "refused", Some("binding_mismatch"), now)?;
                return Ok((true, true, false));
            }
            if let Some(reason) = phase.decline_reason() {
                secret_install_wait::set_reason(tx, answer.kind, &card, reason)?;
                finish_attempt(tx, answer.kind, &card, "declined", None, now)?;
                tell(&card, CardOutcome::KeyMissing)?;
                return Ok((true, true, false));
            }
            if answer.choice != InstallChoice::Approved {
                if answer.kind == InstallKind::Flow && answer.choice == InstallChoice::Expired {
                    if crate::flow_card_renewal::lapse(tx, &card, now)? {
                        tell(&card, CardOutcome::Ended)?;
                    }
                    return Ok((true, true, false));
                }
                let state = if answer.choice == InstallChoice::Declined { "declined" } else { "expired" };
                let owner = if answer.kind == InstallKind::Flow && answer.choice == InstallChoice::Declined {
                    crate::agent_move::restored_use::flow_owner(tx, &card.flow_id)?
                } else {
                    None
                };
                finish_attempt(tx, answer.kind, &card, state, None, now)?;
                if answer.choice == InstallChoice::Declined {
                    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                    crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), None)?;
                    tell(&card, CardOutcome::Declined)?;
                }
                return Ok((true, true, false));
            }
            if require_presence && !answer.presence_verified {
                tracing::warn!(target: "consent", elicitation = %answer.elicitation_id, "install answer refused: approval lacks verified presence");
                return Ok((false, false, false));
            }
            // Release detached all copied bindings, and a waiting version cannot
            // get a new card. Don't settle an inconsistent approval or queue it
            // for keys, and let the provider's other answers proceed.
            if answer.kind == InstallKind::Flow
                && crate::restore_at_rest::home_wait::blocks_approval(tx, &card.flow_id, card.version)?
            {
                return Ok((false, false, false));
            }
            if gate_keys {
                let owner = crate::agent_move::restored_use::flow_owner(tx, &card.flow_id)?;
                if secret_install_wait::enqueue(tx, answer.kind, &card, provider, answer, now)? {
                    crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
                    crate::agent_move::restored_use::mark_owners_in_tx(tx, owner.as_deref(), Some(&card.author))?;
                    return Ok((true, true, false));
                }
            }
            let provenance = (
                answer.elicitation_id.as_str(),
                match (answer.kind, phase) {
                    (InstallKind::Flow, AnswerPhase::Keys { .. }) => install::ApprovalProvenance::CardAfterKeys,
                    _ => install::ApprovalProvenance::Card,
                },
            );
            match answer.kind {
                InstallKind::Flow => match install::approve_bound_answer(tx, &card, provenance, now, &self.config().schedule, &resolved) {
                    Ok(_) => {}
                    Err(InstallError::StaleVersion { .. } | InstallError::Revoked { .. }) => {
                        ended_attempts::retain_flow(tx, &card.flow_id, Some(card.version))?;
                        let (ended, _) = ended_attempts::answer(tx, provider, answer, phase, now)?;
                        if ended {
                            finish_attempt(tx, answer.kind, &card, "stale", None, now)?;
                        }
                        return Ok((true, ended, false));
                    }
                    Err(InstallError::AgentRetired { .. }) => {
                        finish_attempt(tx, answer.kind, &card, "refused", Some("agent_retired"), now)?;
                        return Ok((true, true, false));
                    }
                    Err(InstallError::Store(error)) => return Err(error),
                    Err(error) => return Err(CoreError::Corrupt(error.to_string())),
                },
                InstallKind::Package => {
                    if !approve_package(tx, &card.flow_id, card.version, &card.code_hash, provenance, install::ApprovalProof::Card, now)? {
                        return Ok((true, false, false));
                    }
                }
                InstallKind::CatalogCopy => unreachable!(),
            }
            tx.execute(&format!("UPDATE {table} SET state='approved',decided_by='basal',decided_at=?3,sending=0,send_result='filed',request_id=?4 WHERE {key}=?1 AND version=?2"),
                params![card.flow_id,card.version,now,answer.elicitation_id])?;
            tell(&card, CardOutcome::Approved)?;
            crate::restore_at_rest::undo::mark_used_in_tx(tx)?;
            Ok((true, true, true))
        })?;
        self.finish_install_answer(answer.kind, &initial.flow_id, changed, approved)?;
        Ok(matched)
    }

    pub(crate) fn handle_ended_install_answer(
        &self,
        provider: &str,
        answer: &InstallAnswer,
        phase: AnswerPhase<'_>,
        now: i64,
    ) -> Result<bool> {
        if !self
            .store()
            .read(|conn| ended_attempts::matches(conn, provider, answer))?
        {
            return Ok(false);
        }
        let (matched, queued) = self
            .store()
            .write(|tx| ended_attempts::answer(tx, provider, answer, phase, now))?;
        if queued {
            self.shared.signal.bump();
        }
        Ok(matched)
    }

    fn finish_install_answer(
        &self,
        kind: InstallKind,
        flow: &str,
        changed: bool,
        approved: bool,
    ) -> Result<()> {
        if changed {
            self.shared.signal.bump();
        }
        if approved {
            match kind {
                InstallKind::Flow => {
                    self.recheck_moved_flows_after(Some(flow), None);
                    self.release_unused_flow_routes_for(flow)?;
                }
                InstallKind::Package => self.recheck_moved_flows_after(None, Some(flow)),
                InstallKind::CatalogCopy => unreachable!(),
            }
        }
        Ok(())
    }
}
