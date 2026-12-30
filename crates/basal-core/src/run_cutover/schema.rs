//! The store schema, as versioned migrations.
//!
//! The journal is an issue log. Each call gets one row when it is issued,
//! before it is dispatched; the row's outcome and its delivery order are
//! written together, only when the outcome is handed to a worker (or, for a
//! synchronous clock or random call, in the same transaction that issues it).
//! An outcome that has arrived but has not been handed over waits in
//! `mailbox`. So a journal outcome always carries its delivery order, and the
//! prefix a worker replays never contains an outcome whose release order was
//! not committed: that is the replay barrier, enforced by a CHECK.

use cortexkit_store::{MarkedChain, Migration};

#[path = "restore_undo_layout.rs"]
mod restore_undo_layout;
pub(crate) use restore_undo_layout::schedule_columns;

const EXCHANGED_REQUESTS_DDL: &str = include_str!("exchanged_requests_v79.sql");

/// The namespace basal's chain is recorded under in the shared version table.
pub const NAMESPACE: &str = "basal_core";

/// Treat every step through 79 as required. Later steps may
/// allow older readers only if they can still read and write the new data.
pub const CHAIN: MarkedChain<'static> = MarkedChain::new(MIGRATIONS, &[]);

/// Highest migration version this build knows.
pub fn program_version() -> u32 {
    MIGRATIONS
        .iter()
        .map(|migration| migration.version)
        .max()
        .unwrap_or(0)
}

/// A store from an earlier private build can record 79 without the full layout.
/// The version ledger cannot distinguish those layouts. Refuse before loading
/// restore evidence, which may mark the store ready to serve.
pub(crate) fn check_restored_customs_layout(conn: &rusqlite::Connection) -> crate::Result<()> {
    let supported: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='restored_customs')
            AND (SELECT COUNT(*) FROM pragma_table_info('restored_customs')
                  WHERE name IN ('flow_id', 'version', 'code_hash', 'install_id', 'revision', 'origin')) = 6
            AND (SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name='restored_customs'
                 AND name IN ('restored_customs_ordinary_pin', 'restored_customs_immutable_pin')) = 2",
        [],
        |row| row.get(0),
    )?;
    if !supported {
        return Err(crate::CoreError::Corrupt(
            "incompatible schema 79: missing restored_customs table, columns or guards".into(),
        ));
    }
    restore_undo_layout::check(conn)?;
    check_exchanged_requests_layout(conn)
}

/// Checks the exchanged-request table and its expiry index on a schema 79 snapshot.
pub fn check_exchanged_requests_layout(conn: &rusqlite::Connection) -> crate::Result<()> {
    restore_undo_layout::check_ddl(conn, EXCHANGED_REQUESTS_DDL, "exchanged request")
}

/// The logical replay layout, part of a run's runtime fingerprint: a run
/// recorded under one format is never replayed under another. Physical store
/// normalization does not change this format when replay bytes are preserved.
pub const JOURNAL_FORMAT: u32 = 1;

// Commit the marker with meta itself. The shared migrator commits each version
// separately, so setting it at the end of the chain would misclassify a crash.
pub(crate) const FRESH_BOOTSTRAP: Migration = Migration {
    version: 1,
    statements: concat!(
        include_str!("initial_schema_v1.sql"),
        "INSERT INTO meta(key,value) VALUES('fresh_bootstrap','1');\n",
    ),
};

pub(crate) const INSTANCE_ID_BACKFILL: u32 = 58;

pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: include_str!("initial_schema_v1.sql"),
    },
    Migration {
        version: 2,
        statements: DISPATCH,
    },
    // Schedules. A schedule's fires are planned in the same commit that
    // advances it and wait in `schedule_fires` until they are admitted, so
    // a restart between the two never recomputes a catch-up fire over due
    // times already accounted for. Times are milliseconds since the Unix
    // epoch, UTC.
    Migration {
        version: 3,
        statements: r#"
-- One row per flow whose approved version has a schedule trigger. It
-- holds the schedule's own state only: the code a fire runs is the flow's
-- approved version at admission (installs), never a copy kept here.
CREATE TABLE schedules (
    flow_id       TEXT PRIMARY KEY,
    version       INTEGER NOT NULL CHECK (version >= 0),
    spec          TEXT NOT NULL,
    state         TEXT NOT NULL CHECK (state IN ('active', 'disabled')),
    anchor_ms     INTEGER NOT NULL,
    next_due_ms   INTEGER,
    last_fired_ms INTEGER,
    updated_at    INTEGER NOT NULL
);
CREATE INDEX schedules_due ON schedules (state, next_due_ms);

-- Fires decided by a tick and not yet admitted. `version` is the version
-- whose schedule planned the fire, kept for the record: admission binds the
-- fire to whatever version is approved when it is admitted.
CREATE TABLE schedule_fires (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    flow_id    TEXT NOT NULL,
    trigger_id TEXT NOT NULL,
    version    INTEGER NOT NULL,
    due_ms     INTEGER NOT NULL,
    payload    TEXT NOT NULL,
    planned_at INTEGER NOT NULL,
    UNIQUE (flow_id, trigger_id)
);

-- Planned fires admission refused for good (the flow was disabled, had no
-- approved version, or was over its run rate limit): dropped, and recorded
-- here so a missing run can be explained.
CREATE TABLE schedule_dropped (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    flow_id    TEXT NOT NULL,
    trigger_id TEXT NOT NULL,
    due_ms     INTEGER NOT NULL,
    payload    TEXT NOT NULL,
    reason     TEXT NOT NULL CHECK (reason IN ('disabled', 'not_approved', 'rate_limited')),
    at         INTEGER NOT NULL
);
"#,
    },
    Migration {
        version: 4,
        statements: CARDS,
    },
    Migration {
        version: 5,
        statements: r#"
-- One snapshot per Broca model call: its frozen send, its Broca run id, its
-- outcome once Broca reports one, and whether the runtime has recorded it.
-- Kept beside the journal so the snapshot is deleted with its call.
CREATE TABLE broca_calls (
    send_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    snapshot TEXT NOT NULL,
    UNIQUE (run_id, position),
    FOREIGN KEY (run_id, position) REFERENCES journal (run_id, position) ON DELETE CASCADE
);
"#,
    },
    Migration {
        version: 6,
        statements: DECISIONS,
    },
    Migration {
        version: 7,
        statements: UNKNOWN_REASON,
    },
    Migration {
        version: 8,
        statements: r#"
-- A version core no longer stands behind (the operator revoked it in core,
-- core holds no install of it, or core approved other code under it), with
-- why. It is never activated or approved again. A revoked version that was
-- approved is moved to 'superseded'; revoked_at is what tells the two apart.
ALTER TABLE installs ADD COLUMN revoked_at INTEGER;
ALTER TABLE installs ADD COLUMN revoked_reason TEXT;
"#,
    },
    Migration {
        version: 9,
        statements: FLOW_DEFERRALS,
    },
    Migration {
        version: 10,
        statements: PACKAGES,
    },
    Migration {
        version: 11,
        statements: HEALTH_INDEXES,
    },
    Migration {
        version: 12,
        statements: RETENTION_INDEXES,
    },
    Migration {
        version: 13,
        statements: WAKE_INDEXES,
    },
    Migration {
        version: 14,
        statements: FS_TEMPS,
    },
    Migration {
        version: 15,
        statements: CODEMODE,
    },
    Migration {
        version: 16,
        statements: GRANT_LOSSES,
    },
    Migration {
        version: 17,
        statements: GRANT_DECISIONS,
    },
    Migration {
        version: 18,
        statements: CODEMODE_ENTRY_TIME,
    },
    Migration {
        version: 19,
        statements: DECISION_PATHS,
    },
    Migration {
        version: 20,
        statements: CODEMODE_TOOL_PROVIDER,
    },
    Migration {
        version: 21,
        statements: CODEMODE_MODELS,
    },
    Migration {
        version: 22,
        statements: MODULE_EVENTS,
    },
    Migration {
        version: 23,
        statements: TARGET_SCOPES,
    },
    Migration {
        version: 24,
        statements: INSTALL_POLICY,
    },
    Migration {
        version: 25,
        statements: INSTALL_REQUEST,
    },
    Migration {
        version: 26,
        statements: TEMPLATES,
    },
    Migration {
        version: 27,
        statements: TEMPLATE_EVENTS,
    },
    Migration {
        version: 28,
        statements: "ALTER TABLE event_flow_health ADD COLUMN filtered_out INTEGER NOT NULL DEFAULT 0;",
    },
    Migration {
        version: 29,
        statements: r#"
ALTER TABLE flows ADD COLUMN state_epoch INTEGER NOT NULL DEFAULT 1
    CHECK (state_epoch BETWEEN 1 AND 2147483647);
ALTER TABLE flows ADD COLUMN last_state_reset_at INTEGER;
CREATE TABLE state_resets (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    flow_id TEXT NOT NULL,
    old_epoch INTEGER NOT NULL,
    new_epoch INTEGER NOT NULL,
    keys_cleared INTEGER NOT NULL,
    at INTEGER NOT NULL
);
"#,
    },
    Migration {
        version: 30,
        statements: r#"
ALTER TABLE install_cards ADD COLUMN rejected_reason TEXT;
ALTER TABLE install_cards ADD COLUMN disposition TEXT;
"#,
    },
    Migration {
        version: 31,
        statements: r#"
ALTER TABLE runs ADD COLUMN script_started INTEGER NOT NULL DEFAULT 0;
CREATE TABLE flow_owner_notice_latches (
    flow_id TEXT PRIMARY KEY,
    episode INTEGER NOT NULL DEFAULT 0,
    failing_episode INTEGER,
    failing_since_ms INTEGER
);
ALTER TABLE outbox ADD COLUMN retry_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
DELETE FROM outbox WHERE kind IN ('flow.disabled','flow.auto_disabled',
    'flow.install_approved','flow.install_rejected','flow.install_stale',
    'flow.install_declined','flow.install_expired');
CREATE INDEX owner_notice_pending ON outbox(retry_at) WHERE delivered_at IS NULL AND kind='flow.owner_notice';
"#,
    },
    Migration {
        version: 32,
        statements: "CREATE TABLE flow_tool_calls (carrier TEXT NOT NULL, call_key TEXT NOT NULL, agent TEXT NOT NULL, result TEXT, PRIMARY KEY(carrier,call_key));",
    },
    Migration {
        version: 33,
        statements: BOARD_DEFERRALS,
    },
    // Runs that hold their flow's one slot, keyed by flow and admission
    // order, so finding the slot holder never reads a run's row. A run row
    // keeps its script and manifest before `state`, and checking `state`
    // through the table read overflow pages for every earlier run of the
    // flow: with a few hundred runs pending, one scheduler pass took about
    // 20 s and held the store the whole time.
    Migration {
        version: 34,
        statements: "CREATE INDEX runs_slot_holders ON runs(flow_id, admit_seq, state, run_id) WHERE state IN ('pending', 'running', 'suspended', 'needs_reconcile');",
    },
    Migration {
        version: 35,
        statements: CODEMODE_WITHDRAWN,
    },
    Migration {
        version: 36,
        statements: BROCA_WAKES,
    },
    Migration {
        version: 37,
        statements: DECISION_PATHS_CONSENT_ONLY,
    },
    Migration {
        version: 38,
        statements: CODEMODE_HELD,
    },
    Migration {
        version: 39,
        statements: "ALTER TABLE flows ADD COLUMN removed_by TEXT; ALTER TABLE flows ADD COLUMN removed_at INTEGER;",
    },
    Migration {
        version: 40,
        statements: "ALTER TABLE event_flow_health ADD COLUMN stale_dropped INTEGER NOT NULL DEFAULT 0;",
    },
    Migration {
        version: 41,
        statements: r#"
CREATE TABLE classify_costs (
    kind TEXT NOT NULL CHECK(kind IN ('program','flow')),
    run_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    flow_id TEXT,
    created_at INTEGER NOT NULL,
    reserved REAL NOT NULL CHECK(reserved >= 0),
    charged REAL CHECK(charged >= 0),
    args TEXT NOT NULL,
    PRIMARY KEY(kind,run_id,position)
);
CREATE INDEX classify_cost_window ON classify_costs(flow_id,created_at);
"#,
    },
    Migration {
        version: 42,
        // Existing versions had no dollar handling for provider ops. Preserve that
        // approval as explicit legacy_ordinary policy, without startup peer reads
        // or a new approval card for every live flow. New versions snapshot the
        // provider's actual model-tool classification during validation instead.
        statements: r#"
CREATE TABLE install_tool_policies (
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    module TEXT NOT NULL,
    op TEXT NOT NULL,
    policy TEXT NOT NULL CHECK(policy IN ('ordinary','classify','legacy_ordinary')),
    PRIMARY KEY(flow_id,version,module,op),
    FOREIGN KEY(flow_id,version) REFERENCES installs(flow_id,version) ON DELETE CASCADE
);
CREATE TABLE package_tool_policies (
    package TEXT NOT NULL,
    version INTEGER NOT NULL,
    module TEXT NOT NULL,
    op TEXT NOT NULL,
    policy TEXT NOT NULL CHECK(policy IN ('ordinary','classify','legacy_ordinary')),
    PRIMARY KEY(package,version,module,op),
    FOREIGN KEY(package,version) REFERENCES package_versions(package,version) ON DELETE CASCADE
);
INSERT OR IGNORE INTO install_tool_policies(flow_id,version,module,op,policy)
    SELECT i.flow_id,i.version,json_extract(o.value,'$.module'),json_extract(o.value,'$.op'),'legacy_ordinary'
    FROM installs i, json_each(i.manifest,'$.ops') o;
INSERT OR IGNORE INTO package_tool_policies(package,version,module,op,policy)
    SELECT p.package,p.version,json_extract(o.value,'$.module'),json_extract(o.value,'$.op'),'legacy_ordinary'
    FROM package_versions p, json_each(p.manifest,'$.ops') o;
"#,
    },
    Migration {
        version: 43,
        statements: INSTALL_ID,
    },
    Migration {
        version: 44,
        statements: CODEMODE_WORKER_RUNS,
    },
    Migration {
        version: 45,
        statements: include_str!("../schema_secret_review_v45.sql"),
    },
    Migration {
        version: 46,
        // Preserve the provider's reason through retries and deadline expiry,
        // without treating a deferred body query as a failed run.
        statements: "ALTER TABLE event_body_journal ADD COLUMN last_provider_refusal TEXT;",
    },
    Migration {
        version: 47,
        statements: include_str!("../schema_run_history_v47.sql"),
    },
    Migration {
        version: 48,
        statements: "ALTER TABLE journal ADD COLUMN last_dispatch_cause TEXT;",
    },
    Migration {
        version: 49,
        statements: "ALTER TABLE codemode_runs ADD COLUMN value_head TEXT CHECK (value_head IS NULL OR status = 'failed');",
    },
    Migration {
        version: 50,
        statements: include_str!("../schema_template_events_v50.sql"),
    },
    Migration {
        version: 51,
        statements: include_str!("../schema_bus_outbox_v51.sql"),
    },
    Migration {
        version: 52,
        statements: include_str!("../schema_attribution_v52.sql"),
    },
    Migration {
        version: 53,
        statements: include_str!("../schema_agent_move_v53.sql"),
    },
    Migration {
        version: 54,
        statements: "CREATE INDEX codemode_late_by_custodian ON codemode_late_results(custodian,seq);
                     CREATE INDEX codemode_late_by_deadline ON codemode_late_results(expired,settled_at);",
    },
    Migration {
        version: 55,
        statements: "ALTER TABLE install_cards ADD COLUMN retry_at INTEGER;
                     ALTER TABLE install_cards ADD COLUMN retry_failures INTEGER;
                     ALTER TABLE install_cards ADD COLUMN checked_at INTEGER;",
    },
    Migration {
        version: 56,
        statements: include_str!("flow_approvals_v56.sql"),
    },
    Migration {
        version: 57,
        statements: include_str!("flow_approvals_v57.sql"),
    },
    Migration {
        version: INSTANCE_ID_BACKFILL,
        statements: include_str!("flow_approvals_v58.sql"),
    },
    Migration {
        version: 59,
        statements: include_str!("flow_approvals_v59.sql"),
    },
    Migration {
        version: 60,
        statements: include_str!("flow_version_events_v60.sql"),
    },
    Migration {
        version: 61,
        statements: "CREATE TABLE owed_card_refiles (
            kind TEXT NOT NULL CHECK (kind IN ('flow','package')),
            id TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1),
            attempt INTEGER NOT NULL CHECK (attempt >= 1),
            install_id TEXT NOT NULL,
            enrolled_at_ms INTEGER NOT NULL,
            reason TEXT NOT NULL CHECK (reason IN ('newest','instance','missing_proof')),
            retry_at INTEGER,
            tries INTEGER NOT NULL DEFAULT 0 CHECK (tries >= 0),
            PRIMARY KEY (kind,id,version)
         ) WITHOUT ROWID;
         CREATE TABLE retired_agent_confirmations (
             agent_id TEXT PRIMARY KEY,
             status TEXT NOT NULL CHECK (status IN ('retired','merged')),
             merged_into TEXT CHECK ((merged_into IS NOT NULL) = (status = 'merged')),
             confirmed_at_ms INTEGER NOT NULL,
              first_live_seen_at_ms INTEGER
          ) WITHOUT ROWID;
          INSERT INTO meta(key,value) VALUES('flow_scope_epoch','0');
          CREATE TABLE flow_scope_sessions (
              ref TEXT NOT NULL,
              epoch INTEGER NOT NULL CHECK (epoch > 0),
              flow_id TEXT NOT NULL,
              version INTEGER NOT NULL,
              install_id TEXT NOT NULL,
              incarnation INTEGER NOT NULL,
              agent_id TEXT,
              expires_at_ms INTEGER,
              ended_at_ms INTEGER,
              end_sent INTEGER NOT NULL DEFAULT 0 CHECK (end_sent IN (0,1)),
              PRIMARY KEY (ref,epoch),
              CHECK ((agent_id IS NULL) = (expires_at_ms IS NULL))
          ) WITHOUT ROWID;
           CREATE UNIQUE INDEX flow_scope_current_ref ON flow_scope_sessions(ref) WHERE ended_at_ms IS NULL;
           CREATE INDEX flow_scope_target_lease ON flow_scope_sessions(flow_id,version,agent_id,expires_at_ms)
               WHERE ended_at_ms IS NULL AND agent_id IS NOT NULL;
           ALTER TABLE template_instances ADD COLUMN current_version INTEGER;
           UPDATE template_instances SET current_version=COALESCE(
               (SELECT f.approved_version FROM flows f WHERE f.flow_id=template_instances.flow_id),
               (SELECT MAX(i.version) FROM instance_install_ids i WHERE i.flow_id=template_instances.flow_id)
           );",
    },
    Migration {
        version: 62,
        statements: include_str!("persona_storage_v62.sql"),
    },
    Migration {
        version: 63,
        statements: "ALTER TABLE codemode_calls ADD COLUMN target_provider TEXT;",
    },
    Migration {
        version: 64,
        statements: include_str!("../schema_agent_archive_v64.sql"),
    },
    Migration {
        version: 65,
        statements: "ALTER TABLE flows ADD COLUMN made_by TEXT;",
    },
    Migration {
        version: 66,
        statements: "ALTER TABLE package_personas ADD COLUMN title TEXT;",
    },
    Migration {
        version: 67,
        // The codemode sweep joins only rows that still contain sensitive
        // bodies to the tombstones, not the entire retained call history.
        statements: "CREATE INDEX classify_costs_program_args ON classify_costs(run_id)
                         WHERE kind='program' AND args <> '{}';
                     CREATE INDEX codemode_tool_calls_withdrawal_result ON codemode_tool_calls(run_id)
                         WHERE json_type(withdrawal,'$.result') IS NOT NULL;",
    },
    Migration {
        version: 68,
        statements: include_str!("catalog_card_approvals_v68.sql"),
    },
    Migration {
        version: 69,
        statements: include_str!("pack_bindings_v69.sql"),
    },
    Migration {
        version: 70,
        statements: include_str!("drop_pack_bindings_v70.sql"),
    },
    Migration {
        version: 71,
        statements: include_str!("catalog_flows_v71.sql"),
    },
    Migration {
        version: 72,
        statements: "ALTER TABLE decision_cards ADD COLUMN require_presence INTEGER NOT NULL DEFAULT 0;",
    },
    Migration {
        version: 73,
        statements: "ALTER TABLE catalog_installs ADD COLUMN catalog_semver TEXT;
                     ALTER TABLE catalog_installs ADD COLUMN archive_sha256 TEXT;",
    },
    Migration {
        version: 74,
        statements: "ALTER TABLE package_owners ADD COLUMN superseded_by TEXT;",
    },
    Migration {
        version: 75,
        statements: "ALTER TABLE catalog_copies ADD COLUMN approved_via TEXT
                     CHECK (approved_via IS NULL OR approved_via = 'catalog_install');",
    },
    Migration {
        version: 76,
        statements: "ALTER TABLE catalog_copies ADD COLUMN params TEXT;
                     ALTER TABLE flows ADD COLUMN params TEXT;",
    },
    Migration {
        version: 77,
        // When a `flow` call's reply was saved, so that it can be cleared
        // after a day. Replies saved before this column count as old. The
        // index holds only rows that still have a reply.
        statements: "ALTER TABLE flow_tool_calls ADD COLUMN saved_at INTEGER NOT NULL DEFAULT 0;
                     CREATE INDEX flow_tool_calls_saved ON flow_tool_calls(saved_at)
                         WHERE result IS NOT NULL;",
    },
    Migration {
        version: 78,
        // Mark support for template instances that run until stopped without
        // rewriting any rows. Older readers cannot understand instances with
        // no end date, so this step must remain required.
        statements: "SELECT 1;",
    },
    Migration {
        version: 79,
        // Earlier readers do not check whether a restored database is awaiting
        // review, a local Catalog check or a fresh custom automation approval.
        // They could serve copied code or deliver a copied program's result.
        statements: concat!(
            include_str!("restored_approvals_v79.sql"),
            "\n",
            include_str!("restore_undo_v79.sql"),
            "\n",
            include_str!("exchanged_requests_v79.sql"),
        ),
    },
];

/// Each different codemode tool list, stored once under its `catalog_digest`,
/// and the index that finds whether any run still names it. `Store::open` runs
/// this on every start rather than a numbered migration: both objects are
/// additive, so a build that doesn't know them still opens the store.
pub(crate) const CODEMODE_CATALOGS: &str = r#"
CREATE TABLE IF NOT EXISTS codemode_catalogs (
    digest  TEXT PRIMARY KEY NOT NULL CHECK (length(digest) = 64 AND digest NOT GLOB '*[^0-9a-f]*'),
    catalog TEXT NOT NULL CHECK (json_valid(catalog) AND json_type(catalog) = 'array')
);
CREATE INDEX IF NOT EXISTS codemode_runs_catalog ON codemode_runs (catalog_digest);
"#;

// A worker run (a codemode run asked for by a worker session, such as a mason,
// rather than a head) has no agent of its own. Its row keeps agent_id empty,
// names the worker's own scope ref in worker_scope (the key of its per-caller
// cap), and records the head the worker works for in on_behalf_of_agent, for
// display and audit only. Agent runs leave both new columns NULL.
const CODEMODE_WORKER_RUNS: &str = r#"
ALTER TABLE codemode_runs ADD COLUMN worker_scope TEXT
    CHECK (worker_scope IS NULL OR (length(worker_scope) > 0 AND agent_id = ''));
ALTER TABLE codemode_runs ADD COLUMN on_behalf_of_agent TEXT
    CHECK (on_behalf_of_agent IS NULL OR worker_scope IS NOT NULL);
"#;

// Existing cards acquire an id transactionally before their next request is
// sent. Status-only recovery does not need to invent an id for old grants.
const INSTALL_ID: &str = r#"
ALTER TABLE install_cards ADD COLUMN install_id TEXT
    CHECK (install_id IS NULL OR (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'));
CREATE UNIQUE INDEX install_cards_install_id ON install_cards(install_id);
"#;

// Broca model calls learn their completion from Broca's bus events.
// `broca_waits` has one row per accepted call that the runtime has not yet
// recorded (kept by `BrocaStore::save`), indexed by the Broca run id and the
// session_ref the event reader matches notices against, and carrying the
// call's next scheduled check. `broca_wakes` holds notices the reader
// committed for a pending call before acknowledging them. A call row that
// is deleted takes its wait and wakes with it, so nothing is due for a call
// that no longer exists.
const BROCA_WAKES: &str = r#"
CREATE TABLE broca_waits (
    send_id      TEXT PRIMARY KEY,
    broca_run_id TEXT,
    session_ref  TEXT,
    check_at     INTEGER
);
CREATE INDEX broca_waits_run ON broca_waits(broca_run_id) WHERE broca_run_id IS NOT NULL;
CREATE INDEX broca_waits_session ON broca_waits(session_ref) WHERE session_ref IS NOT NULL;
CREATE INDEX broca_waits_check ON broca_waits(check_at);
CREATE TABLE broca_wakes (
    send_id     TEXT NOT NULL,
    event_key   TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('ended', 'skipped', 'recheck')),
    digest      TEXT NOT NULL,
    run_id      TEXT,
    session_ref TEXT,
    seq         TEXT,
    received_at INTEGER NOT NULL,
    PRIMARY KEY (send_id, event_key)
);
INSERT INTO broca_waits (send_id, broca_run_id)
    SELECT send_id, json_extract(snapshot, '$.broca_run_id') FROM broca_calls
    WHERE json_extract(snapshot, '$.acknowledged') = 0
      AND COALESCE(json_extract(snapshot, '$.deferred'), 0) = 0
      AND json_extract(snapshot, '$.handle') IS NOT NULL
    UNION ALL
    SELECT send_id, json_extract(snapshot, '$.broca_run_id') FROM codemode_broca_calls
    WHERE json_extract(snapshot, '$.acknowledged') = 0
      AND COALESCE(json_extract(snapshot, '$.deferred'), 0) = 0
      AND json_extract(snapshot, '$.handle') IS NOT NULL;
CREATE TRIGGER broca_calls_forget_wait AFTER DELETE ON broca_calls BEGIN
    DELETE FROM broca_waits WHERE send_id = old.send_id;
    DELETE FROM broca_wakes WHERE send_id = old.send_id;
END;
CREATE TRIGGER codemode_broca_calls_forget_wait AFTER DELETE ON codemode_broca_calls BEGIN
    DELETE FROM broca_waits WHERE send_id = old.send_id;
    DELETE FROM broca_wakes WHERE send_id = old.send_id;
END;
"#;

// Allow journal rows to defer board storage and registry-read failures.
// SQLite requires rebuilding the CHECK constraint; copy the related mailbox
// and broca_calls rows too, so rebuilding journal loses no pending answers.
const BOARD_DEFERRALS: &str = r#"
CREATE TABLE migration_33_mailbox AS SELECT * FROM mailbox;
CREATE TABLE migration_33_broca AS SELECT * FROM broca_calls;
DROP TABLE mailbox;
DROP TABLE broca_calls;
CREATE TABLE journal_new (
    run_id TEXT NOT NULL REFERENCES runs(run_id), position INTEGER NOT NULL CHECK (position>=0),
    kind_code INTEGER NOT NULL, module TEXT, op TEXT, args TEXT NOT NULL,
    args_digest BLOB NOT NULL CHECK (length(args_digest)=32), idempotency_key TEXT NOT NULL UNIQUE,
    class TEXT NOT NULL CHECK (class IN ('sync','local','query','mutation','keyed_mutation')),
    dispatch TEXT NOT NULL CHECK (dispatch IN ('none','sent','accepted','unknown','not_applied','deferred')),
    attempts INTEGER NOT NULL DEFAULT 0, handle TEXT,
    settlement TEXT CHECK (settlement IN ('fulfilled','rejected')), value TEXT, payload_hash BLOB,
    delivery_order INTEGER CHECK (delivery_order>=0), clock_ms REAL, issued_generation INTEGER NOT NULL, request TEXT,
    unknown_reason TEXT CHECK (unknown_reason IN ('basal_restarted','connection_lost','reply_timeout','reply_unreadable','retries_exhausted','provider_lost_run'))
    CHECK (unknown_reason IS NOT NULL OR dispatch <> 'unknown'),
    refusal TEXT CHECK (refusal IN ('scope_not_carrier','scope_ended','scope_not_live','scope_epoch_required','scope_not_synced','scope_changed','scope_unsupported','resource_busy','consent_unavailable','module_grant_absent','agent_grant_absent','sink_board_target_unavailable','sink_audience_unavailable','sink_store_failed')),
    retry_not_before INTEGER, refusal_detail TEXT,
    targeted INTEGER NOT NULL DEFAULT 0 CHECK (targeted IN (0,1) AND (targeted=0 OR kind_code=0)),
    scope_cut INTEGER NOT NULL DEFAULT 0 CHECK (scope_cut IN (0,1)),
    PRIMARY KEY (run_id,position),
    CHECK ((kind_code=0)=(module IS NOT NULL AND op IS NOT NULL)),
    CHECK ((settlement IS NULL)=(value IS NULL)), CHECK ((settlement IS NULL)=(payload_hash IS NULL)),
    CHECK ((settlement IS NULL)=(delivery_order IS NULL)),
    CHECK ((dispatch='deferred')=(refusal IS NOT NULL)), CHECK ((dispatch='deferred')=(retry_not_before IS NOT NULL)),
    CHECK (retry_not_before IS NULL OR typeof(retry_not_before)='integer'),
    CHECK ((dispatch='deferred')=(refusal_detail IS NOT NULL)),
    CHECK (dispatch<>'deferred' OR (settlement IS NULL AND json_valid(refusal_detail)
        AND json_type(refusal_detail)='object' AND json_extract(refusal_detail,'$.reason') IS refusal
        AND json_type(refusal_detail,'$.provider') IS 'text' AND json_type(refusal_detail,'$.action') IS 'text'))
);
INSERT INTO journal_new SELECT * FROM journal;
DROP TABLE journal;
ALTER TABLE journal_new RENAME TO journal;
CREATE UNIQUE INDEX journal_delivery_order ON journal(run_id,delivery_order) WHERE delivery_order IS NOT NULL;
CREATE INDEX journal_deferred ON journal(run_id,position) WHERE dispatch='deferred';
CREATE INDEX journal_deferred_retry ON journal(retry_not_before,run_id) WHERE dispatch='deferred' AND retry_not_before IS NOT NULL;
CREATE TABLE mailbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, position INTEGER NOT NULL, handle TEXT,
    settlement TEXT NOT NULL CHECK (settlement IN ('fulfilled','rejected')), value TEXT NOT NULL, payload_hash BLOB NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('host','completion','local','reconcile')), arrived_generation INTEGER NOT NULL,
    UNIQUE (run_id,position), FOREIGN KEY (run_id,position) REFERENCES journal(run_id,position)
);
INSERT INTO mailbox SELECT * FROM migration_33_mailbox;
DROP TABLE migration_33_mailbox;
CREATE TABLE broca_calls (
    send_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, position INTEGER NOT NULL CHECK (position>=0), snapshot TEXT NOT NULL,
    UNIQUE (run_id,position), FOREIGN KEY (run_id,position) REFERENCES journal(run_id,position) ON DELETE CASCADE
);
INSERT INTO broca_calls SELECT * FROM migration_33_broca;
DROP TABLE migration_33_broca;
CREATE INDEX broca_calls_pending
    ON broca_calls(send_id) WHERE json_extract(snapshot, '$.acknowledged') = 0 AND COALESCE(json_extract(snapshot, '$.deferred'), 0) = 0;
"#;

const TEMPLATE_EVENTS: &str = r#"
ALTER TABLE template_instances ADD COLUMN seq INTEGER NOT NULL DEFAULT 0 CHECK (seq >= 0);
ALTER TABLE template_instances ADD COLUMN expiry_notified INTEGER NOT NULL DEFAULT 0 CHECK (expiry_notified IN (0,1));
CREATE TABLE template_event_outbox (
    flow_id TEXT NOT NULL REFERENCES template_instances(flow_id),
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_name TEXT NOT NULL CHECK (event_name IN ('flow_instance_created','flow_instance_extended','flow_instance_ended','flow_instance_expired')),
    body TEXT NOT NULL CHECK (json_valid(body)),
    published_at INTEGER,
    retry_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (flow_id, seq)
);
CREATE INDEX template_event_pending ON template_event_outbox(retry_at) WHERE published_at IS NULL;
"#;

// An install card is identified by the flow, version and core's attempt number.
// Old local requests never received that number. Keep their approval history,
// leaving the attempt null rather than inventing an identity for core's card.
const INSTALL_REQUEST: &str = r#"
CREATE TABLE install_cards_new (
    card_id TEXT PRIMARY KEY,
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    author TEXT NOT NULL,
    card TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','approved','rejected','stale','declined','expired')),
    decided_by TEXT,
    created_at INTEGER NOT NULL,
    decided_at INTEGER,
    attempt INTEGER CHECK (attempt >= 1),
    UNIQUE (flow_id, version),
    UNIQUE (flow_id, version, attempt),
    FOREIGN KEY (flow_id, version) REFERENCES installs (flow_id, version),
    CHECK ((state = 'pending') = (decided_by IS NULL))
);
INSERT INTO install_cards_new SELECT *, NULL FROM install_cards;
DROP TABLE install_cards;
ALTER TABLE install_cards_new RENAME TO install_cards;
ALTER TABLE installs DROP COLUMN card_confirmed;
"#;

const TEMPLATES: &str = r#"
CREATE TABLE template_instances (
    flow_id TEXT PRIMARY KEY REFERENCES flows(flow_id),
    params TEXT NOT NULL CHECK (json_valid(params)),
    grant_guards TEXT NOT NULL CHECK (json_valid(grant_guards)),
    expires_at INTEGER NOT NULL,
    incarnation INTEGER NOT NULL DEFAULT 1 CHECK (incarnation > 0)
);
ALTER TABLE runs ADD COLUMN params_input TEXT CHECK (params_input IS NULL OR json_valid(params_input));
ALTER TABLE runs ADD COLUMN grant_guards TEXT CHECK (grant_guards IS NULL OR json_valid(grant_guards));
ALTER TABLE runs ADD COLUMN template_incarnation INTEGER;
ALTER TABLE runs ADD COLUMN end_instance INTEGER NOT NULL DEFAULT 0 CHECK (end_instance IN (0,1));
"#;

// Before policy installs existed every local card represented the consent
// path. Preserve that ownership on upgrade; new cards start unconfirmed.
const INSTALL_POLICY: &str = r#"
ALTER TABLE installs ADD COLUMN card_confirmed INTEGER NOT NULL DEFAULT 0 CHECK (card_confirmed IN (0,1));
ALTER TABLE installs ADD COLUMN approval_kind TEXT CHECK (approval_kind IN ('card','policy','unknown'));
ALTER TABLE installs ADD COLUMN approval_rule TEXT;
ALTER TABLE installs ADD COLUMN install_check_error TEXT;
UPDATE installs SET card_confirmed=1 WHERE EXISTS (
    SELECT 1 FROM install_cards c WHERE c.flow_id=installs.flow_id AND c.version=installs.version);
UPDATE installs SET approval_kind='card' WHERE approval_ref IN (SELECT card_id FROM install_cards);
"#;

// Rebuild the issue log to admit the transient audience refusal. Copy its
// foreign-key children before replacement, preserving completed calls and replies.
const TARGET_SCOPES: &str = r#"
CREATE TABLE migration_23_mailbox AS SELECT * FROM mailbox;
CREATE TABLE migration_23_broca AS SELECT * FROM broca_calls;
DROP TABLE mailbox;
DROP TABLE broca_calls;
CREATE TABLE journal_new (
    run_id TEXT NOT NULL REFERENCES runs(run_id), position INTEGER NOT NULL CHECK (position>=0),
    kind_code INTEGER NOT NULL, module TEXT, op TEXT, args TEXT NOT NULL,
    args_digest BLOB NOT NULL CHECK (length(args_digest)=32), idempotency_key TEXT NOT NULL UNIQUE,
    class TEXT NOT NULL CHECK (class IN ('sync','local','query','mutation','keyed_mutation')),
    dispatch TEXT NOT NULL CHECK (dispatch IN ('none','sent','accepted','unknown','not_applied','deferred')),
    attempts INTEGER NOT NULL DEFAULT 0, handle TEXT,
    settlement TEXT CHECK (settlement IN ('fulfilled','rejected')), value TEXT, payload_hash BLOB,
    delivery_order INTEGER CHECK (delivery_order>=0), clock_ms REAL, issued_generation INTEGER NOT NULL, request TEXT,
    unknown_reason TEXT CHECK (unknown_reason IN ('basal_restarted','connection_lost','reply_timeout','reply_unreadable','retries_exhausted','provider_lost_run'))
    CHECK (unknown_reason IS NOT NULL OR dispatch <> 'unknown'),
    refusal TEXT CHECK (refusal IN ('scope_not_carrier','scope_ended','scope_not_live','scope_epoch_required','scope_not_synced','scope_changed','scope_unsupported','resource_busy','consent_unavailable','module_grant_absent','agent_grant_absent','sink_audience_unavailable')),
    retry_not_before INTEGER, refusal_detail TEXT,
    targeted INTEGER NOT NULL DEFAULT 0 CHECK (targeted IN (0,1) AND (targeted=0 OR kind_code=0)),
    scope_cut INTEGER NOT NULL DEFAULT 0 CHECK (scope_cut IN (0,1)),
    PRIMARY KEY (run_id,position),
    CHECK ((kind_code=0)=(module IS NOT NULL AND op IS NOT NULL)),
    CHECK ((settlement IS NULL)=(value IS NULL)), CHECK ((settlement IS NULL)=(payload_hash IS NULL)),
    CHECK ((settlement IS NULL)=(delivery_order IS NULL)),
    CHECK ((dispatch='deferred')=(refusal IS NOT NULL)), CHECK ((dispatch='deferred')=(retry_not_before IS NOT NULL)),
    CHECK (retry_not_before IS NULL OR typeof(retry_not_before)='integer'),
    CHECK ((dispatch='deferred')=(refusal_detail IS NOT NULL)),
    CHECK (dispatch<>'deferred' OR (settlement IS NULL AND json_valid(refusal_detail)
        AND json_type(refusal_detail)='object' AND json_extract(refusal_detail,'$.reason') IS refusal
        AND json_type(refusal_detail,'$.provider') IS 'text' AND json_type(refusal_detail,'$.action') IS 'text'))
);
INSERT INTO journal_new SELECT *,0,0 FROM journal;
DROP TABLE journal;
ALTER TABLE journal_new RENAME TO journal;
CREATE UNIQUE INDEX journal_delivery_order ON journal(run_id,delivery_order) WHERE delivery_order IS NOT NULL;
CREATE INDEX journal_deferred ON journal(run_id,position) WHERE dispatch='deferred';
CREATE INDEX journal_deferred_retry ON journal(retry_not_before,run_id) WHERE dispatch='deferred' AND retry_not_before IS NOT NULL;
CREATE TABLE mailbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, position INTEGER NOT NULL, handle TEXT,
    settlement TEXT NOT NULL CHECK (settlement IN ('fulfilled','rejected')), value TEXT NOT NULL, payload_hash BLOB NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('host','completion','local','reconcile')), arrived_generation INTEGER NOT NULL,
    UNIQUE (run_id,position), FOREIGN KEY (run_id,position) REFERENCES journal(run_id,position)
);
INSERT INTO mailbox SELECT * FROM migration_23_mailbox;
DROP TABLE migration_23_mailbox;
CREATE TABLE broca_calls (
    send_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, position INTEGER NOT NULL CHECK (position>=0), snapshot TEXT NOT NULL,
    UNIQUE (run_id,position), FOREIGN KEY (run_id,position) REFERENCES journal(run_id,position) ON DELETE CASCADE
);
INSERT INTO broca_calls SELECT * FROM migration_23_broca;
DROP TABLE migration_23_broca;
CREATE INDEX broca_calls_pending
ON broca_calls(send_id) WHERE json_extract(snapshot, '$.acknowledged') = 0 AND COALESCE(json_extract(snapshot, '$.deferred'), 0) = 0;
"#;

const CODEMODE_MODELS: &str = r#"
CREATE TABLE codemode_models (
    run_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    reserved INTEGER NOT NULL,
    charged INTEGER,
    envelope TEXT,
    PRIMARY KEY (run_id, position),
    FOREIGN KEY (run_id, position) REFERENCES codemode_calls(run_id, position) ON DELETE CASCADE
);
CREATE TABLE codemode_broca_calls (
    send_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    snapshot TEXT NOT NULL,
    FOREIGN KEY (run_id, position) REFERENCES codemode_calls(run_id, position) ON DELETE CASCADE
);
"#;

const MODULE_EVENTS: &str = r#"
ALTER TABLE flows ADD COLUMN first_approved_at INTEGER;
-- Install versions retain their approval times after being superseded.
UPDATE flows SET first_approved_at = (SELECT MIN(approved_at) FROM installs i WHERE i.flow_id=flows.flow_id);
-- Package instance creation selects its first approved version atomically.
UPDATE flows SET first_approved_at = created_at WHERE package IS NOT NULL AND approved_version IS NOT NULL AND first_approved_at IS NULL;
CREATE TABLE event_receipts (
    flow_id TEXT NOT NULL REFERENCES flows(flow_id),
    subject TEXT NOT NULL,
    event_key TEXT NOT NULL,
    notice TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('admitted','backlog','refused')),
    received_at INTEGER NOT NULL,
    UNIQUE(flow_id,subject,event_key)
);
CREATE INDEX event_receipts_retention ON event_receipts(received_at) WHERE state<>'backlog';
CREATE INDEX event_receipts_backlog ON event_receipts(flow_id,received_at) WHERE state='backlog';
CREATE TABLE event_flow_health (
    flow_id TEXT PRIMARY KEY REFERENCES flows(flow_id),
    overflow INTEGER NOT NULL DEFAULT 0,
    last_overflow_at INTEGER,
    skipped_before_install INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE event_body_journal (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
    body BLOB,
    digest TEXT,
    attempt INTEGER NOT NULL DEFAULT 0,
    retry_at INTEGER
);
"#;

const DECISION_PATHS: &str = r#"
ALTER TABLE decision_cards ADD COLUMN consent_path TEXT;
-- Existing intents may have reached core even when their replies were lost.
-- Preserve that ownership; only newly inserted cards select from the catalog.
UPDATE decision_cards SET consent_path = 'legacy';
ALTER TABLE decision_withdrawals RENAME TO decision_withdrawals_legacy;
CREATE TABLE decision_withdrawals (
    consent_path TEXT NOT NULL,
    elicitation_id TEXT NOT NULL,
    PRIMARY KEY (consent_path, elicitation_id)
);
INSERT INTO decision_withdrawals SELECT 'legacy', elicitation_id FROM decision_withdrawals_legacy;
DROP TABLE decision_withdrawals_legacy;
CREATE TABLE decision_answer_cursors (
    consent_path TEXT PRIMARY KEY,
    cursor INTEGER NOT NULL CHECK (cursor >= 0)
);
CREATE TABLE decision_superseded_ids (
    card_seq INTEGER NOT NULL REFERENCES decision_cards(seq) ON DELETE CASCADE,
    elicitation_id TEXT NOT NULL,
    PRIMARY KEY (card_seq, elicitation_id)
);
"#;

// Decision cards are held only by `consent/v1` providers. prefrontal-core
// removed its `elicitation.*` operations, so a card recorded on the 'legacy' path can
// never be answered, updated or withdrawn there. `consent_path` stays: it
// names the provider (`consent:<module id>`) that holds each card, which a
// lost reply or a later catalog change must not lose.
//
// Every 'legacy' card returns to the unselected state (NULL), so no answer
// can match it. An open one also drops its core id, its accepted revision and
// its superseded ids, so the next pass raises it afresh on a consent/v1
// provider instead of leaving its run or flow waiting on a card nobody can
// see. A closed one keeps its id as history. Withdrawals and cursors on the
// legacy path can never be sent and are dropped. The triggers then refuse any
// path but `consent:<provider>`, on insert and on update, in all three tables.
const DECISION_PATHS_CONSENT_ONLY: &str = r#"
DELETE FROM decision_superseded_ids WHERE card_seq IN
    (SELECT seq FROM decision_cards WHERE consent_path = 'legacy' AND state = 'open');
UPDATE decision_cards SET elicitation_id = NULL, raised_revision = NULL
    WHERE consent_path = 'legacy' AND state = 'open';
UPDATE decision_cards SET consent_path = NULL WHERE consent_path = 'legacy';
DELETE FROM decision_withdrawals WHERE consent_path = 'legacy';
DELETE FROM decision_answer_cursors WHERE consent_path = 'legacy';
CREATE TRIGGER decision_cards_path_insert BEFORE INSERT ON decision_cards
WHEN NEW.consent_path IS NOT NULL AND (substr(NEW.consent_path, 1, 8) != 'consent:'
    OR trim(substr(NEW.consent_path, 9)) = '')
BEGIN SELECT RAISE(ABORT, 'decision cards are held only by consent/v1 providers'); END;
CREATE TRIGGER decision_cards_path_update BEFORE UPDATE OF consent_path ON decision_cards
WHEN NEW.consent_path IS NOT NULL AND (substr(NEW.consent_path, 1, 8) != 'consent:'
    OR trim(substr(NEW.consent_path, 9)) = '')
BEGIN SELECT RAISE(ABORT, 'decision cards are held only by consent/v1 providers'); END;
CREATE TRIGGER decision_withdrawals_path_insert BEFORE INSERT ON decision_withdrawals
WHEN substr(NEW.consent_path, 1, 8) != 'consent:' OR trim(substr(NEW.consent_path, 9)) = ''
BEGIN SELECT RAISE(ABORT, 'decision cards are held only by consent/v1 providers'); END;
CREATE TRIGGER decision_withdrawals_path_update BEFORE UPDATE OF consent_path ON decision_withdrawals
WHEN substr(NEW.consent_path, 1, 8) != 'consent:' OR trim(substr(NEW.consent_path, 9)) = ''
BEGIN SELECT RAISE(ABORT, 'decision cards are held only by consent/v1 providers'); END;
CREATE TRIGGER decision_answer_cursors_path_insert BEFORE INSERT ON decision_answer_cursors
WHEN substr(NEW.consent_path, 1, 8) != 'consent:' OR trim(substr(NEW.consent_path, 9)) = ''
BEGIN SELECT RAISE(ABORT, 'decision cards are held only by consent/v1 providers'); END;
CREATE TRIGGER decision_answer_cursors_path_update BEFORE UPDATE OF consent_path ON decision_answer_cursors
WHEN substr(NEW.consent_path, 1, 8) != 'consent:' OR trim(substr(NEW.consent_path, 9)) = ''
BEGIN SELECT RAISE(ABORT, 'decision cards are held only by consent/v1 providers'); END;
"#;

// One row for each `fs.write` temporary file that may exist on disk. The row
// is committed before the file is created and deleted once the file has been
// renamed over its target or removed, so a crash or a run ending in any way
// leaves a record of every file still to remove. `dir` and `target` hold
// path bytes exactly; `roots` is the JSON list of roots the write was
// granted, which removal checks the file against again. A row belongs to a
// call rather than to a run, so pruning a run neither needs nor deletes it;
// rows only leave once their file is accounted for.
const FS_TEMPS: &str = r#"
CREATE TABLE fs_temps (
    call_key TEXT NOT NULL,
    dir      BLOB NOT NULL,
    target   BLOB NOT NULL,
    temp     TEXT NOT NULL,
    roots    TEXT NOT NULL,
    PRIMARY KEY (call_key, dir)
) WITHOUT ROWID;
"#;

/// Codemode runs and their tool calls, kept apart from the flow tables.
///
/// A codemode run is never a flow run: it has no flow, lease, trigger or
/// replay, and none of the flow paths (the journal, call recovery, retry,
/// suspension, reconcile, flow retention or the flow ops) reads these
/// tables. Each call is attempted at most once, so nothing here records
/// attempts or resend state.
///
/// The triggers make the outcome rules hold for any writer, not only the
/// functions in `codemode::store`: a recorded call outcome and a terminal
/// run never change, a run becomes terminal only once none of its calls is
/// pending, calls are added only while their run is running, and a run's row
/// is deleted only behind its permanent tombstone, whose id is never used
/// again.
macro_rules! codemode_call_triggers {
    () => {
        r#"CREATE TRIGGER codemode_calls_outcome_is_final BEFORE UPDATE ON codemode_calls
WHEN OLD.outcome <> 'pending'
BEGIN SELECT RAISE(ABORT, 'a recorded codemode call outcome never changes'); END;

CREATE TRIGGER codemode_calls_only_while_running BEFORE INSERT ON codemode_calls
WHEN NOT EXISTS (SELECT 1 FROM codemode_runs WHERE run_id = NEW.run_id AND status = 'running')
BEGIN SELECT RAISE(ABORT, 'codemode calls are recorded only while their run is running'); END;

"#
    };
}

macro_rules! codemode_end_trigger {
    () => {
        r#"CREATE TRIGGER codemode_runs_end_with_no_pending_call BEFORE UPDATE OF status ON codemode_runs
WHEN NEW.status <> 'running'
    AND EXISTS (SELECT 1 FROM codemode_calls WHERE run_id = NEW.run_id AND outcome = 'pending')
BEGIN SELECT RAISE(ABORT, 'a codemode run ends only once none of its calls is pending'); END;

"#
    };
}

macro_rules! codemode_description {
    () => { r#"    description    TEXT CHECK (description IS NULL OR (length(CAST(description AS BLOB)) <= 1024
                       AND instr(description, char(10)) = 0 AND instr(description, char(13)) = 0
                       AND instr(description, char(8232)) = 0 AND instr(description, char(8233)) = 0)),
"# };
}
macro_rules! codemode_run_final_trigger {
    () => {
        r#"CREATE TRIGGER codemode_runs_terminal_is_final BEFORE UPDATE ON codemode_runs
WHEN OLD.status <> 'running'
BEGIN SELECT RAISE(ABORT, 'a terminal codemode run never changes'); END;

"#
    };
}
macro_rules! codemode_run_id_triggers {
    () => { r#"CREATE TRIGGER codemode_runs_not_tombstoned BEFORE INSERT ON codemode_runs
WHEN EXISTS (SELECT 1 FROM codemode_tombstones WHERE run_id = NEW.run_id)
BEGIN SELECT RAISE(ABORT, 'a pruned codemode run id is never used again'); END;

CREATE TRIGGER codemode_runs_delete_behind_tombstone BEFORE DELETE ON codemode_runs
WHEN OLD.status = 'running'
    OR NOT EXISTS (SELECT 1 FROM codemode_tombstones WHERE run_id = OLD.run_id)
BEGIN SELECT RAISE(ABORT, 'a codemode run is deleted only once it has ended and been tombstoned'); END;

"# };
}
macro_rules! codemode_entered_duration {
    () => {
        r#"    CHECK ((duration_ms IS NOT NULL) = (entered_at IS NOT NULL AND outcome <> 'pending'))
"#
    };
}

const CODEMODE: &str = concat!(
    r#"
-- One row per admitted run. `catalog` is the catalog as admitted and
-- `catalog_digest` its digest; `limits` and `scope` are the admitted
-- request's, as JSON. `ended_at` and the frozen `duration_ms` are set
-- exactly when the run is terminal. `value` is the program's return value
-- (JSON), only for a completed run; `error_code` and `error_message` are
-- present together.
CREATE TABLE codemode_runs (
    run_id         TEXT PRIMARY KEY,
    agent_id       TEXT NOT NULL,
    program        TEXT NOT NULL,
    catalog        TEXT NOT NULL CHECK (json_valid(catalog) AND json_type(catalog) = 'array'),
    catalog_digest TEXT NOT NULL CHECK (length(catalog_digest) = 64 AND catalog_digest NOT GLOB '*[^0-9a-f]*'),
"#,
    codemode_description!(),
    r#"    limits         TEXT NOT NULL CHECK (json_valid(limits) AND json_type(limits) = 'object'),
    scope          TEXT NOT NULL CHECK (json_valid(scope) AND json_type(scope) = 'object'),
    deadline_ms    INTEGER NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed',
                       'budget_exhausted:js_cpu', 'budget_exhausted:memory', 'budget_exhausted:stack',
                       'budget_exhausted:wall', 'budget_exhausted:tool_calls', 'cancelled', 'interrupted')),
    value          TEXT CHECK (value IS NULL OR (status = 'completed' AND json_valid(value))),
    error_code     TEXT,
    error_message  TEXT CHECK (error_message IS NULL OR length(error_message) > 0),
    output         TEXT NOT NULL DEFAULT '',
    warnings       TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(warnings) AND json_type(warnings) = 'array'),
    admitted_at    INTEGER NOT NULL,
    ended_at       INTEGER,
    duration_ms    INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    CHECK ((status = 'running') = (ended_at IS NULL)),
    CHECK ((status = 'running') = (duration_ms IS NULL)),
    CHECK ((error_code IS NULL) = (error_message IS NULL)),
    CHECK ((error_code IS NOT NULL) = (status = 'failed' OR status = 'interrupted'
        OR status LIKE 'budget_exhausted:%')),
    CHECK (status NOT LIKE 'budget_exhausted:%' OR error_code = status)
);
CREATE INDEX codemode_runs_active ON codemode_runs (agent_id) WHERE status = 'running';
CREATE INDEX codemode_runs_ended ON codemode_runs (ended_at) WHERE ended_at IS NOT NULL;

-- One row per tool call the parent recorded, by the worker's position.
-- `intent_at` is set when the intent to send was committed, just before the
-- single send; a row without it was never sent. `outcome` is 'pending'
-- while the call is queued or awaiting its answer. `duration_ms` runs from
-- `intent_at` to the recorded outcome and exists only for a sent call with
-- an outcome. `input_bytes` is the size of the call's input, which is not
-- stored.
CREATE TABLE codemode_calls (
    run_id          TEXT NOT NULL REFERENCES codemode_runs (run_id),
    position        INTEGER NOT NULL CHECK (position >= 0),
    tool            TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    input_bytes     INTEGER NOT NULL CHECK (input_bytes >= 0),
    intent_at       INTEGER,
    outcome         TEXT NOT NULL CHECK (outcome IN ('pending', 'ok', 'error', 'refused',
                        'consent_unavailable', 'tool_unavailable', 'outcome_unknown', 'cancelled')),
    code            TEXT,
    duration_ms     INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    PRIMARY KEY (run_id, position),
    CHECK ((code IS NULL) = (outcome IN ('pending', 'ok', 'cancelled'))),
    CHECK (outcome NOT IN ('ok', 'error', 'consent_unavailable', 'outcome_unknown') OR intent_at IS NOT NULL),
    CHECK (outcome <> 'cancelled' OR intent_at IS NULL),
    CHECK ((duration_ms IS NOT NULL) = (intent_at IS NOT NULL AND outcome <> 'pending'))
);

-- A pruned run's id, kept forever so the id is never admitted again.
CREATE TABLE codemode_tombstones (
    run_id    TEXT PRIMARY KEY,
    pruned_at INTEGER NOT NULL
);

"#,
    codemode_call_triggers!(),
    codemode_run_final_trigger!(),
    codemode_end_trigger!(),
    codemode_run_id_triggers!(),
    r#"CREATE TRIGGER codemode_tombstones_no_update BEFORE UPDATE ON codemode_tombstones
BEGIN SELECT RAISE(ABORT, 'codemode tombstones are permanent'); END;

CREATE TRIGGER codemode_tombstones_no_delete BEFORE DELETE ON codemode_tombstones
BEGIN SELECT RAISE(ABORT, 'codemode tombstones are permanent'); END;
"#
);

// Intent must survive a crash before the provider is entered, but that gap
// must not count as provider time. Preserve the old table's outcomes and
// timestamps while relaxing its CHECK to allow an unentered intent to end
// with no duration. Old writers used intent_at as their entry timestamp.
const CODEMODE_ENTRY_TIME: &str = concat!(
    r#"
DROP TRIGGER codemode_calls_outcome_is_final;
DROP TRIGGER codemode_calls_only_while_running;
DROP TRIGGER codemode_runs_end_with_no_pending_call;
CREATE TABLE codemode_calls_new (
    run_id          TEXT NOT NULL REFERENCES codemode_runs (run_id),
    position        INTEGER NOT NULL CHECK (position >= 0),
    tool            TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    input_bytes     INTEGER NOT NULL CHECK (input_bytes >= 0),
    intent_at       INTEGER,
    entered_at      INTEGER CHECK (entered_at IS NULL OR intent_at IS NOT NULL),
    outcome         TEXT NOT NULL CHECK (outcome IN ('pending', 'ok', 'error', 'refused',
                        'consent_unavailable', 'tool_unavailable', 'outcome_unknown', 'cancelled')),
    code            TEXT,
    duration_ms     INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    PRIMARY KEY (run_id, position),
    CHECK ((code IS NULL) = (outcome IN ('pending', 'ok', 'cancelled'))),
    CHECK (outcome NOT IN ('ok', 'error', 'consent_unavailable', 'outcome_unknown') OR intent_at IS NOT NULL),
    CHECK (outcome <> 'cancelled' OR intent_at IS NULL),
"#,
    codemode_entered_duration!(),
    r#");
INSERT INTO codemode_calls_new
    (run_id, position, tool, idempotency_key, input_bytes, intent_at, entered_at, outcome, code, duration_ms)
SELECT run_id, position, tool, idempotency_key, input_bytes, intent_at, intent_at, outcome, code, duration_ms
    FROM codemode_calls;
DROP TABLE codemode_calls;
ALTER TABLE codemode_calls_new RENAME TO codemode_calls;
"#,
    codemode_call_triggers!(),
    codemode_end_trigger!()
);

// SQLite CHECK constraints must be rebuilt to add a decision kind. Preserve
// every old card and its sequence, including already settled decisions.
const GRANT_DECISIONS: &str = r#"
CREATE TABLE decision_cards_new (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, dedup_key TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('reconcile','reenable','grant_lost')),
    flow_id TEXT NOT NULL, version INTEGER NOT NULL CHECK (version>=0),
    run_id TEXT, position INTEGER CHECK (position>=0), call_key TEXT,
    instance INTEGER NOT NULL CHECK (instance>=0), card TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision>=1), raised_revision INTEGER,
    elicitation_id TEXT, state TEXT NOT NULL CHECK (state IN ('open','applied','declined','expired','stale')),
    choice TEXT, created_at INTEGER NOT NULL, answered_at INTEGER,
    UNIQUE (dedup_key,instance),
    CHECK (kind<>'reconcile' OR (run_id IS NOT NULL AND position IS NOT NULL AND call_key IS NOT NULL)),
    CHECK (kind<>'reenable' OR run_id IS NULL),
    CHECK (kind<>'grant_lost' OR run_id IS NOT NULL),
    CHECK (kind='reconcile' OR (position IS NULL AND call_key IS NULL)),
    CHECK ((state='open')=(answered_at IS NULL))
);
INSERT INTO decision_cards_new SELECT * FROM decision_cards;
DROP TABLE decision_cards;
ALTER TABLE decision_cards_new RENAME TO decision_cards;
CREATE UNIQUE INDEX decision_cards_one_open ON decision_cards(dedup_key) WHERE state='open';
CREATE INDEX decision_cards_elicitation ON decision_cards(elicitation_id);
CREATE INDEX decision_cards_kind_flow_instance ON decision_cards(kind,flow_id,instance DESC);
CREATE INDEX decision_cards_open ON decision_cards(seq) WHERE state='open';
CREATE INDEX decision_cards_subject ON decision_cards(kind,flow_id,run_id,call_key,seq DESC);
CREATE INDEX decision_cards_retention ON decision_cards(answered_at) WHERE state<>'open';
CREATE TABLE decision_withdrawals (elicitation_id TEXT PRIMARY KEY);
"#;

// Store one loss per (flow, provider, grant), shared by permission polling and
// its decision card. Revisions prevent a permission check begun before a repeat
// loss from clearing the newer loss. Hash oversized references rather than
// truncating them into a different, apparently valid reference.
const GRANT_LOSSES: &str = r#"
CREATE TABLE migration_16_mailbox AS SELECT * FROM mailbox;
CREATE TABLE migration_16_broca AS SELECT * FROM broca_calls;
DROP TABLE mailbox;
DROP TABLE broca_calls;
CREATE TABLE journal_new (
    run_id TEXT NOT NULL REFERENCES runs(run_id), position INTEGER NOT NULL CHECK (position>=0),
    kind_code INTEGER NOT NULL, module TEXT, op TEXT, args TEXT NOT NULL,
    args_digest BLOB NOT NULL CHECK (length(args_digest)=32), idempotency_key TEXT NOT NULL UNIQUE,
    class TEXT NOT NULL CHECK (class IN ('sync','local','query','mutation','keyed_mutation')),
    dispatch TEXT NOT NULL CHECK (dispatch IN ('none','sent','accepted','unknown','not_applied','deferred')),
    attempts INTEGER NOT NULL DEFAULT 0, handle TEXT,
    settlement TEXT CHECK (settlement IN ('fulfilled','rejected')), value TEXT, payload_hash BLOB,
    delivery_order INTEGER CHECK (delivery_order>=0), clock_ms REAL, issued_generation INTEGER NOT NULL, request TEXT,
    unknown_reason TEXT CHECK (unknown_reason IN ('basal_restarted','connection_lost','reply_timeout','reply_unreadable','retries_exhausted','provider_lost_run'))
        CHECK (dispatch<>'unknown' OR unknown_reason IS NOT NULL),
    refusal TEXT CHECK (refusal IN ('scope_not_carrier','scope_ended','scope_not_live','scope_epoch_required','scope_not_synced','scope_changed','scope_unsupported','resource_busy','consent_unavailable','module_grant_absent','agent_grant_absent')),
    retry_not_before INTEGER, refusal_detail TEXT,
    PRIMARY KEY (run_id,position),
    CHECK ((kind_code=0)=(module IS NOT NULL AND op IS NOT NULL)),
    CHECK ((settlement IS NULL)=(value IS NULL)), CHECK ((settlement IS NULL)=(payload_hash IS NULL)),
    CHECK ((settlement IS NULL)=(delivery_order IS NULL)),
    CHECK ((dispatch='deferred')=(refusal IS NOT NULL)), CHECK ((dispatch='deferred')=(retry_not_before IS NOT NULL)),
    CHECK (retry_not_before IS NULL OR typeof(retry_not_before)='integer'),
    CHECK ((dispatch='deferred')=(refusal_detail IS NOT NULL)),
    CHECK (dispatch<>'deferred' OR (settlement IS NULL AND json_valid(refusal_detail)
        AND json_type(refusal_detail)='object' AND json_extract(refusal_detail,'$.reason') IS refusal
        AND json_type(refusal_detail,'$.provider') IS 'text' AND json_type(refusal_detail,'$.action') IS 'text'))
);
INSERT INTO journal_new SELECT * FROM journal;
DROP TABLE journal;
ALTER TABLE journal_new RENAME TO journal;
CREATE UNIQUE INDEX journal_delivery_order ON journal(run_id,delivery_order) WHERE delivery_order IS NOT NULL;
CREATE INDEX journal_deferred ON journal(run_id,position) WHERE dispatch='deferred';
CREATE INDEX journal_deferred_retry ON journal(retry_not_before,run_id) WHERE dispatch='deferred' AND retry_not_before IS NOT NULL;
CREATE TABLE mailbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, position INTEGER NOT NULL, handle TEXT,
    settlement TEXT NOT NULL CHECK (settlement IN ('fulfilled','rejected')), value TEXT NOT NULL, payload_hash BLOB NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('host','completion','local','reconcile')), arrived_generation INTEGER NOT NULL,
    UNIQUE (run_id,position), FOREIGN KEY (run_id,position) REFERENCES journal(run_id,position)
);
INSERT INTO mailbox SELECT * FROM migration_16_mailbox;
DROP TABLE migration_16_mailbox;
CREATE TABLE broca_calls (
    send_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, position INTEGER NOT NULL CHECK (position>=0), snapshot TEXT NOT NULL,
    UNIQUE (run_id,position), FOREIGN KEY (run_id,position) REFERENCES journal(run_id,position) ON DELETE CASCADE
);
INSERT INTO broca_calls SELECT * FROM migration_16_broca;
DROP TABLE migration_16_broca;
CREATE INDEX broca_calls_pending ON broca_calls (send_id) WHERE json_extract(snapshot, '$.acknowledged') = 0 AND COALESCE(json_extract(snapshot, '$.deferred'), 0) = 0;
CREATE TABLE flow_grant_losses (
    flow_id TEXT NOT NULL REFERENCES flows(flow_id),
    provider TEXT NOT NULL,
    grant_key TEXT NOT NULL,
    grant_label TEXT NOT NULL,
    echoable INTEGER NOT NULL CHECK (echoable IN (0,1)),
    run_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    state TEXT NOT NULL CHECK (state IN ('polling','stopped','restored','cleared')),
    failures INTEGER NOT NULL DEFAULT 0,
    next_poll_at INTEGER NOT NULL,
    lost_at INTEGER NOT NULL,
    PRIMARY KEY (flow_id,provider,grant_key)
);
CREATE INDEX flow_grant_losses_due ON flow_grant_losses(next_poll_at) WHERE state='polling' AND echoable=1;
ALTER TABLE flows ADD COLUMN agent_retirement TEXT CHECK (agent_retirement IS NULL OR json_valid(agent_retirement));
UPDATE flows SET agent_retirement=json_object('agent_id',CASE WHEN owner NOT IN ('operator','local:unverified') THEN owner END,
    'agent_reference',NULL,'provider','prefrontal-core','action','unknown','at_ms',COALESCE(disabled_at,0))
    WHERE disabled_reason='agent_retired';
"#;

// The idle engine sleeps until its earliest timer. Finding that timer takes the
// smallest live run deadline and the smallest deferred-call retry time; these
// ordered indexes let each MIN stop at its first entry instead of visiting
// every live run or every deferred call.
const WAKE_INDEXES: &str = r#"
CREATE INDEX runs_state_deadline ON runs(state,deadline_at) WHERE deadline_at IS NOT NULL;
CREATE INDEX journal_deferred_retry ON journal(retry_not_before,run_id) WHERE dispatch='deferred' AND retry_not_before IS NOT NULL;
"#;

// Bounded cleanup searches age ranges and checks the obligations that can keep
// a run or a refundable window alive. The trigger inbox's unique run_id index
// already covers run deletion. Quarantine's unique index puts payload_hash
// before reason, so it cannot seek directly to a cancellation receipt.
// outbox_refusal_run indexes the run id inside each refusal record, cast to
// TEXT like runs.run_id: without the matching type SQLite scans the whole
// partial index instead of looking up one run. runs_retention leads with
// state so SQLite prefers it to runs_state for the age search even before
// the store has planner statistics.
const RETENTION_INDEXES: &str = r#"
CREATE INDEX runs_retention ON runs(state,ended_at,run_id) WHERE state IN ('succeeded','failed','engine_mismatch','cancelled');
CREATE INDEX quarantine_obligation ON quarantine(run_id,position,reason);
CREATE INDEX outbox_refusal_run ON outbox(CAST(json_extract(body,'$.run_id') AS TEXT)) WHERE kind='refusal_committed';
CREATE INDEX call_audit_refund_window ON call_audit(flow_id,at,run_id);
CREATE INDEX token_ledger_retention_window ON token_ledger(flow_id,window_ms,window_start,run_id,state);
CREATE INDEX quarantine_retention ON quarantine(at);
CREATE INDEX call_audit_retention ON call_audit(at);
CREATE INDEX audit_retention ON audit(at);
CREATE INDEX outbox_retention ON outbox(delivered_at) WHERE delivered_at IS NOT NULL AND kind<>'refusal_committed';
CREATE INDEX schedule_dropped_retention ON schedule_dropped(at);
CREATE INDEX token_ledger_retention ON token_ledger(settled_at) WHERE state='settled';
CREATE INDEX token_windows_retention ON token_windows(window_start+window_ms);
CREATE INDEX rate_windows_retention ON rate_windows(window_start+window_ms);
CREATE INDEX decision_cards_retention ON decision_cards(answered_at) WHERE state<>'open';
"#;

// Health reads the finished suffix and pending work of each flow. Decision
// lookups need the latest episode and open cards, not every historical card.
const HEALTH_INDEXES: &str = r#"
CREATE INDEX runs_flow_finished ON runs(flow_id, admit_seq DESC, run_id DESC) WHERE state IN ('succeeded', 'failed', 'engine_mismatch', 'cancelled');
CREATE INDEX runs_flow_state_admission ON runs(flow_id, state, admitted_at, admit_seq);
CREATE INDEX journal_deferred ON journal(run_id, position) WHERE dispatch = 'deferred';
CREATE INDEX decision_cards_kind_flow_instance ON decision_cards(kind, flow_id, instance DESC);
CREATE INDEX decision_cards_open ON decision_cards(seq) WHERE state = 'open';
CREATE INDEX decision_cards_subject ON decision_cards(kind, flow_id, run_id, call_key, seq DESC);
CREATE INDEX broca_calls_pending ON broca_calls(send_id) WHERE json_extract(snapshot, '$.acknowledged') = 0 AND COALESCE(json_extract(snapshot, '$.deferred'), 0) = 0;
"#;

const PACKAGES: &str = r#"
CREATE TABLE package_versions (
    package TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    script TEXT NOT NULL,
    manifest TEXT NOT NULL,
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    registered_at INTEGER NOT NULL,
    PRIMARY KEY (package, version)
);
CREATE TRIGGER package_versions_no_update BEFORE UPDATE ON package_versions
BEGIN SELECT RAISE(ABORT, 'package versions are immutable'); END;
CREATE TRIGGER package_versions_no_delete BEFORE DELETE ON package_versions
BEGIN SELECT RAISE(ABORT, 'package versions are immutable'); END;
CREATE TRIGGER package_versions_no_replace BEFORE INSERT ON package_versions
WHEN EXISTS (SELECT 1 FROM package_versions WHERE package=NEW.package AND version=NEW.version)
BEGIN SELECT RAISE(ABORT, 'package versions are immutable'); END;
ALTER TABLE flows ADD COLUMN package TEXT;
ALTER TABLE flows ADD COLUMN removed INTEGER NOT NULL DEFAULT 0 CHECK (removed IN (0,1));
CREATE TABLE instance_revocations (
    flow_id TEXT NOT NULL REFERENCES flows(flow_id),
    version INTEGER NOT NULL,
    reason TEXT NOT NULL,
    revoked_at INTEGER NOT NULL,
    PRIMARY KEY(flow_id,version)
);
-- Ordering exists even before a flow does. The first reply is durable so a
-- resend cannot accidentally report the state left by a subsequent call.
CREATE TABLE instance_generations (
    package TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('ensure','remove')),
    version INTEGER,
    reply TEXT NOT NULL CHECK (json_valid(reply)),
    PRIMARY KEY (package, agent_id),
    CHECK ((operation = 'ensure') = (version IS NOT NULL))
);
-- Snapshot the owner as activation input, independently of the flow row.
ALTER TABLE runs ADD COLUMN self_input TEXT CHECK (self_input IS NULL OR json_valid(self_input));
"#;

// SQLite cannot widen an existing CHECK with ALTER TABLE. Copy the issue log
// and its two foreign-key children in the migration transaction, preserving
// every old column, including already released outcomes and mailbox sequence.
const FLOW_DEFERRALS: &str = r#"
CREATE TABLE migration_9_mailbox AS SELECT * FROM mailbox;
CREATE TABLE migration_9_broca AS SELECT * FROM broca_calls;
DROP TABLE mailbox;
DROP TABLE broca_calls;
CREATE TABLE journal_new (
    run_id TEXT NOT NULL REFERENCES runs (run_id),
    position INTEGER NOT NULL CHECK (position >= 0),
    kind_code INTEGER NOT NULL, module TEXT, op TEXT, args TEXT NOT NULL,
    args_digest BLOB NOT NULL CHECK (length(args_digest) = 32),
    idempotency_key TEXT NOT NULL UNIQUE,
    class TEXT NOT NULL CHECK (class IN ('sync', 'local', 'query', 'mutation', 'keyed_mutation')),
    dispatch TEXT NOT NULL CHECK (dispatch IN ('none', 'sent', 'accepted', 'unknown', 'not_applied', 'deferred')),
    attempts INTEGER NOT NULL DEFAULT 0, handle TEXT,
    settlement TEXT CHECK (settlement IN ('fulfilled', 'rejected')), value TEXT,
    payload_hash BLOB, delivery_order INTEGER CHECK (delivery_order >= 0),
    clock_ms REAL, issued_generation INTEGER NOT NULL, request TEXT,
    unknown_reason TEXT CHECK (unknown_reason IN ('basal_restarted', 'connection_lost', 'reply_timeout', 'reply_unreadable', 'retries_exhausted', 'provider_lost_run'))
        CHECK (dispatch <> 'unknown' OR unknown_reason IS NOT NULL),
    refusal TEXT CHECK (refusal IN ('scope_not_carrier', 'scope_ended', 'scope_not_live', 'scope_epoch_required', 'scope_not_synced', 'scope_changed', 'scope_unsupported', 'resource_busy', 'consent_unavailable')),
    retry_not_before INTEGER,
    refusal_detail TEXT,
    PRIMARY KEY (run_id, position),
    CHECK ((kind_code = 0) = (module IS NOT NULL AND op IS NOT NULL)),
    CHECK ((settlement IS NULL) = (value IS NULL)),
    CHECK ((settlement IS NULL) = (payload_hash IS NULL)),
    CHECK ((settlement IS NULL) = (delivery_order IS NULL)),
    CHECK ((dispatch = 'deferred') = (refusal IS NOT NULL)),
    CHECK ((dispatch = 'deferred') = (retry_not_before IS NOT NULL)),
    CHECK (retry_not_before IS NULL OR typeof(retry_not_before) = 'integer'),
    CHECK ((dispatch = 'deferred') = (refusal_detail IS NOT NULL)),
    CHECK (dispatch <> 'deferred' OR (settlement IS NULL AND json_valid(refusal_detail)
        AND json_type(refusal_detail) = 'object'
        AND json_extract(refusal_detail, '$.reason') IS refusal
        AND json_type(refusal_detail, '$.provider') IS 'text'
        AND json_type(refusal_detail, '$.action') IS 'text'))
);
INSERT INTO journal_new SELECT *, NULL, NULL, NULL FROM journal;
DROP TABLE journal;
ALTER TABLE journal_new RENAME TO journal;
CREATE UNIQUE INDEX journal_delivery_order ON journal (run_id, delivery_order) WHERE delivery_order IS NOT NULL;
CREATE TABLE mailbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, position INTEGER NOT NULL,
    handle TEXT, settlement TEXT NOT NULL CHECK (settlement IN ('fulfilled', 'rejected')),
    value TEXT NOT NULL, payload_hash BLOB NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('host', 'completion', 'local', 'reconcile')),
    arrived_generation INTEGER NOT NULL,
    UNIQUE (run_id, position),
    FOREIGN KEY (run_id, position) REFERENCES journal (run_id, position)
);
INSERT INTO mailbox SELECT * FROM migration_9_mailbox;
DROP TABLE migration_9_mailbox;
CREATE TABLE broca_calls (
    send_id TEXT PRIMARY KEY, run_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0), snapshot TEXT NOT NULL,
    UNIQUE (run_id, position),
    FOREIGN KEY (run_id, position) REFERENCES journal (run_id, position) ON DELETE CASCADE
);
INSERT INTO broca_calls SELECT * FROM migration_9_broca;
DROP TABLE migration_9_broca;
ALTER TABLE flows ADD COLUMN scope_health TEXT CHECK (scope_health IS NULL OR json_valid(scope_health));
"#;

/// Why each unknown call's outcome is unknown, from a closed set, recorded
/// when the outcome becomes unknown and required from then on.
///
/// A reason cannot be derived afterwards, so this migration refuses a store
/// that already holds an unknown call. No such store was ever deployed:
/// basal had not shipped, and its test rig builds fresh stores. A dev or rig
/// store that hits the refusal is replaced with a fresh one; there is no
/// backfill and no path for a call without a reason.
const UNKNOWN_REASON: &str = r#"
-- The refusal: the guard's CHECK fails, naming the problem, if any call is
-- already unknown, and the whole migration rolls back.
CREATE TABLE migration_7_guard (
    unknown_calls INTEGER NOT NULL
        CONSTRAINT this_store_holds_unknown_calls_recorded_without_a_reason_replace_it_with_a_fresh_store
        CHECK (unknown_calls = 0)
);
INSERT INTO migration_7_guard (unknown_calls)
    SELECT COUNT(*) FROM journal WHERE dispatch = 'unknown';
DROP TABLE migration_7_guard;

ALTER TABLE journal ADD COLUMN unknown_reason TEXT
    CHECK (unknown_reason IN ('basal_restarted', 'connection_lost', 'reply_timeout',
        'reply_unreadable', 'retries_exhausted', 'provider_lost_run'))
    CHECK (dispatch <> 'unknown' OR unknown_reason IS NOT NULL);
"#;

/// Operator decision cards: the questions only the operator may answer
/// (what happened to a call whose outcome is unknown, whether an
/// auto-disabled flow runs again), raised by basal on core's consent plane.
/// A row is the durable intent to raise its card, written before core is
/// asked, so a crash cannot lose a card, and core's deduplication key makes
/// raising it again after a crash show the same card.
const DECISIONS: &str = r#"
-- The decision card an operator's action came through, when it came
-- through one.
ALTER TABLE audit ADD COLUMN elicitation_id TEXT;

-- One row per card. `instance` tells two occurrences of one decision
-- apart: for a reconcile card, the call's send attempt that ended unknown
-- (a call reconciled as not applied, sent again and lost again needs a new
-- decision); for a re-enable card, the auto-disable episode. `revision`
-- counts changes to what the card shows and `raised_revision` the last
-- one core accepted, so a changed card is raised again under its key.
-- `open` until an answer arrives; then `applied` (an action was taken),
-- `declined` (the do-nothing option), `expired` (nobody answered) or
-- `stale` (the decision had been settled another way, so nothing was
-- done).
CREATE TABLE decision_cards (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key       TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('reconcile', 'reenable')),
    flow_id         TEXT NOT NULL,
    version         INTEGER NOT NULL CHECK (version >= 0),
    run_id          TEXT,
    position        INTEGER CHECK (position >= 0),
    call_key        TEXT,
    instance        INTEGER NOT NULL CHECK (instance >= 0),
    card            TEXT NOT NULL,
    revision        INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    raised_revision INTEGER,
    elicitation_id  TEXT,
    state           TEXT NOT NULL CHECK (state IN ('open', 'applied', 'declined', 'expired', 'stale')),
    choice          TEXT,
    created_at      INTEGER NOT NULL,
    answered_at     INTEGER,
    UNIQUE (dedup_key, instance),
    CHECK ((kind = 'reconcile') = (run_id IS NOT NULL)),
    CHECK ((run_id IS NULL) = (position IS NULL)),
    CHECK ((run_id IS NULL) = (call_key IS NULL)),
    CHECK ((state = 'open') = (answered_at IS NULL))
);
CREATE UNIQUE INDEX decision_cards_one_open ON decision_cards (dedup_key) WHERE state = 'open';
CREATE INDEX decision_cards_elicitation ON decision_cards (elicitation_id);
"#;

/// Install cards: one consent card per installed version, raised before
/// approval. The card's decision arrives later, possibly after a restart, so
/// the link from a card to the exact version (and code hash) it shows is
/// durable, and a decision is applied at most once.
const CARDS: &str = r#"
-- `pending` until the consent plane answers; `approved` and `rejected`
-- record the decision; `stale` marks an approval that arrived after a newer
-- version of the flow had already been approved, so it changed nothing.
CREATE TABLE install_cards (
    card_id      TEXT PRIMARY KEY,
    flow_id      TEXT NOT NULL,
    version      INTEGER NOT NULL CHECK (version >= 1),
    code_hash    BLOB NOT NULL CHECK (length(code_hash) = 32),
    author       TEXT NOT NULL,
    card         TEXT NOT NULL,
    state        TEXT NOT NULL CHECK (state IN ('pending', 'approved', 'rejected', 'stale')),
    decided_by   TEXT,
    created_at   INTEGER NOT NULL,
    decided_at   INTEGER,
    UNIQUE (flow_id, version),
    FOREIGN KEY (flow_id, version) REFERENCES installs (flow_id, version),
    CHECK ((state = 'pending') = (decided_by IS NULL))
);
"#;

/// Flows, their installed versions and what decides whether a flow may do
/// something, and how much: the call audit, `kv`, token reservations, rate
/// windows and the owner notification outbox.
const DISPATCH: &str = r#"
-- One row per flow id, across its versions: whether it is enabled, which
-- version is approved, and who owns it (the approved version's author).
CREATE TABLE flows (
    flow_id          TEXT PRIMARY KEY,
    owner            TEXT,
    state            TEXT NOT NULL DEFAULT 'enabled' CHECK (state IN ('enabled', 'disabled')),
    approved_version INTEGER,
    disabled_by      TEXT,
    disabled_reason  TEXT,
    disabled_at      INTEGER,
    created_at       INTEGER NOT NULL,
    CHECK ((state = 'disabled') = (disabled_by IS NOT NULL))
);

-- Every validated version. Approval binds to the exact code hash; at most
-- one version per flow is approved at a time, and approving another
-- supersedes it.
CREATE TABLE installs (
    flow_id       TEXT NOT NULL REFERENCES flows (flow_id),
    version       INTEGER NOT NULL CHECK (version >= 1),
    code_hash     BLOB NOT NULL CHECK (length(code_hash) = 32),
    manifest      TEXT NOT NULL,
    script        TEXT NOT NULL,
    author        TEXT NOT NULL,
    loop_override INTEGER NOT NULL DEFAULT 0 CHECK (loop_override IN (0, 1)),
    approval_ref  TEXT,
    state         TEXT NOT NULL CHECK (state IN ('validated', 'approved', 'superseded')),
    installed_at  INTEGER NOT NULL,
    approved_at   INTEGER,
    PRIMARY KEY (flow_id, version),
    CHECK ((state = 'validated') = (approval_ref IS NULL))
);
CREATE UNIQUE INDEX installs_one_approved ON installs (flow_id) WHERE state = 'approved';

-- The version a run was admitted under, its place in its flow's trigger
-- order (the concurrency slot goes to the earliest unfinished run), its
-- wall-clock budget, and the deadline fixed when it first starts.
ALTER TABLE runs ADD COLUMN flow_version INTEGER;
ALTER TABLE runs ADD COLUMN admit_seq INTEGER;
ALTER TABLE runs ADD COLUMN deadline_ms INTEGER;
ALTER TABLE runs ADD COLUMN deadline_at INTEGER;
CREATE INDEX runs_flow_order ON runs (flow_id, admit_seq);

-- The exact bytes sent to the host when they differ from the script's
-- argument bytes: the clamped model request, journaled with the intent so a
-- re-issue sends the same bytes under the same send id.
ALTER TABLE journal ADD COLUMN request TEXT;

-- One row per call, allowed or refused, written in the transaction that
-- journals it, never again (replay serves recorded calls without the
-- parent seeing them).
CREATE TABLE call_audit (
    run_id      TEXT NOT NULL,
    position    INTEGER NOT NULL CHECK (position >= 0),
    flow_id     TEXT NOT NULL,
    op          TEXT NOT NULL,
    args_digest BLOB NOT NULL CHECK (length(args_digest) = 32),
    outcome     TEXT NOT NULL,
    at          INTEGER NOT NULL,
    PRIMARY KEY (run_id, position)
);

-- A flow's own durable state, shared by its versions. Each write commits
-- with its journal row; revision counts the writes to a key.
DROP TABLE local_kv;
DROP TABLE local_effects;
CREATE TABLE kv (
    flow_id  TEXT NOT NULL,
    key      TEXT NOT NULL,
    value    TEXT NOT NULL,
    bytes    INTEGER NOT NULL CHECK (bytes >= 0),
    revision INTEGER NOT NULL CHECK (revision >= 1),
    PRIMARY KEY (flow_id, key)
);

-- One reservation per model call, keyed by its send id. While reserved it
-- counts at its reserved size; once settled, at what was reported (or at
-- its reserved size when nothing was). It stays in the window it was
-- reserved in.
CREATE TABLE token_ledger (
    send_id             TEXT PRIMARY KEY,
    flow_id             TEXT NOT NULL,
    run_id              TEXT NOT NULL,
    position            INTEGER NOT NULL,
    window_ms           INTEGER NOT NULL CHECK (window_ms > 0),
    window_start        INTEGER NOT NULL,
    reserved            INTEGER NOT NULL CHECK (reserved >= 0),
    state               TEXT NOT NULL CHECK (state IN ('reserved', 'settled')),
    input_tokens        INTEGER,
    cache_write_tokens  INTEGER,
    output_tokens       INTEGER,
    cached_input_tokens INTEGER,
    unreported_tokens   INTEGER,
    reserved_at         INTEGER NOT NULL,
    settled_at          INTEGER,
    UNIQUE (run_id, position),
    CHECK ((state = 'settled') = (settled_at IS NOT NULL))
);

-- Per flow and window, the running totals the cap is checked against:
-- outstanding reservations plus settled fresh input, cache write, output
-- and unreported charges. Cached input is kept for display, not capped.
CREATE TABLE token_windows (
    flow_id             TEXT NOT NULL,
    window_ms           INTEGER NOT NULL,
    window_start        INTEGER NOT NULL,
    reserved            INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    input_tokens        INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens  INTEGER NOT NULL DEFAULT 0,
    output_tokens       INTEGER NOT NULL DEFAULT 0,
    cached_input_tokens INTEGER NOT NULL DEFAULT 0,
    unreported_tokens   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (flow_id, window_ms, window_start)
);

-- Per flow and rate window: runs admitted, calls dispatched, and whether a
-- limit refused something in it (saturated).
CREATE TABLE rate_windows (
    flow_id      TEXT NOT NULL,
    window_ms    INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    runs         INTEGER NOT NULL DEFAULT 0,
    dispatches   INTEGER NOT NULL DEFAULT 0,
    saturated    INTEGER NOT NULL DEFAULT 0 CHECK (saturated IN (0, 1)),
    PRIMARY KEY (flow_id, window_ms, window_start)
);

-- Notifications for a flow's owner, written in the transaction that
-- decides them. Delivery is a separate concern.
CREATE TABLE outbox (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    at           INTEGER NOT NULL,
    kind         TEXT NOT NULL,
    flow_id      TEXT NOT NULL,
    recipient    TEXT,
    body         TEXT NOT NULL,
    delivered_at INTEGER
);
"#;

#[cfg(test)]
#[path = "../schema_flow_deferral_tests.rs"]
mod flow_deferral_tests;

#[cfg(test)]
#[path = "../schema_package_tests.rs"]
mod package_tests;

#[cfg(test)]
#[path = "persona_storage_tests.rs"]
mod persona_storage_tests;

#[cfg(test)]
#[path = "../schema_health_tests.rs"]
mod health_tests;

#[cfg(test)]
#[path = "../schema_consent_tests.rs"]
mod consent_tests;
#[cfg(test)]
#[path = "restored_customs_tests.rs"]
mod restored_customs_tests;

#[cfg(test)]
#[path = "../schema_retention_tests.rs"]
mod retention_tests;

// SQLite cannot alter the status CHECK to admit person_wait. Rebuild
// codemode_runs and its referencing codemode_calls table, preserving outcomes,
// intents and timestamps. Shared SQL keeps recorded outcomes and terminal runs
// immutable, forbids calls outside running runs and termination with pending
// calls, forbids reuse of tombstoned run ids, and requires a tombstone before
// deleting a run.
// It also preserves description bounds and provider-entry duration checks.
// The store checksums applied migrations, so their exact SQL text must remain
// unchanged for existing databases to reopen after this schema rebuild.
const CODEMODE_TOOL_PROVIDER: &str = concat!(
    r#"
CREATE TABLE codemode_saved_runs AS SELECT * FROM codemode_runs;
CREATE TABLE codemode_saved_calls AS SELECT * FROM codemode_calls;
DROP TRIGGER codemode_runs_end_with_no_pending_call;
DROP TRIGGER codemode_runs_delete_behind_tombstone;
DROP TABLE codemode_calls;
DROP TABLE codemode_runs;
CREATE TABLE codemode_runs (
    run_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL, program TEXT NOT NULL,
    catalog TEXT NOT NULL CHECK (json_valid(catalog) AND json_type(catalog) = 'array'),
    catalog_digest TEXT NOT NULL CHECK (length(catalog_digest) = 64 AND catalog_digest NOT GLOB '*[^0-9a-f]*'),
"#,
    codemode_description!(),
    r#"    limits TEXT NOT NULL CHECK (json_valid(limits) AND json_type(limits) = 'object'),
    scope TEXT NOT NULL CHECK (json_valid(scope) AND json_type(scope) = 'object'),
    deadline_ms INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running','completed','failed','budget_exhausted:js_cpu',
        'budget_exhausted:memory','budget_exhausted:stack','budget_exhausted:wall',
        'budget_exhausted:person_wait','budget_exhausted:tool_calls','cancelled','interrupted')),
    value TEXT CHECK (value IS NULL OR (status = 'completed' AND json_valid(value))),
    error_code TEXT, error_message TEXT CHECK (error_message IS NULL OR length(error_message) > 0),
    output TEXT NOT NULL DEFAULT '',
    warnings TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(warnings) AND json_type(warnings) = 'array'),
    admitted_at INTEGER NOT NULL, ended_at INTEGER,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    program_digest TEXT CHECK (program_digest IS NULL OR (length(program_digest)=64 AND program_digest NOT GLOB '*[^0-9a-f]*')),
    bind_identity TEXT CHECK (bind_identity IS NULL OR (json_valid(bind_identity) AND json_type(bind_identity)='object')),
    keyless INTEGER NOT NULL DEFAULT 0 CHECK (keyless IN (0,1)),
    person_wait_ms INTEGER NOT NULL DEFAULT 0 CHECK (person_wait_ms >= 0),
    tool_call_count INTEGER NOT NULL DEFAULT 0 CHECK (tool_call_count >= 0),
    CHECK ((status = 'running') = (ended_at IS NULL)),
    CHECK ((status = 'running') = (duration_ms IS NULL)),
    CHECK ((error_code IS NULL) = (error_message IS NULL)),
    CHECK ((error_code IS NOT NULL) = (status = 'failed' OR status = 'interrupted' OR status LIKE 'budget_exhausted:%')),
    CHECK (status NOT LIKE 'budget_exhausted:%' OR error_code = status)
);
INSERT INTO codemode_runs (run_id,agent_id,program,catalog,catalog_digest,description,limits,scope,
    deadline_ms,status,value,error_code,error_message,output,warnings,admitted_at,ended_at,duration_ms)
SELECT * FROM codemode_saved_runs;
UPDATE codemode_runs SET tool_call_count=(SELECT COUNT(*) FROM codemode_saved_calls WHERE run_id=codemode_runs.run_id);
DROP TABLE codemode_saved_runs;
CREATE INDEX codemode_runs_active ON codemode_runs(agent_id) WHERE status = 'running';
CREATE INDEX codemode_runs_ended ON codemode_runs(ended_at) WHERE ended_at IS NOT NULL;
CREATE TABLE codemode_calls (
    run_id TEXT NOT NULL REFERENCES codemode_runs(run_id), position INTEGER NOT NULL CHECK (position >= 0),
    tool TEXT NOT NULL, idempotency_key TEXT NOT NULL UNIQUE, input_bytes INTEGER NOT NULL CHECK (input_bytes >= 0),
    intent_at INTEGER, outcome TEXT NOT NULL CHECK (outcome IN ('pending','ok','error','refused','denied',
        'consent_unavailable','tool_unavailable','outcome_unknown','cancelled')),
    code TEXT, duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    entered_at INTEGER CHECK (entered_at IS NULL OR intent_at IS NOT NULL),
    waited_on_person INTEGER NOT NULL DEFAULT 0 CHECK (waited_on_person IN (0,1)),
    PRIMARY KEY (run_id,position),
    CHECK ((code IS NULL) = (outcome IN ('pending','ok','cancelled'))),
    CHECK (outcome NOT IN ('ok','error','consent_unavailable','outcome_unknown') OR intent_at IS NOT NULL),
    CHECK (outcome <> 'cancelled' OR intent_at IS NULL),
"#,
    codemode_entered_duration!(),
    r#");
INSERT INTO codemode_calls (run_id,position,tool,idempotency_key,input_bytes,intent_at,outcome,code,duration_ms,entered_at)
SELECT run_id,position,tool,idempotency_key,input_bytes,intent_at,outcome,code,duration_ms,entered_at FROM codemode_saved_calls;
DROP TABLE codemode_saved_calls;
CREATE TABLE codemode_scopes (
    run_id TEXT PRIMARY KEY, request TEXT NOT NULL, opened TEXT, refused INTEGER NOT NULL DEFAULT 0,
    closed INTEGER NOT NULL DEFAULT 0, refusal TEXT
);
-- Legacy running rows already carry an opened epoch. Preserve it for startup
-- close without inventing an invoking scope or opening fresh authority.
INSERT INTO codemode_scopes(run_id,request,opened)
SELECT run_id,'{}',json_object('scope',json_remove(scope,'$.owner'),
    'expires_at_ms',deadline_ms,'catalog',json('[]')) FROM codemode_runs
WHERE status='running' AND json_extract(scope,'$.owner.kind')='reserved'
    AND json_extract(scope,'$.owner.module_id')='prefrontal-core'
    AND json_type(scope,'$.ref')='text' AND json_type(scope,'$.epoch')='integer';
CREATE TABLE codemode_tool_calls (
    carrier TEXT NOT NULL, call_key TEXT NOT NULL, run_id TEXT NOT NULL,
    scope TEXT NOT NULL, custodian TEXT NOT NULL, withdrawal TEXT, published INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(carrier,call_key)
);
CREATE TABLE codemode_late_results (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, custodian TEXT NOT NULL, entry TEXT NOT NULL,
    event_id TEXT NOT NULL UNIQUE, settled_at INTEGER NOT NULL, expired INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE codemode_late_acks (custodian TEXT PRIMARY KEY, through_seq INTEGER NOT NULL);
"#,
    codemode_call_triggers!(),
    codemode_run_final_trigger!(),
    codemode_run_id_triggers!(),
    codemode_end_trigger!()
);

// A provider can prove a sent, held action never ran without erasing its
// dispatch timestamps. Keep that fact distinct from cancellation before send.
// Copy the model children before rebuilding their foreign-key parent.
const CODEMODE_WITHDRAWN: &str = concat!(
    r#"
CREATE TABLE migration_35_models AS SELECT * FROM codemode_models;
CREATE TABLE migration_35_broca AS SELECT * FROM codemode_broca_calls;
DROP TABLE codemode_models;
DROP TABLE codemode_broca_calls;
DROP TRIGGER codemode_calls_outcome_is_final;
DROP TRIGGER codemode_calls_only_while_running;
DROP TRIGGER codemode_runs_end_with_no_pending_call;
CREATE TABLE codemode_calls_new (
    run_id TEXT NOT NULL REFERENCES codemode_runs(run_id), position INTEGER NOT NULL CHECK (position >= 0),
    tool TEXT NOT NULL, idempotency_key TEXT NOT NULL UNIQUE, input_bytes INTEGER NOT NULL CHECK (input_bytes >= 0),
    intent_at INTEGER, outcome TEXT NOT NULL CHECK (outcome IN ('pending','ok','error','refused','denied',
        'consent_unavailable','tool_unavailable','outcome_unknown','cancelled','withdrawn')),
    code TEXT, duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    entered_at INTEGER CHECK (entered_at IS NULL OR intent_at IS NOT NULL),
    waited_on_person INTEGER NOT NULL DEFAULT 0 CHECK (waited_on_person IN (0,1)),
    PRIMARY KEY (run_id,position),
    CHECK ((code IS NULL) = (outcome IN ('pending','ok','cancelled'))),
    CHECK (outcome NOT IN ('ok','error','consent_unavailable','outcome_unknown') OR intent_at IS NOT NULL),
    CHECK (outcome <> 'cancelled' OR intent_at IS NULL),
    CHECK (outcome <> 'withdrawn' OR (intent_at IS NOT NULL AND entered_at IS NOT NULL AND waited_on_person=1)),
"#,
    codemode_entered_duration!(),
    r#");
INSERT INTO codemode_calls_new SELECT * FROM codemode_calls;
DROP TABLE codemode_calls;
ALTER TABLE codemode_calls_new RENAME TO codemode_calls;
CREATE TABLE codemode_models (
    run_id TEXT NOT NULL, position INTEGER NOT NULL, reserved INTEGER NOT NULL, charged INTEGER, envelope TEXT,
    PRIMARY KEY (run_id,position),
    FOREIGN KEY (run_id,position) REFERENCES codemode_calls(run_id,position) ON DELETE CASCADE
);
CREATE TABLE codemode_broca_calls (
    send_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, position INTEGER NOT NULL, snapshot TEXT NOT NULL,
    FOREIGN KEY (run_id,position) REFERENCES codemode_calls(run_id,position) ON DELETE CASCADE
);
INSERT INTO codemode_models SELECT * FROM migration_35_models;
INSERT INTO codemode_broca_calls SELECT * FROM migration_35_broca;
DROP TABLE migration_35_models;
DROP TABLE migration_35_broca;
"#,
    codemode_call_triggers!(),
    codemode_end_trigger!()
);

// A provider may hold a call for reasons other than a person: `running`
// means its own work continues. `held` records that the provider held the
// call at all, and `waited_on_person` only that a person had to act, so a
// person wait is always a hold but not every hold is a person wait.
// Withdrawal needs a hold, not a person wait. Every hold recorded before
// this migration was counted as a person wait, so `held` starts as
// `waited_on_person`. Like migration 35, the rebuild first copies the
// tables that reference codemode_calls, because dropping it would cascade
// into them, and recreates the triggers dropped with the tables.
const CODEMODE_HELD: &str = concat!(
    r#"
CREATE TABLE migration_38_models AS SELECT * FROM codemode_models;
CREATE TABLE migration_38_broca AS SELECT * FROM codemode_broca_calls;
DROP TABLE codemode_models;
DROP TABLE codemode_broca_calls;
DROP TRIGGER codemode_calls_outcome_is_final;
DROP TRIGGER codemode_calls_only_while_running;
DROP TRIGGER codemode_runs_end_with_no_pending_call;
CREATE TABLE codemode_calls_new (
    run_id TEXT NOT NULL REFERENCES codemode_runs(run_id), position INTEGER NOT NULL CHECK (position >= 0),
    tool TEXT NOT NULL, idempotency_key TEXT NOT NULL UNIQUE, input_bytes INTEGER NOT NULL CHECK (input_bytes >= 0),
    intent_at INTEGER, outcome TEXT NOT NULL CHECK (outcome IN ('pending','ok','error','refused','denied',
        'consent_unavailable','tool_unavailable','outcome_unknown','cancelled','withdrawn')),
    code TEXT, duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    entered_at INTEGER CHECK (entered_at IS NULL OR intent_at IS NOT NULL),
    waited_on_person INTEGER NOT NULL DEFAULT 0 CHECK (waited_on_person IN (0,1)),
    held INTEGER NOT NULL DEFAULT 0 CHECK (held IN (0,1)),
    PRIMARY KEY (run_id,position),
    CHECK ((code IS NULL) = (outcome IN ('pending','ok','cancelled'))),
    CHECK (outcome NOT IN ('ok','error','consent_unavailable','outcome_unknown') OR intent_at IS NOT NULL),
    CHECK (outcome <> 'cancelled' OR intent_at IS NULL),
    CHECK (waited_on_person = 0 OR held = 1),
    CHECK (outcome <> 'withdrawn' OR (intent_at IS NOT NULL AND entered_at IS NOT NULL AND held = 1)),
"#,
    codemode_entered_duration!(),
    r#");
INSERT INTO codemode_calls_new (run_id,position,tool,idempotency_key,input_bytes,intent_at,outcome,code,
    duration_ms,entered_at,waited_on_person,held)
SELECT run_id,position,tool,idempotency_key,input_bytes,intent_at,outcome,code,
    duration_ms,entered_at,waited_on_person,waited_on_person FROM codemode_calls;
DROP TABLE codemode_calls;
ALTER TABLE codemode_calls_new RENAME TO codemode_calls;
CREATE TABLE codemode_models (
    run_id TEXT NOT NULL, position INTEGER NOT NULL, reserved INTEGER NOT NULL, charged INTEGER, envelope TEXT,
    PRIMARY KEY (run_id,position),
    FOREIGN KEY (run_id,position) REFERENCES codemode_calls(run_id,position) ON DELETE CASCADE
);
CREATE TABLE codemode_broca_calls (
    send_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, position INTEGER NOT NULL, snapshot TEXT NOT NULL,
    FOREIGN KEY (run_id,position) REFERENCES codemode_calls(run_id,position) ON DELETE CASCADE
);
INSERT INTO codemode_models SELECT * FROM migration_38_models;
INSERT INTO codemode_broca_calls SELECT * FROM migration_38_broca;
DROP TABLE migration_38_models;
DROP TABLE migration_38_broca;
CREATE TRIGGER codemode_broca_calls_forget_wait AFTER DELETE ON codemode_broca_calls BEGIN
    DELETE FROM broca_waits WHERE send_id = old.send_id;
    DELETE FROM broca_wakes WHERE send_id = old.send_id;
END;
"#,
    codemode_call_triggers!(),
    codemode_end_trigger!()
);

#[cfg(test)]
#[path = "../schema_payload_tests.rs"]
mod payload_tests;

#[cfg(test)]
#[path = "../schema_template_event_tests.rs"]
mod template_event_tests;

#[cfg(test)]
#[path = "../schema_bus_outbox_tests.rs"]
mod bus_outbox_tests;

#[cfg(test)]
mod version_event_migration_tests {
    use super::MIGRATIONS;
    use rusqlite::{Connection, types::Value};

    #[test]
    fn v60_preserves_every_row_of_populated_v59() {
        let mut db = crate::sqlite::open_in_memory().unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON").unwrap();
        let v60 = MIGRATIONS.iter().position(|m| m.version == 60).unwrap();
        let (previous, from_v60) = MIGRATIONS.split_at(v60);
        let v60 = &from_v60[0];
        assert_eq!(previous.last().unwrap().version, 59);
        for version in previous {
            db.execute_batch(version.statements).unwrap();
        }
        db.execute_batch(
            "INSERT INTO flows(flow_id,created_at) VALUES ('plain',1),('instance',2);
             INSERT INTO installs(flow_id,version,code_hash,manifest,script,author,loop_override,state,installed_at,install_id)
             VALUES ('plain',1,zeroblob(32),'{}','return 1','operator',0,'validated',1,'flow-id');
             INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
             VALUES ('pack',1,zeroblob(32),'{}','return 1',1);
             INSERT INTO package_approvals(package,version,code_hash,state,install_id)
             VALUES ('pack',1,zeroblob(32),'pending','parent-id');
             UPDATE flows SET package='pack' WHERE flow_id='instance';
             INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES('instance',1,'instance-id');
             INSERT INTO instance_revocations(flow_id,version,reason,revoked_at) VALUES('instance',1,'operator',12);
             INSERT INTO revoked_install_ids(install_id) VALUES('instance-id');
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,seq)
             VALUES('instance','{}','[]',100,2);
             INSERT INTO template_event_outbox(flow_id,seq,event_name,body,published_at,retry_at,attempts)
             VALUES('instance',1,'flow_instance_created','{}',4,3,0),
                   ('instance',2,'flow_instance_ended','{}',NULL,12,1);
             INSERT INTO outbox(at,kind,flow_id,body) VALUES(12,'flow.owner_notice','plain','{}');",
        ).unwrap();
        let names: Vec<String> = db
            .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let snapshot = |db: &Connection| {
            names
                .iter()
                .map(|name| {
                    let mut stmt = db.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
                    let columns = stmt.column_count();
                    stmt.query_map([], |r| -> rusqlite::Result<Vec<Value>> {
                        (0..columns).map(|i| r.get(i)).collect()
                    })
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
                })
                .collect::<Vec<_>>()
        };
        let before = snapshot(&db);
        let tx = db.transaction().unwrap();
        tx.execute_batch(v60.statements).unwrap();
        tx.commit().unwrap();
        assert_eq!(snapshot(&db), before);
        let version_rows: i64 = db
            .query_row("SELECT count(*) FROM flow_version_event_outbox", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(version_rows, 0, "migration must not publish history");
        assert!(
            !db.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .exists([])
                .unwrap()
        );
    }

    #[test]
    fn v61_preserves_and_backfills_template_instances() {
        let mut db = crate::sqlite::open_in_memory().unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON").unwrap();
        let v61 = MIGRATIONS.iter().position(|m| m.version == 61).unwrap();
        for migration in &MIGRATIONS[..v61] {
            db.execute_batch(migration.statements).unwrap();
        }
        db.execute_batch(
            "INSERT INTO flows(flow_id,created_at,package,approved_version)
             VALUES ('approved',1,'watch',1),('revoked',2,'watch',NULL),('missing',3,'watch',NULL);
             INSERT INTO instance_install_ids(flow_id,version,install_id) VALUES
                 ('approved',1,'approved-one'),('approved',2,'approved-two'),
                 ('revoked',1,'revoked-one'),('revoked',2,'revoked-two');
             INSERT INTO instance_revocations(flow_id,version,reason,revoked_at)
                 VALUES ('revoked',2,'operator',10);
             INSERT INTO template_instances(flow_id,params,grant_guards,expires_at,seq)
                 VALUES ('approved','{\"note\":\"a\"}','[]',400,3),('revoked','{}','[]',200,2),
                     ('missing','{}','[]',100,1);",
        )
        .unwrap();
        let tx = db.transaction().unwrap();
        tx.execute_batch(MIGRATIONS[v61].statements).unwrap();
        tx.commit().unwrap();
        let actual: Vec<String> = db.prepare(
            "SELECT json_array(flow_id,json(params),json(grant_guards),expires_at,seq,incarnation,current_version)
             FROM template_instances ORDER BY flow_id",
        ).unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(
            actual,
            [
                r#"["approved",{"note":"a"},[],400,3,1,1]"#,
                r#"["missing",{},[],100,1,1,null]"#,
                r#"["revoked",{},[],200,2,1,2]"#
            ]
        );
        assert!(
            !db.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
}
