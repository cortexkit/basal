-- Report every nonempty legacy source before writing to the store. A temporary
-- trigger lets the migration transaction fail with the actual row counts.
CREATE TEMP TABLE catalog_cutover_preflight(counts TEXT);
CREATE TEMP TRIGGER catalog_cutover_must_be_empty BEFORE INSERT ON catalog_cutover_preflight
BEGIN
    SELECT RAISE(ABORT, 'legacy catalog data prevents migration 71: ' || NEW.counts);
END;
WITH legacy_packages AS (
    SELECT package FROM package_approvals WHERE catalog_values IS NOT NULL
), legacy_counts(name, rows) AS (
    SELECT 'package_catalog_card_approvals', count(*) FROM package_catalog_card_approvals
    UNION ALL
    SELECT 'package_approvals', count(*) FROM legacy_packages
    UNION ALL
    SELECT 'package_versions', count(*) FROM package_versions WHERE package IN (SELECT package FROM legacy_packages)
    UNION ALL
    SELECT 'flows', count(*) FROM flows WHERE package IN (SELECT package FROM legacy_packages)
)
INSERT INTO catalog_cutover_preflight(counts)
    SELECT group_concat(name || '=' || rows, ', ') FROM legacy_counts WHERE rows > 0 HAVING count(*) > 0;
DROP TABLE temp.catalog_cutover_preflight;

DROP TABLE package_catalog_card_approvals;

CREATE TABLE catalog_installs (
    package TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    item_id TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    script TEXT NOT NULL,
    manifest TEXT NOT NULL CHECK (json_valid(manifest)),
    state_epoch INTEGER NOT NULL CHECK (state_epoch >= 0),
    op_kinds TEXT NOT NULL CHECK (json_valid(op_kinds)),
    connect_refs TEXT CHECK (json_valid(connect_refs)),
    generation INTEGER NOT NULL CHECK (generation >= 0),
    installed INTEGER NOT NULL CHECK (installed IN (0,1)),
    revoked_at INTEGER,
    catalog_observed_at_ms INTEGER,
    PRIMARY KEY (package,version)
);
CREATE UNIQUE INDEX catalog_installs_active ON catalog_installs(package) WHERE installed = 1;

CREATE TABLE catalog_tool_policies (
    package TEXT NOT NULL,
    version INTEGER NOT NULL,
    module TEXT NOT NULL,
    op TEXT NOT NULL,
    policy TEXT NOT NULL CHECK (policy IN ('ordinary','classify','legacy_ordinary')),
    PRIMARY KEY (package,version,module,op),
    FOREIGN KEY (package,version) REFERENCES catalog_installs(package,version)
);

CREATE TABLE catalog_generation (
    committed INTEGER NOT NULL DEFAULT 0 CHECK (committed >= 0),
    committed_id TEXT,
    acked INTEGER NOT NULL DEFAULT 0 CHECK (acked >= 0),
    -- Orders this computer's outgoing use-index calls.
    use_rev INTEGER NOT NULL DEFAULT 0 CHECK (use_rev >= 0),
    -- The last local use_rev included in a successful use_sync.
    synced_rev INTEGER NOT NULL DEFAULT 0 CHECK (synced_rev >= 0),
    use_dirty INTEGER NOT NULL DEFAULT 0 CHECK (use_dirty IN (0,1))
);
CREATE UNIQUE INDEX catalog_generation_singleton ON catalog_generation((1));
INSERT INTO catalog_generation DEFAULT VALUES;

DROP INDEX outbox_bus_pending;
CREATE INDEX outbox_bus_pending ON outbox(bus_retry_at,seq)
WHERE bus_published_at IS NULL AND kind IN ('flow.owner_notice','codemode.late_result_ready','attribution.fact','flow_copy_changed.v1');

-- A copy can hold an intent before it has a flows row or a version.
CREATE TABLE catalog_copies (
    flow_id TEXT NOT NULL PRIMARY KEY,
    event_seq INTEGER NOT NULL DEFAULT 0 CHECK (event_seq >= 0),
    event_state TEXT CHECK (json_valid(event_state)),
    package TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    intent TEXT NOT NULL CHECK (intent IN ('on','off')),
    intent_seq INTEGER NOT NULL CHECK (intent_seq >= 0),
    version INTEGER CHECK (version >= 1),
    approved_card_id TEXT,
    serving_install_id TEXT,
    serving_had_statements INTEGER NOT NULL DEFAULT 0 CHECK (serving_had_statements IN (0,1)),
    kv_epoch INTEGER CHECK (kv_epoch >= 0),
    update_version INTEGER CHECK (update_version >= 1),
    update_code TEXT,
    first_use_code TEXT,
    declined_card_id TEXT,
    declined_generation INTEGER,
    removed_by TEXT,
    detach_deferred TEXT CHECK (detach_deferred IN ('moving','archived')),
    detach_generation INTEGER,
    UNIQUE (package,agent_id)
);

CREATE TABLE catalog_copy_history (
    flow_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq >= 0),
    version INTEGER NOT NULL CHECK (version >= 1),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    via TEXT NOT NULL CHECK (via IN ('card','no_growth')),
    card_id TEXT NOT NULL,
    install_id TEXT NOT NULL,
    from_version INTEGER CHECK (from_version >= 1),
    requested_by TEXT NOT NULL,
    requested_at INTEGER NOT NULL,
    decided_at INTEGER NOT NULL,
    state TEXT NOT NULL,
    PRIMARY KEY (flow_id,seq)
);

-- An attempt reserves its ids before a card or vault request has been prepared.
CREATE TABLE catalog_copy_cards (
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    attempt INTEGER NOT NULL CHECK (attempt >= 1),
    card_id TEXT NOT NULL UNIQUE,
    origin TEXT NOT NULL CHECK (origin IN ('ensure','update','replacement')),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    install_id TEXT NOT NULL UNIQUE CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'),
    intent_seq INTEGER NOT NULL CHECK (intent_seq >= 0),
    statements_requested INTEGER NOT NULL DEFAULT 0 CHECK (statements_requested IN (0,1)),
    ensure_generation INTEGER CHECK (ensure_generation >= 0),
    had_statements INTEGER NOT NULL DEFAULT 0 CHECK (had_statements IN (0,1)),
    state TEXT NOT NULL CHECK (state IN ('pending','approved','rejected','stale','declined','expired',
        'refused','withdrawn','superseded')),
    author TEXT,
    card TEXT,
    decided_by TEXT,
    created_at INTEGER NOT NULL,
    decided_at INTEGER,
    rejected_reason TEXT,
    disposition TEXT,
    request_id TEXT,
    dedup_key TEXT UNIQUE,
    binding TEXT CHECK (json_valid(binding)),
    request TEXT CHECK (json_valid(request)),
    statements TEXT CHECK (json_valid(statements)),
    statements_expires_at_ms INTEGER,
    sending INTEGER NOT NULL DEFAULT 0 CHECK (sending IN (0,1)),
    send_result TEXT CHECK (send_result IN ('filed','refused','never_sent','unknown')),
    provider TEXT,
    answer_error TEXT,
    answer_error_at INTEGER,
    PRIMARY KEY (flow_id,version,attempt)
);

CREATE TABLE catalog_ensure_generations (
    package TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 0),
    operation TEXT NOT NULL CHECK (operation IN ('ensure','remove')),
    reply TEXT CHECK (json_valid(reply)),
    PRIMARY KEY (package,agent_id)
);

CREATE TABLE catalog_run_installs (
    run_id TEXT NOT NULL PRIMARY KEY,
    flow_id TEXT NOT NULL,
    install_id TEXT NOT NULL
);
CREATE INDEX catalog_run_installs_by_install ON catalog_run_installs(install_id);

-- The request_key for each outbox call derives from its local use_rev.
CREATE TABLE catalog_use_calls (
    use_rev INTEGER NOT NULL PRIMARY KEY CHECK (use_rev > 0),
    flow_id TEXT NOT NULL,
    package TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    call TEXT NOT NULL CHECK (call IN ('set','clear'))
);
