-- Each statement occupies its own block for the v79 layout check.
CREATE TABLE undo_use (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run_id TEXT NOT NULL CHECK (run_id <> ''),
    restored_at_ms INTEGER NOT NULL CHECK (restored_at_ms >= 0),
    used INTEGER NOT NULL CHECK (used IN (0,1)),
    digest BLOB NOT NULL CHECK (length(digest) = 32)
) STRICT, WITHOUT ROWID;

-- Independent of the use mark and of outbox retention.
CREATE TABLE undo_tracking (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run_id TEXT NOT NULL CHECK (run_id <> ''),
    restored_at_ms INTEGER NOT NULL CHECK (restored_at_ms >= 0),
    record_count INTEGER NOT NULL CHECK (record_count >= 0)
) STRICT, WITHOUT ROWID;

-- seq always belongs to this store, including when a transferred job is queued.
-- A transferred record without a job is identified by its incoming exchange and position.
CREATE TABLE undo_removals (
    seq INTEGER CHECK (seq > 0),
    exchange_id TEXT CHECK (exchange_id <> ''),
    position INTEGER CHECK (position >= 0),
    flow_id TEXT NOT NULL CHECK (flow_id <> ''),
    install_id TEXT NOT NULL CHECK (install_id <> ''),
    scope TEXT NOT NULL,
    scope_version INTEGER,
    version INTEGER NOT NULL CHECK (version BETWEEN 1 AND 4294967295),
    catalog INTEGER NOT NULL CHECK (catalog IN (0,1)),
    retirement INTEGER NOT NULL CHECK (retirement IN (0,1)),
    disposition TEXT NOT NULL CHECK (disposition IN ('confirmed','waiting','unknown','definite_failure','denial_only','unclassified')),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    CHECK ((scope = 'all_versions' AND scope_version IS NULL)
        OR (scope = 'one_version' AND scope_version IS version)),
    CHECK (
        (seq IS NOT NULL AND exchange_id IS NULL AND position IS NULL
            AND disposition NOT IN ('denial_only','unclassified'))
        OR (seq IS NULL AND exchange_id IS NOT NULL AND position IS NOT NULL
            AND disposition <> 'unclassified')
        OR (seq IS NULL AND exchange_id IS NULL AND position IS NULL
            AND disposition IN ('denial_only','unclassified'))
    )
) STRICT;

CREATE UNIQUE INDEX undo_removals_seq ON undo_removals(seq) WHERE seq IS NOT NULL;

CREATE UNIQUE INDEX undo_removals_transfer ON undo_removals(exchange_id, position) WHERE exchange_id IS NOT NULL;

CREATE UNIQUE INDEX undo_removals_denial ON undo_removals(install_id, scope, coalesce(scope_version, 0))
    WHERE seq IS NULL AND exchange_id IS NULL;

CREATE TABLE undo_ended_attempts (
    provider TEXT NOT NULL CHECK (provider <> ''),
    request_id TEXT CHECK (request_id <> ''),
    dedup_key TEXT NOT NULL CHECK (dedup_key <> ''),
    attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 4294967295),
    binding_digest BLOB NOT NULL CHECK (length(binding_digest) = 32),
    flow_id TEXT NOT NULL CHECK (flow_id <> ''),
    version INTEGER NOT NULL CHECK (version BETWEEN 1 AND 4294967295),
    install_id TEXT NOT NULL CHECK (install_id <> ''),
    catalog INTEGER NOT NULL CHECK (catalog IN (0,1)),
    consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0,1)),
    PRIMARY KEY (provider, dedup_key, attempt, binding_digest)
) STRICT, WITHOUT ROWID;

CREATE INDEX undo_ended_attempts_request ON undo_ended_attempts(provider, request_id, binding_digest)
    WHERE request_id IS NOT NULL;

CREATE INDEX undo_ended_attempts_unknown ON undo_ended_attempts(provider)
    WHERE request_id IS NULL AND consumed=0;

CREATE TABLE undo_copied_installs (
    flow_id TEXT NOT NULL CHECK (flow_id <> ''),
    version INTEGER NOT NULL CHECK (version BETWEEN 1 AND 4294967295),
    source TEXT NOT NULL CHECK (source IN ('ordinary','catalog_copy','catalog_instance')),
    install_id TEXT NOT NULL CHECK (install_id <> ''),
    PRIMARY KEY (flow_id, version, source, install_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE undo_exchanges (
    exchange_id TEXT PRIMARY KEY CHECK (exchange_id <> ''),
    run_id TEXT NOT NULL CHECK (run_id <> ''),
    restored_at_ms INTEGER NOT NULL CHECK (restored_at_ms >= 0),
    undone_at_ms INTEGER NOT NULL CHECK (undone_at_ms >= 0),
    effects_digest BLOB NOT NULL CHECK (length(effects_digest) = 32),
    UNIQUE (run_id, restored_at_ms)
) STRICT, WITHOUT ROWID;

-- Denials do not reference installation rows: an id need not exist in this store.
CREATE TABLE undo_denials (
    exchange_id TEXT NOT NULL REFERENCES undo_exchanges(exchange_id),
    position INTEGER NOT NULL CHECK (position >= 0),
    flow_id TEXT NOT NULL CHECK (flow_id <> ''),
    install_id TEXT NOT NULL CHECK (install_id <> ''),
    scope TEXT NOT NULL,
    scope_version INTEGER,
    CHECK ((scope = 'all_versions' AND scope_version IS NULL)
        OR (scope = 'one_version' AND scope_version IS NOT NULL AND scope_version BETWEEN 1 AND 4294967295)),
    PRIMARY KEY (exchange_id, position)
) STRICT, WITHOUT ROWID;

CREATE INDEX undo_denials_install_scope ON undo_denials(install_id, scope, scope_version);

-- Run history can expire without weakening the denial or changing its membership.
CREATE TABLE undo_denied_runs (
    exchange_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    run_id TEXT NOT NULL CHECK (run_id <> ''),
    FOREIGN KEY (exchange_id, position) REFERENCES undo_denials(exchange_id, position),
    PRIMARY KEY (exchange_id, position, run_id)
) STRICT, WITHOUT ROWID;

CREATE INDEX undo_denied_runs_run ON undo_denied_runs(run_id);

CREATE TABLE undo_transfer_authority (
    seq INTEGER PRIMARY KEY CHECK (seq > 0),
    exchange_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    flow_id TEXT NOT NULL CHECK (flow_id <> ''),
    install_id TEXT NOT NULL CHECK (install_id <> ''),
    scope TEXT NOT NULL,
    scope_version INTEGER,
    version INTEGER NOT NULL CHECK (version BETWEEN 1 AND 4294967295),
    catalog INTEGER NOT NULL CHECK (catalog IN (0,1)),
    retirement INTEGER NOT NULL CHECK (retirement IN (0,1)),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    CHECK ((scope = 'all_versions' AND scope_version IS NULL)
        OR (scope = 'one_version' AND scope_version IS version)),
    FOREIGN KEY (exchange_id, position) REFERENCES undo_denials(exchange_id, position),
    UNIQUE (exchange_id, position)
) STRICT, WITHOUT ROWID;

-- A NULL bound is open. A NULL generation means no schedule was current.
CREATE TABLE undo_schedule_skips (
    flow_id TEXT NOT NULL CHECK (flow_id <> ''),
    exchange_id TEXT NOT NULL REFERENCES undo_exchanges(exchange_id),
    generation INTEGER CHECK (generation > 0),
    current_from_ms INTEGER CHECK (current_from_ms BETWEEN 0 AND through_ms),
    other_from_ms INTEGER CHECK (other_from_ms BETWEEN 0 AND through_ms),
    through_ms INTEGER NOT NULL CHECK (through_ms >= 0),
    CHECK (generation IS NOT NULL OR current_from_ms IS NULL),
    CHECK (current_from_ms IS NULL OR current_from_ms IS other_from_ms),
    PRIMARY KEY (flow_id, exchange_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE undo_regrant_guards (
    flow_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL CHECK (version BETWEEN 1 AND 4294967295),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    denied_install_id TEXT NOT NULL CHECK (denied_install_id <> ''),
    attempt_install_id TEXT CHECK (attempt_install_id <> '' AND attempt_install_id <> denied_install_id),
    FOREIGN KEY (flow_id, version) REFERENCES installs(flow_id, version) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TRIGGER undo_regrant_guard_ordinary BEFORE INSERT ON undo_regrant_guards
WHEN NOT EXISTS (
    SELECT 1 FROM flows f JOIN installs i USING (flow_id)
    WHERE f.flow_id=NEW.flow_id AND f.package IS NULL
      AND i.version=NEW.version AND i.code_hash=NEW.code_hash
      AND NOT EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
      AND NOT EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id)
      AND NOT EXISTS (SELECT 1 FROM restored_customs r WHERE r.flow_id=f.flow_id)
)
BEGIN SELECT RAISE(ABORT, 'undo regrant must pin its own ordinary install'); END;

CREATE TRIGGER undo_regrant_guard_immutable BEFORE UPDATE OF flow_id, version, code_hash, denied_install_id ON undo_regrant_guards
WHEN NEW.flow_id IS NOT OLD.flow_id OR NEW.version IS NOT OLD.version
  OR NEW.code_hash IS NOT OLD.code_hash OR NEW.denied_install_id IS NOT OLD.denied_install_id
BEGIN SELECT RAISE(ABORT, 'undo regrant guard is immutable'); END;

-- Generations stay in the local store; a Fonso move does not export them.
ALTER TABLE schedules ADD COLUMN generation INTEGER NOT NULL DEFAULT 1 CHECK (typeof(generation) = 'integer' AND generation > 0);

ALTER TABLE schedule_fires ADD COLUMN generation INTEGER CHECK (generation IS NULL OR (typeof(generation) = 'integer' AND generation > 0));

ALTER TABLE local_install_ids ADD COLUMN origin TEXT NOT NULL DEFAULT 'restored' CHECK (origin IN ('restored', 'pristine'));

CREATE INDEX local_install_ids_restored ON local_install_ids(origin) WHERE origin='restored';
