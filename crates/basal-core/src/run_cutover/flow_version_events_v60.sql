-- Claim-check bodies can age out without the next notice reusing an event key.
CREATE TABLE flow_version_event_sequences (
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    seq INTEGER NOT NULL CHECK (seq > 0),
    PRIMARY KEY (flow_id,version)
) WITHOUT ROWID;

CREATE TABLE flow_version_event_outbox (
    position INTEGER PRIMARY KEY AUTOINCREMENT,
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    seq INTEGER NOT NULL CHECK (seq > 0),
    event_key TEXT GENERATED ALWAYS AS (flow_id || ':' || version || ':' || seq) STORED UNIQUE,
    body TEXT NOT NULL CHECK (json_valid(body)),
    published_at INTEGER,
    retry_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX flow_version_event_pending ON flow_version_event_outbox(position)
    WHERE published_at IS NULL;
CREATE INDEX flow_version_event_published ON flow_version_event_outbox(published_at)
    WHERE published_at IS NOT NULL;

-- A real revocation sequence is not necessarily a cursor we returned.
CREATE TABLE revoked_install_id_cursors (
    seq INTEGER PRIMARY KEY REFERENCES revoked_install_ids(seq),
    token TEXT NOT NULL UNIQUE DEFAULT (lower(hex(randomblob(16))))
);
