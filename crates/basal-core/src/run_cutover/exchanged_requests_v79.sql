CREATE TABLE exchanged_requests (
    kind TEXT NOT NULL CHECK (kind IN ('flow_call', 'program_call', 'program_run', 'event')),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (kind, digest)
) STRICT, WITHOUT ROWID;

CREATE INDEX exchanged_requests_expiry ON exchanged_requests(expires_at);
