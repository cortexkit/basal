CREATE TABLE package_approvals (
    package TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','approved','declined','revoked')),
    approval_kind TEXT CHECK (approval_kind IN ('card','policy','import','unknown')),
    approval_rule TEXT,
    approval_ref TEXT,
    attempt INTEGER CHECK (attempt >= 1),
    install_id TEXT UNIQUE CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'),
    catalog_values TEXT CHECK (json_valid(catalog_values) OR catalog_values IS NULL),
    catalog_held INTEGER NOT NULL DEFAULT 0 CHECK (catalog_held IN (0,1)),
    catalog TEXT CHECK (json_valid(catalog) OR catalog IS NULL),
    catalog_observed_at_ms INTEGER,
    PRIMARY KEY (package,version),
    FOREIGN KEY (package,version) REFERENCES package_versions(package,version)
);
INSERT INTO package_approvals(package,version,code_hash)
    SELECT package,version,code_hash FROM package_versions;

CREATE TABLE package_cards (
    package TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    card_id TEXT NOT NULL UNIQUE,
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    author TEXT NOT NULL,
    card TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','approved','rejected','stale','declined','expired',
        'refused','withdrawn')),
    decided_by TEXT,
    created_at INTEGER NOT NULL,
    decided_at INTEGER,
    attempt INTEGER CHECK (attempt >= 1),
    rejected_reason TEXT,
    disposition TEXT,
    install_id TEXT CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'),
    request_id TEXT,
    dedup_key TEXT UNIQUE,
    binding TEXT CHECK (json_valid(binding) OR binding IS NULL),
    request TEXT CHECK (json_valid(request) OR request IS NULL),
    statements TEXT CHECK (json_valid(statements) OR statements IS NULL),
    statements_expires_at_ms INTEGER,
    sending INTEGER NOT NULL DEFAULT 0 CHECK (sending IN (0,1)),
    send_result TEXT CHECK (send_result IN ('filed','refused','never_sent','unknown')),
    PRIMARY KEY (package,version),
    FOREIGN KEY (package,version) REFERENCES package_approvals(package,version),
    CHECK ((state = 'pending') = (decided_by IS NULL))
);
