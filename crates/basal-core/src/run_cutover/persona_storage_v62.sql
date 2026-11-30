CREATE TABLE package_personas (
    package TEXT NOT NULL,
    version INTEGER NOT NULL,
    persona_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    source TEXT NOT NULL CHECK (json_valid(source)),
    -- NULL means operation kinds were not observed; [] means no operations were granted.
    op_kinds TEXT CHECK (op_kinds IS NULL OR json_type(op_kinds) = 'array'),
    reason TEXT,
    grew TEXT CHECK (grew IS NULL OR json_type(grew) = 'array'),
    PRIMARY KEY (package, version, persona_id),
    FOREIGN KEY (package, version) REFERENCES package_approvals(package, version)
);

ALTER TABLE flows ADD COLUMN persona_id TEXT;

CREATE TABLE persona_off (
    package TEXT NOT NULL,
    persona_id TEXT NOT NULL,
    off_by TEXT NOT NULL,
    off_at INTEGER NOT NULL,
    PRIMARY KEY (package, persona_id)
);

CREATE TABLE package_owners (
    package TEXT NOT NULL PRIMARY KEY,
    owner TEXT NOT NULL CHECK (owner = 'operator' OR owner GLOB 'reserved:?*')
);

INSERT INTO package_owners(package, owner)
SELECT DISTINCT package, 'reserved:prefrontal' FROM package_versions;
