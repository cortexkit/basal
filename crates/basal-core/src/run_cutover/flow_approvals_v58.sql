INSERT INTO meta(key,value) VALUES('identity_epoch','0');

CREATE TABLE instance_install_ids (
    flow_id TEXT NOT NULL REFERENCES flows(flow_id),
    version INTEGER NOT NULL CHECK (version >= 1),
    install_id TEXT NOT NULL UNIQUE CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'),
    PRIMARY KEY (flow_id,version)
);

-- The revocation list also accepts exported ids Basal never held, so there
-- is no foreign key to the version that once owned an id.
CREATE TABLE revoked_install_ids (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    install_id TEXT NOT NULL UNIQUE CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*')
);

-- Each version has one owner table, but an id must name at most one version
-- across the three tables. All lookups use their unique install_id indexes.
CREATE TRIGGER installs_unique_version_identity_insert BEFORE INSERT ON installs
WHEN EXISTS (SELECT 1 FROM package_approvals WHERE install_id=NEW.install_id)
  OR EXISTS (SELECT 1 FROM instance_install_ids WHERE install_id=NEW.install_id)
BEGIN SELECT RAISE(ABORT, 'install_id already held by another version'); END;
CREATE TRIGGER installs_unique_version_identity_update BEFORE UPDATE OF install_id ON installs
WHEN EXISTS (SELECT 1 FROM package_approvals WHERE install_id=NEW.install_id)
  OR EXISTS (SELECT 1 FROM instance_install_ids WHERE install_id=NEW.install_id)
BEGIN SELECT RAISE(ABORT, 'install_id already held by another version'); END;
CREATE TRIGGER package_unique_version_identity_insert BEFORE INSERT ON package_approvals
WHEN EXISTS (SELECT 1 FROM installs WHERE install_id=NEW.install_id)
  OR EXISTS (SELECT 1 FROM instance_install_ids WHERE install_id=NEW.install_id)
BEGIN SELECT RAISE(ABORT, 'install_id already held by another version'); END;
CREATE TRIGGER package_unique_version_identity_update BEFORE UPDATE OF install_id ON package_approvals
WHEN EXISTS (SELECT 1 FROM installs WHERE install_id=NEW.install_id)
  OR EXISTS (SELECT 1 FROM instance_install_ids WHERE install_id=NEW.install_id)
BEGIN SELECT RAISE(ABORT, 'install_id already held by another version'); END;
CREATE TRIGGER instance_unique_version_identity_insert BEFORE INSERT ON instance_install_ids
WHEN EXISTS (SELECT 1 FROM installs WHERE install_id=NEW.install_id)
  OR EXISTS (SELECT 1 FROM package_approvals WHERE install_id=NEW.install_id)
BEGIN SELECT RAISE(ABORT, 'install_id already held by another version'); END;
CREATE TRIGGER instance_unique_version_identity_update BEFORE UPDATE OF install_id ON instance_install_ids
WHEN EXISTS (SELECT 1 FROM installs WHERE install_id=NEW.install_id)
  OR EXISTS (SELECT 1 FROM package_approvals WHERE install_id=NEW.install_id)
BEGIN SELECT RAISE(ABORT, 'install_id already held by another version'); END;

-- Store::open stages live and unsettled work from the store's run layout.
-- Empty schema fixtures that apply the SQL chain directly have no such work.
CREATE TEMP TABLE IF NOT EXISTS approval_instance_work AS
    SELECT flow_id,version FROM instance_install_ids WHERE 0;
INSERT INTO instance_install_ids(flow_id,version,install_id)
    SELECT v.flow_id,v.version,lower(hex(randomblob(16)))
    FROM (
        SELECT flow_id,approved_version AS version FROM flows WHERE package IS NOT NULL
        UNION
        SELECT r.flow_id,r.version FROM instance_revocations r JOIN flows f USING(flow_id)
            WHERE f.package IS NOT NULL
        UNION
        SELECT flow_id,version FROM approval_instance_work
    ) v
    WHERE v.version > 0;
DROP TABLE approval_instance_work;

INSERT INTO revoked_install_ids(install_id)
    SELECT i.install_id FROM instance_revocations r JOIN instance_install_ids i USING(flow_id,version)
    ORDER BY r.revoked_at,r.flow_id,r.version;
