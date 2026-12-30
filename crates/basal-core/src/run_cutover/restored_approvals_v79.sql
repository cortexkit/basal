CREATE TABLE restored_programs (run_id TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;
CREATE TABLE local_install_ids (install_id TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;
ALTER TABLE catalog_installs ADD COLUMN awaiting_local_check INTEGER NOT NULL DEFAULT 0 CHECK (awaiting_local_check IN (0,1));
CREATE VIEW checked_catalog_installs AS
    SELECT * FROM catalog_installs WHERE awaiting_local_check = 0;
CREATE INDEX catalog_installs_waiting ON catalog_installs(package)
    WHERE installed = 1 AND awaiting_local_check = 1;

-- Keep the former approved version and its hash after a Resume attempt ends.
-- The script and approval history stay in installs.
CREATE TABLE restored_customs (
    flow_id TEXT NOT NULL PRIMARY KEY,
    version INTEGER NOT NULL,
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    install_id TEXT CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'),
    revision INTEGER NOT NULL DEFAULT 0 CHECK (typeof(revision) = 'integer' AND revision >= 0),
    origin TEXT NOT NULL CHECK (origin IN ('own_computer', 'another_computer')),
    FOREIGN KEY (flow_id, version) REFERENCES installs(flow_id, version) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE TRIGGER restored_customs_ordinary_pin BEFORE INSERT ON restored_customs
WHEN NOT EXISTS (
    SELECT 1 FROM flows f JOIN installs i USING (flow_id)
    WHERE f.flow_id=NEW.flow_id AND f.package IS NULL
      AND i.version=NEW.version AND i.code_hash=NEW.code_hash
      AND NOT EXISTS (SELECT 1 FROM template_instances t WHERE t.flow_id=f.flow_id)
      AND NOT EXISTS (SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id)
)
BEGIN SELECT RAISE(ABORT, 'restored custom must pin its own ordinary install'); END;

CREATE TRIGGER restored_customs_immutable_pin BEFORE UPDATE OF flow_id, version, code_hash ON restored_customs
WHEN NEW.flow_id IS NOT OLD.flow_id OR NEW.version IS NOT OLD.version OR NEW.code_hash IS NOT OLD.code_hash
BEGIN SELECT RAISE(ABORT, 'restored custom pin is immutable'); END;
