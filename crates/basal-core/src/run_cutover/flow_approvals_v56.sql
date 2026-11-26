-- The CHECKs on installs and install_cards cannot be altered in place.
-- Save both tables that reference installs before dropping it: in particular,
-- dropping installs with its cascading policy table attached loses policy rows.
CREATE TEMP TABLE approval_cards_backup AS SELECT * FROM install_cards;
CREATE TEMP TABLE approval_policies_backup AS SELECT * FROM install_tool_policies;
DROP TABLE install_cards;
DROP TABLE install_tool_policies;
DROP VIEW agent_move_held_flows;
DROP VIEW agent_move_flow_agents;

CREATE TABLE installs_new (
    flow_id TEXT NOT NULL REFERENCES flows(flow_id),
    version INTEGER NOT NULL CHECK (version >= 1),
    code_hash BLOB NOT NULL CHECK (length(code_hash) = 32),
    manifest TEXT NOT NULL,
    script TEXT NOT NULL,
    author TEXT NOT NULL,
    loop_override INTEGER NOT NULL DEFAULT 0 CHECK (loop_override IN (0,1)),
    approval_ref TEXT,
    state TEXT NOT NULL CHECK (state IN ('validated','approved','superseded')),
    installed_at INTEGER NOT NULL,
    approved_at INTEGER,
    approval_kind TEXT CHECK (approval_kind IN ('card','policy','import','unknown')),
    approval_rule TEXT,
    install_check_error TEXT,
    revoked_at INTEGER,
    revoked_reason TEXT,
    install_id TEXT CHECK (length(install_id) BETWEEN 1 AND 64
        AND install_id NOT GLOB '*[^A-Za-z0-9_-]*'),
    PRIMARY KEY (flow_id, version),
    CHECK ((state = 'validated') = (approval_ref IS NULL))
);
INSERT INTO installs_new (
    flow_id,version,code_hash,manifest,script,author,loop_override,approval_ref,state,installed_at,
    approved_at,approval_kind,approval_rule,install_check_error,revoked_at,revoked_reason,
    install_id
)
    SELECT i.flow_id,i.version,i.code_hash,i.manifest,i.script,i.author,i.loop_override,i.approval_ref,
           i.state,i.installed_at,i.approved_at,i.approval_kind,i.approval_rule,
           i.install_check_error,i.revoked_at,i.revoked_reason,c.install_id
      FROM installs i LEFT JOIN approval_cards_backup c USING(flow_id,version);
DROP TABLE installs;
ALTER TABLE installs_new RENAME TO installs;
CREATE UNIQUE INDEX installs_one_approved ON installs(flow_id) WHERE state='approved';
CREATE UNIQUE INDEX installs_install_id ON installs(install_id);

CREATE VIEW agent_move_flow_agents AS
SELECT flow_id, owner AS agent_id FROM flows WHERE owner IS NOT NULL
UNION ALL
SELECT f.flow_id, MIN(i.author) FROM flows f JOIN installs i USING (flow_id)
WHERE f.owner IS NULL GROUP BY f.flow_id HAVING COUNT(DISTINCT i.author) = 1;
CREATE VIEW agent_move_held_flows AS
SELECT a.flow_id, h.agent_id, h.kind
FROM agent_move_flow_agents a JOIN agent_move_holds h USING (agent_id);

CREATE TABLE install_cards (
    card_id TEXT PRIMARY KEY,
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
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
    retry_at INTEGER,
    retry_failures INTEGER,
    checked_at INTEGER,
    request_id TEXT,
    dedup_key TEXT UNIQUE,
    binding TEXT CHECK (json_valid(binding) OR binding IS NULL),
    request TEXT CHECK (json_valid(request) OR request IS NULL),
    statements TEXT CHECK (json_valid(statements) OR statements IS NULL),
    statements_expires_at_ms INTEGER,
    sending INTEGER NOT NULL DEFAULT 0 CHECK (sending IN (0,1)),
    send_result TEXT CHECK (send_result IN ('filed','refused','never_sent','unknown')),
    UNIQUE (flow_id, version),
    UNIQUE (flow_id, version, attempt),
    FOREIGN KEY (flow_id, version) REFERENCES installs(flow_id,version),
    CHECK ((state = 'pending') = (decided_by IS NULL))
);
INSERT INTO install_cards (
    card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,decided_at,attempt,
    rejected_reason,disposition,install_id,retry_at,retry_failures,checked_at
)
    SELECT card_id,flow_id,version,code_hash,author,card,state,decided_by,created_at,decided_at,attempt,
           rejected_reason,disposition,install_id,retry_at,retry_failures,checked_at
      FROM approval_cards_backup;
DROP TABLE approval_cards_backup;
CREATE UNIQUE INDEX install_cards_install_id ON install_cards(install_id);

CREATE TABLE install_tool_policies (
    flow_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    module TEXT NOT NULL,
    op TEXT NOT NULL,
    policy TEXT NOT NULL CHECK (policy IN ('ordinary','classify','legacy_ordinary')),
    PRIMARY KEY (flow_id,version,module,op),
    FOREIGN KEY (flow_id,version) REFERENCES installs(flow_id,version) ON DELETE CASCADE
);
INSERT INTO install_tool_policies(flow_id,version,module,op,policy)
    SELECT flow_id,version,module,op,policy FROM approval_policies_backup;
DROP TABLE approval_policies_backup;
