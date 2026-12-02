-- Archiving an agent (agent-data/v1 `release` to an archive file). An
-- archived agent's flows stay here exactly as they were at the cut, held
-- like a freeze, so a restore on this computer can reopen them as they were.
-- `agent_move_holds` gains the kind `archived`, whose `holder` is the
-- archive id (the file the agent was saved to) rather than a computer.
-- SQLite can't change a CHECK in place, so the table is rebuilt with its
-- rows copied unchanged; the view that reads it is dropped and recreated
-- around the rebuild, exactly as it was. The table has no other index.
DROP VIEW agent_move_held_flows;

CREATE TABLE agent_move_holds_v64 (
    agent_id TEXT PRIMARY KEY NOT NULL,
    kind     TEXT NOT NULL CHECK (kind IN ('frozen', 'moved', 'archived')),
    cut_id   TEXT NOT NULL,
    holder   TEXT,
    at       INTEGER NOT NULL,
    CHECK ((kind IN ('moved', 'archived')) = (holder IS NOT NULL))
) WITHOUT ROWID;
INSERT INTO agent_move_holds_v64(agent_id, kind, cut_id, holder, at)
SELECT agent_id, kind, cut_id, holder, at FROM agent_move_holds;
DROP TABLE agent_move_holds;
ALTER TABLE agent_move_holds_v64 RENAME TO agent_move_holds;

CREATE VIEW agent_move_held_flows AS
SELECT a.flow_id, h.agent_id, h.kind
FROM agent_move_flow_agents a JOIN agent_move_holds h USING (agent_id);
