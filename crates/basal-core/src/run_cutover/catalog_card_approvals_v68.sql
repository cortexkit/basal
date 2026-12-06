-- The empty agent key denotes a package-wide card. Nonempty keys are grants
-- for one agent, and do not change the package-wide approval state.
CREATE TABLE package_catalog_card_approvals (
    package TEXT NOT NULL,
    version INTEGER NOT NULL,
    agent_id TEXT NOT NULL,
    card_id TEXT NOT NULL CHECK (length(card_id) > 0),
    PRIMARY KEY (package, version, agent_id),
    FOREIGN KEY (package, version) REFERENCES package_approvals(package, version)
);
