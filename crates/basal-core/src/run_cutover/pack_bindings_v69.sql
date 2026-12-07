-- The empty agent key denotes a package-wide binding. This is separate from
-- approval: recording a binding must not approve or activate a version.
CREATE TABLE package_pack_bindings (
    package TEXT NOT NULL,
    version INTEGER NOT NULL,
    agent_id TEXT NOT NULL,
    binding TEXT NOT NULL CHECK (json_valid(binding)),
    PRIMARY KEY (package, version, agent_id),
    FOREIGN KEY (package, version) REFERENCES package_versions(package, version)
);
