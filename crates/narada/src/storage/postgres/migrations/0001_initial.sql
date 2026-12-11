-- Narada schema version 1 for PostgreSQL (Milestone 11).
--
-- The same tables, columns, and constraints as the SQLite schema of
-- Milestone 9. Catalog entities keep their validated JSON in `spec`, which
-- storage does not interpret; relational columns hold only what keys,
-- uniqueness, and integrity need. Times are integer milliseconds since the
-- Unix epoch, except in the cluster tables, which use the database clock.
-- Specs are stored as the exact JSON text written (validated as JSON), so
-- both backends return identical rows.

CREATE TABLE organizations (
    id TEXT NOT NULL PRIMARY KEY,
    spec TEXT NOT NULL CHECK (spec::jsonb IS NOT NULL),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE TABLE teams (
    organization_id TEXT NOT NULL
        REFERENCES organizations (id) ON DELETE RESTRICT,
    id TEXT NOT NULL,
    spec TEXT NOT NULL CHECK (spec::jsonb IS NOT NULL),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (organization_id, id)
);

CREATE TABLE virtual_keys (
    id TEXT NOT NULL PRIMARY KEY,
    organization_id TEXT NOT NULL,
    team_id TEXT NOT NULL,
    sha256 TEXT NOT NULL UNIQUE,
    spec TEXT NOT NULL CHECK (spec::jsonb IS NOT NULL),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    FOREIGN KEY (organization_id, team_id)
        REFERENCES teams (organization_id, id) ON DELETE RESTRICT
);

CREATE INDEX virtual_keys_team ON virtual_keys (organization_id, team_id);

CREATE TABLE model_aliases (
    name TEXT NOT NULL PRIMARY KEY,
    spec TEXT NOT NULL CHECK (spec::jsonb IS NOT NULL),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

-- Ids come from `narada_sequences`, never reused, as SQLite's
-- AUTOINCREMENT: a failed change consumes none.
CREATE TABLE pricing (
    id BIGINT NOT NULL PRIMARY KEY,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    effective_from BIGINT NOT NULL,
    spec TEXT NOT NULL CHECK (spec::jsonb IS NOT NULL),
    created_at BIGINT NOT NULL,
    UNIQUE (provider, model, effective_from)
);

CREATE TABLE usage_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id TEXT NOT NULL UNIQUE,
    request_id TEXT NOT NULL,
    attempt BIGINT NOT NULL,
    "timestamp" BIGINT NOT NULL,
    key_id TEXT NOT NULL,
    organization_id TEXT,
    team_id TEXT,
    route TEXT NOT NULL,
    provider TEXT NOT NULL,
    mode TEXT NOT NULL,
    alias TEXT,
    deployment_model TEXT,
    model TEXT,
    status BIGINT NOT NULL,
    stream BOOLEAN NOT NULL,
    outcome TEXT NOT NULL,
    input_tokens BIGINT CHECK (input_tokens >= 0),
    output_tokens BIGINT CHECK (output_tokens >= 0),
    cache_read_tokens BIGINT CHECK (cache_read_tokens >= 0),
    cache_write_tokens BIGINT CHECK (cache_write_tokens >= 0),
    cost_picodollars BIGINT CHECK (cost_picodollars >= 0),
    pricing_version BIGINT
);

CREATE INDEX usage_events_time ON usage_events ("timestamp");
CREATE INDEX usage_events_organization_time
    ON usage_events (organization_id, "timestamp");
CREATE INDEX usage_events_team_time
    ON usage_events (organization_id, team_id, "timestamp");
CREATE INDEX usage_events_key_time ON usage_events (key_id, "timestamp");

CREATE TABLE audit_events (
    id BIGINT NOT NULL PRIMARY KEY,
    "timestamp" BIGINT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    fields JSONB NOT NULL CHECK (jsonb_typeof(fields) = 'array')
);

-- Transactional id counters for `pricing` and `audit_events`.
CREATE TABLE narada_sequences (
    name TEXT NOT NULL PRIMARY KEY,
    value BIGINT NOT NULL
);

INSERT INTO narada_sequences (name, value) VALUES ('pricing', 0), ('audit_events', 0);

-- Incremented in the transaction of every catalog change, which also sends
-- `NOTIFY narada_catalog` with the new version.
CREATE TABLE catalog_state (
    id SMALLINT NOT NULL PRIMARY KEY CHECK (id = 1),
    version BIGINT NOT NULL
);

INSERT INTO catalog_state (id, version) VALUES (1, 0);

-- A node is live while heartbeat_at > now() - its TTL.
CREATE TABLE cluster_nodes (
    node_id TEXT NOT NULL PRIMARY KEY,
    version TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    heartbeat_at TIMESTAMPTZ NOT NULL
);
