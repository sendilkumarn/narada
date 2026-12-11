-- Cluster-wide limits (Milestone 11, sections 6 and 7).
--
-- Every row is keyed by the scope and a hash of the scope's limits, so a
-- limit change starts new rows. Amounts in ledgers and holds are exact
-- integers (picodollars may exceed BIGINT), stored as NUMERIC.
-- Liveness of a node comes from cluster_nodes (0001).

-- Requests and tokens per UTC minute. `last_grant` is the amount the most
-- recent claim received, so one statement can claim and report it.
CREATE TABLE limit_windows (
    scope TEXT NOT NULL,
    limit_hash TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('requests', 'tokens')),
    window_start BIGINT NOT NULL,
    used BIGINT NOT NULL CHECK (used >= 0),
    last_grant BIGINT NOT NULL DEFAULT 0 CHECK (last_grant >= 0),
    PRIMARY KEY (scope, limit_hash, kind, window_start)
);

CREATE INDEX limit_windows_window_start ON limit_windows (window_start);

-- One row per limited scope, locked to serialize concurrency claims.
CREATE TABLE concurrency_scopes (
    scope TEXT NOT NULL,
    limit_hash TEXT NOT NULL,
    PRIMARY KEY (scope, limit_hash)
);

CREATE TABLE concurrency_leases (
    scope TEXT NOT NULL,
    limit_hash TEXT NOT NULL,
    node_id TEXT NOT NULL,
    slots INTEGER NOT NULL CHECK (slots >= 0),
    PRIMARY KEY (scope, limit_hash, node_id)
);

CREATE INDEX concurrency_leases_node_id ON concurrency_leases (node_id);

-- Settled spend of each budget (picodollars) or token quota (tokens) per
-- period.
CREATE TABLE limit_ledgers (
    scope TEXT NOT NULL,
    limit_hash TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('budget', 'quota')),
    period_key BIGINT NOT NULL,
    spent NUMERIC NOT NULL CHECK (spent >= 0),
    PRIMARY KEY (scope, limit_hash, kind, period_key)
);

-- Each node's outstanding reservations against a ledger.
CREATE TABLE ledger_holds (
    scope TEXT NOT NULL,
    limit_hash TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('budget', 'quota')),
    period_key BIGINT NOT NULL,
    node_id TEXT NOT NULL,
    reserved NUMERIC NOT NULL CHECK (reserved >= 0),
    PRIMARY KEY (scope, limit_hash, kind, period_key, node_id)
);

CREATE INDEX ledger_holds_node_id ON ledger_holds (node_id);

-- Last applied flush sequence per node registration, so retrying an ambiguous
-- flush applies its additive updates (spend, overage, slot returns) once.
CREATE TABLE limit_flushes (
    node_id TEXT NOT NULL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    last_seq BIGINT NOT NULL CHECK (last_seq >= 0)
);
