# Operational Runbooks

Day-2 operational procedures for running Narada in production. See also
[docs/deployment.md](deployment.md) and [SECURITY.md](../SECURITY.md).

## 1. PostgreSQL outage or primary failover

### Symptoms
- `NaradaStorageErrors` or `NaradaClusterLimitClaimErrors` firing.
- `GET /admin/v1/status` shows stale `heartbeat_age_seconds` or `503 storage_unavailable` on catalog writes.
- After `cluster.node_ttl_seconds` (default 20s) without a successful heartbeat, `GET /ready` answers `503`.

### Expected gateway behavior
- Nodes continue serving unlimited traffic from their last in-memory catalog snapshot while ready.
- Requests requiring new rate, concurrency, budget, or quota allowance fail closed with `503 limits_unavailable`.
- Usage events buffer in memory up to `storage.usage_queue_capacity`; if the outage outlasts queue capacity, excess events drop and increment `narada_usage_events_dropped_total{sink="database"}` (structured logs continue emitting every event).

### Recovery steps
1. Verify database connectivity and primary health; do **not** restart Narada pods (`GET /health` remains `200`).
2. Once PostgreSQL accepts connections again, nodes automatically reconnect, re-register if their row expired, reconcile concurrency leases, and return `200` on `/ready`.
3. Confirm `narada_cluster_nodes` matches the desired replica count and `GET /admin/v1/status` reports fresh heartbeats on all nodes.

## 2. Backup and restore drill

### SQLite (single node)
```sh
narada db backup --config /etc/narada/narada.toml --output /var/backups/narada-$(date -u +%Y%m%dT%H%M%SZ).db
```
- Writes an online consistent snapshot with `0600` permissions and refuses to overwrite an existing file.
- Restore by stopping Narada, moving the backup file into `storage.sqlite_path` with `0600` permissions, and starting Narada.

### PostgreSQL (cluster)
```sh
pg_dump --format=custom --file=narada-$(date -u +%Y%m%dT%H%M%SZ).dump "$NARADA_STORAGE_POSTGRES_URL"
```
- Test restores periodically into a scratch database using `pg_restore --clean --if-exists --dbname="$SCRATCH_URL" narada-*.dump` and verify `narada serve` starts cleanly against it.

## 3. Secret and key rotation

### Virtual API keys (zero downtime, with storage)
1. Create a replacement key via `POST /admin/v1/organizations/{org}/teams/{team}/keys`.
2. Deploy the new key to clients; both old and new keys authenticate during the overlap window.
3. Disable the old key (`PATCH /admin/v1/keys/{old_id}` with `{"disabled": true}`) and verify no client errors.
4. Delete the old key (`DELETE /admin/v1/keys/{old_id}`).

### Admin keys, provider API keys, and webhook signing secrets
1. For admin keys: generate a new key with `narada keys generate` and add its `id:sha256` alongside the existing key in `NARADA_ADMIN_KEYS` (or `[[admin.keys]]`).
2. Roll out the updated Secret/environment across nodes with a rolling restart (`maxUnavailable: 0`).
3. Switch operators/automation to the new key, then remove the old key in a second rolling restart.
4. For provider API keys or webhook secrets, update the Secret and trigger a rolling restart once the new secret is active at the provider or webhook receiver.

## 4. Rolling upgrades and rollback

1. Check [CHANGELOG.md](../CHANGELOG.md) for any schema migration notes.
2. Start new replicas first (`maxUnavailable: 0, maxSurge: 1`); the first new node runs additive PostgreSQL migrations under an advisory lock.
3. Wait until new replicas pass `GET /ready` and serve traffic cleanly before draining old replicas.
4. **Rollback:** Within the same schema version, redeploy the previous container image tag. Across an incompatible schema bump, an older binary intentionally refuses a newer schema — restore from the pre-upgrade database backup before starting the older image.

## 5. Alert triage quick reference

| Alert | First check | Action |
| --- | --- | --- |
| `NaradaHigh5xxRate` | `narada_upstream_attempts_total{result!="2xx"}` & structured logs | Check upstream provider outage vs `plugin_failed` vs `limits_unavailable`. |
| `NaradaUpstreamCircuitBreakerOpen` | `narada_upstream_attempts_total` for affected provider | Confirm upstream status; ensure fallback deployments in aliases are healthy. |
| `NaradaUsageEventsDropped` | `narada_storage_errors_total` & disk/DB write latency | Check DB/disk bottlenecks; raise `storage.usage_queue_capacity` if bursty. |
| `NaradaWebhookEventsDropped` | `narada_webhook_deliveries_total{result!="success"}` | Check receiver HTTP status/timeouts and `max_retries`. |
| `NaradaPluginFailures` | `narada_plugin_calls_total` & WARN logs (`plugin`, `failure`) | Identify `trap`/`timeout`/`fuel`/`memory`; roll back plugin module or set `failure = "allow"` if non-critical. |
