# Distributed deployment example

[`docker-compose.yml`](docker-compose.yml) runs two Narada nodes that share one
PostgreSQL 17 database behind HAProxy, which routes inference only to nodes
whose `GET /ready` succeeds. It is for local evaluation; see
[docs/deployment.md](../../docs/deployment.md) for production guidance.

```sh
narada keys generate                       # keep the key; use its hash below
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export NARADA_ADMIN_KEYS="ops:<sha256>"
docker compose up --build

# Create an organization on node a; node b sees it within moments.
curl -H "Authorization: Bearer $ADMIN_KEY" -H 'content-type: application/json' \
  -d '{"id":"acme"}' http://127.0.0.1:9091/admin/v1/organizations
curl -H "Authorization: Bearer $ADMIN_KEY" http://127.0.0.1:9092/admin/v1/status
```

The status response lists both nodes. Stopping one node (`docker compose stop
narada-a`) deregisters it, and HAProxy sends all traffic to the other.
Credentials come from the environment and are never written to these files.
