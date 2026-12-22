# Kubernetes deployment manifests

Reference Kustomize manifests for running a multi-replica Narada cluster backed
by PostgreSQL.

## Prerequisites

1. A managed or replicated PostgreSQL 14+ database reachable over TLS
   (`storage.postgres_tls = "verify-full"`).
2. A Kubernetes `Secret` named `narada-secrets` containing your runtime secrets
   (never commit real credentials):

```sh
kubectl create secret generic narada-secrets \
  --from-literal=NARADA_STORAGE_POSTGRES_URL='postgres://narada:replace-me@db.internal:5432/narada' \
  --from-literal=NARADA_ADMIN_KEYS="ops:<sha256 from narada keys generate>" \
  --from-literal=NARADA_OPENAI_API_KEY='replace-me' \
  --from-literal=NARADA_ANTHROPIC_API_KEY='replace-me'
```

## Deploy

Set the image tag to your release in an overlay, then apply:

```sh
kubectl apply -k deploy/kubernetes
```

## Security and lifecycle notes

- Runs non-root (`10001:10001`), read-only root filesystem, `RuntimeDefault`
  seccomp profile, all Linux capabilities dropped, and
  `automountServiceAccountToken: false`.
- `readinessProbe` checks `GET /ready`; `livenessProbe` checks `GET /health`.
  Pods are removed from endpoints when database heartbeats lapse past
  `cluster.node_ttl_seconds` without being crash-looped.
- `preStop` waits 5 seconds before `SIGTERM` so Service endpoint updates
  propagate while Narada drains in-flight streams within
  `server.shutdown_timeout_seconds` (30s) and `terminationGracePeriodSeconds`
  (45s).
- `/metrics` (admin port) needs an admin key: give Prometheus a `read_only` key
  as a bearer token, or set `admin.metrics_public = true` on a private network.
- Each pod opens up to `storage.postgres_pool_size` database connections;
  multiply by the HPA's `maxReplicas` when sizing `max_connections`.
- Keep `narada-admin` private (ClusterIP / internal ingress with TLS); put TLS
  termination in front of `narada` (`:4000`) via your Ingress or Gateway API.
