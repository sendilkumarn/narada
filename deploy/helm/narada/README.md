# Narada Helm Chart

Production-ready Helm chart for deploying Narada on Kubernetes with non-root
containers, read-only root filesystems, zero-downtime rolling updates, HPA,
PodDisruptionBudget, optional Ingress, and optional Prometheus Operator
`ServiceMonitor`.

## Prerequisites

Create the secrets referenced by `existingSecret` (default `narada-secrets`)
outside Git:

```bash
kubectl create secret generic narada-secrets \
  --from-literal=NARADA_STORAGE_POSTGRES_URL='postgres://narada:replace-me@postgres.internal:5432/narada' \
  --from-literal=NARADA_ADMIN_KEYS='ops:<sha256-from-narada-keys-generate>' \
  --from-literal=NARADA_OPENAI_API_KEY='replace-me' \
  --from-literal=NARADA_ANTHROPIC_API_KEY='replace-me'
```

## Install / Upgrade

```bash
helm upgrade --install narada ./deploy/helm/narada \
  --namespace narada \
  --create-namespace \
  --set image.tag=0.1.0
```

## Notable Values

| Key | Default | Description |
| --- | --- | --- |
| `replicaCount` | `2` | Initial replicas (used when `autoscaling.enabled = false`) |
| `image.repository` | `ghcr.io/sendilkumarn/narada` | Container image repository |
| `existingSecret` | `narada-secrets` | Kubernetes Secret mounted via `envFrom` |
| `autoscaling.enabled` | `true` | Enable HorizontalPodAutoscaler (`2..10` replicas) |
| `podDisruptionBudget.enabled` | `true` | Enable PodDisruptionBudget (`minAvailable: 1`) |
| `ingress.enabled` | `false` | Expose inference HTTP port via Ingress (never exposes admin port) |
| `serviceMonitor.enabled` | `false` | Create a Prometheus Operator `ServiceMonitor` for `/metrics` |
| `serviceMonitor.authorizationSecret` | *(unset)* | Secret `name`/`key` holding a `read_only` admin key; required for scraping unless `admin.metrics_public = true` |
| `probeScheme` | `HTTP` | Set `HTTPS` when `config` enables `[server.tls]` |
| `extraVolumes`, `extraVolumeMounts` | `[]` | For example a TLS certificate Secret |
| `serviceAccount.create` | `false` | Create a dedicated ServiceAccount |
| `config` | *(embedded TOML)* | `narada.toml` mounted read-only at `/etc/narada/narada.toml` |

## Metrics

`/metrics` is on the admin port and needs an admin key. Generate a key with
`narada keys generate`, add its hash to `NARADA_ADMIN_KEYS` as
`metrics:<sha256>:read_only`, store the key itself in a Secret, and name that
Secret in `serviceMonitor.authorizationSecret`.

## Database connections

Every replica opens up to `storage.postgres_pool_size` connections (default
16), so 10 replicas can use 160. Size PostgreSQL's `max_connections` or lower
the pool size or `autoscaling.maxReplicas` to match.
