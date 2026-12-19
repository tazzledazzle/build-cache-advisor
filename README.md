# Build Cache Efficiency Advisor — Microservices

## Architecture

```
                        ┌─────────────────────────────────────────────────────────┐
                        │                   Kubernetes Cluster                    │
                        │                                                         │
  [Develocity API]  ──► │  [ingest-service]  ──► [Kafka: build-scans topic]      │
  [Bazel BEP stream]    │       (Kotlin)               │                         │
                        │                              ▼                         │
                        │                    [analysis-engine]                   │
                        │                       (Python/FastAPI)                 │
                        │                         │        │                     │
                        │                 [PostgreSQL]   [ChromaDB]              │
                        │                              │                         │
                        │                    [recommendation-service]            │
                        │                       (Python/LangGraph)               │
                        │                              │                         │
                        │                    [dashboard-bff]  ◄── [React SPA]   │
                        │                       (Kotlin/Ktor)                    │
                        │                              │                         │
                        │                    [api-gateway]  ◄── External clients │
                        │                       (Kong/Ingress)                   │
                        └─────────────────────────────────────────────────────────┘
```

## Services

| Service | Language | Port | Responsibility |
|---|---|---|---|
| `ingest-service` | Kotlin/Ktor | 8080 | Poll Develocity API, consume BEP streams, publish to Kafka |
| `analysis-engine` | Python/FastAPI | 8081 | Classify cache misses, fingerprint diff, pattern aggregation |
| `recommendation-service` | Python/FastAPI + LangGraph | 8082 | Generate BUILD patches, score impact, file GitHub Issues |
| `dashboard-bff` | Kotlin/Ktor | 8083 | BFF for React dashboard, SSE for live metrics |
| `api-gateway` | Kong (Helm) | 80/443 | Auth, rate limiting, routing |

## Quickstart

```bash
# 1. Start local cluster
kind create cluster --config k8s/kind-config.yaml

# 2. Install infrastructure (Kafka, PostgreSQL, ChromaDB)
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install kafka bitnami/kafka -n infra --create-namespace -f helm/values/kafka.yaml
helm install postgres bitnami/postgresql -n infra -f helm/values/postgres.yaml

# 3. Deploy the application
helm install build-cache-advisor ./helm/build-cache-advisor \
  --namespace build-advisor \
  --create-namespace \
  -f helm/build-cache-advisor/values.yaml

# 4. Port-forward dashboard
kubectl port-forward svc/dashboard-bff 8083:8083 -n build-advisor
```
