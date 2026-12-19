.PHONY: all dev-up dev-down cluster-up cluster-down deploy-infra deploy-app \
        secrets-create port-forward logs lint test build-all

# ── Local Docker Compose ──────────────────────────────────────────────────────
dev-up:
	docker-compose up --build -d

dev-down:
	docker-compose down -v

dev-logs:
	docker-compose logs -f

# ── Kind Cluster ──────────────────────────────────────────────────────────────
cluster-up:
	kind create cluster --config k8s/kind-config.yaml
	kubectl apply -f https://raw.githubusercontent.com/kubernetes/ingress-nginx/main/deploy/static/provider/kind/deploy.yaml
	kubectl wait --namespace ingress-nginx \
	  --for=condition=ready pod \
	  --selector=app.kubernetes.io/component=controller \
	  --timeout=90s

cluster-down:
	kind delete cluster --name build-advisor-dev

# ── Infrastructure (Bitnami subcharts) ───────────────────────────────────────
deploy-infra:
	helm repo add bitnami https://charts.bitnami.com/bitnami
	helm repo update
	kubectl create namespace infra --dry-run=client -o yaml | kubectl apply -f -
	helm upgrade --install kafka bitnami/kafka \
	  --namespace infra \
	  --set kraft.enabled=true \
	  --set replicaCount=1 \
	  --set persistence.enabled=false \
	  --wait
	helm upgrade --install postgres bitnami/postgresql \
	  --namespace infra \
	  --set auth.postgresPassword=postgres \
	  --set auth.database=buildadvisor \
	  --set primary.persistence.enabled=false \
	  --wait

# ── Secrets ───────────────────────────────────────────────────────────────────
secrets-create:
	@echo "Creating secrets in build-advisor namespace..."
	kubectl create namespace build-advisor --dry-run=client -o yaml | kubectl apply -f -
	kubectl create secret generic develocity-credentials \
	  --namespace build-advisor \
	  --from-literal=host="$(DEVELOCITY_HOST)" \
	  --from-literal=token="$(DEVELOCITY_TOKEN)" \
	  --dry-run=client -o yaml | kubectl apply -f -
	kubectl create secret generic postgres-credentials \
	  --namespace build-advisor \
	  --from-literal=username=postgres \
	  --from-literal=password=postgres \
	  --dry-run=client -o yaml | kubectl apply -f -
	kubectl create secret generic llm-credentials \
	  --namespace build-advisor \
	  --from-literal=anthropicApiKey="$(ANTHROPIC_API_KEY)" \
	  --from-literal=githubToken="$(GITHUB_TOKEN)" \
	  --dry-run=client -o yaml | kubectl apply -f -

# ── Application Deploy ────────────────────────────────────────────────────────
deploy-app: secrets-create
	helm upgrade --install build-cache-advisor ./helm/build-cache-advisor \
	  --namespace build-advisor \
	  --create-namespace \
	  --values helm/build-cache-advisor/values.yaml \
	  --set global.kafka.bootstrapServers=kafka.infra.svc.cluster.local:9092 \
	  --set global.postgres.host=postgres-postgresql.infra.svc.cluster.local \
	  --wait

# ── Dev Utilities ─────────────────────────────────────────────────────────────
port-forward:
	kubectl port-forward svc/dashboard-bff 8083:8083 -n build-advisor &
	kubectl port-forward svc/analysis-engine 8081:8081 -n build-advisor &
	kubectl port-forward svc/recommendation-service 8082:8082 -n build-advisor &

logs:
	kubectl logs -l app.kubernetes.io/part-of=build-cache-advisor \
	  -n build-advisor --all-containers --follow

# ── Build Images ──────────────────────────────────────────────────────────────
build-all:
	docker build -t build-cache-advisor/ingest-service:latest       services/ingest-service
	docker build -t build-cache-advisor/analysis-engine:latest      services/analysis-engine
	docker build -t build-cache-advisor/recommendation-service:latest services/recommendation-service
	docker build -t build-cache-advisor/dashboard-bff:latest        services/dashboard-bff

kind-load: build-all
	kind load docker-image build-cache-advisor/ingest-service:latest       --name build-advisor-dev
	kind load docker-image build-cache-advisor/analysis-engine:latest      --name build-advisor-dev
	kind load docker-image build-cache-advisor/recommendation-service:latest --name build-advisor-dev
	kind load docker-image build-cache-advisor/dashboard-bff:latest        --name build-advisor-dev
