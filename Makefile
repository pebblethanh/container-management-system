SHELL := /bin/bash
export GOBIN := $(CURDIR)/bin
# Build the tools with the module's own Go version: some cannot analyse code for
# a newer Go than they were built with.
export GOTOOLCHAIN := $(shell go env GOVERSION)

BUF_VERSION          := v1.76.0
SQLC_VERSION         := v1.32.0
LINT_VERSION         := v2.16.0
VULN_VERSION         := v1.11.0
PROTOC_GO_VERSION    := v1.36.12
PROTOC_GRPC_VERSION  := v1.6.2
MIGRATE_VERSION      := v4.20.1
K6_VERSION           := v1.8.3

# COMPOSE_EXTRA adds an override file, e.g. COMPOSE_EXTRA="-f my.yml".
COMPOSE := docker compose --env-file .env -f deploy/docker-compose.yml $(COMPOSE_EXTRA)
CORE    := postgres kafka user-service orchestrator container-service monitor-service gateway
PKGS    := ./cmd/... ./internal/... ./pkg/...

.DEFAULT_GOAL := help
.PHONY: help env up up-core up-tracing down clean ps logs build test test-int test-rules test-e2e cover lint sec gen migrate load chaos alert-test demo

help: ## List targets
	@grep -hE '^[a-z0-9-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

env:
	@./scripts/init-env.sh
	@docker network inspect cms-workloads >/dev/null 2>&1 || docker network create cms-workloads >/dev/null

up: env ## Start the whole stack and wait until it is healthy
	$(COMPOSE) up -d --build --wait --remove-orphans
	@./scripts/wait-ready.sh

up-core: env ## Start only Postgres, Kafka and the services
	$(COMPOSE) up -d --build --wait $(CORE)
	@./scripts/wait-ready.sh

up-tracing: env ## Start the whole stack with Jaeger and trace export
	OTEL_EXPORTER_OTLP_ENDPOINT=jaeger:4317 $(COMPOSE) --profile tracing up -d --build --wait
	@./scripts/wait-ready.sh

down: ## Stop the stack; keep data and managed containers
	$(COMPOSE) --profile tracing down

clean: ## Stop the stack and DELETE its data and every managed container
	$(COMPOSE) --profile tracing down -v
	@ids=$$(docker ps -aq --filter label=cms.container_id); [ -z "$$ids" ] || docker rm -f $$ids
	@docker network rm cms-workloads >/dev/null 2>&1 || true

ps: ## Show the stack
	$(COMPOSE) ps

logs: ## Follow the services' logs
	$(COMPOSE) logs -f --tail=50 user-service orchestrator container-service monitor-service gateway

build: ## Compile every service into bin/
	CGO_ENABLED=0 go build -trimpath -o bin/ ./cmd/...

test: ## Unit and contract tests
	go test -race $(PKGS)

test-int: ## Integration tests (needs Docker)
	go test -race -tags=integration -timeout=10m $(PKGS)

test-rules: ## Check the Prometheus and Alertmanager configuration, test the alert rules
	docker run --rm -v $(CURDIR)/deploy/prometheus:/p:ro -w /p --entrypoint sh prom/prometheus:v3.5.0 -c 'promtool check config prometheus.yml && promtool test rules rules_test.yml'
	docker run --rm -v $(CURDIR)/deploy/alertmanager:/etc/alertmanager:ro --entrypoint /etc/alertmanager/start.sh prom/alertmanager:v0.28.1 check critical=ui-only warning=ui-only
	docker run --rm -v $(CURDIR)/deploy/alertmanager:/etc/alertmanager:ro --entrypoint /etc/alertmanager/start.sh -e DISCORD_WEBHOOK_URL=https://discord.example/x prom/alertmanager:v0.28.1 check critical=discord warning=discord

test-e2e: ## End-to-end tests against a running stack
	go test -tags=e2e -count=1 -timeout=20m ./test/e2e/...

cover: ## Fail when domain + app coverage is below 70% (NFR-12)
	@./scripts/coverage.sh 70

lint: bin/golangci-lint ## Lint
	bin/golangci-lint run --build-tags=integration,e2e ./...

# Where vuln.go.dev is blocked: VULN_FLAGS='-db https://storage.googleapis.com/go-vulndb'
sec: bin/govulncheck ## Known vulnerabilities (gosec runs as part of lint)
	PATH="$$(go env GOROOT)/bin:$$PATH" bin/govulncheck $(VULN_FLAGS) ./...

gen: bin/buf bin/sqlc bin/protoc-gen-go bin/protoc-gen-go-grpc ## Generate gRPC and SQL code
	cd api/proto && PATH="$(GOBIN):$$PATH" ../../bin/buf lint && PATH="$(GOBIN):$$PATH" ../../bin/buf generate
	bin/sqlc generate

migrate: env bin/migrate ## Apply migrations to the local databases
	@set -a; . ./.env; set +a; \
	for db in users orchestrator containers monitor; do \
	  pw=$$(echo $$db | tr a-z A-Z)_DB_PASSWORD; \
	  echo "== $$db"; bin/migrate -path migrations/$$db -database "pgx5://$$db:$${!pw}@localhost:5432/$$db" up; \
	done

load: bin/k6 ## Load tests, NFR-01 to NFR-04
	./test/load/run.sh

chaos: ## Kill services and pause Kafka mid-saga, NFR-05, NFR-06, NFR-11
	CHAOS=1 go test -tags=e2e -count=1 -timeout=20m -v -run 'NFR_05|NFR_06|NFR_11' ./test/e2e

alert-test: ## Send a test alert to Discord
	@./scripts/test-alert.sh

demo: ## Create containers, break one, watch the alert fire
	./scripts/demo.sh

bin/buf: ; go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
bin/sqlc: ; go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
bin/golangci-lint: ; go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(LINT_VERSION)
bin/govulncheck: ; go install golang.org/x/vuln/cmd/govulncheck@$(VULN_VERSION)
bin/protoc-gen-go: ; go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GO_VERSION)
bin/protoc-gen-go-grpc: ; go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GRPC_VERSION)
bin/migrate: ; go install -tags pgx5 github.com/golang-migrate/migrate/v4/cmd/migrate@$(MIGRATE_VERSION)
bin/k6: ; go install go.k6.io/k6@$(K6_VERSION)
