.DEFAULT_GOAL := help
SERVICES := ingester aggregator api ws-gateway loader
SERVICE  ?= ingester
VERSION  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)

.PHONY: help
help: ## Lista os alvos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

.PHONY: run
run: ## Executa um serviço localmente (SERVICE=ingester|aggregator|api|ws-gateway)
	go run ./cmd/$(SERVICE)

.PHONY: run-ingester
run-ingester: ## Ingester em dry-run, imprimindo os trades no console
	DRY_RUN=true go run ./cmd/ingester

.PHONY: build
build: ## Compila um serviço em bin/
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/$(SERVICE) ./cmd/$(SERVICE)

.PHONY: build-all
build-all: ## Compila todos os serviços
	@for s in $(SERVICES); do \
		echo "==> $$s"; \
		CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/$$s ./cmd/$$s || exit 1; \
	done

.PHONY: test
test: ## Roda os testes com detector de corridas
	go test -race -cover ./...

.PHONY: cover
cover: ## Relatório de cobertura em HTML
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out

.PHONY: lint
lint: ## gofmt + vet + golangci-lint
	@gofmt -l cmd internal
	go vet ./...
	golangci-lint run

.PHONY: docker
docker: ## Constrói a imagem de um serviço
	docker build --build-arg SERVICE=$(SERVICE) --build-arg VERSION=$(VERSION) -t quotestream-$(SERVICE):$(VERSION) .

.PHONY: docker-all
docker-all: ## Constrói a imagem de todos os serviços
	@for s in $(SERVICES); do \
		echo "==> $$s"; \
		docker build --build-arg SERVICE=$$s --build-arg VERSION=$(VERSION) -t quotestream-$$s:$(VERSION) . || exit 1; \
	done

.PHONY: redis
redis: ## Sobe um Redis local para o barramento de tempo real
	docker run --rm -d --name quotestream-redis -p 6379:6379 redis:7-alpine

.PHONY: tf-plan
tf-plan: ## Plano do Terraform
	terraform -chdir=deploy/terraform plan

.PHONY: tf-apply
tf-apply: ## Aplica o Terraform
	terraform -chdir=deploy/terraform apply
