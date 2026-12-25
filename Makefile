-include .env
export

TEST_DB = postgres://blinkut:blinkut@localhost:5433/postgres?sslmode=disable

.PHONY: up down test inventory checkout payments gateway catalog notifier

up: ## start the local database
	docker compose up -d --wait
	@for db in checkout payments notifications; do \
		docker compose exec -T postgres psql -qtA -U blinkut -d postgres -c "SELECT 1 FROM pg_database WHERE datname = '$$db'" | grep -q 1 \
		|| docker compose exec -T postgres createdb -U blinkut $$db; done

down: ## stop it, keeping the data
	docker compose down

test: up ## run every test, each against its own empty database
	TEST_DATABASE_URL="$(TEST_DB)" TEST_KAFKA_BROKERS=localhost:19092 TEST_REDIS_URL=redis://localhost:6380/1 \
		go test -race -count=1 -parallel 4 ./...

inventory: ## run the inventory service
	go run ./cmd/inventory

checkout: ## run the checkout service
	go run ./cmd/checkout

payments: ## run the mock payment provider
	go run ./cmd/payments

gateway: ## run the public API
	go run ./cmd/gateway

catalog: ## run the catalog
	go run ./cmd/catalog

notifier: ## run the notification worker
	go run ./cmd/notifier
