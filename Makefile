-include .env
export

TEST_DB = postgres://blinkut:blinkut@localhost:5433/postgres?sslmode=disable

.PHONY: up down test inventory

up: ## start the local database
	docker compose up -d --wait

down: ## stop it, keeping the data
	docker compose down

test: up ## run every test, each against its own empty database
	TEST_DATABASE_URL="$(TEST_DB)" go test -race -count=1 ./...

inventory: ## run the inventory service
	go run ./cmd/inventory
