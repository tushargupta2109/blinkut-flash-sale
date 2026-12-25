-include .env
export

TEST_DB = postgres://blinkut:blinkut@localhost:5433/inventory_test?sslmode=disable

.PHONY: up down test inventory

up: ## start the local database
	docker compose up -d --wait

down: ## stop it, keeping the data
	docker compose down

test: up ## run every test, against a separate test database
	@docker compose exec -T postgres createdb -U blinkut inventory_test 2>/dev/null || true
	TEST_DATABASE_URL="$(TEST_DB)" go test -race -count=1 ./...

inventory: ## run the inventory service
	go run ./cmd/inventory
