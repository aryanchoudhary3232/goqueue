DB_URL ?= postgres://postgres:postgres@localhost:55432/goqueue?sslmode=disable

.PHONY: db test bench run dashboard lint

db:            ## start Postgres in Docker
	docker compose up -d postgres

test:          ## unit + integration tests (needs `make db`)
	GOQUEUE_TEST_DATABASE_URL="$(DB_URL)" go test -race -count=1 ./...

bench:         ## throughput benchmark
	DATABASE_URL="$(DB_URL)" go run ./cmd/bench -jobs 20000 -workers 4 -concurrency 16

dashboard:     ## build the Next.js dashboard into dashboard/out
	cd dashboard && npm ci && npm run build

run: dashboard ## API + dashboard + demo traffic on :8080
	DATABASE_URL="$(DB_URL)" DASHBOARD_DIR=dashboard/out DEMO=true go run ./cmd/goqueued

lint:
	go vet ./...
	cd dashboard && npx tsc --noEmit
