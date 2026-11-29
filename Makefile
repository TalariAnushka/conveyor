.PHONY: build test test-race up down chaos load lint

build:
	go build -o bin/ ./cmd/...

test:            ## needs Redis on localhost:6379 (or REDIS_TEST_ADDR)
	go test ./...

test-race:
	go test -race -count=1 ./...

lint:
	gofmt -l . && go vet ./...

up:
	docker compose up --build -d

down:
	docker compose down -v

chaos:
	./scripts/chaos.sh

load:
	go run ./cmd/loadgen -url http://localhost:8080 -n 10000 -c 50
