.PHONY: up down test test-race lint

up:
	docker compose up -d

down:
	docker compose down

test:
	TEST_DATABASE_URL=postgres://pgq:pgq@localhost:5432/pgq go test ./...

test-race:
	TEST_DATABASE_URL=postgres://pgq:pgq@localhost:5432/pgq go test ./... -race

lint:
	go vet ./...
	gofmt -l .
