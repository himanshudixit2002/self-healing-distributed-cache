.PHONY: build test run tidy docker-up docker-down lint

build:
	go build -o bin/shcache ./cmd/shcache

test:
	go test ./...

tidy:
	go mod tidy

run:
	go run ./cmd/shcache

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down -v

lint:
	go vet ./...
