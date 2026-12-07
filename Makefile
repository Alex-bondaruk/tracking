.PHONY: build test vet fuzz run-tracker run-worker clean test-integration up down logs clean-volumes

FUZZTIME ?= 30s

build:
	go build -o bin/ ./cmd/...

test:
	go test ./...

vet:
	go vet ./...

# Needs RabbitMQ and ClickHouse, see README.md for the docker commands.
# TRACKER_TEST_RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672/ TRACKER_TEST_CLICKHOUSE_ADDR=127.0.0.1:9000 make test-integration
test-integration:
	go test -tags=integration -race -count=1 ./...

fuzz:
	go test ./internal/app/link -run='^$$' -fuzz='^FuzzDecode$$' -fuzztime=$(FUZZTIME)
	go test ./internal/app/link -run='^$$' -fuzz='^FuzzDecodeEncodings$$' -fuzztime=$(FUZZTIME)
	go test ./internal/adapter/in/httpapi -run='^$$' -fuzz='^FuzzTruncate$$' -fuzztime=$(FUZZTIME)

run-tracker:
	go run ./cmd/tracker

run-worker:
	go run ./cmd/worker

up:
	docker compose up -d --build --wait

down:
	docker compose down

logs:
	docker compose logs -f tracker worker

clean-volumes:
	docker compose down -v

clean:
	rm -rf bin/
