.PHONY: docker-up docker-down run-server run-worker build

docker-up:
	docker compose up -d

docker-down:
	docker compose down

run-server:
	go run ./cmd/server

run-worker:
	go run ./cmd/worker

build:
	go build -o bin/server ./cmd/server
	go build -o bin/worker ./cmd/worker
