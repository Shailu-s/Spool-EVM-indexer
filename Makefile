.PHONY: build run test tidy docker up down

build:
	go build -o bin/spool ./cmd/spool

run: build
	./bin/spool

test:
	go test -race ./...

tidy:
	go mod tidy

docker:
	docker compose build

up:
	docker compose up --build

down:
	docker compose down
