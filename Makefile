.PHONY: check-go vet test test-race build run

check-go:
	@go version

vet:
	go vet ./...

test:
	go test -v ./...

test-race:
	go test -race -v ./...

build:
	mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/server ./cmd/server
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/seedgen ./cmd/seedgen

run:
	go run ./cmd/server
