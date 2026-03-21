.PHONY: build test lint clean docker run

BINARY=smqbroker
VERSION=0.1.0

build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/$(BINARY) ./cmd/smqbroker

test:
	go test ./... -v -race

test-short:
	go test ./... -short

lint:
	go vet ./...

clean:
	rm -rf bin/
	rm -f smqbroker.db

docker:
	docker build -t slackmq:$(VERSION) .

run: build
	./bin/$(BINARY) --config smqbroker.yaml

# Python SDK
test-python:
	cd python && python -m pytest tests/ -v

test-all: test test-python
