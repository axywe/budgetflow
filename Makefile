GO ?= go
BIN := bin
CMDS := agent analyze demo-server gateway labrun runcheck slow-sink socks5-connect tcpcheck workload

.PHONY: all build lab-build test race vet fmt check clean demo tidy cover

all: check build

build:
	$(GO) build -o $(BIN)/ ./cmd/...

lab-build:
	deploy/lab.sh build

test:
	$(GO) test ./...

race:
	$(GO) test -race -timeout 300s ./...

cover:
	$(GO) test -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -1
	$(GO) tool cover -html=coverage.out -o coverage.html

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

check: fmt vet test

tidy:
	$(GO) mod tidy

demo: build
	experiments/scripts/run-local-demo.sh adaptive

clean:
	rm -rf $(BIN) experiments/out .tls
