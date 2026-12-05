GO ?= go
# Tectonic: an explicit TECTONIC=..., else the first one found on PATH or in a
# usual install location. Empty when none is found; `make latex` then explains.
TECTONIC_CANDIDATES := /opt/homebrew/bin/tectonic /usr/local/bin/tectonic \
	$(HOME)/.cargo/bin/tectonic /Applications/ChatGPT.app/Contents/Resources/tectonic/tectonic
TECTONIC ?= $(or $(shell command -v tectonic 2>/dev/null),$(firstword $(wildcard $(TECTONIC_CANDIDATES))))
TEX_TOOLS := $(CURDIR)/docs/tex/build/tools
BIN := bin
CMDS := agent analyze demo-server gateway labrun runcheck slow-sink socks5-connect tcpcheck workload

.PHONY: all build lab-build latex test race vet fmt check clean demo tidy cover

all: check build

build:
	$(GO) build -o $(BIN)/ ./cmd/...

lab-build:
	deploy/lab.sh build

latex:
	@if [ -z "$(TECTONIC)" ] || [ ! -x "$(TECTONIC)" ]; then \
		echo "make latex: Tectonic not found (looked on PATH and in: $(TECTONIC_CANDIDATES))." >&2; \
		echo "Install it (macOS: brew install tectonic) or pass TECTONIC=/path/to/tectonic." >&2; \
		exit 1; \
	fi
	@if [ -x "$(TEX_TOOLS)/tectonic-biber" ] && [ ! -e "$(TEX_TOOLS)/biber" ]; then \
		ln -s tectonic-biber "$(TEX_TOOLS)/biber"; \
	fi
	@if ! PATH="$(TEX_TOOLS):$$PATH" command -v biber >/dev/null 2>&1; then \
		echo "make latex: Biber not found on PATH or as $(TEX_TOOLS)/tectonic-biber." >&2; \
		echo "It must match Tectonic's biblatex version; see AGENTS.md." >&2; \
		exit 1; \
	fi
	mkdir -p docs/tex/build
	PATH="$(TEX_TOOLS):$$PATH" "$(TECTONIC)" --untrusted --keep-logs --outdir docs/tex/build docs/tex/main.tex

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
	rm -rf $(BIN) experiments/out .tls docs/tex/build
