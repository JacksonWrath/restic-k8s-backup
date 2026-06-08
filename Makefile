SHELL := /bin/bash

GO ?= go
GOCACHE := $(CURDIR)/.cache/go-build
GOMODCACHE := $(CURDIR)/.cache/go-mod
GOENV := GOCACHE=$(GOCACHE) GOMODCACHE=$(GOMODCACHE)
BIN_DIR := $(CURDIR)/bin
BIN := $(BIN_DIR)/backup-orchestrator

.PHONY: all build unit-test e2e test clean

all: test

build:
	mkdir -p "$(GOCACHE)" "$(GOMODCACHE)" "$(BIN_DIR)"
	$(GOENV) $(GO) build -o "$(BIN)" ./cmd/backup-orchestrator

unit-test:
	mkdir -p "$(GOCACHE)" "$(GOMODCACHE)"
	$(GOENV) $(GO) test ./...

e2e:
	./jsonnet/environments/minikube/run-e2e.sh

test: build unit-test e2e

clean:
	rm -rf "$(BIN_DIR)" "$(CURDIR)/.cache"
