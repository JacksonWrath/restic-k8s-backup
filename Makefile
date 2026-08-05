SHELL := /bin/bash

GO ?= go
GOCACHE := $(CURDIR)/.cache/go-build
GOMODCACHE := $(CURDIR)/.cache/go-mod
GOENV := GOCACHE=$(GOCACHE) GOMODCACHE=$(GOMODCACHE)
BIN_DIR := $(CURDIR)/bin
BIN := $(BIN_DIR)/backup-orchestrator

.PHONY: all build unit-test restic-integration e2e e2e-next-infra-smoke e2e-next-scenario test clean

all: test

build:
	mkdir -p "$(GOCACHE)" "$(GOMODCACHE)" "$(BIN_DIR)"
	$(GOENV) $(GO) build -o "$(BIN)" ./cmd/backup-orchestrator

unit-test:
	mkdir -p "$(GOCACHE)" "$(GOMODCACHE)"
	$(GOENV) $(GO) test ./...

# This is intentionally a hard Docker gate: integration coverage must execute
# against the project’s combined image and must never turn an unavailable
# Docker daemon, image build, or Restic binary into a skipped test.
restic-integration:
	command -v docker >/dev/null
	docker build --tag restic-k8s-backup:restic-integration .
	docker image inspect restic-k8s-backup:restic-integration >/dev/null
	docker run --rm --entrypoint /usr/local/bin/restic restic-k8s-backup:restic-integration version | grep -F 'restic 0.18.1'
	mkdir -p "$(GOCACHE)" "$(GOMODCACHE)"
	RESTIC_INTEGRATION_IMAGE=restic-k8s-backup:restic-integration $(GOENV) $(GO) test -count=1 -tags=resticintegration ./internal/restic -run '^TestRealRestic'

e2e:
	./jsonnet/environments/minikube/run-e2e.sh

# Temporary replacement-harness entry points. E0 deliberately makes valid
# invocations fail as not implemented before they can mutate a cluster.
e2e-next-infra-smoke:
	python3 ./jsonnet/environments/minikube/run-e2e-next.py infra-smoke

e2e-next-scenario:
	@test -n "$(E2E_SCENARIO)" || { echo 'E2E_SCENARIO is required' >&2; exit 2; }
	python3 ./jsonnet/environments/minikube/run-e2e-next.py scenario "$(E2E_SCENARIO)"

test: build unit-test e2e

clean:
	rm -rf "$(BIN_DIR)" "$(CURDIR)/.cache"
