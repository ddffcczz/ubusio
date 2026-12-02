GO ?= go
FUZZTIME ?= 30s

.PHONY: all build test race vet fmt fmt-check fuzz cover ci compat bench stress apidiff

all: ci

build:
	$(GO) build ./...

test:
	$(GO) test -count=1 ./...

race:
	$(GO) test -race -count=1 ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

fmt-check:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }

# Runs every Fuzz* target in the module for FUZZTIME each.
fuzz:
	@for pkg in $$($(GO) list ./...); do \
		for f in $$($(GO) test -list '^Fuzz' $$pkg | grep '^Fuzz'); do \
			echo "== $$pkg $$f"; \
			$(GO) test -run '^$$' -fuzz "^$$f$$" -fuzztime $(FUZZTIME) $$pkg || exit 1; \
		done; \
	done

cover:
	$(GO) test -count=1 -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -1

# Format, vet, race tests and pure-Go cross-compilation for router targets.
ci:
	./scripts/ci.sh

# Tests against real ubusd/libubus of each supported release (Linux only,
# see compat/README.md).
compat:
	./compat/run.sh

# ubusio vs libubus benchmark against real ubusd (Linux only, see
# docs/benchmarks.md); prints a markdown report.
bench:
	./compat/bench.sh

# Randomized lifecycle stress under the race detector for STRESSTIME.
STRESSTIME ?= 2m
stress:
	UBUSIO_STRESS=$(STRESSTIME) $(GO) test -race -count=1 -timeout 0 -run 'TestLifecycleStress' -v .

# Exported API against the last release: only additions are accepted.
apidiff:
	./scripts/apidiff.sh
