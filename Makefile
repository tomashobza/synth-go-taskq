GOLANGCI_LINT_VERSION := v2.15.0
TASKQ_TEST_DATABASE_URL ?= postgres://taskq:taskq@localhost:5434/taskq?sslmode=disable
BIN := $(CURDIR)/bin
PKGS_NO_E2E = $(shell go list ./... | grep -v /test/e2e)

.PHONY: setup tools lint fmt fmt-check vet test test-unit test-integration test-e2e build docker-build db-up db-down clean

setup: tools
	go mod download

tools:
	GOBIN=$(BIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

lint:
	$(BIN)/golangci-lint run ./...

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	go vet ./...

test: test-unit

# Integration tests skip themselves when TASKQ_TEST_DATABASE_URL is unset.
test-unit:
	env -u TASKQ_TEST_DATABASE_URL go test -race -count=1 ./...

test-integration:
	TASKQ_TEST_DATABASE_URL="$(TASKQ_TEST_DATABASE_URL)" go test -race -count=1 $(PKGS_NO_E2E)

test-e2e:
	TASKQ_TEST_DATABASE_URL="$(TASKQ_TEST_DATABASE_URL)" go test -count=1 -v ./test/e2e/

build:
	go build -trimpath -o $(BIN)/ ./cmd/...

docker-build:
	docker build -t go-taskq:dev .

db-up:
	docker compose up -d --wait postgres

db-down:
	docker compose down -v

clean:
	rm -rf $(BIN) coverage.out
