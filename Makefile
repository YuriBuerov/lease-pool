GO ?= go

.PHONY: all check fmt vet test race stress cover

all: check

## check: everything below; the full pre-merge gate
check: fmt vet test race stress

## fmt: fail if any file is not gofmt-formatted
fmt:
	@out="$$(gofmt -l .)"; \
	if [ -n "$$out" ]; then \
		echo "gofmt needed on:"; echo "$$out"; exit 1; \
	fi

## vet: static analysis
vet:
	$(GO) vet ./...

## test: plain test run
test:
	$(GO) test ./...

## race: race detector at 1 and 4 CPUs
race:
	$(GO) test -race -cpu=1,4 ./...

## stress: race detector, 100 repetitions (~40s)
stress:
	$(GO) test -race -count=100 ./...

## cover: statement coverage summary
cover:
	$(GO) test -cover ./...
