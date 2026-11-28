.PHONY: *

.PHONY: test
test:
	go clean -testcache && go test -race ./...

.PHONY: lint
lint:
	golangci-lint run ./...
