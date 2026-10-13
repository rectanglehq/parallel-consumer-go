# Show available recipes.
default: help

# List available recipes and descriptions.
help:
    @just --list

# Run static checks, linters, and unit tests.
test: test-static test-lint test-unit

# Run unit tests across all packages.
test-unit:
    go test ./...

# Run golangci-lint, nilaway, and testifylint.
test-lint:
    go tool golangci-lint run ./...
    go tool nilaway -include-pkgs="github.com/rectanglehq/parallel-consumer-go" ./...
    go tool testifylint ./...

# Run go-compiles and go vet.
test-static:
    go tool go-compiles ./...
    go vet ./...

# Generate and display a test coverage report.
test-cov:
    go test -coverprofile=coverage.out ./...
    go tool cover -html=coverage.out -o coverage.html
    go tool cover -func=coverage.out

# Run the checks used in CI.
test-ci: test-static test-lint test-unit

# Install development tools into the Go module.
install-tools:
    go get -tool github.com/palantir/go-compiles@latest
    go get -tool github.com/Antonboom/testifylint@latest
    go get -tool github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
    go get -tool go.uber.org/nilaway/cmd/nilaway@latest
    go get -tool go.uber.org/mock/mockgen@latest
