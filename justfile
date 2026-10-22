# Show available recipes.
default: help

# List available recipes and descriptions.
help:
    @just --list

# Run static checks, linters, and unit tests.
test: test-static test-lint test-unit test-race

# Run unit tests across all packages.
test-unit:
    go test ./...

# Run unit tests with Go's race detector.
test-race:
    go test -race ./...

# Run golangci-lint, nilaway, and testifylint.
test-lint:
    go tool golangci-lint run ./...
    go tool nilaway -include-pkgs="github.com/rectanglehq/parallel-consumer-go" ./...
    go tool testifylint ./...

# Run go-compiles, go vet, and vulnerability checks.
test-static: test-vuln
    go tool go-compiles ./...
    go vet ./...

# Check reachable dependencies against the Go vulnerability database.
test-vuln:
    go tool govulncheck ./...

# Generate and display a test coverage report.
test-cov:
    go test -coverprofile=coverage.out ./...
    go tool cover -html=coverage.out -o coverage.html
    go tool cover -func=coverage.out

# Run the checks used in CI.
test-ci: test-static test-lint test-unit test-race

# Install development tools into the Go module.
install-tools:
    go get -tool github.com/palantir/go-compiles@latest
    go get -tool github.com/Antonboom/testifylint@latest
    go get -tool github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
    go get -tool go.uber.org/nilaway/cmd/nilaway@latest
    go get -tool go.uber.org/mock/mockgen@latest
    go get -tool golang.org/x/vuln/cmd/govulncheck@latest
