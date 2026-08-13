.POSIX:
.PHONY: build test race vet fmt core-deps demo demo-coordinator secrets secrets-canary check clean

build:
	go build -o bin/veil ./cmd/veil

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt needed on:"; echo "$$unformatted"; exit 1; \
	fi

# The file-based core and the CLI stay stdlib-only; only the coordinator is
# allowed to reach the SQLite driver. This is the claim the README makes, so
# it is a build failure rather than a convention.
core-deps:
	@leaked=$$(go list -deps ./veil/... ./detect/... \
		| grep -v '^github.com/Afterlife8191/veil-public' \
		| grep -E '^[a-z0-9.-]+\.[a-z]{2,}/' || true); \
	if [ -n "$$leaked" ]; then \
		echo "the stdlib-only core gained a dependency:"; echo "$$leaked"; exit 1; \
	fi; \
	echo "core (veil, detect) is stdlib-only"

# Scans the working tree and the full git history. .gitleaks.toml allowlists
# this repository's synthetic detector vectors; secrets-canary proves that
# allowlist would still let a real credential through.
secrets:
	gitleaks detect --source . --redact --no-banner
	gitleaks detect --source . --no-git --redact --no-banner

secrets-canary:
	@sh tools/secrets-canary.sh

demo:
	@sh demo/demo.sh

demo-coordinator:
	@sh demo/coordinator-demo.sh

check: fmt vet core-deps test race demo demo-coordinator

clean:
	rm -rf bin
