.PHONY: test test-coverage build custom-columns

# build stamps the binary with the most recent release tag (no tags yet →
# the binary reports "(devel)", same as a plain go build/install) and the
# build's wall-clock time (version.BuildTime; a plain go build falls back
# to the VCS stamp's commit time).
build:
	go build -ldflags "-X github.com/daedalus-garage/wings/internal/version.ldflagsVersion=$$(git describe --tags --abbrev=0 2>/dev/null) -X github.com/daedalus-garage/wings/internal/version.ldflagsBuildTime=$$(date -u +%Y-%m-%dT%H:%M:%SZ)" ./cmd/wings

test: test-coverage 

# -race -count=1: identical semantics to master CI (`.github/workflows/
# ci.yml` runs this same `make test`). The
# wings suite gate resolves through `make test` (detectedTestCommand),
# so the gate's evidence is race-true and uncached — gate-green means
# CI-green; a cached (count-default) pass is vacuous evidence and has
# already let a -race-only failure land on master.
test-coverage:
	go test -race -count=1 -coverprofile=coverage.out ./... 
	go tool cover -func=coverage.out
	@echo "coverage.out written; run 'go tool cover -html=coverage.out' for a browser view"

# custom-columns registers the visibility search attributes the pipeline
# upserts (internal/workflows visibilityChangeID: WingsStatus keyword,
# LastActivityAt datetime, WingsDependsOn keyword; dependencyWakeupChangeID:
# WingsStartedAt datetime; startRun's run-identity stamp: WingsTaskFile
# keyword, WingsRepo keyword, WingsLabyrinthTask keyword) on the default
# namespace. The list-guard makes the rule idempotent — an already-registered
# attribute is left alone rather than erroring, so repeated calls are safe.
custom-columns:
	@temporal operator search-attribute list --namespace default | grep -qw WingsStatus || temporal operator search-attribute create --namespace default --name WingsStatus --type Keyword
	@temporal operator search-attribute list --namespace default | grep -qw LastActivityAt || temporal operator search-attribute create --namespace default --name LastActivityAt --type Datetime
	@temporal operator search-attribute list --namespace default | grep -qw WingsDependsOn || temporal operator search-attribute create --namespace default --name WingsDependsOn --type Keyword
	@temporal operator search-attribute list --namespace default | grep -qw WingsStartedAt || temporal operator search-attribute create --namespace default --name WingsStartedAt --type Datetime
	@temporal operator search-attribute list --namespace default | grep -qw WingsTaskFile || temporal operator search-attribute create --namespace default --name WingsTaskFile --type Keyword
	@temporal operator search-attribute list --namespace default | grep -qw WingsRepo || temporal operator search-attribute create --namespace default --name WingsRepo --type Keyword
	@temporal operator search-attribute list --namespace default | grep -qw WingsLabyrinthTask || temporal operator search-attribute create --namespace default --name WingsLabyrinthTask --type Keyword
