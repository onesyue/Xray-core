# Stats snapshots and registration

Base `314b787e` on `origin/master`. The final marker identifies the signed implementation commit. A second signed commit adds this report.

- Named reads and resets hold the registry read lock through the load or swap. Each reset returns the previous value of one counter. Multi-counter queries sample counters individually. User traffic resets only touch matching online users.
- Removal retires a managed channel under its lifecycle lock. A stale subscriber cannot restart it. Ordinary close and restart still work while registered. Tests cover duplicate registrations, replacement, delivery and conservation of increments across concurrent resets.

## Verification

Regression tests reproduced the short-name panic and stale channel restart. Independent review caught a lookup override bypass. Its regression failed before restricting the optimized path to the concrete manager and passed after the fix. Review closed.

Go 1.27.1 passed all three packages on macOS arm64 in normal, profile and race builds and on Linux arm64 under the race detector in UTC. Focused race tests passed 20 runs. The command package was rechecked after the review fix. Vet, incremental lint, staged formatting, asset and protobuf checks, diff and secret checks passed. Go language server diagnostics reported only existing `interface{}` hints.

**Parked** — Repository-wide formatting flags the same seven untouched files recorded in `a0efa804:REPORT.md`. The baseline comparison below confirms those files and formatter inputs are unchanged.

## Commands

```sh
mkdir -p .lane-w10
go test -count=1 -run '^TestUserTrafficResetScope$' ./app/stats/command
go test -count=1 -timeout 30s -run '^Test(ConcurrentRegisterAndReplace|RemovedChannelCannotRestart)$' ./app/stats
go test -race -count=1 -timeout 1m -run '^Test(UserTrafficResetScope|ConcurrentStatsReset|ConcurrentRegisterAndReplace|RemovedChannelCannotRestart)$' ./app/stats/...
gofmt -w app/stats/{channel,stats,stats_test,counter_test}.go app/stats/command/{command,command_test}.go
go test -count=1 -timeout 2m ./app/stats/... ./features/stats
go test -tags yue_profile_vless -count=1 -timeout 2m ./app/stats/... ./features/stats
go test -race -count=1 -timeout 2m ./app/stats/... ./features/stats
go test -race -count=20 -timeout 2m -run '^Test(SnapshotCounterDuringReplacement|ConcurrentRegisterAndReplace|RemovedChannelCannotRestart|UserTrafficResetScope|ConcurrentStatsReset|GetStats)$' ./app/stats/...
docker run --rm -v "$PWD:/src:ro" -w /src -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -e GOPROXY=off -e TZ=UTC golang:1.27.1-bookworm go test -race -count=1 -timeout 2m ./app/stats/... ./features/stats
go test -count=1 -run '^TestGetStatsHonorsLookupOverride$' ./app/stats/command
gofmt -w app/stats/command/{command,command_test}.go && git add -- app/stats/channel.go app/stats/stats.go app/stats/stats_test.go app/stats/counter_test.go app/stats/command/command.go app/stats/command/command_test.go
go test -count=1 -timeout 2m ./app/stats/command
go test -tags yue_profile_vless -count=1 -timeout 2m ./app/stats/command
go test -race -count=1 -timeout 2m ./app/stats/command
go test -race -count=20 -timeout 2m -run '^Test(UserTrafficResetScope|ConcurrentStatsReset|GetStats|GetStatsHonorsLookupOverride)$' ./app/stats/command
docker run --rm -v "$PWD:/src:ro" -w /src -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -e GOPROXY=off -e TZ=UTC golang:1.27.1-bookworm go test -race -count=1 -timeout 2m ./app/stats/command
go vet ./app/stats/... ./features/stats
golangci-lint run --new-from-rev=314b787e --timeout=5m ./app/stats/... ./features/stats
python3 scripts/ci/check-test-assets-contract.py
head -n 4 core/config.pb.go > .lane-w10/ref.txt
find . -name '*.pb.go' ! -name '*_grpc.pb.go' -print0 | while IFS= read -r -d '' file; do cmp -s .lane-w10/ref.txt <(head -n 4 "$file") || { echo "$file"; exit 1; }; done
git diff --cached --name-only -- '*.go' | xargs gofmt -l
git diff --cached --name-only -- '*.go' | xargs gofumpt -l
go run ./infra/vformat/main.go -mode check -pwd ./
git diff --exit-code 244258db -- go.mod infra/vformat app/dispatcher/{default_test,stats}.go app/dns/hosts_test.go proxy/dns/{dns,dns_internal_test}.go proxy/loopback/loopback.go proxy/hysteria/protocol.go
mkdir -p .lane-w10/changed
git checkout-index --prefix="$PWD/.lane-w10/changed/" -- go.mod $(git diff --cached --name-only -- '*.go')
go run ./infra/vformat/main.go -mode check -pwd .lane-w10/changed
git diff --cached --check
gitleaks git --pre-commit --staged --redact
git commit -S -m "fix(stats): pin counter resets and prevent removed channels from restarting" -m "Keep a named read or swap inside the registry read lock. Match user traffic before draining counters and respect lookup overrides. Retire channels under their lifecycle lock when the manager removes them. Cover replacement, concurrent resets and stale subscribers with race tests."
git verify-commit HEAD
git add -- REPORT.md
git diff --cached --check
gitleaks git --pre-commit --staged --redact
git commit -S -m "docs(stats): record snapshot and registry verification"
git verify-commit HEAD
git diff --check 314b787e..HEAD
git push --set-upstream origin HEAD:refs/heads/lane/codex-xray-w10-stats-counter-snapshot
git ls-remote --heads origin refs/heads/lane/codex-xray-w10-stats-counter-snapshot
```

LANE-DONE aa1bf0bc53dbb2c959583c1c66a65f78ac3f79f9
