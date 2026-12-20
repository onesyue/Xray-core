# Mux session cleanup

Base `origin/master` at `109e8d55`. Scope is `common/mux` and the buffer adapters used by mux.

- Worker shutdown cancels the dialer, interrupts blocked reads and stops the idle ticker. Client and server retain their 16 s and 60 s intervals. An atomic snapshot covers each idle check.
- Cancellation releases ordinary sessions through timeout and endpoint wrappers. Timeout-only sessions retain their independent lifetime.
- Registration publishes the transfer type before dispatch, rejects duplicate owners and skips live IDs on 16-bit rollover. The activity count now uses 32 bits.
- Extended UDP (XUDP) handoff waits for the old read outside the manager locks and drains a pending end-of-file signal before reuse.

## Verification

Cancellation and duplicate-owner regressions failed before the fix. Independent review confirmed the handoff and ownership fixes. Both builds, CI asset and protobuf checks, REALITY and Vision race checks passed. After the lint cleanup, both affected packages passed default and profile tests, race tests on macOS and Linux, scoped vet, gopls and incremental lint. The staged secret scan and scope check passed. The focused race suite passed ten iterations.

**Repository-wide gates remain red.** Each failure below reproduced on `109e8d55` with the edited files restored in a Go overlay or extracted for formatting.

| Gate | Result |
| --- | --- |
| Default suite | 123 packages passed. `TestUDPDNSTunnel` timed out at `proxy/dns/dns_test.go:148` and `TestECHDial` lacked a valid external ECH configuration. Seven live storage tests skipped. |
| VLESS profile | 122 packages passed. Same two failures plus an external request ending in EOF in `TestDomainSniffing`. |
| Fork race suite | 41 packages passed. Only `TestECHDial` failed. Its local fixture passed under `-race -short`. |
| Additional Linux checks | `./proxy` passed under race detection. The UDP DNS timeout reproduced. |
| Vet | Unreachable code in `common/lua/program.go:38` and `infra/conf/xray.go:674`. Discarded cancellation in `app/router/command/command.go:101`. |
| Format | Unchanged failures in `proxy/dns/{dns.go,dns_internal_test.go}`, `proxy/hysteria/protocol.go` and `proxy/loopback/loopback.go`. Changed files passed. |

Parked for separate review: `IncrementalWorkerPicker.pickInternal` returns the old index after swapping workers in `common/mux/client.go`. Selection policy is unchanged.

## Commands

Go 1.27.1 on macOS arm64. The pinned test assets were fetched with GitHub CLI and verified against both workflow SHA-256 values. Temporary inputs under `.lane` included a Go overlay that restored the five source files and omitted the new test, plus an export of the four format failures and `go.mod` for the baseline comparison.

```bash
python3 scripts/ci/check-test-assets-contract.py
mkdir -p .lane
head -n 4 core/config.pb.go > .lane/ref.txt
find . -name '*.pb.go' ! -name '*_grpc.pb.go' -print0 | while IFS= read -r -d '' file; do
  cmp -s .lane/ref.txt <(head -n 4 "$file") || { echo "Header mismatch in $file"; exit 1; }
done
go test -race -timeout 30s -count=10 ./common/mux -run 'Test(IdleClient|ServerCancellation|ClientSessionCancellation|SessionIDOwnership|XUDPDetach)'
docker run --rm -v "$PWD:/src:ro" -w /src -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -e GOPROXY=off -e TZ=UTC golang:1.27.1-bookworm go test -race -count=1 -timeout 5m ./common/mux ./common/buf
go build ./...
go build -tags yue_profile_vless ./...
go test -timeout 1h -v ./...
go test -tags yue_profile_vless -timeout 1h ./...
go test -race -timeout 1h ./common/... ./app/dispatcher ./app/proxyman/inbound ./proxy ./transport/internet/tls
go test -race -count=1 ./transport/internet/reality/
go test -race -count=1 -timeout 5m -run '^TestVlessVisionRealityInProcessDirectCopy$' ./testing/scenarios
docker run --rm -v "$PWD:/src:ro" -w /src -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -e GOPROXY=off -e TZ=UTC golang:1.27.1-bookworm go test -race -count=1 -timeout 2m ./proxy ./proxy/dns
mkdir -p .lane/base
git archive 109e8d55 common/mux/{client,session,server}.go common/buf/{io,override}.go | tar -x -C .lane/base
python3 - <<'PY_OVERLAY'
from pathlib import Path
import json
base = Path('.lane/base')
files = [f.relative_to(base) for f in base.rglob('*.go')] + [Path('common/mux/lifecycle_test.go')]
Path('.lane/base.json').write_text(json.dumps({"Replace": {str(f.absolute()): str((base/f).absolute()) if (base/f).exists() else "" for f in files}}))
PY_OVERLAY
go test -overlay=.lane/base.json -count=1 -timeout 45s -run '^TestUDPDNSTunnel$' ./proxy/dns
go test -overlay=.lane/base.json -count=1 -timeout 45s -run '^TestECHDial$' ./transport/internet/tls
GOFLAGS="-overlay=$PWD/.lane/base.json" go test -tags yue_profile_vless -count=1 -timeout 90s -run '^TestDomainSniffing$' ./testing/scenarios
go test -race -short -count=1 -timeout 1m -run '^TestECHDial$' ./transport/internet/tls
go test -count=1 -timeout 2m ./common/mux ./common/buf
go test -tags yue_profile_vless -count=1 -timeout 2m ./common/mux ./common/buf
go test -race -count=1 -timeout 2m ./common/mux ./common/buf
go vet ./...
go vet -overlay=.lane/base.json ./common/lua ./app/router/command ./infra/conf
go vet ./common/mux ./common/buf
golangci-lint run --new-from-rev=109e8d55 --timeout=5m ./common/mux ./common/buf
go run ./infra/vformat/main.go -mode check -pwd ./
git archive 109e8d55 go.mod proxy/dns/dns_internal_test.go proxy/loopback/loopback.go proxy/hysteria/protocol.go proxy/dns/dns.go | tar -x -C .lane/base
go run ./infra/vformat/main.go -mode check -pwd .lane/base
gopls check $(git diff --cached --name-only -- '*.go')
git diff --cached --name-only -- '*.go' | xargs gofmt -l
git diff --cached --name-only -- '*.go' | xargs gofumpt -l
git diff --cached --check
gitleaks git --pre-commit --staged --redact
```
