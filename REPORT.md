# Outbound dial deadlines and dual-stack fallback

Base `244258db` on `origin/master`. The final marker identifies the signed implementation commit. A separate signed commit adds this report.

- Outbound callers pass the same deadline through DNS and context-aware dial adapters. Failed or late connections are closed before statistics wrapping or retry. Legacy adapters without context support still run synchronously until they return. Existing bounded parallel DNS cache fills may outlive the caller.
- DNS results are screened for usable addresses in the requested family before fallback or racing. A single usable answer goes straight to the dialer. UDP resolution honors the caller context, source family and IPv6 zone.

## Verification

The initial regression run reproduced lost deadlines, leaked partial connections, a second query after cancellation and rejection of a single valid fallback. Review also caught a zero timeout on the implicit local resolver. Its regression test failed before sharing the existing four-second default. Both review findings were closed.

Go 1.27.1 passed all six affected packages on macOS arm64 in normal, profile and race builds, and under the race detector on Linux arm64 in UTC. The focused race run passed ten times across four packages with matching tests. Vet, incremental lint, staged formatting, asset and protobuf checks, diff checks and the staged secret scan passed. The gopls command-line check reported one existing benchmark hint. The diff added no excluded references.

```sh
mkdir -p .lane-w9
go test -count=1 -timeout 30s -run '^Test(RaceDialAdapterDeadline|TransportDialOwnership|DialSystemDNSFallback)$' ./transport/internet
go test -count=1 -run '^TestDefaultLocalDNSContext$' ./app/dns
go test -count=1 -timeout 2m ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
go test -tags yue_profile_vless -count=1 -timeout 2m ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
go test -race -count=1 -timeout 2m ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
go test -race -count=10 -timeout 1m -run '^Test(RaceDialAdapterDeadline|TransportDialOwnership|DialSystemDNSFallback|DialSystemDNSDeadline|UDPAddressSelection|UDPDialCanceledBeforeListen|OutboundWith.*StatCounter|FreedomUnclaimedDial|OutboundLookupContext|DefaultLocalDNSContext)$' ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
docker run --rm -v "$PWD:/src:ro" -w /src -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -e GOPROXY=off -e TZ=UTC golang:1.27.1-bookworm go test -race -count=1 -timeout 2m ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
go vet ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
golangci-lint run --new-from-rev=244258db --timeout=5m ./transport/internet ./app/proxyman/outbound ./proxy/freedom ./features/dns ./features/dns/localdns ./app/dns
gopls check $(git diff --cached --name-only -- '*.go')
python3 scripts/ci/check-test-assets-contract.py
head -n 4 core/config.pb.go > .lane-w9/ref.txt
find . -name '*.pb.go' ! -name '*_grpc.pb.go' -print0 | while IFS= read -r -d '' file; do cmp -s .lane-w9/ref.txt <(head -n 4 "$file") || { echo "$file"; exit 1; }; done
git diff --cached --name-only -- '*.go' | xargs gofmt -l
git diff --cached --name-only -- '*.go' | xargs gofumpt -l
mkdir -p .lane-w9/changed
git checkout-index --prefix="$PWD/.lane-w9/changed/" -- go.mod $(git diff --cached --name-only -- '*.go')
go run ./infra/vformat/main.go -mode check -pwd .lane-w9/changed
git diff --cached --check
gitleaks git --pre-commit --staged --redact
```

## Parked

Repository-wide formatting failed on seven unchanged files. The exported base reproduced the identical list. No unrelated files were reformatted.

```sh
go run ./infra/vformat/main.go -mode check -pwd ./
mkdir -p .lane-w9/base && git archive 244258db go.mod app/dispatcher/{default_test,stats}.go app/dns/hosts_test.go proxy/dns/{dns,dns_internal_test}.go proxy/loopback/loopback.go proxy/hysteria/protocol.go | tar -x -C .lane-w9/base && go run ./infra/vformat/main.go -mode check -pwd .lane-w9/base
```

LANE-DONE 8eb4288903e424f0c28cf8ddb8cddea209c9d845
