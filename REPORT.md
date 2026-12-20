# FakeDNS pool and lookup audit

Base `109e8d55`, Go 1.27.1. Changes are confined to `app/dns/fakedns` and this report.

- The allocator reserves one free address, skips the IPv4-mapped block inside native IPv6 pools and probes at most capacity plus one addresses per miss. Fully mapped pools retain IPv4 behavior.
- Startup is idempotent. Empty, invalid or overlapping pool sets fail before any pool becomes visible. Empty names, nil addresses and queries before startup return misses.
- Tests cover maximum capacity, family selection, forward and reverse LRU promotion, reuse after eviction, concurrent startup, shared lookups and eviction under load. The shared cache implementation is unchanged.

## Verification

On the original code, the first command reproduced the incorrect IPv4 answer, excess capacity and invalid multi-pool acceptance. The updated package passed the default and race tests.

```sh
go test -count=1 -timeout 15s -run 'TestPool(CapacityBoundaries|SkipsMappedIPv4|EvictionAndReuse)|TestMultiPoolRejectsInvalidSet/(empty|overlap|mapped)' ./app/dns/fakedns
go test -count=1 -timeout 60s ./app/dns/fakedns
go test -count=1 -timeout 2m ./app/dns/...
go test -race -count=1 -timeout 2m ./app/dns/fakedns
go test -tags yue_profile_vless ./app/dns/fakedns
go vet ./app/dns/...
golangci-lint run --no-config --new-from-rev=109e8d55 ./...
```

The Linux DNS race suite passed in `golang:1.27.1-bookworm` on arm64. The host race check includes the subsequent test cleanup lint fixes.

```sh
mkdir -p .lane
export COPYFILE_DISABLE=1
go mod vendor -o .lane/vendor
git ls-files -z > .lane/tree.list
tar -cf - --null -T .lane/tree.list resources/geoip.dat resources/geosite.dat -C .lane vendor | docker run --rm -i --cpus=4 -w /work golang:1.27.1-bookworm sh -ec 'tar -xf -; go version; go test -mod=vendor -race -count=1 -timeout 5m ./app/dns/...'
```

The asset contract, both workflow SHA-256 checks, protobuf headers, both builds and changed-line lint passed. The staged diff has zero prohibited additions.

```sh
python3 scripts/ci/check-test-assets-contract.py
awk '/^  GEOIP_SHA256:/{print $2 "  resources/geoip.dat"} /^  GEOSITE_SHA256:/{print $2 "  resources/geosite.dat"}' .github/workflows/test.yml | shasum -a 256 -c -
head -n 4 core/config.pb.go > .lane/ref.txt
find . -name "*.pb.go" ! -name "*_grpc.pb.go" -print0 | while IFS= read -r -d "" file; do cmp -s .lane/ref.txt <(head -n 4 "$file") || exit 1; done
go build ./...
go build -tags yue_profile_vless ./...
go test -timeout 1h -v ./...
go test -tags yue_profile_vless -timeout 1h ./...
go test -race -timeout 1h ./common/... ./app/dispatcher ./app/proxyman/inbound ./proxy ./transport/internet/tls
go test -race -count=1 ./transport/internet/reality/
go test -race -count=1 -timeout 5m -run '^TestVlessVisionRealityInProcessDirectCopy$' ./testing/scenarios
git diff --cached --check
git diff --cached | gitleaks stdin --redact --no-banner
```

## Baseline comparison

Both default and VLESS profile suites passed 123 packages and failed the same two. The verbose default run recorded seven skipped live storage tests. Both failures reproduced with the original FakeDNS code. Neither failing test binary depends on `app/dns/fakedns`. The fork race group passed 41 packages and failed only `TestECHDial`, with no race reports. The separate REALITY and Vision race tests passed.

- `TestUDPDNSTunnel` timed out at `proxy/dns/dns_test.go:148`, including under the short race run.
- `TestECHDial` received a malformed ECH configuration from its live lookup. The local fixture passed under the short race run.

```sh
git show 109e8d55:app/dns/fakedns/fake.go >.lane/base.go
printf '{"Replace":{"%s/app/dns/fakedns/fake.go":"%s/.lane/base.go","%s/app/dns/fakedns/fake_test.go":""}}\n' "$PWD" "$PWD" "$PWD" >.lane/baseline.json
go test -overlay=.lane/baseline.json -count=1 -timeout 1m -run '^(TestUDPDNSTunnel|TestECHDial)$' ./proxy/dns ./transport/internet/tls
go test -short -race -count=1 -timeout 2m ./proxy/dns ./transport/internet/tls
```

- `go run ./infra/vformat/main.go -mode check -pwd ./` flagged unchanged files in `proxy/dns` (`dns.go` and `dns_internal_test.go`), `proxy/hysteria/protocol.go` and `proxy/loopback/loopback.go`. The same checker passed on the two changed Go files with the root `go.mod` (`go run ./infra/vformat/main.go -mode check -pwd .lane/style`).
- `go vet ./...` reported unreachable code at `common/lua/program.go:38` and `infra/conf/xray.go:674`, and a discarded cancel function at `app/router/command/command.go:101`. All seven paths match the base.

**Parked** — Replacing an existing key in `common/cache/lru.go` can leave a stale reverse index. FakeDNS inserts only missing keys under the pool lock.
