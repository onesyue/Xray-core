# VLESS and Vision buffer audit

Base `109e8d55` · Go 1.27.1 · macOS arm64 and Linux arm64

- Vision now splits oversized input without losing the tail, sizes unpadding for coalesced frames, and releases empty buffers. Fragmented identifiers and commands survive reads. An incomplete framed read returns its data with `io.ErrUnexpectedEOF`. Direct copy waits for the entire block.
- The two directions synchronize TLS detection and snapshot padding decisions before I/O. Invalid ServerHello session lengths cannot index beyond the record.
- VLESS now rejects silent short writes and packet lengths above 65535. The first read can carry data with EOF. Framed copy preserves write errors and returns empty batches to the pool.

Before the fixes, regression tests reproduced silent short writes, a retained 8192-byte buffer, premature direct copy, a split identifier leaking into the payload, and a data race in TLS detection. Independent review caught an empty failed read flushing the outbound header. The added regression passes and the reviewer closed the finding.

## Verification

Both builds, the affected unit and race suites, the in-process direct-copy scenario under `-race`, asset hashes, protobuf headers, changed-file formatting, scoped vet, incremental lint and the staged secret scan passed. The scope check found zero prohibited additions.

| Local gate | Result |
| --- | --- |
| Default | 122 packages passed, 3 failed. Seven live storage tests skipped. |
| VLESS profile | 123 packages passed, 2 failed. All scenarios passed. |
| Supporting race suite | 40 packages passed. Only `TestECHDial` failed. No race reported. |

Both full suites failed `TestUDPDNSTunnel` and `TestECHDial`. Default also timed out on the Chrome case of `TestVlessRealityFingerprints`. That test passed in isolation on the base and candidate. The initial timeout remains unexplained.

### Commands run from the repository root

The two pinned workflow assets were downloaded into `resources/`. The larger download required ranged requests. Commands below use the staged Go files and a temporary `.lane/` directory.

```sh
mkdir -p .lane
python3 scripts/ci/check-test-assets-contract.py
sed -n '61,68p' .github/workflows/test.yml | sed 's/ref.txt/.lane\/ref.txt/g' | bash -euo pipefail
awk '/^  GEOSITE_SHA256: / {print $2 "  resources/geosite.dat"} /^  GEOIP_SHA256: / {print $2 "  resources/geoip.dat"}' .github/workflows/test.yml | shasum -a 256 -c
go build ./...
go build -tags yue_profile_vless ./...
go test -count=1 ./proxy ./proxy/vless/...
go test -race -count=1 ./proxy ./proxy/vless/... ./transport/internet/reality/
go test -race -count=1 -timeout 5m -run "^TestVlessVisionRealityInProcessDirectCopy$" ./testing/scenarios
go test -race -timeout 1h ./common/... ./app/dispatcher ./app/proxyman/inbound ./transport/internet/tls
go test -timeout 1h -v ./...
go test -tags yue_profile_vless -timeout 1h ./...
go vet ./proxy ./proxy/vless/...
golangci-lint run --new-from-rev=origin/master ./...
git checkout-index --prefix="$PWD/.lane/check/" -- go.mod $(git diff --cached --name-only -- '*.go')
go run ./infra/vformat/main.go -mode check -pwd .lane/check
git diff --cached --check
git diff --cached -U0 | gitleaks stdin --redact --no-banner
go test -count=1 -timeout 2m -run '^TestVlessRealityFingerprints$' ./testing/scenarios
```

Linux verification used the module's dependencies in a temporary vendor directory. All affected packages with tests passed under the race detector.

```sh
go mod vendor -o .lane/vendor
mkdir -p .lane/gocache
docker run --rm -v "$PWD:/src:ro" -v "$PWD/.lane/gocache:/gocache" -w /build -e GOCACHE=/gocache -e TZ=UTC golang:1.27.1-bookworm bash -ec 'cp -R /src/{go.mod,go.sum,app,common,core,features,infra,main,proxy,testing,transport} .; ln -s /src/.lane/vendor vendor; go test -mod=vendor -race -count=1 ./proxy ./proxy/vless/...'
```

## Baseline findings

- `go run ./infra/vformat/main.go -mode check -pwd ./` flagged the first four files in the comparison below.
- `go vet ./...` reported unreachable code in `common/lua/program.go:38` and `infra/conf/xray.go:674`, and a discarded cancel function in `app/router/command/command.go:101`.
- `TestUDPDNSTunnel` timed out at `proxy/dns/dns_test.go:148`. The base overlay reproduced the timeout and invalid UDP remote address. It also reproduced the missing ECH DNS record at `transport/internet/tls/ech_test.go:131`. No changes were made to those packages.

```sh
git diff --exit-code origin/master -- proxy/dns/{dns,dns_internal_test}.go proxy/hysteria/protocol.go proxy/loopback/loopback.go common/lua/program.go app/router/command/command.go infra/conf/xray.go
mkdir -p .lane/base
git archive origin/master $(git diff --cached --name-only --diff-filter=M -- '*.go') | tar -x -C .lane/base
python3 -c 'import json,pathlib as p; d=p.Path(".lane/base").resolve(); print(json.dumps({"Replace":{str(f.relative_to(d)):str(f) for f in d.rglob("*.go")}}))' > .lane/base.json
go test -overlay=.lane/base.json -count=1 -run '^TestUDPDNSTunnel$' ./proxy/dns
python3 -c 'import json,pathlib as p; d=p.Path(".lane/base").resolve(); print(json.dumps({"Replace":{str(p.Path.cwd()/f.relative_to(d)):str(f) for f in d.rglob("*.go")}}))' > .lane/absolute.json
GOFLAGS="-overlay=$PWD/.lane/absolute.json" go test -count=1 -timeout 2m -run '^(TestVlessRealityFingerprints|TestECHDial)$' ./testing/scenarios ./transport/internet/tls
```
