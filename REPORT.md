# ClientHello boundary checks

Base `109e8d55`. The shared TLS and QUIC parser now validates the handshake header, nonempty vectors and the complete extension list before publishing a server name. Duplicate or empty host names and malformed trailing fields fail. Partial input retains the retry signals.

The REALITY client checks the serialized session ID span and random field before writing. Missing key shares follow the unsupported-fingerprint error path. Tests cover truncated messages, malformed fields, valid records, the exact write range and connection closure. No dependency or server-side protocol changes.

## Verification

Go 1.27.1 on macOS and Linux arm64. Linux used `golang:1.27.1-bookworm`, UTC, `GOMAXPROCS=4`, and dependencies from `go mod vendor -o .lane/vendor` copied into the disposable container.

Passed on both systems, including all four existing REALITY fingerprint cases.

```sh
go build ./...
go test -count=1 -v ./common/protocol/tls ./common/protocol/quic ./transport/internet/reality
go test -race -count=1 -timeout 5m -run '^TestVlessVisionRealityInProcessDirectCopy$' ./testing/scenarios
```

Additional local passes. The two fuzz runs completed 130,051 and 76,400 executions respectively.

```sh
go build -tags yue_profile_vless ./...
go test -race -count=1 ./common/protocol/tls ./common/protocol/quic ./transport/internet/reality
go test -race -count=1 -v ./transport/internet/reality
go test -run '^$' -fuzz '^FuzzReadClientHello$' -fuzztime=10s -parallel=2 ./common/protocol/tls
go test -run '^$' -fuzz '^FuzzClientHelloSessionID$' -fuzztime=10s -parallel=2 ./transport/internet/reality
go test -short -count=1 ./transport/internet/tls
gopls check common/protocol/tls/sniff.go common/protocol/tls/sniff_clienthello_test.go transport/internet/reality/reality.go transport/internet/reality/reality_test.go
go vet ./common/protocol/tls ./common/protocol/quic ./transport/internet/reality
golangci-lint run --new-from-rev=109e8d55 ./...
python3 scripts/ci/check-test-assets-contract.py
git diff --cached --name-only -- '*.go' | xargs gofumpt -l
git diff --cached --check
git diff --cached | gitleaks stdin --redact --no-banner
```

## Repository gates

The workflow's protobuf header comparison passed in Bash.

```bash
set -eo pipefail
find . -name '*.pb.go' ! -name '*_grpc.pb.go' -print0 | while IFS= read -r -d '' f; do
  cmp -s <(head -n 4 core/config.pb.go) <(head -n 4 "$f") || exit 1
done
```

The following checks reported issues in files unchanged from the base.

- `go run ./infra/vformat/main.go -mode check -pwd ./` flagged `proxy/dns/{dns.go,dns_internal_test.go}`, `proxy/hysteria/protocol.go` and `proxy/loopback/loopback.go`.
- `go vet ./...` flagged a discarded cancel function at `app/router/command/command.go:101` and unreachable code at `common/lua/program.go:38` and `infra/conf/xray.go:674`.
- `go test -count=1 ./common/protocol/tls ./common/protocol/quic ./transport/internet/reality ./transport/internet/tls` failed only in `TestECHDial` in the last package. The public DNS response lacked a usable ECH record. The short run above exercises the repository's loopback ECH handshake.

Both test assets matched the workflow SHA-256 values. Linux suite results follow. All three runs passed the changed packages and QUIC.

| Command | Failures |
| --- | --- |
| `go test -timeout 1h -v ./...` | `TestUDPDNSTunnel`, `TestDomainSniffing`, `TestECHDial`. Nine top-level skips were excluded from pass counts. |
| `go test -tags yue_profile_vless -timeout 1h ./...` | `TestUDPDNSTunnel`, `TestVerifyDNSRoutingDecisions`, `TestVerifyDNSRoutingIPv6`, `TestECHDial`. The scenarios package passed. |
| `go test -race ./common/... ./app/dispatcher ./app/proxyman/inbound ./proxy ./transport/internet/tls ./transport/internet/reality` | Only `TestECHDial` failed. No race was reported. |

### Baseline comparison

The first two commands reproduced the UDP timeout, missing ECH record and unsupported profile DNS takeover on `109e8d55`. The public HTTPS request in `TestDomainSniffing` returned EOF intermittently. Both trees logged the correct names before and after redirection. In a simultaneous comparison using the last command, the candidate passed and the base returned EOF.

```sh
go test -timeout 90s -count=1 -v -run '^(TestDomainSniffing|TestECHDial|TestUDPDNSTunnel)$' ./testing/scenarios ./transport/internet/tls ./proxy/dns
go test -tags yue_profile_vless -count=1 -run '^TestVerifyDNSRouting(Decisions|IPv6)$' ./proxy/tun
go test -count=1 -timeout 90s -v -run '^TestDomainSniffing$' ./testing/scenarios
```
