# Router domain matching and rule order

Base `244258db` on `origin/master`. Branch `lane/codex-xray-w8-router-domain-match`.

## Findings and acceptance

Valid domain rules must keep their documented match boundaries and the first matching rule must win. Malformed rules must return errors without a panic or a broader match. Regression tests must exercise the failing paths, including any affected update path. Run the repository author gates before signing, record failures and skips separately, check the patch for prohibited additions and verify the exact remote lane commit after pushing.

## Lane ledger

| Lane | Responsibility | Ownership |
| --- | --- | --- |
| codex-xray-w8-router-domain-match | Domain matching, integration, tests, gates and delivery | Sole writer for source, tests and this report |
| order | Rule ordering and update paths | Read-only review of app/router/router.go and its tests |
| config | Malformed JSON routing rules | Read-only review of infra/conf routing and its tests |
| review | Independent review of the resulting patch | Read-only |

## Audit results

- The router already scans a snapshot in configuration order on both passes. The new tests exercise overlapping suffix and exact rules through serialized append, reversed replacement and removal. Neither specificity nor matcher index order changes the winner.
- A literal substring in a `dotless:` rule could act as a regular expression. For example, `dotless:foo|bar` matched `foo.example.test`. The shared parser now lowercases and quotes that substring. Explicit `regexp:` rules retain regular expression semantics. An empty target cannot satisfy the direct router matcher, including the valid `dotless:` rule.
- A mixed GeoSite and custom matcher could reuse another rule list's cached match when a pattern contained the separator and next type name. The cache key quotes each variable field and retains the resolved asset path. The regression uses a local synthetic GeoSite fixture.
- Both JSON domain aliases reject null, empty lists, blank entries, empty patterns and malformed regular expressions. Valid `domains` still takes precedence over `domain`. Unknown network entries fail validation even alongside valid conditions.
- Invalid targets, nil rules and balancers, malformed domain and IP entries, invalid network values, port ranges and attribute expressions now produce errors during rule loading. Failed append and replace operations leave the old list and active route intact. Standalone network matching also guards out-of-range indices.

Before the fixes, focused tests reproduced the cache collision, a match on a missing domain, the JSON validation gaps, missing target acceptance and panics on nil configuration and malformed attribute expressions. Independent review found the explicit null, mixed network and dotless cases. All five additional cases failed before correction. The reviewer verified the corrections.

The parser and cache changes also apply to other users of the shared geodata package. Configurations relying on regular expression operators in `dotless:` need an explicit `regexp:` pattern. No rule reordering, target name rewriting or dependency changes were made.

## Verification

The repository gates ran before commit on Go 1.27.1, macOS arm64. The Linux check ran with Go 1.27.1 and UTC in the Bookworm container. Test assets matched both SHA-256 values pinned in `.github/workflows/test.yml`. The asset contract and protobuf header checks passed.

| Check | Result |
| --- | --- |
| Default and `yue_profile_vless` builds | Both passed. |
| Affected packages | All eight passed on Linux under the race detector, with no skips. The six local router and configuration packages also passed under the race detector. |
| Default suite | 122 packages passed and three failed. Seven live storage tests skipped. All eight affected packages passed. |
| Format and lint | The nine changed Go files passed the repository formatter. Incremental lint reported zero issues. |
| Static analysis | Scoped vet passed for `app/router` and `common/geodata`. Repository vet produced the same three diagnostics as the base overlay. Go language server diagnostics contained only hints in unchanged lines. |
| VLESS profile suite | 123 packages passed and two failed. Seven live storage tests skipped. All eight affected packages passed. |
| Fork race suite | 41 packages passed, including both geodata packages. Only `TestECHDial` failed. No data race was reported. |
| In-process scenarios | The REALITY package and Vision direct-copy scenario passed under the race detector. |

## Remaining failures

- Both full suites timed out in `TestUDPDNSTunnel` at `proxy/dns/dns_test.go:148` after an invalid UDP remote address. Both suites and the fork race gate failed to obtain an external encrypted client hello (ECH) configuration in `TestECHDial` at `transport/internet/tls/ech_test.go:131`. Both failures reproduced with the base overlay. The local ECH fixture passed under `-race -short`.
- The default suite also timed out in `TestStaticHostDomain` at `app/dns/dns_test.go:518`. This test passed in the profile suite and in isolated runs on both the base and the candidate. The cause of the timeout remains unresolved.
- Vet reported unreachable code in `common/lua/program.go:38` and `infra/conf/xray.go:674`, plus a discarded cancellation function in `app/router/command/command.go:101`. All three diagnostics matched the base.
- The repository formatter flagged seven unchanged files in `app/dispatcher` (`stats.go`, `default_test.go`), `app/dns` (`hosts_test.go`), `proxy/dns` (`dns.go`, `dns_internal_test.go`), `proxy/hysteria` (`protocol.go`) and `proxy/loopback` (`loopback.go`).

## Reproduction

Run from the repository root with the workflow's verified data files in `resources/`. For the baseline comparison, the Go overlay restored the eight modified Go files from `244258db` and excluded the new `app/router/domain_rule_test.go`. The changed-file formatter used an export of the staged Go files and `go.mod`.

```sh
python3 scripts/ci/check-test-assets-contract.py
go run ./infra/vformat/main.go -mode check -pwd ./
go build ./...
go build -tags yue_profile_vless ./...
go test -timeout 1h -v ./...
go test -tags yue_profile_vless -timeout 1h -v ./...
go test -race -timeout 1h -v ./common/... ./app/dispatcher ./app/proxyman/inbound ./proxy ./transport/internet/tls
go test -race -count=1 -timeout 5m -v ./app/router/... ./infra/conf/...
go test -race -count=1 ./transport/internet/reality/
go test -race -count=1 -timeout 5m -run '^TestVlessVisionRealityInProcessDirectCopy$' ./testing/scenarios
go vet ./...
go vet ./app/router ./common/geodata
golangci-lint run --new-from-rev=244258db --timeout=5m ./...
go test -overlay=.lane/base.json -count=1 -timeout 1m -run '^(TestStaticHostDomain|TestUDPDNSTunnel|TestECHDial)$' ./app/dns ./proxy/dns ./transport/internet/tls
go test -count=1 -timeout 30s -run '^TestStaticHostDomain$' ./app/dns
go test -race -count=1 -short -timeout 1m -run '^TestECHDial$' ./transport/internet/tls
```

Linux ran `go test -mod=vendor -race -v -count=1 -timeout 5m ./app/router/... ./common/geodata/... ./infra/conf/...` inside `golang:1.27.1-bookworm` with a temporary vendor tree, verified test assets and `TZ=UTC`.

The staged patch passed whitespace and secret checks with zero prohibited additions. This branch changes source and tests only, alongside this report. No deployment or consumer pin change is included.
