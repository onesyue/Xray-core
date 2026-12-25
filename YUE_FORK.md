# Yue native fork ledger

This is the source fork consumed by `yue-node`; its immutable consumer pin and
deployed revision are owned by that repository and the deployment pipeline.

## Baseline

- Canonical repository: `https://github.com/XTLS/Xray-core`
- Latest canonical stable release (checked 2026-09-14):
  [`v26.3.27`](https://github.com/XTLS/Xray-core/releases/tag/v26.3.27).
- Latest canonical prerelease (checked 2026-09-14):
  [`v26.9.9`](https://github.com/XTLS/Xray-core/releases/tag/v26.9.9).
- Exact base commit: `676eaf66f8f05d4d558ee7a74b4736623d3feeb9` — upstream
  tag [`v26.11.9`](https://github.com/XTLS/Xray-core/releases/tag/v26.11.9)
  (published 2026-11-09). Merged 2026-12-24 from `v26.10.21-yue.13`
  (`e5f8ebb12d17f9a61004357d6b7286aa9e97084c`) as `v26.11.9-yue.1`
  (`03b90bb936bf63afb45f3bb9d4dfcf4e89dc7cda`). `core.Version` is `26.11.9`,
  and `go.mod` replaces `github.com/xtls/reality` with
  `github.com/onesyue/REALITY v0.0.0-yue.6` (`c28930728271`: `yue.5` plus the
  10s masquerade-target probe deadline from `XTLS/REALITY` `#43` / `4bb46b2a`,
  retaining classical `X25519` ClientHello fallback and Go 1.27 by-value
  `Conn.rawInput` compatibility). `v26.12.22` stays out until 2026-12-29.
- Previous bases: `1b1647cd9ddf0abc34b981d4611fc03bcac1ca74` (upstream tag
  `v26.10.21`); `701af60772cda123492f86e383e1fdba066614a9` (upstream tag
  `v26.10.10`, withdrawn; tags `v26.10.10-yue.1` / `v26.10.10-yue.2`);
  `c412e77a9b712082ac9ebf27fa793951cb5a7d85` (`upstream/main`,
  2026-09-14, tags `v26.9.14-yue.1` .. `v26.9.22-yue.4`);
  `cd4ce973e9f6ef3a7acf9a7030927b4143f9ea47` (`upstream/main`,
  2026-09-04, tags `v26.9.4-yue.1` / `v26.9.11-yue.1`);
  `5ca6f4b7d4dc20a881d4330e498892697627ec0c` (= tag `v26.7.28`).

### 2026-12-25 selected backports onto `v26.11.9-yue.1` (`v26.11.9-yue.2` candidate)

Same upstream base `676eaf66` (`v26.11.9`) and `github.com/onesyue/REALITY v0.0.0-yue.6`:

| Upstream commit / PR | Disposition |
|---|---|
| `02cf0f60` (`#7431`) | **Adopted.** Update `github.com/klauspost/compress` to `v1.20.4` (`CVE-2026-116591`). |
| `88227214` (`#7649`) | **Adopted.** `common/buf` `ReadVReader` (`readv_reader.go`, `readv_posix.go`, `readv_windows.go`, `readv_unix.go`) returns non-`EAGAIN` `readv` syscall errors immediately instead of returning `-1` and waiting for readability again (`TestReadvReaderReturnsSyscallErrorImmediately`). |
| `b1905088` (`#7411`) | **Adopted.** `transport/internet/udp/dispatcher.go` stores `connEntry.closed` as `atomic.Bool` and logs local UDP input closure at debug level without racing `terminate()` against `getInboundRay`/`handleInput` (`TestDispatcherLocalTerminationRace`). |
| `881d5abd` (`#7661`) | **Adopted with classical `X25519` compatibility preserved.** Disable adaptive TLS record sizing (`DynamicRecordSizingDisabled: true`) on `reality.Config`, `reality.UClient`, and `tls.UConn`, apply Chrome's 30s handshake timeout (`tls.UConn.HandshakeContext` / `tls.ChromeClient`), and always close `tls.UConn` / `reality.UConn` directly without emitting `close_notify` (keeping `SuppressCloseNotify` as a no-op method for embedder interface compatibility while server `tls.Conn` and `reality.Conn` continue suppressing `close_notify` on Vision direct-copy switch). `TestRealityServerAcceptsClassicalX25519ClientHello` and `TestRealityDynamicRecordSizingDisabled` pass. |

### 2026-10-26 rebase onto `v26.10.21` (`701af607..1b1647cd`)

Upstream withdrew `v26.10.10`. `v26.10.21` is the replacement. The first-parent
line `701af607..v26.10.10-yue.2` (38 commits) was replayed with
`git rebase --onto v26.10.21 701af607`. Review it with
`git range-diff 701af607..v26.10.10-yue.2 v26.10.21..<branch>`.

What `v26.10.21` changes for this fleet, and what this rebase did with it:

| Upstream change | Disposition |
|---|---|
| `6307fa12` TLS RootCAs: `golang.org/x/crypto/x509roots/fallback` `v0.0.0-20261020153306-9f2b28d4331a` (commit `9f2b28d4`, three emSign roots removed) | **Kept.** Direct requirement, same as upstream. This is the fix yue-node PR 3 pinned as a stopgap; the fork now carries it, so that stopgap replace can go away with the consumer bump. |
| `676a600e` REALITY `20261014101318-83f62178` (`14cefac` drops circl, `83f6217` makes `Config.PrivateKey` `*ecdh.PrivateKey`) | **Not adopted.** `require` stays `v0.0.0-20260921001439-3c98159dee38` and `replace` stays `github.com/onesyue/REALITY v0.0.0-yue.3`. The wrapper call sites that v26.10.21 grew for the new module API are put back on the yue.3 types (`PrivateKey []byte`, circl ML-DSA-65). Independent bits kept: master-key log mode `0o600`, `ecdhe.ECDH` error checks, stdlib `crypto/hkdf.Key`. `github.com/cloudflare/circl` is a direct requirement again because the wrapper imports it. |
| `0f127f93` / #7176 Vision `rawInput` `*bytes.Buffer` (Go 1.27.3+) | **Adapted.** `vless.AccessTLSBuffers` still returns `(*bytes.Reader, **bytes.Buffer)` and accepts both a by-value `bytes.Buffer` (Go 1.27.1, utls, `CommonConn`, REALITY yue.3) and a `*bytes.Buffer` (Go 1.27.3+ stdlib). The address is `unsafe.Pointer(field.UnsafeAddr())` in one expression (the compiler's checkptr exception); the uintptr is never stored. A missing or third type returns `XTLS incompatible TLS input buffer layout` instead of panicking. `TestXTLSUnsafeFieldLayout` still requires `reality.Conn.rawInput` to be a `bytes.Buffer` by value, so `v0.0.0-yue.2` cannot come back; stdlib/utls/`CommonConn` may be either shape. |
| `70ef97d5`, `8703fdb1` TUN and WireGuard drop gVisor | **Kept (upstream).** No Yue patch modified `proxy/tun`. `gvisor.dev/gvisor` stays an indirect module only because `golang.zx2c4.com/wireguard/tun`'s tests import it; this tree has no gVisor import. `TestNetTunCloseWithWriteInFlightDoesNotPanic` is rewritten against `netTun.WritePacket`: fill `netTunQueue`, Close must wake the blocked sender without a send-on-closed-channel panic. |

Patch-by-patch, `701af607..v26.10.10-yue.2`:

| Yue commit | Status |
|---|---|
| `d43da59a` Yue native VLESS fork | **Kept.** |
| `ea325d91` pin release supply chain | **Kept.** |
| `720ac2e6` test assets fail closed | **Kept.** |
| `aa0b544f` Win7 Go security floor | **Kept.** |
| `9bb3b9f8` release toolchain Go 1.26.7 | **Kept** (superseded in-tree by `714dad59`, which pins builders at 1.27.1). |
| `520bd844` docker tag handling | **Kept.** Dockerfiles still pin `golang:1.27.1` and take upstream's Xray-rules-dat geodata URLs. |
| `4ec747b7` historical scan exceptions | **Kept.** |
| `0dd35339`, `5b6e81b3`, `87531b85`, `70110f7e`, `b93d0160`, `0d2a625c`, `931a98cb` fork ledger | **Kept.** |
| `10f67791` task periodic counter | **Kept.** |
| `763c923f` transport whitespace | **Kept.** |
| `63e4dfa0` Go 1.26.8 builders | **Kept** (same as `9bb3b9f8`: later pin is 1.27.1). |
| `2674eb0d` partial-buffer test | **Kept.** |
| `21c2f99c` reality at 20260322 | **Kept** as a historical step. `go.mod` conflict resolved by moving only the reality line; the v26.10.21 fallback and the indirect gVisor line stayed. Superseded by the commits below. |
| `714dad59` builders to Go 1.27.1 | **Kept.** |
| `6a5b2a92` paced splice | **Kept.** |
| `d9c90eff` asset-scoped geodata keys | **Kept** (already adapted to `CompactMphDomainMatcherFactory` on the v26.10.10 rebase; that form applied here). |
| `cb1e9482` reality `e1986a4d` | **Kept** as a historical step, superseded by yue.3. |
| `9bb5b838` legacy MPH differential guard | **Kept.** |
| `deef302c` WireGuard close-with-write test | **Adapted.** The gVisor `CreateNetTUN(..., false)` shape is gone. The test now blocks in `WritePacket` on a full `netTunQueue` and asserts Close wakes it. See the gVisor row above. |
| `49faa7a6` dependabot ignores xtls/reality | **Kept.** |
| `2549a328` onesyue/REALITY `v0.0.0-yue.2` | **Kept** as a historical step, superseded by the next commit. `google/btree` was not re-added; upstream no longer requires it. |
| `9b34bdfe` onesyue/REALITY `v0.0.0-yue.3` | **Kept.** Final `replace`. |
| `18d082de` GC-visible Vision pointers | **Adapted** onto #7176. See the Vision row above. Call sites return `AccessTLSBuffers`' error. `TestAccessTLSBuffersValueAndPointerRawInput` covers both shapes. |
| `79864e52` cross-platform test validation | **Kept.** |
| `67fdc4bc` VLESS request-addons unknown fields | **Kept.** |
| `d1ca2412` release assets job dependency | **Kept.** |
| `ccda3094` close_notify regression tests | **Kept.** `NewVisionReader` now takes `**bytes.Buffer`; the reader test passes a pointer to an empty buffer. Upstream already contains `e5e85ca9`. |
| `60ad303f` dependabot cooldown | **Kept.** |
| `21473547` splice pacing chunk refresh | **Kept.** |
| `ba94e7ca` keep app/dns and quic-go out of the VLESS graph | **Adapted.** Upstream replaced `newScriptEngine(path, router)` / `CompileFile` with `newScriptEngine(script)` / `xlua.Compile`, and moved `dns.RegisterLua` into `start`. The profile check runs at the start of `newScriptEngine`; `registerScriptDNS` is still the only DNS binding and is empty under `yue_profile_vless`. |
| `468b14f4` routing-script tests outside the VLESS profile | **Kept.** |
| `6d5004ff` arena matcher keeps repeated rule values | **Kept.** |

No release tag is created or signed here. Signing keys stay on the owner's machine.

Gates run 2026-10-26 on Go 1.27.1, with the workflow's pinned `resources/geosite.dat` and `resources/geoip.dat` (not the 11 MB jp-premium corpus; `6d5004ff` was already measured on that file and replayed unchanged):

```sh
go build ./...                                          # pass
go build -tags yue_profile_vless ./...                  # pass
go test -timeout 1h ./...                               # pass
go test -race -timeout 1h ./common/... ./app/dispatcher \
  ./app/proxyman/inbound ./proxy ./transport/internet/tls  # pass
go test -tags yue_profile_vless -timeout 1h ./...       # pass
go test -race -count=1 ./transport/internet/reality/    # pass
go test -race -count=1 -run TestVlessVisionRealityInProcessDirectCopy \
  ./testing/scenarios                                   # pass
```

### 2026-10-18 production-corpus compatibility repair

The original v26.10.10-yue.1 candidate failed strict legacy Match equivalence
on the live jp-premium VLESS mount: geosite.dat SHA256
`8474140bc89940897ee2b629be8fc92f34a496bd32e45829605d17715f4340d6`,
11,205,406 bytes. Upstream's arena removed repeated values within the same
pattern/kind; the earlier committed corpus did not expose those duplicates.
Keep repeated Add values in order, including the single-numeric-value path.
The original rebase observation below is historical, not current acceptance.

The full strmatcher package passes with race detection on that production
corpus: 1,552 categories, 523,543 Full/Domain entries, 340,839 unique patterns,
1,326,319 queries and 1,244,365 hits. Retained heap is 8.91 MB versus the legacy
55.76 MB (ratio 0.160, ceiling 0.60). Explicit duplicate-value controls cover
Full/Domain rules, mixed and single values, subdomains and misses. This repair
requires a new immutable tag; v26.10.10-yue.1 remains unchanged. Node consumer
pinning and Linux routing acceptance follow separately.

### 2026-10-17 rebase onto `v26.10.10` (`c412e77a..701af607`, 57 upstream commits)

The yue series was replayed with `git cherry-pick -x` along the first-parent
line `c412e77a..v26.9.22-yue.4` (36 commits; the `08becf6c` reconnect merge is
not replayed). Review it with
`git range-diff c412e77a..v26.9.22-yue.4 v26.10.10..<branch>`.

| Yue commit(s) | Disposition |
|---|---|
| `f73b333b` (cherry-pick of `e5e85ca9` / #6834) | **Dropped — upstream-equivalent.** Identical patch-id to `e5e85ca9`, an ancestor of `v26.10.10`. The fork's regression tests (`290f6c8d`: `proxy/vision_close_notify_yue_test.go`, `transport/internet/reality/reality_yue_closenotify_test.go`) are kept and pass on the upstream code. |
| `d5f14b9a` (cherry-pick of `dbb1ea30` / #6778) | **Dropped — upstream-equivalent.** Identical patch-id to `dbb1ea30`, an ancestor of `v26.10.10`. `TestNetTunCloseWithWriteInFlightDoesNotPanic` (`eacb61d3`) was kept against the gVisor stack. The 2026-10-26 rebase adapts that test onto the non-gVisor `netTun`. |
| `bd121e3a` (header-free MPH table) | **Production hunk dropped — upstream-equivalent; test kept and adapted.** Upstream `2953d447` (#6821) and `6243d2a2` (#6867) rewrote `MphMatcherGroup` into an arena layout that removes the same per-rule slice/string headers; `matchergroup_mph.go` is now byte-identical to upstream. The differential guard `matchergroup_mph_compact_yue_test.go` still embeds the pre-2026-09-20 implementation and now compares upstream's table with it (Match values and order, MatchAny, retained-heap ratio <= 0.60): green on the committed `geosite.dat`. Adaptations: the reference carries its own `RollingHash`/`MemHash`/`PrimeRK` (no longer exported) and asserts the rule-count floor on itself. |
| `b541e572` (asset-scoped geodata keys) | **Adapted.** Upstream renamed `CompactDomainMatcherFactory` to `CompactMphDomainMatcherFactory` (cache value `MphValueMatcher`) and still keys on the bare file name; the key change is reapplied there and the test constructs the renamed factory. |
| `386d240e`, `9217a9bb` | **Adapted.** Upstream `61cad5ec` (#6796) removed `(*errors.Error).AtError()`; the four new error returns drop the call. No other change. |
| `df13c8d3`, `126cec24`, `bc4611d7`, `4447dfaf` (REALITY hold) | **Kept.** Upstream `v26.10.10` requires `xtls/reality 8cdf7bf9` (MLKEM-mandatory key share); the fork keeps `require ...3c98159dee38` + `replace => github.com/onesyue/REALITY v0.0.0-yue.3`, so the classical-X25519 hold and the go1.27.1 `Conn` input layout are unchanged. `TestRealityServerAcceptsClassicalX25519ClientHello`, `TestXTLSUnsafeFieldLayout` and `TestVlessVisionRealityInProcessDirectCopy` (also under `-race`/checkptr on Linux) pass. |
| every other commit | **Kept** (applied without conflict). |

New Yue patch in this rebase: upstream `8855145e` (Lua routing `script`)
made `app/router` import `app/dns`, whose DoQ name server links
`github.com/apernet/quic-go`, so yue-node's `check-profile-deps.sh` saw quic-go
and `app/dns` in the VLESS role graph. `app/router/script_dns{,_vless}.go`
move the `dns.RegisterLua` binding behind the profile tag; under
`yue_profile_vless` a configured routing script is refused (yue-node never
sets one). `script_dns_vless_test.go` asserts the refusal and that the VLESS
`app/router` graph contains neither `app/dns` nor quic-go (mutation-checked:
re-importing `app/dns` turns it red).

Upstream changes in the VLESS/REALITY/splice paths in this range are only
`e5e85ca9` (above) and `61cad5ec` (log severity calls). New upstream
dependencies reach the VLESS profile graph: `github.com/yuin/gopher-lua` and
`layeh.com/gopher-luar` (Lua `script` for DNS/routing, `8855145e`, linked via
`common/log`); they only execute when a config sets a script. `go mod tidy`
would move `golang.org/x/crypto/x509roots/fallback` to a direct requirement;
upstream `v26.10.10` has the same untidiness and it is left as upstream has it.

The base requires the Go 1.27 line (`fd2ca748`); every builder in this
fork's workflows and Dockerfiles is pinned to 1.27.1.

### What the 2026-09-14 rebase brought in (`cd4ce973..c412e77a`, 17 commits)

| Upstream commit | Why it matters to this fleet |
|---|---|
| `6ce8dc53` / #6723 | Buffered writes crossing the remaining buffer capacity — previously carried here as cherry-pick `9859d535`, now dropped as a duplicate (identical patch-id); `TestBufferedWriterCrossesPartialBuffer` stays |
| `cecc88f4` | grpc-go 1.83.2 — previously carried here as `b2cada76`, dropped as a duplicate |
| `eef6e63b` | XHTTP client `WaitReadCloser` data race |
| `3e2f040c`, `c26d2eda` | Direct/Freedom outbound compatibility and `sockopt.dialerProxy` handling |
| `a1bf968b` | VLESS config `validateOutboundTransportSecurity()` |
| `18a1b504` | Finalmask: `udpHop` becomes a UDP mask; `QuicParams.udp_hop` / `UdpHop` / `ProxyConfig` messages removed from `transport/internet/config.proto` and its fields renumbered |
| `de2caf3c`, `01a034be` | Hysteria Unix masquerade socket path; Blackhole custom response |
| `fd2ca748`, `c037ccd9` | Go 1.27.x; `infra/vformat` now imports gofumpt as a library instead of `go install`ing it |
| `47cfe999` | `github.com/xtls/reality` bump — **deliberately not adopted, see below** |

Zero of the 17 commits touch `proxy/vless/` or `transport/internet/reality/`
(verified with `git log cd4ce973..c412e77a -- proxy/vless transport/internet/reality`).
The REALITY behaviour change lives entirely in the dependency bump.

### Deliberately held back: `github.com/xtls/reality` stays below `8cdf7bf9`

Held at `20260908045812-e1986a4d31ca` since `v26.9.16-yue.1` (previously
`20260322125925-9234c772ba8f`). Upstream `main` between the two is exactly
`9234c772 → 393f8de3 → e1986a4d → 8cdf7bf9 → 5dabb073`, so the hold now takes
the two fixes that sit before the MLKEM enforcement and nothing else — see
"v26.9.16-yue.1" below. The classical-hello measurement that follows was taken
on `20260322`; `reality_yue_keyshare_test.go` re-proves it on `e1986a4d`.

Upstream `47cfe999` moves the module to `20260908062103-8cdf7bf9c7f0`, which
includes "REALITY protocol: Reject outdated/strange Client Hello that doesn't
have X25519MLKEM768 before optional X25519". Measured 2026-09-14 with this
fork's own `UClient` against a local REALITY server on each revision:

| Fingerprint preset | 20260322 (kept) | 20260908 (upstream) |
|---|---|---|
| `chrome`, `firefox`, `safari` (auto = modern hello) | authenticated | authenticated |
| `hellochrome_120`, `hellofirefox_120`, `ios`, `edge`, `random` | authenticated | **rejected — falls through to the camouflage dest** |

mihomo (YueLink's core) strips X25519MLKEM768 from its hello unless the proxy
sets `support-x25519mlkem768: true`, and the panel's subscription templates do
not emit that key, so the upstream revision would lock every default-configured
YueLink/Clash-family client out of every REALITY node.
`transport/internet/reality/reality_yue_keyshare_test.go` pins the kept
behaviour and goes red on a silent re-bump. Cost of holding back, since
`v26.9.16-yue.1`: only upstream `5dabb073` (Go 1.27 sync) — the 17 KiB target
record buffer and the `DetectPostHandshakeRecordsLens` panic/leak/race fixes
are now taken. Retire the hold once the subscription
templates emit the MLKEM flag for every mihomo-family client, YueLink ships a
core that sends X25519MLKEM768 first, and a real-client canary passes.

2026-09-27 re-check against upstream sources widened the retirement condition:
YueLink alone is not enough. sing-box (SFA/SFI/SFM, Hiddify, NekoBox) still
drops MLKEM from its Chrome fingerprint (SagerNet/sing-box#4520, open) and
Shadowrocket 2.2.92 does the same (Shadowrocket/config#4, open); mihomo keeps
`support-x25519mlkem768` default-false and has declined to follow xray
v26.7.11+. Enforcing MLKEM would lock all of those users out. Retire the hold
only after **all three** families send X25519MLKEM768 by default (both issues
closed with a released fix, mihomo default flipped) *and* a real-client canary
per family passes.

### Previous rebase: 2026-09-04 onto `cd4ce973` (history, kept for the audit chain)

The base is the 2026-09-04 `main` snapshot, **not** the `v26.7.28` tag. At that
point it contained 33 commits beyond that prerelease. The rebase was taken for a
specific list of production-reachable stability fixes, not for features:

| Upstream commit | Why it matters to this fleet |
|---|---|
| `598bde74` | Router: data race in the API path |
| `77f98eba` | XHTTP client: race condition plus a data race |
| `dffc7ada` | XHTTP client: `Request.GetBody()` so h2 can replay after GOAWAY |
| `8ee131cb` | HTTP inbound: potential panic in `readResponseAndHandle100Continue()` |
| `cd4ce973` | WebSocket client: panic before real dialing in `delayDialConn` |
| `f124daf5` | Observatory: 100% CPU when no outbound matches `subjectSelector` |
| `d9c54026` | Sniffing: QUICv2 support |
| `540b9070` | Transport: bind the UDP outbound socket in the destination family |

### Selected upstream backports after that snapshot (superseded on 2026-09-14: #6723 is now in the base)

- [`6ce8dc53` / #6723](https://github.com/XTLS/Xray-core/commit/6ce8dc53e79842af71f0b4a360cb65d9eaa1e8f7):
  preserve buffered writes crossing the remaining buffer capacity. The exact
  upstream patch treats `ErrBufferFull` as a partial write, flushes, and
  continues; `TestBufferedWriterCrossesPartialBuffer` verifies byte-for-byte
  output after an already partly filled buffer receives several buffers of
  payload. This does not pull the prerelease's Go/REALITY migration.

The original snapshot comparison below applies before this selected backport.

Zero of those 33 commits touch `proxy/vless/` or
`transport/internet/reality/` — verified by tree hash — so REALITY and the
VLESS encryption surface are unchanged by the move.

The Yue commit applied onto `main` with **no conflicts**. The only conflict in
the whole rebase was our own `61ad1638` (grpc 1.82.1 → 1.83.1), which upstream
had already done in `5fe6d621`; it was skipped and superseded by the bump to
1.83.2.

### How to rebase next time

The history carries "reconnect" merges (`-s ours`, tree identical to the
rebased line) so that `codex/xray-main-yue` and `master` fast-forward without
force pushes. A plain `git rebase upstream/main` therefore also tries to replay
the pre-rebase line through the merge's second parent; only the first-parent
line is the fork. Use:

```sh
git rebase -i upstream/main   # then keep only: git rev-list --reverse --first-parent upstream/main..HEAD
```

or drop the second-parent commits from the todo list. Duplicated upstream
patches are skipped automatically by patch-id.

The branch is intentionally a source-level fork, not a transport fork. Its
retained changes are application-neutral seams or correctness fixes exercised
by the production VLESS role:

1. A safe config-creator replacement seam for decorating the dispatcher.
2. Embedder-owned per-user counters on buffered and raw-splice paths, including
   wrapper discovery and bounded in-flight splice accounting.
3. Listener drain APIs that stop accepting while retaining active sessions and
   protocol state until final close.
4. `yue_profile_vless` dependency boundaries that exclude the QUIC sniffer,
   Hysteria listener wiring and (since 2026-10-17) the routing-script DNS
   binding from a VLESS-only build.
5. Immutable, synchronized TLS certificate reload snapshots.
6. Vision padding bounds that preserve a full payload instead of panicking or
   silently truncating it.
7. Paced splice: a `dispatcher.SplicePacer` seam plus `Inbound.RequiresSplicePacing`
   so a rate-capped credential keeps the raw kernel splice path and is charged
   per copied chunk instead of being pushed onto userspace AEAD (see below).
8. Geodata matcher caches keyed on the resolved asset path, so several embedded
   instances with different `xray.location.asset` directories never share a
   `geosite.dat:CODE` / `geoip.dat:CODE` entry (see below).
9. `session.Inbound.RequestAddonsUnknown`: the VLESS request addons' unknown
   protobuf fields handed to the embedder verbatim (see `v26.9.22-yue.2`).

### v26.9.22-yue.3 (2026-10-04, candidate): Vision no longer writes close_notify after direct copy

Same upstream base `c412e77a` and same REALITY `v0.0.0-yue.3`; no rebase and
no dependency change (grpc stays 1.83.2). One exact cherry-pick of upstream
[`e5e85ca9` / #6834](https://github.com/XTLS/Xray-core/commit/e5e85ca9dada936ae736197ad2b7a685972e8e0f)
(first released in upstream `v26.9.30`) plus Yue regression tests.

Defect: once Vision switches a direction to direct copy, plaintext goes onto the
raw socket and the outer TLS/REALITY record state no longer matches the peer.
Closing the outer conn still sent an encrypted close_notify under the abandoned
keys, which the client's browser/TLS stack reports as `bad_record_mac`. The
patch adds `proxy.SuppressOuterCloseNotify` at both Vision switch points
(`VisionReader` and `VisionWriter`), and `SuppressCloseNotify` / a raw-socket
`Close` on `tls.Conn`, `tls.UConn`, `reality.Conn` and `reality.UConn`.

The only change to `reality.Conn` / `reality.UConn` is on the **outer xray
wrapper**; the `github.com/xtls/reality.Conn` and `utls.Conn` structs whose
`input` / `rawInput` offsets Vision reads through `unsafe` are untouched, and
`TestXTLSUnsafeFieldLayout` stays green.

Paced splice is covered without an extra call: `CopyRawConnIfExist` (including
the `SplicePacer` / `RequiresSplicePacing` path) only splices when
`inbound.CanSpliceCopy == 1`, which is set only inside the `VisionWriter`
switch, after `SuppressOuterCloseNotify`; the read side enters it from
`XtlsRead` only after `VisionReader` has taken its switch (and suppressed) in
the same goroutine. Fail-closed fallbacks to `readV` change nothing here.

Regression tests (mutation-checked: removing the two `SuppressOuterCloseNotify`
calls, or the `Close` override in `reality.go`, turns them red with "wrote 24
bytes"):

- `proxy/vision_close_notify_yue_test.go` — real crypto/tls handshake over
  loopback TCP behind the stats wrapper; the real `VisionWriter` and
  `VisionReader` switches, then `Close`, must write 0 bytes to the raw socket
  (control case without a switch writes the alert).
- `transport/internet/reality/reality_yue_closenotify_test.go` — real REALITY
  server (`reality.Conn`) and client (`reality.UConn`) handshake; same 0-byte
  assertion after `proxy.SuppressOuterCloseNotify`, with controls.

Retired on the 2026-10-17 rebase: `e5e85ca9` is an ancestor of `v26.10.10` and of `v26.10.21`. The regression tests stay.

### v26.9.22-yue.2 (2026-09-23): VLESS request-addons unknown fields reach the embedder

One commit on `v26.9.22-yue.1` (`0754497b`), same upstream base and same
REALITY `v0.0.0-yue.3`. `proxy/vless/inbound` copies the request addons'
unknown protobuf fields into `session.Inbound.RequestAddonsUnknown` (nil when
there are none). Xray never interprets them; yue-node reads a connection-level
device tag from field 2026 and treats anything absent or malformed as no tag,
so a connection is never refused because of it. protobuf copies unknown bytes
during `Unmarshal`, so the slice does not alias the reused header buffer —
`proxy/vless/encoding/addons_unknown_yue_test.go` pins both the round trip and
the non-aliasing. Retire it if upstream grows a first-class addons extension
API that carries arbitrary fields.

### v26.9.16-yue.4 (2026-09-22): REALITY Conn input buffers back to the Go 1.27.1 layout

`v0.0.0-yue.2` crashed production: yue-node `743c0876` (built on
`v26.9.16-yue.3`) killed the canary Reality slot with `fatal error: fault`
about 10s after start and the roll aborted. Upstream REALITY #30 had synced
`Conn` *ahead* of the Go 1.27.1 standard library: `rawInput` and `hand` became
`*bytes.Buffer` backed by `rawInputPool` / `handPool` (plus `smallInput`,
`maxIdleInputCap`, `handBuf` / `handLen` / `releaseHand`). VLESS Vision
(`proxy/vless/inbound` and `outbound`) looks up `input` / `rawInput` by
reflect and casts `p + Offset` to `*bytes.Reader` / `*bytes.Buffer` through
`unsafe.Pointer`, so it read a pointer word as a `bytes.Buffer`. Upstream
Xray-core never adopted #30 (it still pins reality `8cdf7bf9`).

`replace` now points at `github.com/onesyue/REALITY v0.0.0-yue.3`
(commit `7bac04da`, signed, GitHub-verified): `yue.2` with
those `Conn` fields and `readFromUntil` restored field-for-field to go1.27.1
`crypto/tls/conn.go` (`rawInput bytes.Buffer`, `input bytes.Reader`,
`hand bytes.Buffer`, no pools). The rest of #30 and the classical key-share
revert are unchanged. `v0.0.0-yue.2` must never be consumed again.

Two tests close the gap that let it ship:

- `proxy/vless/xtls_unsafe_layout_test.go` asserts `input` is `bytes.Reader`
  and `rawInput` is `bytes.Buffer` (by value, and present) on every type the
  unsafe cast targets: `reality.Conn`, `crypto/tls.Conn`, `utls.Conn`,
  `encryption.CommonConn`. Fails on `yue.2`.
- `testing/scenarios/vless_reality_vision_inprocess_test.go` runs a VLESS +
  `xtls-rprx-vision` + REALITY server and client in-process against a local
  TLS 1.3 REALITY dest (no Internet), proxies TLS 1.3 echo traffic so Vision
  really switches to direct copy (asserted by counting `CopyRawConn` log
  records, >= 1 per connection) and drains `input` / `rawInput` on both sides.
  Passes on `yue.3`; on `yue.2` every tunnelled connection hangs until the
  deadline and the test fails.

### v26.9.16-yue.3 (2026-09-21): REALITY takes upstream's Go 1.27 TLS sync via an onesyue/REALITY fork

The hold below `8cdf7bf9` also held back upstream REALITY `3c98159` (#30,
"Sync upstream Go 1.27+"), which brings the crypto/tls security fixes the
vendored copy lacked (e.g. rejecting a read-traffic-secret change while
handshake bytes are still buffered, and the KeyUpdate ordering). #30 sits after
the MLKEM enforcement, so it cannot be taken as an upstream revision.

`go.mod` now requires upstream `v0.0.0-20260921001439-3c98159dee38` and
replaces it with `github.com/onesyue/REALITY v0.0.0-yue.2` (commit
`08e997a6`, signed tag): upstream `3c98159` plus exactly one hunk in `tls.go`
that restores the pre-`8cdf7bf9` key-share selection, byte-identical to
`e1986a4d` (prefer a classical X25519 share, else the X25519 half of
X25519MLKEM768). `reality_yue_keyshare_test.go` authenticates `chrome`
(MLKEM+X25519) and the classical `hellochrome_120` / `hellofirefox_120` / `ios`
presets on it; against unmodified `3c98159` the three classical presets fail.
`reality_yue_record_detect_test.go` still passes (the #36 fixes are upstream
ancestors of `3c98159`). `v0.0.0-yue.1` of that fork exists but was signed with
an unverifiable tagger email; it is never consumed.

Also in this tag: upstream `dbb1ea30` (WireGuard netTun close with a write in
flight panicked the process) with a regression test, and a dependabot ignore
for `github.com/xtls/reality`.

### v26.9.16-yue.1 (2026-09-16): REALITY probe crash/leak/race fixes within the hold

Same base `c412e77a` and the same Yue patches as `v26.9.14-yue.2`. The only
change is `github.com/xtls/reality` `20260322125925-9234c772ba8f` →
`20260908045812-e1986a4d31ca`, an upstream commit — no hand patch, no reality
fork. It is a strict descendant of the old hold and a strict ancestor of the
MLKEM enforcement `8cdf7bf9`; the diff is two upstream commits in two files:

| Upstream commit | Change |
|---|---|
| `393f8de3` (#33) | Target TLS record buffer `8192` → `17 * 1024` (Xray-core #6356) |
| `e1986a4d` (#36) | `DetectPostHandshakeRecordsLens`: bound check before `data = data[length:]` (a destination record whose declared length exceeds the bytes read panicked the background probe that `transport/internet/tcp/hub.go` starts with a bare `go` — no recover, the whole process exits); `defer target.Close()` on both probe connections (leaked one fd per dest/SNI/ALPN on a failed handshake); CCS alert reader no longer assigns `Write`'s named return value (data race) |

`transport/internet/reality/reality_yue_record_detect_test.go` pins all three:
run against `20260322` the truncated-record test panics
(`slice bounds out of range [16389:8]`), the probe-leak test sees 6 of 6
connections never closed, and the CCS test reports `DATA RACE` under `-race`;
all pass on `e1986a4d`. `reality_yue_keyshare_test.go` still authenticates every
classical-X25519 preset.

### v26.9.14-yue.2 (2026-09-14): the last two vendor-only patches made native

Until this tag, `yue-node` carried two patches **only inside its `vendor/`
tree**, re-applied by hand on top of every fork revision and guarded by string
tests, because any `go mod vendor` regenerated them away silently
(compilation and tests stayed green; a capped user's download quietly fell back
to userspace AEAD, and two instances could serve each other's geodata). Both
are now fork commits with behavioural tests, on the same base `c412e77a`:

| Concern | Files | Tests |
|---|---|---|
| Paced splice — `SplicePacer` / `SplicePacerSource` / `FindSplicePacer`; `Inbound.RequiresSplicePacing`; `copyRawConnCounted` takes the pacer, bounds the chunk by `SpliceChunkBytes`, charges **after** each copied chunk and tears the connection down when a charge is refused; `CopyRawConnIfExist` falls back to the buffered path when the session demands pacing and no pacer is reachable | `app/dispatcher/stats.go`, `common/session/session.go`, `proxy/proxy.go` | `app/dispatcher/splice_pacer_yue_test.go`, `common/session/session_yue_test.go`, `proxy/proxy_splice_test.go` (per-chunk charging, chunk clamp, fail-closed on refusal), `proxy/proxy_splice_linux_test.go` (real TCP: paced splice stays zero-copy, no-pacer falls back, uncapped keeps splice, refusal tears down) |
| Asset-scoped geodata cache keys — `buildDomainRulesKey`, `CompactDomainMatcherFactory.getOrCreateFrom` and `buildGeoIPRulesKey` key on `platform.GetAssetLocation(file)` | `common/geodata/domain_matcher.go`, `common/geodata/ip_matcher.go` | `common/geodata/asset_scoped_cache_yue_test.go` (Mph, Compact and IPSet factories each built twice from two directories holding the same code; key stability and distinctness) |

The compact (ios/android) factory's per-rule cache had the same bare
`file:code` key and is fixed here too; the vendor-only patch had covered only
the Mph and IPSet caches the Linux fleet actually uses.

Every listed test was mutation-checked: reverting the key change turns all
four geodata tests red, and disabling the `RequiresSplicePacing` branch turns
`TestCopyRawConnIfExistFallsBackToBufferedWhenNoPacerIsReachable` red on Linux.
The Linux tests run in `golang:1.27.1` (`go test -race ./proxy …`); on darwin
they compile out, so a green darwin run proves nothing about the splice path.

The pacer itself (token bucket, chunk size, wait budget, metrics) stays in
`yue-node`; the fork only owns the seam and the fail-closed rule.

## Changes deliberately not replayed

The old `yue-node-native` branch mixed these hooks with transport patches. The
transport changes are absent here because `v26.7.28` already contains their
equivalents:

| Old fork concern | Canonical equivalent in or before `v26.7.28` |
| --- | --- |
| Trusted `X-Forwarded-For` for XHTTP, WebSocket, HTTPUpgrade and gRPC, including gRPC remote address propagation | `711aea4e` |
| HTTPUpgrade handshake deadline/header bound and transient accept retry | `c320e891` |
| QUIC Initial parser length bounds and malformed-packet panic fixes | `e5a9fb75`, strengthened by `8f15190c` |
| Destination-derived TLS server name for gRPC and Hysteria | `64fada32` |
| Accurate XHTTP/gRPC server local address | `4aba687d` |

No old gRPC, HTTPUpgrade, WebSocket, Hysteria or XHTTP-server source
modification is carried by this branch. The canonical QUIC parser is also
unchanged; only its role-specific build-tag wiring is split for the VLESS
profile boundary described above.

The old XHTTP `WaitReadCloser` ownership patch
`8367c408ca8529c026e0e729704e67587f133b09` is also deliberately absent. The
production `yue_profile_vless` artifact did not link that code, so an unrelated
XHTTP change is not justified in the minimum production fork.

The concrete bandwidth feature from old commits
`f479355399657c0ed07b3e8ac33e02f727094188` and
`bd62f984273490e29111c109e0c28024896e486e` is not part of Xray-core. It is
application policy and has moved into `yue-node` at `27d9a401`: the consumer
now owns `UserLimiter`, generation-safe publication, and the existing metrics.
The exact acceptance contract remains in
[`docs/yue-node-limiter-migration.md`](docs/yue-node-limiter-migration.md).

## Required gates before a consumer pin change

```sh
go test ./...
go test -race ./common/... ./app/dispatcher ./app/proxyman/inbound ./proxy ./transport/internet/tls
go test -tags yue_profile_vless ./...
go build ./...
go build -tags yue_profile_vless ./...
```

From the `yue-node` checkout, the VLESS dependency audit must additionally run
its canonical `scripts/check-profile-deps.sh` gate (which targets
`./cmd/yue-node`, not every package in the Xray module) and prove that the
consumer dependency graph contains none of these packages:

- `github.com/apernet/quic-go`
- `github.com/xtls/xray-core/common/protocol/quic`
- `github.com/xtls/xray-core/proxy/hysteria`
- `github.com/xtls/xray-core/transport/internet/hysteria`

Do not change the `yue-node` pin until its migration checklist, both profile
test suites, limiter overload tests, and a VLESS canary all pass.

## Vision pointer lifetime and race coverage (2026-09-22)

`v26.9.22-yue.1` retains the same REALITY `v0.0.0-yue.3` and upstream base.
Both VLESS directions now keep the connection as `unsafe.Pointer` and use
`unsafe.Add` for field offsets. The inherited code stored a pointer in a
`uintptr` across reflection calls, which loses the GC-visible reference and
fails Go's pointer arithmetic rules: the existing in-process Vision/REALITY
round trip immediately failed with `fatal error: checkptr` under `-race`.
Field presence and exact value types are checked before either cast, so a
future incompatible TLS layout returns an error rather than dereferencing
unrelated memory. The existing layout regression still validates all four
connection types. See https://pkg.go.dev/unsafe#Pointer .

The three-platform workflow now separately runs the in-process Vision/REALITY
end-to-end case under `-race`, including checkptr. It transfers TLS payloads
through real local REALITY and VLESS connections and asserts the raw-copy path
was reached; no Internet, external probe target, or disabled pointer checking
is required.

2026-10-26: upstream #7176 replaced the per-call-site `unsafe.Add` casts with
`AccessTLSBuffers`. The checkptr rule is unchanged (no stored `uintptr`). The
function additionally accepts `rawInput *bytes.Buffer` so a Go 1.27.3+ stdlib
does not fault, while REALITY yue.3 stays a by-value `bytes.Buffer`.

### 2026-12-10 consumer overlay carried in the fork (`26042c97..`)

`yue-node` kept five vendor-tree edits that the signed `v26.10.21-yue.3` tag did
not contain (REALITY fallback shutdown ownership in `transport/internet/reality`
and `transport/internet/tcp/hub.go`, the VLESS-profile split of
`proxy/tun/tun_system_dns.go` with `tun_system_dns_vless.go`, and the
`masque/connectip/proxy.go` HTTPStream error propagation). A clean
`go mod vendor` deleted them. This commit makes them part of the fork so the
vendor tree is reproducible from the pin. Tag: `v26.10.21-yue.4`. The tree
is otherwise identical to `v26.10.21-yue.3`.
