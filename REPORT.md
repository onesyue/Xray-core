# Mux frame and substream backpressure

Base `244258db`. The final marker identifies the signed implementation commit. This report is a separate signed commit.

- Stream delivery now uses chunks of at most 8 KiB while accepting 65,535-byte frames. Encoding rejects packets above 8 KiB, metadata above 512 bytes and invalid continuation addresses. Worker exit releases unread buffers.
- A 15-second limit applies to each synchronous write and to interruptible final flushes. A stalled substream releases its buffers and the frame loop drains the remaining payload. A shared transport stall cancels the worker. No per-frame queue was added. A custom endpoint must support interruption or a close that unblocks I/O for the limit to work.
- Shutdown detaches sessions before endpoint callbacks. Cancellation bypasses buffered flushes. Extended UDP (XUDP) covers unregistered first writes, handoff and stalled continuations.

## Verification

Regression runs reproduced oversized writes, blocked peers, cancellation deadlock and retained XUDP claims. Independent review found two additional paths through buffered close and endpoint overrides. Both fixes passed review and regression tests.

Go 1.27.1 passed the entire mux package on macOS arm64 in default, profile and race modes, plus Linux arm64 with UTC and race detection. All 11 new tests passed ten race runs. Targeted vet, incremental lint, staged formatting, asset and protobuf checks, whitespace and staged secret checks passed. The language server lacked metadata for a new file. The gopls CLI checked all nine Go files without diagnostics. The implementation merged virtually with `origin/master` at `314b787e` without conflicts. No repository-wide suite or deployment was run.

## Reproduction

The first four commands exercised intermediate failing cases. Run the remaining author checks with the nine Go files staged against the base.

```sh
go test -race -count=1 -timeout 30s ./common/mux -run 'Test(BufferedStreamFrameBound|PacketWriteBound|FrameWriteMetadataBounds)'
go test -race -count=1 -timeout 15s ./common/mux -run 'Test(StalledSubstream|CancelBlockedSubstream|StalledSharedWriter|CloseOutsideManagerLock)'
go test -race -count=1 -timeout 10s ./common/mux -run '^TestXUDPFirstWriteCancellation$'
go test -race -count=1 -timeout 10s ./common/mux -run '^TestBufferedCloseBound$'
go test -race -count=10 -timeout 1m -run '^Test(BufferedStreamFrameBound|PacketWriteBound|FrameWriteMetadataBounds|StalledSubstream|CancelBlockedSubstream|CloseOutsideManagerLock|StalledSharedWriter|XUDPFirstWriteCancellation|BufferedCloseBound|WriteTimeoutResetsAfterProgress|XUDPStalledContinuation)$' ./common/mux
go test -count=1 -timeout 2m ./common/mux
go test -tags yue_profile_vless -count=1 -timeout 2m ./common/mux
go test -race -count=1 -timeout 2m ./common/mux
docker run --rm -v "$PWD:/src:ro" -w /src -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -e GOPROXY=off -e TZ=UTC golang:1.27.1-bookworm go test -race -count=1 -timeout 2m ./common/mux
go vet ./common/mux
golangci-lint run --new-from-rev=244258db --timeout=5m ./common/mux
gopls check $(git diff --cached --name-only -- '*.go')
python3 scripts/ci/check-test-assets-contract.py
mkdir -p .lane
head -n 4 core/config.pb.go > .lane/ref.txt
find . -name '*.pb.go' ! -name '*_grpc.pb.go' -print0 | while IFS= read -r -d '' file; do
  cmp -s .lane/ref.txt <(head -n 4 "$file") || { echo "Header mismatch in $file"; exit 1; }
done
git diff --cached --name-only -- '*.go' | xargs gofmt -l
git diff --cached --name-only -- '*.go' | xargs gofumpt -l
mkdir -p .lane/changed
git checkout-index --prefix="$PWD/.lane/changed/" -- go.mod $(git diff --cached --name-only -- '*.go')
go run ./infra/vformat/main.go -mode check -pwd .lane/changed
git diff --cached --check
gitleaks git --pre-commit --staged --redact
git verify-commit HEAD
git merge-tree --write-tree origin/master HEAD
```

LANE-DONE 261252397a73705e959303126a178208bae40c28
