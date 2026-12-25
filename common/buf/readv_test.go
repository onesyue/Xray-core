//go:build !wasm && !openbsd
// +build !wasm,!openbsd

package buf_test

import (
	"crypto/rand"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/testing/servers/tcp"
	"golang.org/x/sync/errgroup"
)

func TestReadvReader(t *testing.T) {
	tcpServer := &tcp.Server{
		MsgProcessor: func(b []byte) []byte {
			return b
		},
	}
	dest, err := tcpServer.Start()
	common.Must(err)
	defer tcpServer.Close()

	conn, err := net.Dial("tcp", dest.NetAddr())
	common.Must(err)
	defer conn.Close()

	const size = 8192
	data := make([]byte, 8192)
	common.Must2(rand.Read(data))

	var errg errgroup.Group
	errg.Go(func() error {
		writer := NewWriter(conn)
		mb := MergeBytes(nil, data)

		return writer.WriteMultiBuffer(mb)
	})

	defer func() {
		if err := errg.Wait(); err != nil {
			t.Error(err)
		}
	}()

	rawConn, err := conn.(*net.TCPConn).SyscallConn()
	common.Must(err)

	reader := NewReadVReader(conn, rawConn, nil)
	var rmb MultiBuffer
	for {
		mb, err := reader.ReadMultiBuffer()
		if err != nil {
			t.Fatal("unexpected error: ", err)
		}
		rmb, _ = MergeMulti(rmb, mb)
		if rmb.Len() == size {
			break
		}
	}

	rdata := make([]byte, size)
	SplitBytes(rmb, rdata)

	if r := cmp.Diff(data, rdata); r != "" {
		t.Fatal(r)
	}
}

func TestReadvReaderLargeBurst128KiB(t *testing.T) {
	tcpServer := &tcp.Server{
		MsgProcessor: func(b []byte) []byte {
			return b
		},
	}
	dest, err := tcpServer.Start()
	common.Must(err)
	defer tcpServer.Close()

	conn, err := net.Dial("tcp", dest.NetAddr())
	common.Must(err)
	defer conn.Close()

	const size = 512 * 1024
	data := make([]byte, size)
	common.Must2(rand.Read(data))

	var errg errgroup.Group
	errg.Go(func() error {
		_, writeErr := conn.Write(data)
		return writeErr
	})

	defer func() {
		if err := errg.Wait(); err != nil {
			t.Error(err)
		}
	}()

	rawConn, err := conn.(*net.TCPConn).SyscallConn()
	common.Must(err)

	reader := NewReadVReader(conn, rawConn, nil)
	rdata := make([]byte, 0, size)
	var chunk [16 * Size]byte
	for len(rdata) < size {
		mb, err := reader.ReadMultiBuffer()
		if err != nil {
			t.Fatal("unexpected error: ", err)
		}
		if len(mb) > 16 {
			ReleaseMulti(mb)
			t.Fatalf("ReadMultiBuffer batch len = %d, exceeds 16-buffer ceiling", len(mb))
		}
		_, n := SplitBytes(mb, chunk[:])
		rdata = append(rdata, chunk[:n]...)
	}

	if r := cmp.Diff(data, rdata); r != "" {
		t.Fatal(r)
	}
}

type badFDRawConn struct {
	readCalls int
}

func (c *badFDRawConn) Control(func(fd uintptr)) error { return nil }
func (c *badFDRawConn) Write(func(fd uintptr) bool) error {
	return nil
}

func (c *badFDRawConn) Read(f func(fd uintptr) (done bool)) error {
	c.readCalls++
	if !f(^uintptr(0)) {
		return errors.New("ReadVReader unexpectedly requested readiness wait after readv error")
	}
	return nil
}

func TestReadvReaderReturnsSyscallErrorImmediately(t *testing.T) {
	// First full 8 KiB ReadBuffer ramps allocStrategy from 1 -> 4 so the second
	// ReadMultiBuffer enters readMulti() -> multiReader.Read(fd).
	firstFull := io.LimitReader(strings.NewReader(strings.Repeat("x", int(Size))), int64(Size))
	raw := &badFDRawConn{}
	reader := NewReadVReader(firstFull, raw, nil)

	mb, err := reader.ReadMultiBuffer()
	if err != nil {
		ReleaseMulti(mb)
		t.Fatalf("initial single-buffer read failed: %v", err)
	}
	ReleaseMulti(mb)

	mb, err = reader.ReadMultiBuffer()
	if mb != nil {
		ReleaseMulti(mb)
		t.Fatalf("expected nil MultiBuffer on readv error, got len=%d", len(mb))
	}
	if err == nil {
		t.Fatal("expected immediate readv syscall error, got nil")
	}
	if !errors.Is(err, syscall.EBADF) {
		t.Fatalf("expected EBADF from invalid fd readv, got %v", err)
	}
	if raw.readCalls != 1 {
		t.Fatalf("rawConn.Read called %d times, want 1", raw.readCalls)
	}
}
