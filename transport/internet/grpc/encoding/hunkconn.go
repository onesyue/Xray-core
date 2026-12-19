package encoding

import (
	"context"
	"io"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
)

type HunkConn interface {
	Context() context.Context
	Send(*Hunk) error
	Recv() (*Hunk, error)
	SendMsg(m interface{}) error
	RecvMsg(m interface{}) error
}

type StreamCloser interface {
	CloseSend() error
}

type HunkReaderWriter struct {
	streamState
	hc    HunkConn
	buf   []byte
	index int
}

func NewHunkReadWriter(hc HunkConn, cancel context.CancelFunc) *HunkReaderWriter {
	return &HunkReaderWriter{hc: hc, streamState: streamState{cancel: cancel}}
}

func NewHunkConn(hc HunkConn, cancel context.CancelFunc, trustedXForwardedFor []string) net.Conn {
	rAddr := remoteAddrFromContext(hc.Context(), trustedXForwardedFor)
	lAddr := localAddrFromContext(hc.Context())
	wrc := NewHunkReadWriter(hc, cancel)
	return cnc.NewConnection(
		cnc.ConnectionInput(wrc),
		cnc.ConnectionOutput(wrc),
		cnc.ConnectionOnClose(wrc),
		cnc.ConnectionRemoteAddr(rAddr),
		cnc.ConnectionLocalAddr(lAddr),
	)
}

// fetch skips empty messages and preserves a partially consumed frame.
func (h *HunkReaderWriter) fetch() error {
	for !h.closed.Load() {
		if h.index < len(h.buf) {
			return nil
		}
		hunk, err := h.hc.Recv()
		if err != nil {
			if err == io.EOF {
				return err
			}
			return errors.New("failed to fetch hunk from gRPC tunnel").Base(err)
		}
		h.buf = hunk.Data
		h.index = 0
	}
	return io.EOF
}

func (h *HunkReaderWriter) Read(b []byte) (int, error) {
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if len(b) == 0 {
		return 0, nil
	}
	if err := h.fetch(); err != nil {
		return 0, err
	}
	n := copy(b, h.buf[h.index:])
	h.index += n
	return n, nil
}

func (h *HunkReaderWriter) ReadMultiBuffer() (buf.MultiBuffer, error) {
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if err := h.fetch(); err != nil {
		return nil, err
	}
	var b *buf.Buffer
	if cap(h.buf) >= buf.Size {
		b = buf.NewExisted(h.buf)
		b.Advance(int32(h.index))
	} else {
		b = buf.New()
		b.Write(h.buf[h.index:])
	}
	h.buf = nil
	h.index = 0
	return buf.MultiBuffer{b}, nil
}

func (h *HunkReaderWriter) Write(buf []byte) (int, error) {
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	if h.closed.Load() {
		return 0, io.ErrClosedPipe
	}

	err := h.hc.Send(&Hunk{Data: buf[:]})
	if err != nil {
		return 0, errors.New("failed to send data over gRPC tunnel").Base(err)
	}
	return len(buf), nil
}

func (h *HunkReaderWriter) Close() error {
	return h.close(h.hc)
}
