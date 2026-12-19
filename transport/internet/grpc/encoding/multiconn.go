package encoding

import (
	"context"
	"io"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
)

type MultiHunkConn interface {
	Context() context.Context
	Send(*MultiHunk) error
	Recv() (*MultiHunk, error)
	SendMsg(m interface{}) error
	RecvMsg(m interface{}) error
}

type MultiHunkReaderWriter struct {
	streamState
	hc MultiHunkConn
}

func NewMultiHunkReadWriter(hc MultiHunkConn, cancel context.CancelFunc) *MultiHunkReaderWriter {
	return &MultiHunkReaderWriter{hc: hc, streamState: streamState{cancel: cancel}}
}

func NewMultiHunkConn(hc MultiHunkConn, cancel context.CancelFunc, trustedXForwardedFor []string) net.Conn {
	rAddr := remoteAddrFromContext(hc.Context(), trustedXForwardedFor)
	lAddr := localAddrFromContext(hc.Context())
	wrc := NewMultiHunkReadWriter(hc, cancel)
	return cnc.NewConnection(
		cnc.ConnectionInputMulti(wrc),
		cnc.ConnectionOutputMulti(wrc),
		cnc.ConnectionOnClose(wrc),
		cnc.ConnectionRemoteAddr(rAddr),
		cnc.ConnectionLocalAddr(lAddr),
	)
}

func (h *MultiHunkReaderWriter) ReadMultiBuffer() (buf.MultiBuffer, error) {
	h.readMu.Lock()
	defer h.readMu.Unlock()
	for !h.closed.Load() {
		hunk, err := h.hc.Recv()
		if err != nil {
			if err == io.EOF {
				return nil, err
			}
			return nil, errors.New("failed to fetch hunk from gRPC tunnel").Base(err)
		}
		var mb buf.MultiBuffer
		for _, b := range hunk.Data {
			if len(b) == 0 {
				continue
			}
			if cap(b) >= buf.Size {
				mb = append(mb, buf.NewExisted(b))
			} else {
				nb := buf.New()
				nb.Write(b)
				mb = append(mb, nb)
			}
		}
		if len(mb) != 0 {
			return mb, nil
		}
	}
	return nil, io.EOF
}

func (h *MultiHunkReaderWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	if h.closed.Load() {
		return io.ErrClosedPipe
	}

	hunks := make([][]byte, 0, len(mb))

	for _, b := range mb {
		if b.Len() > 0 {
			hunks = append(hunks, b.Bytes())
		}
	}

	err := h.hc.Send(&MultiHunk{Data: hunks})
	if err != nil {
		return err
	}
	return nil
}

func (h *MultiHunkReaderWriter) Close() error {
	return h.close(h.hc)
}
