package buf_test

import (
	"errors"
	"io"
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
)

type closeProbe struct {
	closes int
	err    error
}

func (p *closeProbe) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return nil, io.EOF
}

func (p *closeProbe) Close() error {
	p.closes++
	return p.err
}

type plainReader struct{}

func (plainReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return nil, io.EOF
}

func TestReaderClosePropagates(t *testing.T) {
	want := errors.New("close failed")
	t.Run("timeout wrapper", func(t *testing.T) {
		inner := &closeProbe{err: want}
		reader := &buf.TimeoutWrapperReader{Reader: inner}
		if err := reader.Close(); !errors.Is(err, want) || inner.closes != 1 {
			t.Fatalf("Close() = %v, closes %d", err, inner.closes)
		}
		if err := common.Close(reader); !errors.Is(err, want) || inner.closes != 2 {
			t.Fatalf("common.Close() = %v, closes %d", err, inner.closes)
		}
	})
	t.Run("endpoint override", func(t *testing.T) {
		inner := &closeProbe{err: want}
		reader := &buf.EndpointOverrideReader{Reader: inner}
		if err := reader.Close(); !errors.Is(err, want) || inner.closes != 1 {
			t.Fatalf("Close() = %v, closes %d", err, inner.closes)
		}
		if err := common.Close(reader); !errors.Is(err, want) || inner.closes != 2 {
			t.Fatalf("common.Close() = %v, closes %d", err, inner.closes)
		}
	})
	t.Run("non-closable inner", func(t *testing.T) {
		if err := (&buf.TimeoutWrapperReader{Reader: plainReader{}}).Close(); err != nil {
			t.Fatal(err)
		}
		if err := (&buf.EndpointOverrideReader{Reader: plainReader{}}).Close(); err != nil {
			t.Fatal(err)
		}
	})
}
