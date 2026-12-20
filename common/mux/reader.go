package mux

import (
	"io"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
)

// PacketReader is an io.Reader that reads whole chunk of Mux frames every time.
type PacketReader struct {
	reader io.Reader
	eof    bool
	dest   net.Destination
}

// NewPacketReader creates a new PacketReader.
// dest is copied because the caller reuses it for the next frame.
func NewPacketReader(reader io.Reader, dest *net.Destination) *PacketReader {
	return &PacketReader{
		reader: reader,
		eof:    false,
		dest:   *dest,
	}
}

// ReadMultiBuffer implements buf.Reader.
func (r *PacketReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.eof {
		return nil, io.EOF
	}

	// A failed read can already have consumed a prefix or payload bytes.
	r.eof = true
	size, err := serial.ReadUint16(r.reader)
	if err != nil {
		return nil, frameReadError(err)
	}

	if size > buf.Size {
		diagnostics.oversizedPackets.Add(1)
		return nil, errors.New("packet size too large: ", size)
	}

	b := buf.New()
	if _, err := b.ReadFullFrom(r.reader, int32(size)); err != nil {
		b.Release()
		return nil, frameReadError(err)
	}
	if r.dest.Network == net.Network_UDP {
		b.UDP = &r.dest // only one packet is read, so b owns r.dest
	}
	return buf.MultiBuffer{b}, nil
}

// EOF while reading a required field is not a clean end of the mux stream.
// In particular, buf.Copy treats an ordinary EOF as success.
func frameReadError(err error) error {
	if cause := errors.Cause(err); cause == io.EOF || cause == io.ErrUnexpectedEOF {
		diagnostics.truncatedFrames.Add(1)
		return io.ErrUnexpectedEOF
	}
	return err
}

type streamReader struct {
	reader    *buf.BufferedReader
	remaining int32
}

// NewStreamReader reads one length-prefixed frame. A zero remaining count
// denotes a completed frame; only the initial read needs a length prefix.
func NewStreamReader(reader *buf.BufferedReader) buf.Reader {
	return &streamReader{reader: reader, remaining: -1}
}

func (r *streamReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.remaining < 0 {
		size, err := serial.ReadUint16(r.reader)
		if err != nil {
			r.remaining = 0
			return nil, frameReadError(err)
		}
		r.remaining = int32(size)
	}
	if r.remaining == 0 {
		return nil, io.EOF
	}
	mb, err := r.reader.ReadAtMost(min(r.remaining, streamChunkSize))
	if err != nil {
		r.remaining = 0
		return nil, frameReadError(err)
	}
	r.remaining -= mb.Len()
	return mb, nil
}
