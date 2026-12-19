package crypto

import (
	"encoding/binary"
	"io"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
)

var errInvalidFrameSize = errors.New("数据帧长度无效")

// ChunkSizeDecoder is a utility class to decode size value from bytes.
type ChunkSizeDecoder interface {
	SizeBytes() int32
	Decode([]byte) (uint16, error)
}

// ChunkSizeEncoder is a utility class to encode size value into bytes.
type ChunkSizeEncoder interface {
	SizeBytes() int32
	Encode(uint16, []byte) []byte
}

type PaddingLengthGenerator interface {
	MaxPaddingLen() uint16
	NextPaddingLen() uint16
}

type PlainChunkSizeParser struct{}

func (PlainChunkSizeParser) SizeBytes() int32 {
	return 2
}

func (PlainChunkSizeParser) Encode(size uint16, b []byte) []byte {
	binary.BigEndian.PutUint16(b, size)
	return b[:2]
}

func (PlainChunkSizeParser) Decode(b []byte) (uint16, error) {
	if len(b) < 2 {
		return 0, io.ErrUnexpectedEOF
	}
	return binary.BigEndian.Uint16(b), nil
}

type AEADChunkSizeParser struct {
	Auth *AEADAuthenticator
}

func (p *AEADChunkSizeParser) SizeBytes() int32 {
	return 2 + int32(p.Auth.Overhead())
}

func (p *AEADChunkSizeParser) Encode(size uint16, b []byte) []byte {
	b, err := p.encode(size, b)
	common.Must(err)
	return b
}

func (p *AEADChunkSizeParser) encode(size uint16, b []byte) ([]byte, error) {
	binary.BigEndian.PutUint16(b, size-uint16(p.Auth.Overhead()))
	return p.Auth.Seal(b[:0], b[:2])
}

// The public encoder interface has no error result. Stream writers can
// propagate authentication errors without changing that interface.
func encodeChunkSize(encoder ChunkSizeEncoder, size uint16, dst []byte) error {
	if p, ok := encoder.(*AEADChunkSizeParser); ok {
		_, err := p.encode(size, dst)
		return err
	}
	encoder.Encode(size, dst)
	return nil
}

func (p *AEADChunkSizeParser) Decode(b []byte) (uint16, error) {
	b, err := p.Auth.Open(b[:0], b)
	if err != nil {
		return 0, err
	}
	if len(b) != 2 {
		return 0, errInvalidFrameSize
	}
	// Undo Encode's uint16 subtraction even for short chunks and zero.
	// AuthenticationReader validates the resulting size against the body.
	return binary.BigEndian.Uint16(b) + uint16(p.Auth.Overhead()), nil
}

type ChunkStreamReader struct {
	streamDiagnostics
	sizeDecoder ChunkSizeDecoder
	reader      *buf.BufferedReader

	buffer       []byte
	leftOverSize int32
	maxNumChunk  uint32
	numChunk     uint32
}

func NewChunkStreamReader(sizeDecoder ChunkSizeDecoder, reader io.Reader) *ChunkStreamReader {
	return NewChunkStreamReaderWithChunkCount(sizeDecoder, reader, 0)
}

func NewChunkStreamReaderWithChunkCount(sizeDecoder ChunkSizeDecoder, reader io.Reader, maxNumChunk uint32) *ChunkStreamReader {
	r := &ChunkStreamReader{
		sizeDecoder: sizeDecoder,
		buffer:      make([]byte, sizeDecoder.SizeBytes()),
		maxNumChunk: maxNumChunk,
	}
	if breader, ok := reader.(*buf.BufferedReader); ok {
		r.reader = breader
	} else {
		r.reader = &buf.BufferedReader{Reader: buf.NewReader(reader)}
	}

	return r
}

func (r *ChunkStreamReader) readSize() (uint16, error) {
	if _, err := io.ReadFull(r.reader, r.buffer); err != nil {
		return 0, r.readError(err, false)
	}
	size, err := r.sizeDecoder.Decode(r.buffer)
	return size, r.report(invalidFrame, err)
}

func (r *ChunkStreamReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	size := r.leftOverSize
	if size == 0 {
		if r.maxNumChunk > 0 {
			if r.numChunk >= r.maxNumChunk {
				return nil, io.EOF
			}
			r.numChunk++
		}
		nextSize, err := r.readSize()
		if err != nil {
			return nil, err
		}
		if nextSize == 0 {
			return nil, io.EOF
		}
		size = int32(nextSize)
	}
	r.leftOverSize = size

	mb, err := r.reader.ReadAtMost(size)
	if !mb.IsEmpty() {
		r.leftOverSize -= mb.Len()
		return mb, nil
	}
	buf.ReleaseMulti(mb)
	return nil, r.readError(err, true)
}

type ChunkStreamWriter struct {
	streamDiagnostics
	sizeEncoder ChunkSizeEncoder
	writer      buf.Writer
}

func NewChunkStreamWriter(sizeEncoder ChunkSizeEncoder, writer io.Writer) *ChunkStreamWriter {
	return &ChunkStreamWriter{
		sizeEncoder: sizeEncoder,
		writer:      buf.NewWriter(writer),
	}
}

func (w *ChunkStreamWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	const sliceSize = 8192
	sizeBytes := w.sizeEncoder.SizeBytes()
	if sizeBytes < 0 || sizeBytes > buf.Size {
		buf.ReleaseMulti(mb)
		return w.report(invalidFrame, errInvalidFrameSize)
	}
	mbLen := mb.Len()
	mb2Write := make(buf.MultiBuffer, 0, mbLen/buf.Size+mbLen/sliceSize+2)

	for {
		mb2, slice := buf.SplitSize(mb, sliceSize)
		mb = mb2

		b := buf.New()
		if err := encodeChunkSize(w.sizeEncoder, uint16(slice.Len()), b.Extend(sizeBytes)); err != nil {
			b.Release()
			buf.ReleaseMulti(mb2Write)
			buf.ReleaseMulti(slice)
			buf.ReleaseMulti(mb)
			return w.report(sealFailure, err)
		}
		mb2Write = append(mb2Write, b)
		mb2Write = append(mb2Write, slice...)

		if mb.IsEmpty() {
			buf.ReleaseMulti(mb)
			break
		}
	}

	return w.report(writeFailure, w.writer.WriteMultiBuffer(mb2Write))
}
