package crypto

import (
	"crypto/cipher"
	"io"

	"github.com/xtls/xray-core/common/buf"
)

type CryptionReader struct {
	streamDiagnostics
	stream cipher.Stream
	reader io.Reader
}

func NewCryptionReader(stream cipher.Stream, reader io.Reader) *CryptionReader {
	return &CryptionReader{
		stream: stream,
		reader: reader,
	}
}

func (r *CryptionReader) Read(data []byte) (int, error) {
	nBytes, err := r.reader.Read(data)
	if nBytes < 0 || nBytes > len(data) {
		return 0, r.report(readFailure, io.ErrShortBuffer)
	}
	if nBytes > 0 {
		r.stream.XORKeyStream(data[:nBytes], data[:nBytes])
	}
	return nBytes, r.readError(err, false)
}

var _ buf.Writer = (*CryptionWriter)(nil)

type CryptionWriter struct {
	streamDiagnostics
	stream    cipher.Stream
	writer    io.Writer
	bufWriter buf.Writer
}

// NewCryptionWriter creates a new CryptionWriter.
func NewCryptionWriter(stream cipher.Stream, writer io.Writer) *CryptionWriter {
	return &CryptionWriter{
		stream:    stream,
		writer:    writer,
		bufWriter: buf.NewWriter(writer),
	}
}

// Write implements io.Writer.Write().
func (w *CryptionWriter) Write(data []byte) (int, error) {
	// Unlike WriteMultiBuffer, io.Writer does not own its input.
	encrypted := make([]byte, len(data))
	w.stream.XORKeyStream(encrypted, data)
	written := 0
	for written < len(encrypted) {
		n, err := w.writer.Write(encrypted[written:])
		if n < 0 || n > len(encrypted)-written || (n == 0 && err == nil) {
			return written, w.report(writeFailure, io.ErrShortWrite)
		}
		written += n
		if err != nil {
			return written, w.report(writeFailure, err)
		}
	}
	return written, nil
}

// WriteMultiBuffer implements buf.Writer.
func (w *CryptionWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for _, b := range mb {
		w.stream.XORKeyStream(b.Bytes(), b.Bytes())
	}

	return w.report(writeFailure, w.bufWriter.WriteMultiBuffer(mb))
}
