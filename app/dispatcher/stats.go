package dispatcher

import (
	"context"
	"io"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/features/stats"
)

// Diagnostics counts events across dispatchers. SniffMatches and SniffFallbacks
// count final decisions, including metadata-only requests. MetadataFallbacks is
// the subset of matches where only metadata identified the destination.
// Writer events count each wrapper separately, including stacked wrappers.
type Diagnostics struct {
	QUIC, VLESSProfile                                                            SniffOutcomes
	SniffMatches, SniffFallbacks, MetadataFallbacks                               uint64
	RouteForced, RouteRule, RouteDefault, RouteMissing, DispatchRejected          uint64
	WriterWrites, WriterErrors, WriterCloses, WriterCloseErrors, WriterInterrupts uint64
}

type diagnosticCounters struct {
	quic, vlessProfile                                                            sniffCounters
	sniffMatches, sniffFallbacks, metadataFallbacks                               atomic.Uint64
	routeForced, routeRule, routeDefault, routeMissing, dispatchRejected          atomic.Uint64
	writerWrites, writerErrors, writerCloses, writerCloseErrors, writerInterrupts atomic.Uint64
}

var diagnostics atomic.Pointer[diagnosticCounters]

// SetDiagnosticsEnabled opts into process-wide counters. Disabling discards
// the current counters. In-flight updates cannot leak into a later interval.
func SetDiagnosticsEnabled(enabled bool) {
	if !enabled {
		diagnostics.Store(nil)
	} else if diagnostics.Load() == nil {
		diagnostics.CompareAndSwap(nil, new(diagnosticCounters))
	}
}

// SnapshotDiagnostics reads each counter independently and returns zero while disabled.
func SnapshotDiagnostics() Diagnostics {
	c := diagnostics.Load()
	if c == nil {
		return Diagnostics{}
	}
	return Diagnostics{
		QUIC: c.quic.snapshot(), VLESSProfile: c.vlessProfile.snapshot(),
		SniffMatches: c.sniffMatches.Load(), SniffFallbacks: c.sniffFallbacks.Load(),
		MetadataFallbacks: c.metadataFallbacks.Load(),
		RouteForced:       c.routeForced.Load(), RouteRule: c.routeRule.Load(),
		RouteDefault: c.routeDefault.Load(), RouteMissing: c.routeMissing.Load(),
		DispatchRejected: c.dispatchRejected.Load(),
		WriterWrites:     c.writerWrites.Load(), WriterErrors: c.writerErrors.Load(),
		WriterCloses: c.writerCloses.Load(), WriterCloseErrors: c.writerCloseErrors.Load(),
		WriterInterrupts: c.writerInterrupts.Load(),
	}
}

// An interface holding a nil endpoint pointer is non-nil.
func nilEndpoint(v any) bool {
	return v == nil || (reflect.ValueOf(v).Kind() == reflect.Pointer && reflect.ValueOf(v).IsNil())
}

// WriterUnwrapper is implemented by transparent dispatcher wrappers. Raw
// splice code must not depend on a counter being the outermost concrete writer.
type WriterUnwrapper interface {
	UnwrapWriter() buf.Writer
}

type SizeStatWriter struct {
	Counter stats.Counter
	Writer  buf.Writer
}

func (w *SizeStatWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if w == nil {
		return writeStats(nil, nil, mb)
	}
	return writeStats(w.Writer, w.Counter, mb)
}

func (w *SizeStatWriter) Close() error { return closeStats(w.UnwrapWriter()) }
func (w *SizeStatWriter) Interrupt()   { interruptStats(w.UnwrapWriter()) }
func (w *SizeStatWriter) UnwrapWriter() buf.Writer {
	if w == nil {
		return nil
	}
	return w.Writer
}

func writeStats(writer buf.Writer, counter stats.Counter, mb buf.MultiBuffer) error {
	c := diagnostics.Load()
	var err error
	if nilEndpoint(writer) {
		buf.ReleaseMulti(mb)
		err = io.ErrClosedPipe
	} else {
		// Existing traffic counters charge attempted bytes, even on write failure.
		if counter != nil {
			counter.Add(int64(mb.Len()))
		}
		err = writer.WriteMultiBuffer(mb)
	}
	if c != nil {
		c.writerWrites.Add(1)
		if err != nil {
			c.writerErrors.Add(1)
		}
	}
	return err
}

func closeStats(writer buf.Writer) error {
	c := diagnostics.Load()
	var err error
	if !nilEndpoint(writer) {
		err = common.Close(writer)
	}
	if c != nil {
		c.writerCloses.Add(1)
		if err != nil {
			c.writerCloseErrors.Add(1)
		}
	}
	return err
}

func interruptStats(writer buf.Writer) {
	if c := diagnostics.Load(); c != nil {
		c.writerInterrupts.Add(1)
	}
	if !nilEndpoint(writer) {
		common.Interrupt(writer)
	}
}

// FindSizeStatCounter returns Xray's built-in per-user counter through any
// transparent writer wrappers. The bounded walk also protects against an
// accidentally cyclic wrapper implementation.
func FindSizeStatCounter(writer buf.Writer) stats.Counter {
	for range 16 {
		if w, ok := writer.(*SizeStatWriter); ok && w != nil {
			return w.Counter
		}
		w, ok := writer.(WriterUnwrapper)
		if !ok {
			return nil
		}
		next := w.UnwrapWriter()
		if next == nil || next == writer {
			return nil
		}
		writer = next
	}
	return nil
}

// FindAccountingCounter returns the embedder-owned counter associated with the
// actual writer direction. Raw copy can serve more than one VLESS direction,
// so selecting a fixed session uplink/downlink field is unsafe.
func FindAccountingCounter(writer buf.Writer) stats.Counter {
	for range 16 {
		if w, ok := writer.(*AccountingWriter); ok && w != nil {
			return w.Counter
		}
		w, ok := writer.(WriterUnwrapper)
		if !ok {
			return nil
		}
		next := w.UnwrapWriter()
		if next == nil || next == writer {
			return nil
		}
		writer = next
	}
	return nil
}

// AccountingWriter feeds an application-injected counter on buffered paths.
// Raw splice feeds the same counter explicitly from proxy.CopyRawConnIfExist.
type AccountingWriter struct {
	Counter stats.Counter
	Writer  buf.Writer
}

func (w *AccountingWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if w == nil {
		return writeStats(nil, nil, mb)
	}
	return writeStats(w.Writer, w.Counter, mb)
}

func (w *AccountingWriter) Close() error { return closeStats(w.UnwrapWriter()) }
func (w *AccountingWriter) Interrupt()   { interruptStats(w.UnwrapWriter()) }
func (w *AccountingWriter) UnwrapWriter() buf.Writer {
	if w == nil {
		return nil
	}
	return w.Writer
}

// AccountingReader feeds an application-injected counter on buffered uplink
// paths while preserving TimeoutReader and mux interruption semantics.
type AccountingReader struct {
	Counter stats.Counter
	Reader  buf.TimeoutReader
}

func (r *AccountingReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r == nil || nilEndpoint(r.Reader) {
		return nil, io.ErrClosedPipe
	}
	mb, err := r.Reader.ReadMultiBuffer()
	if r.Counter != nil {
		r.Counter.Add(int64(mb.Len()))
	}
	return mb, err
}

func (r *AccountingReader) ReadMultiBufferTimeout(d time.Duration) (buf.MultiBuffer, error) {
	if r == nil || nilEndpoint(r.Reader) {
		return nil, io.ErrClosedPipe
	}
	mb, err := r.Reader.ReadMultiBufferTimeout(d)
	if r.Counter != nil {
		r.Counter.Add(int64(mb.Len()))
	}
	return mb, err
}

func (r *AccountingReader) ReturnAnError(err error) {
	if r == nil || nilEndpoint(r.Reader) {
		return
	}
	if v, ok := r.Reader.(interface{ ReturnAnError(error) }); ok {
		v.ReturnAnError(err)
	}
}

func (r *AccountingReader) Recover() error {
	if r == nil || nilEndpoint(r.Reader) {
		return io.ErrClosedPipe
	}
	if v, ok := r.Reader.(interface{ Recover() error }); ok {
		return v.Recover()
	}
	return nil
}

func (r *AccountingReader) Close() error {
	if r == nil || nilEndpoint(r.Reader) {
		return nil
	}
	return common.Close(r.Reader)
}
func (r *AccountingReader) Interrupt() {
	if r != nil {
		interruptReader(r.Reader)
	}
}

// TimeoutWrapperReader may still have a read in flight after a timeout.
// Interrupt its source without touching the wrapper's pending read state.
func interruptReader(reader buf.Reader) {
	for !nilEndpoint(reader) {
		w, ok := reader.(*buf.TimeoutWrapperReader)
		if !ok {
			common.Interrupt(reader)
			return
		}
		reader = w.Reader
	}
}

// SplicePacer is implemented by an embedder-owned writer that enforces a
// per-credential byte rate on the buffered path. Raw splice bypasses every
// buf.Writer in the chain, so without this seam a rate-limited credential
// could only be enforced by refusing splice outright (CanSpliceCopy = 3) and
// paying userspace AEAD for every byte.
//
// The contract is deliberately "pay after copy": the pacer is charged for the
// bytes a chunk actually moved, never for a budget that may go unused. Charging
// up front would make a trickling connection slower than its configured rate.
type SplicePacer interface {
	// SpliceChunkBytes reports the largest chunk the pacer wants copied between
	// two charges. It bounds how far a single chunk may overshoot the rate, and
	// keeps one charge inside whatever wait budget the pacer enforces.
	SpliceChunkBytes() int
	// ChargeSplice blocks until n copied bytes are paid for. A returned error
	// tears the connection down, exactly as a buffered-path limiter error does.
	ChargeSplice(ctx context.Context, n int) error
}

// SplicePacerSource is implemented by transparent wrappers that own a pacer.
type SplicePacerSource interface {
	SplicePacer() SplicePacer
}

// FindSplicePacer returns the embedder-owned pacer for this writer direction,
// walking the same transparent wrapper chain as FindAccountingCounter. A nil
// result means "this direction is not rate limited"; callers that require
// enforcement must decide that from the session, never from a nil here.
func FindSplicePacer(writer buf.Writer) SplicePacer {
	for range 16 {
		if w, ok := writer.(SplicePacerSource); ok {
			if p := w.SplicePacer(); p != nil {
				return p
			}
		}
		w, ok := writer.(WriterUnwrapper)
		if !ok {
			return nil
		}
		next := w.UnwrapWriter()
		if next == nil || next == writer {
			return nil
		}
		writer = next
	}
	return nil
}
