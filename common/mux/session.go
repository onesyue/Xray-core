package mux

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/transport"
)

type SessionManager struct {
	sync.RWMutex
	sessions map[uint16]*Session
	count    uint32
	closed   bool
}

func NewSessionManager() *SessionManager {
	return &SessionManager{
		count:    0,
		sessions: make(map[uint16]*Session, 16),
	}
}

func (m *SessionManager) Closed() bool {
	m.RLock()
	defer m.RUnlock()

	return m.closed
}

func (m *SessionManager) Size() int {
	m.RLock()
	defer m.RUnlock()

	return len(m.sessions)
}

func (m *SessionManager) Count() int {
	m.RLock()
	defer m.RUnlock()

	return int(m.count)
}

func (m *SessionManager) Allocate(strategy *ClientStrategy, input buf.Reader, output buf.Writer) *Session {
	return m.allocate(strategy, input, output, protocol.TransferTypeStream)
}

func (m *SessionManager) allocate(strategy *ClientStrategy, input buf.Reader, output buf.Writer, transferType protocol.TransferType) *Session {
	m.Lock()
	defer m.Unlock()

	if m.closed || len(m.sessions) == 1<<16 ||
		(strategy.MaxConcurrency > 0 && uint32(len(m.sessions)) >= strategy.MaxConcurrency) ||
		(strategy.MaxConnection > 0 && m.count >= strategy.MaxConnection) {
		return nil
	}

	// Unlimited workers may wrap their 16-bit IDs while older sessions live.
	m.count++
	id := uint16(m.count)
	for m.sessions[id] != nil {
		id++
	}
	s := &Session{
		input:        input,
		output:       &boundedWriter{writer: output},
		transferType: transferType,
		ID:           id,
		parent:       m,
		done:         done.New(),
	}
	m.sessions[id] = s
	return s
}

func (m *SessionManager) Add(s *Session) bool {
	m.Lock()
	defer m.Unlock()
	return m.addLocked(s)
}

// addXUDP publishes the new owner and registers it before a competing claim
// can close it.
func (m *SessionManager) addXUDP(s *Session) bool {
	m.Lock()
	defer m.Unlock()
	XUDPManager.Lock()
	defer XUDPManager.Unlock()
	s.XUDP.Mux = s
	s.XUDP.Status = Active
	return m.addLocked(s)
}

func (m *SessionManager) addLocked(s *Session) bool {
	if m.closed || m.sessions[s.ID] != nil || s.closed.Load() || (s.parent != nil && s.parent != m) {
		return false
	}

	m.count++
	if s.parent == nil {
		s.parent = m
	}
	m.sessions[s.ID] = s
	return true
}

func (m *SessionManager) Remove(locked bool, id uint16) {
	if !locked {
		m.Lock()
		defer m.Unlock()
	}
	delete(m.sessions, id)
}

func (m *SessionManager) Get(id uint16) (*Session, bool) {
	m.RLock()
	defer m.RUnlock()

	if m.closed {
		return nil, false
	}

	s, found := m.sessions[id]
	return s, found
}

// monitor owns the worker transport. Cancellation must interrupt both directions
// even when the frame loop is blocked and cannot observe ctx.Done itself.
func (m *SessionManager) monitor(ctx context.Context, cancel context.CancelFunc, link *transport.Link, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		m.RLock()
		checkSize, checkCount := len(m.sessions), int(m.count)
		m.RUnlock()
		select {
		case <-ctx.Done():
		case <-ticker.C:
			if !m.CloseIfNoSessionAndIdle(checkSize, checkCount) {
				continue
			}
			cancel()
		}
		_ = common.Interrupt(link.Writer)
		_ = common.Interrupt(link.Reader)
		_ = m.Close()
		return
	}
}

func (m *SessionManager) CloseIfNoSessionAndIdle(checkSize int, checkCount int) bool {
	m.Lock()
	defer m.Unlock()

	if m.closed {
		return true
	}

	if len(m.sessions) != 0 || checkSize != 0 || checkCount != int(m.count) {
		return false
	}

	m.closed = true

	m.sessions = nil
	return true
}

func (m *SessionManager) Close() error {
	m.Lock()
	m.closed = true
	sessions := m.sessions
	m.sessions = nil
	m.Unlock()

	// Callbacks can block or call back into the manager.
	for _, s := range sessions {
		s.abort()
	}
	return nil
}

// Session represents a client connection in a Mux connection.
type Session struct {
	input        buf.Reader
	output       buf.Writer
	parent       *SessionManager
	ID           uint16
	transferType protocol.TransferType
	closed       atomic.Bool
	stopXUDP     sync.Once
	readMu       sync.Mutex
	writeMu      sync.Mutex
	done         *done.Instance
	XUDP         *XUDP
}

type recoverableReader interface {
	ReturnAnError(error)
	Recover() error
}

// Guard the packet link against late writes from a detached frame loop.
// Responses on the shared transport remain independent of this lock.
type xudpWriter struct{ *Session }

func (w xudpWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.closed.Load() {
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	return w.output.WriteMultiBuffer(mb)
}

// A handoff waits for pending reads, even if the old handler is still
// writing a response on its own transport.
type xudpReader struct{ *Session }

func (r xudpReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.readMu.Lock()
	defer r.readMu.Unlock()
	if r.closed.Load() {
		return nil, io.EOF
	}
	mb, err := r.input.ReadMultiBuffer()
	if r.closed.Load() {
		buf.ReleaseMulti(mb)
		return nil, io.EOF
	}
	return mb, err
}

// detachXUDP waits outside both manager locks. If data won the race with
// the stop signal, drain the pending EOF before sending the next request.
func (s *Session) detachXUDP() {
	_ = s.Close(false)
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if input, ok := s.input.(recoverableReader); ok {
		_ = input.Recover()
	}
}

// Close closes all resources associated with this session.
func (s *Session) Close(locked bool) error {
	s.close(locked, false)
	return nil
}

func (s *Session) abort() {
	s.close(false, true)
}

func (s *Session) close(locked, abort bool) {
	if !locked {
		s.parent.Lock()
	}
	first := !s.closed.Swap(true)
	// Closing a rejected or detached session must not evict the current owner.
	if first && s.parent.sessions[s.ID] == s {
		delete(s.parent.sessions, s.ID)
	}
	if !locked {
		s.parent.Unlock()
	}

	if first && s.done != nil {
		s.done.Close()
	}
	if s.XUDP != nil {
		// A concurrent handoff must wait until the stop signal is posted.
		s.stopXUDP.Do(s.closeXUDP)
	} else if first {
		_ = common.Interrupt(s.input)
		if abort {
			_ = common.Interrupt(s.output)
		} else {
			_ = common.Close(s.output)
		}
	}
}

func (s *Session) closeXUDP() {
	// An idle link is reusable. An in-flight packet cannot be handed off
	// safely, so interrupt it and let the next claim retry on a fresh link.
	if s.writeMu.TryLock() {
		s.writeMu.Unlock()
	} else {
		_ = common.Interrupt(s.output)
	}
	if input, ok := s.input.(recoverableReader); ok {
		input.ReturnAnError(io.EOF)
	} else {
		_ = common.Interrupt(s.input)
	}
	XUDPManager.Lock()
	if s.XUDP.Status == Active {
		if out, ok := s.output.(*boundedWriter); ok && out.closed.Load() {
			delete(XUDPManager.Map, s.XUDP.GlobalID)
			XUDPManager.Unlock()
			_ = common.Interrupt(s.input)
			return
		}
		s.XUDP.Expire = time.Now().Add(time.Minute)
		s.XUDP.Status = Expiring
		errors.LogDebug(context.Background(), "XUDP put ", s.XUDP.GlobalID)
	}
	XUDPManager.Unlock()
}

// NewReader creates a buf.Reader based on the transfer type of this Session.
func (s *Session) NewReader(reader *buf.BufferedReader, dest *net.Destination) buf.Reader {
	if s.transferType == protocol.TransferTypeStream {
		return NewStreamReader(reader)
	}
	return NewPacketReader(reader, dest)
}

const (
	Initializing = 0
	Active       = 1
	Expiring     = 2
)

type XUDP struct {
	GlobalID [8]byte
	Status   uint64
	Expire   time.Time
	Mux      *Session
}

func (x *XUDP) Interrupt() {
	common.Interrupt(x.Mux.input)
	common.Close(x.Mux.output)
}

var XUDPManager struct {
	sync.Mutex
	Map map[[8]byte]*XUDP
}

func init() {
	XUDPManager.Map = make(map[[8]byte]*XUDP)
	go func() {
		for {
			time.Sleep(time.Minute)
			now := time.Now()
			var expired []*XUDP
			XUDPManager.Lock()
			for id, x := range XUDPManager.Map {
				if x.Status == Expiring && now.After(x.Expire) {
					delete(XUDPManager.Map, id)
					expired = append(expired, x)
				}
			}
			XUDPManager.Unlock()
			for _, x := range expired {
				x.Interrupt()
				errors.LogDebug(context.Background(), "XUDP del ", x.GlobalID)
			}
		}
	}()
}
