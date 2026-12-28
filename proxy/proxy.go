// Package proxy contains all proxies used by Xray.
//
// To implement an inbound or outbound proxy, one needs to do the following:
// 1. Implement the interface(s) below.
// 2. Register a config creator through common.RegisterConfig.
package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	stderrors "errors"
	"io"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/pires/go-proxyproto"
	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/proxy/vless/encryption"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/finalmask"
	"github.com/xtls/xray-core/transport/internet/reality"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tls"
)

var (
	Tls13SupportedVersions  = []byte{0x00, 0x2b, 0x00, 0x02, 0x03, 0x04}
	TlsClientHandShakeStart = []byte{0x16, 0x03}
	TlsServerHandShakeStart = []byte{0x16, 0x03, 0x03}
	TlsApplicationDataStart = []byte{0x17, 0x03, 0x03}

	Tls13CipherSuiteDic = map[uint16]string{
		0x1301: "TLS_AES_128_GCM_SHA256",
		0x1302: "TLS_AES_256_GCM_SHA384",
		0x1303: "TLS_CHACHA20_POLY1305_SHA256",
		0x1304: "TLS_AES_128_CCM_SHA256",
		0x1305: "TLS_AES_128_CCM_8_SHA256",
	}
)

const (
	TlsHandshakeTypeClientHello byte = 0x01
	TlsHandshakeTypeServerHello byte = 0x02

	CommandPaddingContinue byte = 0x00
	CommandPaddingEnd      byte = 0x01
	CommandPaddingDirect   byte = 0x02
)

// An Inbound processes inbound connections.
type Inbound interface {
	// Network returns a list of networks that this inbound supports. Connections with not-supported networks will not be passed into Process().
	Network() []net.Network

	// Process processes a connection of given network. If necessary, the Inbound can dispatch the connection to an Outbound.
	Process(context.Context, net.Network, stat.Connection, routing.Dispatcher) error
}

// An Outbound process outbound connections.
type Outbound interface {
	// Process processes the given connection. The given dialer may be used to dial a system outbound connection.
	Process(context.Context, *transport.Link, internet.Dialer) error
}

// UserManager is the interface for Inbounds and Outbounds that can manage their users.
type UserManager interface {
	// AddUser adds a new user.
	AddUser(context.Context, *protocol.MemoryUser) error

	// RemoveUser removes a user by email.
	RemoveUser(context.Context, string) error

	// Get user by email.
	GetUser(context.Context, string) *protocol.MemoryUser

	// Get all users.
	GetUsers(context.Context) []*protocol.MemoryUser

	// Get users count.
	GetUsersCount(context.Context) int64
}

type GetInbound interface {
	GetInbound() Inbound
}

type GetOutbound interface {
	GetOutbound() Outbound
}

// TrafficState is used to track uplink and downlink of one connection
// It is used by XTLS to determine if switch to raw copy mode, It is used by Vision to calculate padding
type TrafficState struct {
	// Both directions inspect the same TLS handshake.
	filterMu               sync.Mutex
	UserUUID               []byte
	NumberOfPacketToFilter int
	EnableXtls             bool
	IsTLS12orAbove         bool
	IsTLS                  bool
	Cipher                 uint16
	RemainingServerHello   int32
	Inbound                InboundState
	Outbound               OutboundState
}

type InboundState struct {
	// reader link state
	WithinPaddingBuffers   bool
	UplinkReaderDirectCopy bool
	RemainingCommand       int32
	RemainingContent       int32
	RemainingPadding       int32
	CurrentCommand         int
	// write link state
	IsPadding                bool
	DownlinkWriterDirectCopy bool
}

type OutboundState struct {
	// reader link state
	WithinPaddingBuffers     bool
	DownlinkReaderDirectCopy bool
	RemainingCommand         int32
	RemainingContent         int32
	RemainingPadding         int32
	CurrentCommand           int
	// write link state
	IsPadding              bool
	UplinkWriterDirectCopy bool
}

func NewTrafficState(userUUID []byte) *TrafficState {
	return &TrafficState{
		UserUUID:               userUUID,
		NumberOfPacketToFilter: 8,
		EnableXtls:             false,
		IsTLS12orAbove:         false,
		IsTLS:                  false,
		Cipher:                 0,
		RemainingServerHello:   -1,
		Inbound: InboundState{
			WithinPaddingBuffers:     true,
			UplinkReaderDirectCopy:   false,
			RemainingCommand:         -1,
			RemainingContent:         -1,
			RemainingPadding:         -1,
			CurrentCommand:           0,
			IsPadding:                true,
			DownlinkWriterDirectCopy: false,
		},
		Outbound: OutboundState{
			WithinPaddingBuffers:     true,
			DownlinkReaderDirectCopy: false,
			RemainingCommand:         -1,
			RemainingContent:         -1,
			RemainingPadding:         -1,
			CurrentCommand:           0,
			IsPadding:                true,
			UplinkWriterDirectCopy:   false,
		},
	}
}

// VisionReader is used to read xtls vision protocol
// Note Vision probably only make sense as the inner most layer of reader, since it need assess traffic state from origin proxy traffic
type VisionReader struct {
	buf.Reader
	trafficState *TrafficState
	ctx          context.Context
	isUplink     bool
	conn         net.Conn
	input        *bytes.Reader
	rawInput     **bytes.Buffer
	ob           *session.Outbound

	// internal
	directReadCounter stats.Counter
	matchedUUID       int
}

func NewVisionReader(reader buf.Reader, trafficState *TrafficState, isUplink bool, ctx context.Context, conn net.Conn, input *bytes.Reader, rawInput **bytes.Buffer, ob *session.Outbound) *VisionReader {
	return &VisionReader{
		Reader:       reader,
		trafficState: trafficState,
		ctx:          ctx,
		isUplink:     isUplink,
		conn:         conn,
		input:        input,
		rawInput:     rawInput,
		ob:           ob,
	}
}

func (w *VisionReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	buffer, err := w.Reader.ReadMultiBuffer()
	var withinPaddingBuffers *bool
	var remainingCommand *int32
	var remainingContent *int32
	var remainingPadding *int32
	var currentCommand *int
	var switchToDirectCopy *bool
	if w.isUplink {
		withinPaddingBuffers = &w.trafficState.Inbound.WithinPaddingBuffers
		remainingCommand = &w.trafficState.Inbound.RemainingCommand
		remainingContent = &w.trafficState.Inbound.RemainingContent
		remainingPadding = &w.trafficState.Inbound.RemainingPadding
		currentCommand = &w.trafficState.Inbound.CurrentCommand
		switchToDirectCopy = &w.trafficState.Inbound.UplinkReaderDirectCopy
	} else {
		withinPaddingBuffers = &w.trafficState.Outbound.WithinPaddingBuffers
		remainingCommand = &w.trafficState.Outbound.RemainingCommand
		remainingContent = &w.trafficState.Outbound.RemainingContent
		remainingPadding = &w.trafficState.Outbound.RemainingPadding
		currentCommand = &w.trafficState.Outbound.CurrentCommand
		switchToDirectCopy = &w.trafficState.Outbound.DownlinkReaderDirectCopy
	}

	if *switchToDirectCopy {
		if w.directReadCounter != nil {
			w.directReadCounter.Add(int64(buffer.Len()))
		}
		return buffer, err
	}

	if *withinPaddingBuffers {
		mb := make(buf.MultiBuffer, 0, len(buffer))
		for _, b := range buffer {
			if b.IsEmpty() {
				b.Release()
				continue
			}
			if !*withinPaddingBuffers {
				mb = append(mb, b)
				continue
			}

			// Only retain a count while a possible UUID spans reads. A
			// mismatching prefix belongs to the unframed stream.
			id := w.trafficState.UserUUID
			if *remainingCommand == -1 && len(id) == 16 && (w.matchedUUID > 0 || b.Len() < 16) {
				n := min(16-w.matchedUUID, int(b.Len()))
				if bytes.Equal(b.Bytes()[:n], id[w.matchedUUID:w.matchedUUID+n]) {
					b.Advance(int32(n))
					w.matchedUUID += n
					if w.matchedUUID == 16 {
						*remainingCommand = 5
						w.matchedUUID = 0
					}
					if b.IsEmpty() {
						b.Release()
						continue
					}
				} else if w.matchedUUID > 0 {
					mb = buf.MergeBytes(mb, id[:w.matchedUUID])
					w.matchedUUID = 0
				}
			}
			out := XtlsUnpadding(b, w.trafficState, w.isUplink, w.ctx)
			if out.IsEmpty() {
				out.Release()
			} else {
				mb = append(mb, out)
			}
			// A partial command may already contain the direct-copy byte.
			// Only a completed terminal block resets RemainingCommand to -1.
			if *remainingCommand == -1 && (*currentCommand == 1 || *currentCommand == 2) {
				*withinPaddingBuffers = false
				*switchToDirectCopy = *currentCommand == 2
			}
		}
		if err != nil && w.matchedUUID > 0 {
			mb = buf.MergeBytes(mb, w.trafficState.UserUUID[:w.matchedUUID])
			w.matchedUUID = 0
		}
		buffer = mb
		// Five command bytes outstanding after a complete Continue block
		// is a clean boundary. After just the UUID no block has arrived.
		if err != nil && errors.Cause(err) == io.EOF && (*remainingContent > 0 || *remainingPadding > 0 ||
			(*remainingCommand > 0 && (*remainingCommand < 5 || *remainingContent < 0))) {
			err = io.ErrUnexpectedEOF
		}
	}
	if !buffer.IsEmpty() {
		w.trafficState.filterTLS(buffer, w.ctx)
	}

	if *switchToDirectCopy {
		// XTLS Vision processes TLS-like conn's input and rawInput
		if inputBuffer, err := buf.ReadFrom(w.input); err == nil && !inputBuffer.IsEmpty() {
			buffer, _ = buf.MergeMulti(buffer, inputBuffer)
		}
		*w.input = bytes.Reader{} // release memory
		w.input = nil

		if raw := *w.rawInput; raw != nil {
			if rawInputBuffer, err := buf.ReadFrom(raw); err == nil && !rawInputBuffer.IsEmpty() {
				buffer, _ = buf.MergeMulti(buffer, rawInputBuffer)
			}
			// *raw = bytes.Buffer{} // may not be suitable for Go 1.27.3+
		}
		w.rawInput = nil

		if inbound := session.InboundFromContext(w.ctx); inbound != nil && inbound.Conn != nil {
			// if w.isUplink && inbound.CanSpliceCopy == 2 { // TODO: enable uplink splice
			// 	inbound.CanSpliceCopy = 1
			// }
			if !w.isUplink && w.ob != nil && w.ob.CanSpliceCopy == 2 { // ob need to be passed in due to context can have more than one ob
				w.ob.CanSpliceCopy = 1
			}
		}
		SuppressOuterCloseNotify(w.conn)
		readerConn, readCounter, _ := UnwrapRawConn(w.conn)
		w.directReadCounter = readCounter
		w.Reader = buf.NewReader(readerConn)
	}
	return buffer, err
}

// VisionWriter is used to write xtls vision protocol
// Note Vision probably only make sense as the inner most layer of writer, since it need assess traffic state from origin proxy traffic
type VisionWriter struct {
	buf.Writer
	trafficState *TrafficState
	ctx          context.Context
	isUplink     bool
	conn         net.Conn
	ob           *session.Outbound

	// internal
	writeOnceUserUUID  []byte
	directWriteCounter stats.Counter
	// bytes of the current inner TLS record that earlier writes have not covered, -1 if unknown
	recordRemaining int32
	recordType      byte

	testseed []uint32
}

func NewVisionWriter(writer buf.Writer, trafficState *TrafficState, isUplink bool, ctx context.Context, conn net.Conn, ob *session.Outbound, testseed []uint32) *VisionWriter {
	w := make([]byte, len(trafficState.UserUUID))
	copy(w, trafficState.UserUUID)
	if len(testseed) < 4 {
		testseed = []uint32{900, 500, 900, 256}
	}
	return &VisionWriter{
		Writer:            writer,
		trafficState:      trafficState,
		ctx:               ctx,
		writeOnceUserUUID: w,
		isUplink:          isUplink,
		conn:              conn,
		ob:                ob,
		testseed:          testseed,
	}
}

func (w *VisionWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	var isPadding *bool
	var switchToDirectCopy *bool
	var spliceReadyInbound *session.Inbound
	var rest buf.MultiBuffer
	if w.isUplink {
		isPadding = &w.trafficState.Outbound.IsPadding
		switchToDirectCopy = &w.trafficState.Outbound.UplinkWriterDirectCopy
	} else {
		isPadding = &w.trafficState.Inbound.IsPadding
		switchToDirectCopy = &w.trafficState.Inbound.DownlinkWriterDirectCopy
	}

	if *switchToDirectCopy {
		if inbound := session.InboundFromContext(w.ctx); inbound != nil {
			if !w.isUplink && inbound.CanSpliceCopy == 2 {
				spliceReadyInbound = inbound
			}
			// if w.isUplink && w.ob != nil && w.ob.CanSpliceCopy == 2 { // TODO: enable uplink splice
			// 	w.ob.CanSpliceCopy = 1
			// }
		}
		SuppressOuterCloseNotify(w.conn)
		rawConn, _, writerCounter := UnwrapRawConn(w.conn)
		w.Writer = buf.NewWriter(rawConn)
		w.directWriteCounter = writerCounter
		*switchToDirectCopy = false
	}
	if !mb.IsEmpty() && w.directWriteCounter != nil {
		w.directWriteCounter.Add(int64(mb.Len()))
	}

	isTLS, enableXtls, endEarly := w.trafficState.filterTLS(mb, w.ctx)
	if *isPadding {
		if len(mb) == 1 && mb[0] == nil {
			mb[0] = XtlsPadding(nil, CommandPaddingContinue, &w.writeOnceUserUUID, true, w.ctx, w.testseed) // we do a long padding to hide vless header
		} else {
			// Records can span writes, so end the padding on the last record boundary
			// in this write and send the rest after the switch (rest)
			var end int32
			end, w.recordRemaining, w.recordType = tlsRecordEnd(mb, max(w.recordRemaining, 0), w.recordType)
			isComplete := isTLS && end > 0
			if isComplete && end < mb.Len() {
				var head buf.MultiBuffer
				rest, head = buf.SplitSize(mb, end)
				if n := head.Len(); n < end {
					var tail buf.MultiBuffer
					rest, tail = buf.SplitSize(rest, end-n)
					head = append(head, tail...)
				}
				mb = head
			}
			mb = ReshapeMultiBuffer(w.ctx, mb)
			longPadding := isTLS
			for i, b := range mb {
				if isComplete {
					if enableXtls {
						*switchToDirectCopy = true
					}
					var command byte = CommandPaddingContinue
					if i == len(mb)-1 {
						command = CommandPaddingEnd
						if enableXtls {
							command = CommandPaddingDirect
						}
					}
					mb[i] = XtlsPadding(b, command, &w.writeOnceUserUUID, true, w.ctx, w.testseed)
					*isPadding = false // padding going to end
					longPadding = false
					continue
				} else if endEarly { // For compatibility with earlier vision receiver, we finish padding 1 packet early
					*isPadding = false
					mb[i] = XtlsPadding(b, CommandPaddingEnd, &w.writeOnceUserUUID, longPadding, w.ctx, w.testseed)
					break
				}
				var command byte = CommandPaddingContinue
				if i == len(mb)-1 && !*isPadding {
					command = CommandPaddingEnd
					if enableXtls {
						command = CommandPaddingDirect
					}
				}
				mb[i] = XtlsPadding(b, command, &w.writeOnceUserUUID, longPadding, w.ctx, w.testseed)
			}
		}
	}
	if err := w.Writer.WriteMultiBuffer(mb); err != nil {
		buf.ReleaseMulti(rest)
		return err
	}
	if !rest.IsEmpty() {
		return w.WriteMultiBuffer(rest) // after the switch, unpadded
	}
	if spliceReadyInbound != nil && spliceReadyInbound.CanSpliceCopy == 2 {
		// Enable splice only after this write has completed to avoid racing
		// concurrent direct writes to the same TCP connection.
		spliceReadyInbound.CanSpliceCopy = 1
	}
	return nil
}

// tlsRecordEnd walks mb as TLS records. The first skip bytes finish a record of
// type typ from an earlier write. It returns the end of the last complete
// application data record (0 if there is none, or if mb holds a handshake
// record), how many bytes of the last record are still to come (-1 if mb is not
// TLS records or ends inside a record header) and the type of that record.
func tlsRecordEnd(mb buf.MultiBuffer, skip int32, typ byte) (end int32, remaining int32, lastType byte) {
	totalLen := int(mb.Len())
	i := int(skip)
	if i < 0 {
		return 0, -1, 0
	}
	handshake := skip > 0 && typ == 0x16
	if skip > 0 && typ == 0x17 && i <= totalLen {
		end = skip
	}

	segIdx, segOff, pos := 0, 0, 0
	for i+5 <= totalLen {
		need := i - pos
		for need > 0 && segIdx < len(mb) {
			seg := mb[segIdx]
			if seg == nil {
				segIdx++
				segOff = 0
				continue
			}
			b := seg.Bytes()
			avail := len(b) - segOff
			if need < avail {
				segOff += need
				pos += need
				need = 0
				break
			}
			need -= avail
			pos += avail
			segIdx++
			segOff = 0
		}
		if need > 0 {
			return 0, -1, 0
		}

		var h0, h1, h3, h4 byte
		if segIdx < len(mb) && mb[segIdx] != nil {
			if b := mb[segIdx].Bytes(); len(b)-segOff >= 5 {
				h0, h1, h3, h4 = b[segOff], b[segOff+1], b[segOff+3], b[segOff+4]
				segOff += 5
				pos += 5
				if segOff == len(b) {
					segIdx++
					segOff = 0
				}
				goto checkHeader
			}
		}
		{
			var hdr [5]byte
			filled := 0
			for filled < 5 {
				if segIdx >= len(mb) {
					return 0, -1, 0
				}
				seg := mb[segIdx]
				if seg == nil {
					segIdx++
					segOff = 0
					continue
				}
				b := seg.Bytes()
				avail := len(b) - segOff
				if avail == 0 {
					segIdx++
					segOff = 0
					continue
				}
				n := copy(hdr[filled:], b[segOff:])
				filled += n
				segOff += n
				pos += n
				if segOff == len(b) {
					segIdx++
					segOff = 0
				}
			}
			h0, h1, h3, h4 = hdr[0], hdr[1], hdr[3], hdr[4]
		}

	checkHeader:
		typ = h0
		if typ < 0x14 || typ > 0x17 || h1 != 0x03 {
			return 0, -1, 0
		}
		handshake = handshake || typ == 0x16
		next := i + 5 + (int(h3)<<8 | int(h4))
		if typ == 0x17 && next <= totalLen {
			end = int32(next)
		}
		i = next
	}
	if handshake {
		end = 0
	}
	if i < totalLen {
		return end, -1, 0
	}
	return end, int32(i - totalLen), typ
}

// IsCompleteRecord reports whether buffer consists of zero or more complete
// non-empty TLS ApplicationData records (0x17 0x03 0x03 + uint16 length)
// without allocating a contiguous copy of the MultiBuffer.
func IsCompleteRecord(buffer buf.MultiBuffer) bool {
	totalLen := int(buffer.Len())
	if totalLen == 0 {
		return true
	}

	headerIdx := 0
	recordLen := 0
	skipBody := 0
	consumed := 0

	for _, seg := range buffer {
		if seg == nil {
			continue
		}
		b := seg.Bytes()
		i := 0
		for i < len(b) {
			if skipBody > 0 {
				avail := len(b) - i
				if avail < skipBody {
					skipBody -= avail
					consumed += avail
					break
				}
				i += skipBody
				consumed += skipBody
				skipBody = 0
				headerIdx = 0
				continue
			}

			if headerIdx == 0 && len(b)-i >= 5 {
				if b[i] != 0x17 || b[i+1] != 0x03 || b[i+2] != 0x03 {
					return false
				}
				recordLen = int(b[i+3])<<8 | int(b[i+4])
				if recordLen == 0 {
					return false
				}
				i += 5
				consumed += 5
				if totalLen-consumed < recordLen {
					return false
				}
				skipBody = recordLen
				recordLen = 0
				continue
			}

			data := b[i]
			i++
			consumed++
			switch headerIdx {
			case 0:
				if data != 0x17 {
					return false
				}
			case 1, 2:
				if data != 0x03 {
					return false
				}
			case 3:
				recordLen = int(data) << 8
			case 4:
				recordLen |= int(data)
				if recordLen == 0 || totalLen-consumed < recordLen {
					return false
				}
				skipBody = recordLen
				recordLen = 0
			}
			headerIdx++
		}
	}

	return headerIdx == 0 && skipBody == 0
}

// ReshapeMultiBuffer prepare multi buffer for padding structure (max 21 bytes)
func ReshapeMultiBuffer(ctx context.Context, buffer buf.MultiBuffer) buf.MultiBuffer {
	needReshape := 0
	for _, b := range buffer {
		if b.Len() >= buf.Size-21 {
			needReshape += 1
		}
	}
	if needReshape == 0 {
		return buffer
	}
	mb2 := make(buf.MultiBuffer, 0, len(buffer)+needReshape)
	debugLog := log.GetSeverity() >= log.Severity_Debug
	var toPrint string
	for i, buffer1 := range buffer {
		if buffer1.Len() >= buf.Size-21 {
			index := int32(bytes.LastIndex(buffer1.Bytes(), TlsApplicationDataStart))
			if index < 21 || index > buf.Size-21 {
				index = buf.Size / 2
			}
			tail := buffer1.BytesFrom(index)
			buffer1.Resize(0, index)
			mb2 = append(mb2, buffer1)
			if debugLog {
				toPrint += " " + strconv.Itoa(int(index))
			}
			// A transport may supply a buffer much larger than buf.Size.
			for len(tail) > 0 {
				n := min(len(tail), buf.Size-21)
				next := buf.New()
				copy(next.Extend(int32(n)), tail[:n])
				mb2 = append(mb2, next)
				if debugLog {
					toPrint += " " + strconv.Itoa(n)
				}
				tail = tail[n:]
			}
		} else {
			mb2 = append(mb2, buffer1)
			if debugLog {
				toPrint += " " + strconv.Itoa(int(buffer1.Len()))
			}
		}
		buffer[i] = nil
	}
	buffer = buffer[:0]
	if debugLog {
		errors.LogDebug(ctx, "ReshapeMultiBuffer ", toPrint)
	}
	return mb2
}

// XtlsPadding add padding to eliminate length signature during tls handshake
func XtlsPadding(b *buf.Buffer, command byte, userUUID *[]byte, longPadding bool, ctx context.Context, testseed []uint32) *buf.Buffer {
	var contentLen int32
	if b != nil {
		contentLen = b.Len()
	}
	if len(testseed) < 4 {
		testseed = []uint32{900, 500, 900, 256}
	}
	randomPadding := func(upper uint32) int64 {
		if upper <= 1 {
			return 0
		}
		if upper <= 1<<16 {
			limit := uint32(1<<16) - (uint32(1<<16) % upper)
			var rnd [2]byte
			for {
				if _, err := rand.Read(rnd[:]); err != nil {
					errors.LogDebugInner(ctx, err, "failed to generate padding")
					return 0
				}
				v := uint32(binary.BigEndian.Uint16(rnd[:]))
				if v < limit {
					return int64(v % upper)
				}
			}
		}
		limit := ^uint32(0) - (^uint32(0)%upper+1)%upper
		var rnd [4]byte
		for {
			if _, err := rand.Read(rnd[:]); err != nil {
				errors.LogDebugInner(ctx, err, "failed to generate padding")
				return 0
			}
			v := binary.BigEndian.Uint32(rnd[:])
			if v <= limit {
				return int64(v % upper)
			}
		}
	}

	var padding int64
	if int64(contentLen) < int64(testseed[0]) && longPadding {
		padding = randomPadding(testseed[1]) + int64(testseed[2]) - int64(contentLen)
	} else {
		padding = randomPadding(testseed[3])
	}
	// A caller should normally reshape payloads to leave room for the 16-byte
	// UUID and 5-byte Vision header. Treat that as an optimization, not a safety
	// precondition: a full buffer previously made maxPadding negative and then
	// panicked in Buffer.Extend. Malformed seed values could do so independently.
	maxPadding := int64(buf.Size - 21 - contentLen)
	if maxPadding < 0 {
		maxPadding = 0
	}
	if padding < 0 {
		padding = 0
	} else if padding > maxPadding {
		padding = maxPadding
	}
	paddingLen := int32(padding)

	uuidLen := 0
	if userUUID != nil {
		uuidLen = len(*userUUID)
	}
	required := int32(uuidLen) + 5 + contentLen + paddingLen
	var newbuffer *buf.Buffer
	if required <= buf.Size {
		newbuffer = buf.New()
	} else {
		// Preserve the payload instead of relying on Buffer.Write's short write.
		// The peer accepts a Vision block split across transport buffers.
		newbuffer = buf.NewWithSize(required)
	}
	if userUUID != nil {
		_, _ = newbuffer.Write(*userUUID)
		*userUUID = nil
	}
	var hdr [5]byte
	hdr[0] = command
	hdr[1] = byte(contentLen >> 8)
	hdr[2] = byte(contentLen)
	hdr[3] = byte(paddingLen >> 8)
	hdr[4] = byte(paddingLen)
	_, _ = newbuffer.Write(hdr[:])
	if b != nil {
		_, _ = newbuffer.Write(b.Bytes())
		b.Release()
	}
	newbuffer.Extend(paddingLen)
	if log.GetSeverity() >= log.Severity_Debug {
		errors.LogDebug(ctx, "XtlsPadding ", contentLen, " ", paddingLen, " ", command)
	}
	return newbuffer
}

// XtlsUnpadding remove padding and parse command
func XtlsUnpadding(b *buf.Buffer, s *TrafficState, isUplink bool, ctx context.Context) *buf.Buffer {
	var remainingCommand *int32
	var remainingContent *int32
	var remainingPadding *int32
	var currentCommand *int
	if isUplink {
		remainingCommand = &s.Inbound.RemainingCommand
		remainingContent = &s.Inbound.RemainingContent
		remainingPadding = &s.Inbound.RemainingPadding
		currentCommand = &s.Inbound.CurrentCommand
	} else {
		remainingCommand = &s.Outbound.RemainingCommand
		remainingContent = &s.Outbound.RemainingContent
		remainingPadding = &s.Outbound.RemainingPadding
		currentCommand = &s.Outbound.CurrentCommand
	}
	if *remainingCommand == -1 && *remainingContent == -1 && *remainingPadding == -1 { // initial state
		if b.Len() >= 16 && bytes.Equal(s.UserUUID, b.BytesTo(16)) {
			b.Advance(16)
			*remainingCommand = 5
		} else {
			return b
		}
	}
	defer b.Release()
	// Unpadding never expands the input, even with coalesced blocks.
	newbuffer := buf.NewWithSize(b.Len())
	for b.Len() > 0 {
		if *remainingCommand > 0 {
			data, err := b.ReadByte()
			if err != nil {
				return newbuffer
			}
			switch *remainingCommand {
			case 5:
				*currentCommand = int(data)
			case 4:
				*remainingContent = int32(data) << 8
			case 3:
				*remainingContent = *remainingContent | int32(data)
			case 2:
				*remainingPadding = int32(data) << 8
			case 1:
				*remainingPadding = *remainingPadding | int32(data)
				if log.GetSeverity() >= log.Severity_Debug {
					errors.LogDebug(ctx, "Xtls Unpadding new block, content ", *remainingContent, " padding ", *remainingPadding, " command ", *currentCommand)
				}
			}
			*remainingCommand--
		} else if *remainingContent > 0 {
			len := *remainingContent
			if b.Len() < len {
				len = b.Len()
			}
			data, err := b.ReadBytes(len)
			if err != nil {
				return newbuffer
			}
			newbuffer.Write(data)
			*remainingContent -= len
		} else { // remainingPadding > 0
			len := *remainingPadding
			if b.Len() < len {
				len = b.Len()
			}
			b.Advance(len)
			*remainingPadding -= len
		}
		if *remainingCommand <= 0 && *remainingContent <= 0 && *remainingPadding <= 0 { // this block done
			if *currentCommand == 0 {
				*remainingCommand = 5
			} else {
				*remainingCommand = -1 // set to initial state
				*remainingContent = -1
				*remainingPadding = -1
				if b.Len() > 0 { // shouldn't happen
					newbuffer.Write(b.Bytes())
				}
				break
			}
		}
	}
	return newbuffer
}

// Snapshot the writer decisions under the same lock as the shared filter.
// Neither padding nor transport I/O needs to hold the lock.
func (s *TrafficState) filterTLS(mb buf.MultiBuffer, ctx context.Context) (isTLS, enableXtls, endEarly bool) {
	s.filterMu.Lock()
	defer s.filterMu.Unlock()
	if s.NumberOfPacketToFilter > 0 {
		XtlsFilterTls(mb, s, ctx)
	}
	return s.IsTLS, s.EnableXtls, !s.IsTLS12orAbove && s.NumberOfPacketToFilter <= 1
}

// XtlsFilterTls filter and recognize tls 1.3 and other info
func XtlsFilterTls(buffer buf.MultiBuffer, trafficState *TrafficState, ctx context.Context) {
	for _, b := range buffer {
		if b == nil {
			continue
		}
		trafficState.NumberOfPacketToFilter--
		if b.Len() >= 6 {
			startsBytes := b.BytesTo(6)
			if bytes.Equal(TlsServerHandShakeStart, startsBytes[:3]) && startsBytes[5] == TlsHandshakeTypeServerHello {
				trafficState.RemainingServerHello = (int32(startsBytes[3])<<8 | int32(startsBytes[4])) + 5
				trafficState.IsTLS12orAbove = true
				trafficState.IsTLS = true
				trafficState.Cipher = 0
				if b.Len() >= 79 && trafficState.RemainingServerHello >= 79 {
					sessionIdLen := int32(b.Byte(43))
					if sessionIdLen <= 32 {
						cipherSuite := b.BytesRange(43+sessionIdLen+1, 43+sessionIdLen+3)
						trafficState.Cipher = uint16(cipherSuite[0])<<8 | uint16(cipherSuite[1])
					}
				} else if log.GetSeverity() >= log.Severity_Debug {
					errors.LogDebug(ctx, "XtlsFilterTls short server hello, tls 1.2 or older? ", b.Len(), " ", trafficState.RemainingServerHello)
				}
			} else if bytes.Equal(TlsClientHandShakeStart, startsBytes[:2]) && startsBytes[5] == TlsHandshakeTypeClientHello {
				trafficState.IsTLS = true
				if log.GetSeverity() >= log.Severity_Debug {
					errors.LogDebug(ctx, "XtlsFilterTls found tls client hello! ", buffer.Len())
				}
			}
		}
		if trafficState.RemainingServerHello > 0 {
			end := trafficState.RemainingServerHello
			if end > b.Len() {
				end = b.Len()
			}
			trafficState.RemainingServerHello -= b.Len()
			if bytes.Contains(b.BytesTo(end), Tls13SupportedVersions) {
				v, ok := Tls13CipherSuiteDic[trafficState.Cipher]
				if ok && v != "TLS_AES_128_CCM_8_SHA256" {
					trafficState.EnableXtls = true
				}
				if log.GetSeverity() >= log.Severity_Debug {
					if !ok {
						v = "Old cipher: " + strconv.FormatUint(uint64(trafficState.Cipher), 16)
					}
					errors.LogDebug(ctx, "XtlsFilterTls found tls 1.3! ", b.Len(), " ", v)
				}
				trafficState.NumberOfPacketToFilter = 0
				return
			} else if trafficState.RemainingServerHello <= 0 {
				if log.GetSeverity() >= log.Severity_Debug {
					errors.LogDebug(ctx, "XtlsFilterTls found tls 1.2! ", b.Len())
				}
				trafficState.NumberOfPacketToFilter = 0
				return
			}
			if log.GetSeverity() >= log.Severity_Debug {
				errors.LogDebug(ctx, "XtlsFilterTls inconclusive server hello ", b.Len(), " ", trafficState.RemainingServerHello)
			}
		}
		if trafficState.NumberOfPacketToFilter <= 0 {
			if log.GetSeverity() >= log.Severity_Debug {
				errors.LogDebug(ctx, "XtlsFilterTls stop filtering", buffer.Len())
			}
		}
	}
}

type CloseNotifySuppressor interface {
	SuppressCloseNotify()
}

// Close our local TLS conn instance might send a incorrect close_notify alert
// if the XTLS direct copy mode is enabled and cause TLS BAD_RECORD_MAC on users' browser
// Close the underlying connection directly to avoid this issue.
func SuppressOuterCloseNotify(conn net.Conn) {
	if suppressor, ok := stat.TryUnwrapStatsConn(conn).(CloseNotifySuppressor); ok {
		suppressor.SuppressCloseNotify()
	}
}

// UnwrapRawConn support unwrap encryption, stats, mask wrappers, tls, utls, reality, proxyproto, uds-wrapper conn and get raw tcp/uds conn from it
func UnwrapRawConn(conn net.Conn) (net.Conn, stats.Counter, stats.Counter) {
	var readCounter, writerCounter stats.Counter
	if conn != nil {
		isEncryption := false
		if commonConn, ok := conn.(*encryption.CommonConn); ok {
			conn = commonConn.Conn
			isEncryption = true
		}
		if xorConn, ok := conn.(*encryption.XorConn); ok {
			return xorConn, nil, nil // full-random xorConn should not be penetrated
		}
		if statConn, ok := conn.(*stat.CounterConnection); ok {
			conn = statConn.Connection
			readCounter = statConn.ReadCounter
			writerCounter = statConn.WriteCounter
		}

		if !isEncryption { // avoids double penetration
			if xc, ok := conn.(*tls.Conn); ok {
				conn = xc.NetConn()
			} else if utlsConn, ok := conn.(*tls.UConn); ok {
				conn = utlsConn.NetConn()
			} else if realityConn, ok := conn.(*reality.Conn); ok {
				conn = realityConn.NetConn()
			} else if realityUConn, ok := conn.(*reality.UConn); ok {
				conn = realityUConn.NetConn()
			}
		}

		conn = finalmask.UnwrapTcpMask(conn)

		if pc, ok := conn.(*proxyproto.Conn); ok {
			conn = pc.Raw()
			// 8192 > 4096, there is no need to process pc's bufReader
		}
		if uc, ok := conn.(*internet.UnixConnWrapper); ok {
			conn = uc.UnixConn
		}
	}
	return conn, readCounter, writerCounter
}

// CopyRawConnIfExist use the most efficient copy method.
// - If caller don't want to turn on splice, do not pass in both reader conn and writer conn
// - writer are from *transport.Link
func CopyRawConnIfExist(ctx context.Context, readerConn net.Conn, writerConn net.Conn, writer buf.Writer, timer *signal.ActivityTimer, inTimer *signal.ActivityTimer) error {
	readerConn, readCounter, _ := UnwrapRawConn(readerConn)
	writerConn, _, writeCounter := UnwrapRawConn(writerConn)
	reader := buf.NewReader(readerConn)
	if runtime.GOOS != "linux" && runtime.GOOS != "android" {
		return readV(ctx, reader, writer, timer, readCounter)
	}
	tc, ok := writerConn.(*net.TCPConn)
	if !ok || readerConn == nil || writerConn == nil {
		return readV(ctx, reader, writer, timer, readCounter)
	}
	inbound := session.InboundFromContext(ctx)
	if inbound == nil || inbound.CanSpliceCopy == 3 {
		return readV(ctx, reader, writer, timer, readCounter)
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		return readV(ctx, reader, writer, timer, readCounter)
	}
	for _, ob := range outbounds {
		if ob.CanSpliceCopy == 3 {
			return readV(ctx, reader, writer, timer, readCounter)
		}
	}
	// A rate-limited credential keeps its token bucket under splice: the pacer
	// is charged per copied chunk in copyRawConnCounted. Without this seam the
	// only way to enforce a ceiling was to refuse splice outright and pay
	// userspace AEAD for every byte of the download.
	//
	// Decided here, before the loop and before the "splice" debug line, so a
	// fail-closed session never logs a splice it does not take.
	splicePacer := dispatcher.FindSplicePacer(writer)
	if inbound.RequiresSplicePacing && splicePacer == nil {
		// The session says this credential is capped but the wrapper chain no
		// longer carries its bucket. The buffered path is the only one left
		// that can still enforce it, and an unmetered ceiling is worse than a
		// lost zero-copy win.
		return readV(ctx, reader, writer, timer, readCounter)
	}

	for {
		inbound := session.InboundFromContext(ctx)
		outbounds := session.OutboundsFromContext(ctx)
		splice := inbound.CanSpliceCopy == 1
		for _, ob := range outbounds {
			if ob.CanSpliceCopy != 1 {
				splice = false
			}
		}
		if splice {
			errors.LogDebug(ctx, "CopyRawConn splice")
			legacyUserCounter := dispatcher.FindSizeStatCounter(writer)
			nativeUserCounter := dispatcher.FindAccountingCounter(writer)
			// Preserve the caller's configured ConnectionIdle timer rather than
			// overriding it to 24h: copyRawConnCounted refreshes activity per
			// chunk (and slices trickling reads via rawCopyReadSlice) while
			// half-open zombie connections still expire at ConnectionIdle.
			if timer != nil {
				timer.Update()
			}
			if inTimer != nil {
				inTimer.Update()
			}
			return copyRawConnCounted(ctx, tc, readerConn, splicePacer, func(w int64) {
				if readCounter != nil {
					readCounter.Add(w) // outbound stats
				}
				if writeCounter != nil {
					writeCounter.Add(w) // inbound stats
				}
				if legacyUserCounter != nil {
					legacyUserCounter.Add(w)
				}
				if nativeUserCounter != nil {
					nativeUserCounter.Add(w)
				}
				if timer != nil {
					timer.Update()
				}
				if inTimer != nil {
					inTimer.Update()
				}
			})
		}
		buffer, err := reader.ReadMultiBuffer()
		if !buffer.IsEmpty() {
			if readCounter != nil {
				readCounter.Add(int64(buffer.Len()))
			}
			timer.Update()
			if werr := writer.WriteMultiBuffer(buffer); werr != nil {
				return werr
			}
		} else {
			buf.ReleaseMulti(buffer)
		}
		if err != nil {
			if errors.Cause(err) == io.EOF {
				return nil
			}
			return err
		}
	}
}

const rawCopyAccountingChunk = 1 << 20

type readFromWriter interface {
	ReadFrom(io.Reader) (int64, error)
}

// copyRawConnCounted bounds each ReadFrom call so counters -- and, for a
// rate-limited credential, the token bucket -- observe the transfer while a
// long-lived Vision connection is still open rather than once at EOF. On Linux,
// net.TCPConn.ReadFrom retains the kernel splice path for a LimitedReader over
// another TCPConn.
//
// Charging is deliberately "pay after copy": the pacer is told how many bytes
// a chunk actually moved. Reserving the budget up front would slow a trickling
// connection below its configured rate, because a chunk that returns short
// would have already spent the difference. The cost of paying afterwards is a
// bounded overshoot of at most one chunk, which SpliceChunkBytes sizes.
var rawCopyReadSlice = 15 * time.Second

type readDeadlineSetter interface {
	SetReadDeadline(time.Time) error
}

func copyRawConnCounted(ctx context.Context, dst readFromWriter, src io.Reader, pacer dispatcher.SplicePacer, onChunk func(int64)) error {
	if conn, ok := src.(net.Conn); ok {
		internet.SetTCPQuickAck(conn)
	}
	rd, hasReadDeadline := src.(readDeadlineSetter)
	if hasReadDeadline {
		defer func() { _ = rd.SetReadDeadline(time.Time{}) }()
	}
	var limited io.LimitedReader
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The pacer can be retuned without reconnecting. Refresh its bound
		// before each copy: retaining the initial unlimited 1 MiB chunk would
		// keep overshooting a later low ceiling by that entire chunk.
		chunk := int64(rawCopyAccountingChunk)
		if pacer != nil {
			if p := pacer.SpliceChunkBytes(); p > 0 && int64(p) < chunk {
				chunk = int64(p)
			}
		}
		if hasReadDeadline && rawCopyReadSlice > 0 {
			_ = rd.SetReadDeadline(time.Now().Add(rawCopyReadSlice))
		}
		limited.R = src
		limited.N = chunk
		written, err := dst.ReadFrom(&limited)
		if written > 0 {
			if onChunk != nil {
				onChunk(written)
			}
			if pacer != nil {
				// A pacing failure is the same event as a buffered-path limiter
				// failure: tear the connection down. Continuing here would serve
				// an unmetered credential, which is worse than a dropped copy.
				if perr := pacer.ChargeSplice(ctx, int(written)); perr != nil {
					return perr
				}
			}
		}
		if err != nil {
			if hasReadDeadline && stderrors.Is(err, os.ErrDeadlineExceeded) {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				continue
			}
			if errors.Cause(err) == io.EOF {
				return nil
			}
			return err
		}
		if written < chunk {
			return nil
		}
	}
}

func readV(ctx context.Context, reader buf.Reader, writer buf.Writer, timer signal.ActivityUpdater, readCounter stats.Counter) error {
	errors.LogDebug(ctx, "CopyRawConn (maybe) readv")
	if err := buf.Copy(reader, writer, buf.UpdateActivity(timer), buf.AddToStatCounter(readCounter)); err != nil {
		return errors.New("failed to process response").Base(err)
	}
	return nil
}

func IsRAWTransportWithoutSecurity(conn stat.Connection) bool {
	iConn := stat.TryUnwrapStatsConn(conn)
	iConn = finalmask.UnwrapTcpMask(iConn)
	_, ok1 := iConn.(*proxyproto.Conn)
	_, ok2 := iConn.(*net.TCPConn)
	_, ok3 := iConn.(*internet.UnixConnWrapper)
	return ok1 || ok2 || ok3
}
