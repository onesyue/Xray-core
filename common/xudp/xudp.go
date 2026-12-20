package xudp

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"lukechampine.com/blake3"
)

var AddrParser = protocol.NewAddressParser(
	protocol.AddressFamilyByte(byte(protocol.AddressTypeIPv4), net.AddressFamilyIPv4),
	protocol.AddressFamilyByte(byte(protocol.AddressTypeDomain), net.AddressFamilyDomain),
	protocol.AddressFamilyByte(byte(protocol.AddressTypeIPv6), net.AddressFamilyIPv6),
	protocol.PortThenAddress(),
)

var (
	Show    atomic.Bool
	baseKey atomic.Pointer[[32]byte]
)

const (
	maxMetadataSize = 512 // Mux metadata limit, including the session ID.
	maxWritePayload = buf.Size - 666
)

// PacketSnapshot reports framing limits in bytes and configuration flags.
type PacketSnapshot struct {
	MaxMetadata     int
	MaxReadPayload  int
	MaxWritePayload int
	Logging         bool
	BaseKeyReady    bool
}

// Snapshot does not initialize a key or expose key material or packet data.
func Snapshot() PacketSnapshot {
	return PacketSnapshot{
		MaxMetadata:     maxMetadataSize,
		MaxReadPayload:  buf.Size,
		MaxWritePayload: maxWritePayload,
		Logging:         Show.Load(),
		BaseKeyReady:    baseKey.Load() != nil,
	}
}

func reloadEnvSettings() error {
	raw := platform.NewEnvFlag(platform.XUDPBaseKey).GetValue(func() string { return "" })
	if raw == "" {
		ensureBaseKey()
	} else {
		key, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || len(key) != 32 {
			return errors.New(platform.XUDPBaseKey + ": invalid value (BaseKey must be 32 bytes)")
		}
		baseKey.Store((*[32]byte)(key))
	}
	Show.Store(strings.ToLower(platform.NewEnvFlag(platform.XUDPLog).GetValue(func() string { return "" })) == "true")
	return nil
}

func ensureBaseKey() []byte {
	if key := baseKey.Load(); key != nil {
		return key[:]
	}
	key := new([32]byte)
	if _, err := rand.Read(key[:]); err != nil {
		panic(err)
	}
	// A concurrent initialization or explicit reload takes precedence.
	baseKey.CompareAndSwap(nil, key)
	return baseKey.Load()[:]
}

func init() {
	platform.RegisterEnvReload(reloadEnvSettings)
}

func GetGlobalID(ctx context.Context) (globalID [8]byte) {
	if ctx == nil {
		return
	}
	if cone, _ := ctx.Value("cone").(bool); !cone {
		return
	}
	if inbound := session.InboundFromContext(ctx); inbound != nil && inbound.Source.Network == net.Network_UDP && inbound.Source.Address != nil &&
		(inbound.Name == "dokodemo-door" || inbound.Name == "socks" || inbound.Name == "shadowsocks" || inbound.Name == "tun") {
		h := blake3.New(8, ensureBaseKey())
		h.Write([]byte(inbound.Source.String()))
		copy(globalID[:], h.Sum(nil))
		if Show.Load() {
			errors.LogInfo(ctx, fmt.Sprintf("XUDP inbound.Source.String(): %v\tglobalID: %v\n", inbound.Source.String(), globalID))
		}
	}
	return
}

func NewPacketWriter(writer buf.Writer, dest net.Destination, globalID [8]byte) *PacketWriter {
	return &PacketWriter{
		Writer:   writer,
		Dest:     dest,
		GlobalID: globalID,
	}
}

type PacketWriter struct {
	mu       sync.Mutex
	Writer   buf.Writer
	Dest     net.Destination
	GlobalID [8]byte
}

func writeDestination(b *buf.Buffer, dest *net.Destination) error {
	addr := dest.Address
	if addr == nil {
		return errors.New("missing XUDP address")
	}
	if addr.Family().IsDomain() {
		if n := len(addr.Domain()); n == 0 || n > 255 {
			return errors.New("invalid XUDP domain length")
		}
	}
	b.WriteByte(2) // UDP
	return AddrParser.WriteAddressPort(b, addr, dest.Port)
}

func (w *PacketWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	if w == nil || w.Writer == nil {
		return io.ErrClosedPipe
	}
	// Keep the New frame ahead of all Keep frames, including downstream writes.
	w.mu.Lock()
	defer w.mu.Unlock()

	mb2Write := make(buf.MultiBuffer, 0, len(mb))
	for _, b := range mb {
		length := b.Len()
		if length <= 0 || length > maxWritePayload {
			continue
		}

		eb := buf.New()
		eb.Write([]byte{0, 0, 0, 0}) // Meta data length; Mux Session ID
		first := len(mb2Write) == 0 && w.Dest.Network == net.Network_UDP
		dest := b.UDP
		if first {
			eb.WriteByte(1) // New
			dest = &w.Dest
		} else {
			eb.WriteByte(2) // Keep
		}
		eb.WriteByte(1) // Opt
		if dest != nil {
			if err := writeDestination(eb, dest); err != nil {
				eb.Release()
				buf.ReleaseMulti(mb2Write)
				return err
			}
		}
		if first && b.UDP != nil { // user's proxy request
			eb.Write(w.GlobalID[:])
		}
		l := eb.Len() - 2
		eb.SetByte(0, byte(l>>8))
		eb.SetByte(1, byte(l))
		eb.WriteByte(byte(length >> 8))
		eb.WriteByte(byte(length))
		eb.Write(b.Bytes())

		mb2Write = append(mb2Write, eb)
	}
	if len(mb2Write) == 0 {
		return nil
	}
	if w.Dest.Network == net.Network_UDP {
		w.Dest.Network = net.Network_Unknown
	}
	return w.Writer.WriteMultiBuffer(mb2Write)
}

func NewPacketReader(reader io.Reader) *PacketReader {
	return &PacketReader{Reader: reader}
}

type PacketReader struct {
	mu     sync.Mutex
	Reader io.Reader
	cache  [2]byte
}

func (r *PacketReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r == nil || r.Reader == nil {
		return nil, io.ErrClosedPipe
	}
	// A length, its metadata and its payload must come from the same frame.
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		if _, err := io.ReadFull(r.Reader, r.cache[:]); err != nil {
			return nil, err
		}
		l := int32(r.cache[0])<<8 | int32(r.cache[1])
		if l < 4 {
			return nil, io.EOF
		}
		if l > maxMetadataSize {
			return nil, errors.New("XUDP metadata too large")
		}
		b := buf.New()
		if _, err := b.ReadFullFrom(r.Reader, l); err != nil {
			b.Release()
			return nil, err
		}
		hasData := b.Byte(3)&1 != 0
		discard := false
		switch b.Byte(2) {
		case 2:
			if l > 4 && b.Byte(4) == 2 { // MUST check the flag first
				b.Advance(5)
				// b.Clear() will be called automatically if all data had been read.
				addr, port, err := AddrParser.ReadAddressPort(nil, b)
				if err != nil {
					b.Release()
					return nil, err
				}
				b.UDP = &net.Destination{
					Network: net.Network_UDP,
					Address: addr,
					Port:    port,
				}
			}
		case 4:
			discard = true
		default:
			b.Release()
			return nil, io.EOF
		}
		b.Clear() // in case there is padding (empty bytes) attached
		if hasData {
			if _, err := io.ReadFull(r.Reader, r.cache[:]); err != nil {
				b.Release()
				return nil, err
			}
			length := int32(r.cache[0])<<8 | int32(r.cache[1])
			if length > 0 {
				if _, err := b.ReadFullFrom(r.Reader, length); err != nil {
					b.Release()
					return nil, err
				}
				if !discard {
					return buf.MultiBuffer{b}, nil
				}
			}
		}
		b.Release()
	}
}
