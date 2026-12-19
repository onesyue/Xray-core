package xudp

import (
	"bytes"
	"context"
	"encoding/base64"
	"strings"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/common/session"
)

func TestSnapshotAndConcurrentInitialization(t *testing.T) {
	defer baseKey.Store(baseKey.Swap(nil))
	defer Show.Store(Show.Swap(false))
	want := PacketSnapshot{MaxMetadata: 512, MaxReadPayload: buf.Size, MaxWritePayload: buf.Size - 666}
	if Snapshot() != want || baseKey.Load() != nil {
		t.Fatal("snapshot changed uninitialized state or reported incorrect limits")
	}

	ctx := session.ContextWithInbound(context.WithValue(context.Background(), "cone", true), &session.Inbound{
		Name: "socks", Source: net.UDPDestination(net.LocalHostIP, 53),
	})
	var ids [16][8]byte
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			ids[i] = GetGlobalID(ctx)
			if !Snapshot().BaseKeyReady {
				t.Error("snapshot missed initialized key")
			}
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] || id == [8]byte{} {
			t.Fatal("initialization did not produce a stable global ID")
		}
	}
	want.BaseKeyReady = true
	if Snapshot() != want {
		t.Fatal("unexpected snapshot after initialization")
	}
}

func TestRejectInvalidBaseKey(t *testing.T) {
	oldKey := baseKey.Load()
	defer baseKey.Store(oldKey)
	defer Show.Store(Show.Swap(false))
	t.Setenv(platform.XUDPLog, "true")
	raw := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{42}, 32))
	for _, invalid := range []string{raw[:20], raw + "A!"} {
		t.Setenv(platform.XUDPBaseKey, invalid)
		err := reloadEnvSettings()
		if err == nil {
			t.Error("accepted malformed base key")
		} else if strings.Contains(err.Error(), invalid) {
			t.Error("reload error included the raw configuration value")
		}
		if Show.Load() || baseKey.Load() != oldKey {
			t.Error("invalid reload changed active settings")
		}
	}
	t.Setenv(platform.XUDPBaseKey, raw)
	if err := reloadEnvSettings(); err != nil || !Snapshot().Logging || !bytes.Equal(ensureBaseKey(), bytes.Repeat([]byte{42}, 32)) {
		t.Fatal("valid reload did not apply")
	}
}

func TestGlobalIDMalformedContext(t *testing.T) {
	bg := context.Background()
	withCone := context.WithValue(bg, "cone", true)
	missingAddress := session.ContextWithInbound(withCone, &session.Inbound{
		Name: "socks", Source: net.Destination{Network: net.Network_UDP},
	})
	for _, ctx := range []context.Context{bg, withCone, context.WithValue(bg, "cone", "true"), missingAddress, nil} {
		if GetGlobalID(ctx) != [8]byte{} {
			t.Error("malformed context produced a global ID")
		}
	}
}

func TestPacketReaderMalformed(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		{"short length", []byte{0}},
		{"short metadata", []byte{0, 3, 0, 0, 2}},
		{"truncated metadata", []byte{0, 4, 0, 0, 2}},
		{"oversized metadata", []byte{0xff, 0xff}},
		{"truncated address", []byte{0, 5, 0, 0, 2, 1, 2}},
		{"bad address type", []byte{0, 8, 0, 0, 2, 1, 2, 0, 53, 255}},
		{"empty domain", []byte{0, 9, 0, 0, 2, 1, 2, 0, 53, 2, 0}},
		{"short payload length", []byte{0, 4, 0, 0, 2, 1, 0}},
		{"truncated payload", []byte{0, 4, 0, 0, 2, 1, 0, 2, 1}},
		{"oversized payload", []byte{0, 4, 0, 0, 2, 1, 255, 255}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mb, err := NewPacketReader(bytes.NewReader(tc.wire)).ReadMultiBuffer()
			defer buf.ReleaseMulti(mb)
			if err == nil || len(mb) != 0 {
				t.Fatal("malformed frame did not return a clean error")
			}
		})
	}
}

func TestPacketReaderControlFrames(t *testing.T) {
	wire := []byte{
		0, 4, 0, 0, 4, 1, 0, 1, 'x', // KeepAlive with data
		0, 4, 0, 0, 2, 0, // metadata only
		0, 4, 0, 0, 2, 1, 0, 0, // empty payload
		2, 0, 0, 0, 2, 1, // Keep with maximum metadata and padding
	}
	wire = append(wire, make([]byte, 512-4)...)
	payload := bytes.Repeat([]byte{'y'}, buf.Size)
	wire = append(wire, byte(len(payload)>>8), byte(len(payload)))
	wire = append(wire, payload...)
	mb, err := NewPacketReader(bytes.NewReader(wire)).ReadMultiBuffer()
	defer buf.ReleaseMulti(mb)
	if err != nil || len(mb) != 1 || !bytes.Equal(mb[0].Bytes(), payload) {
		t.Fatalf("lost payload after control frames: %v", err)
	}
}

func TestPacketWriterWireFormat(t *testing.T) {
	var out buf.MultiBufferContainer
	defer out.Close()
	dest := net.UDPDestination(net.LocalHostIP, 53)
	w := NewPacketWriter(&out, dest, [8]byte{1, 2, 3, 4, 5, 6, 7, 8})
	first := buf.FromBytes([]byte{'x'})
	first.UDP = &dest
	payload := make([]byte, buf.Size-666)
	skipped := buf.FromBytes(make([]byte, len(payload)+1))
	if err := w.WriteMultiBuffer(buf.MultiBuffer{nil, skipped, first, buf.FromBytes(payload)}); err != nil {
		t.Fatal(err)
	}
	wantNew := []byte{0, 20, 0, 0, 1, 1, 2, 0, 53, 1, 127, 0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 0, 1, 'x'}
	wantKeep := append([]byte{0, 4, 0, 0, 2, 1, byte(len(payload) >> 8), byte(len(payload))}, payload...)
	if len(out.MultiBuffer) != 2 || !bytes.Equal(out.MultiBuffer[0].Bytes(), wantNew) || !bytes.Equal(out.MultiBuffer[1].Bytes(), wantKeep) {
		t.Fatal("unexpected New or Keep wire format")
	}
}

func TestPacketWriterInvalidAddress(t *testing.T) {
	var out buf.MultiBufferContainer
	defer out.Close()
	dest := net.UDPDestination(net.LocalHostIP, 53)
	w := NewPacketWriter(&out, dest, [8]byte{})
	for _, address := range []net.Address{net.DomainAddress(strings.Repeat("a", 256)), net.DomainAddress(""), nil} {
		b := buf.FromBytes([]byte{1})
		b.UDP = &net.Destination{Network: net.Network_UDP, Address: address}
		input := buf.MultiBuffer{buf.FromBytes([]byte{2}), b}
		if err := w.WriteMultiBuffer(input); err == nil || !out.IsEmpty() || w.Dest.Network != net.Network_UDP {
			t.Fatal("invalid address emitted a partial batch or consumed the first frame")
		}
		if input[0] != nil || input[1] != nil {
			t.Fatal("writer did not release the input batch")
		}
	}
}

func TestConcurrentPackets(t *testing.T) {
	const count = 32
	var out buf.MultiBufferContainer
	defer out.Close()
	dest := net.UDPDestination(net.LocalHostIP, 53)
	w := NewPacketWriter(&out, dest, [8]byte{})
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{byte(i)})}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(out.MultiBuffer) != count || out.MultiBuffer[0].Len() != 17 || out.MultiBuffer[0].Byte(4) != 1 {
		t.Fatal("missing packets or missing initial New frame")
	}
	// Server responses start with Keep. Feed the remaining frames to one shared reader.
	var seen [count]bool
	if id := out.MultiBuffer[0].Byte(16); id >= count {
		t.Fatal("invalid initial packet")
	} else {
		seen[id] = true
	}
	out.MultiBuffer[0].Release()
	out.MultiBuffer = out.MultiBuffer[1:]
	r := NewPacketReader(&out)
	var results [count - 1]byte
	for i := range results {
		wg.Go(func() {
			mb, err := r.ReadMultiBuffer()
			defer buf.ReleaseMulti(mb)
			if err != nil || len(mb) != 1 || mb[0].Len() != 1 {
				t.Errorf("bad Keep frame: %v", err)
				return
			}
			results[i] = mb[0].Byte(0)
		})
	}
	wg.Wait()
	for _, id := range results {
		if id >= count || seen[id] {
			t.Fatalf("duplicate or invalid packet %d", id)
		}
		seen[id] = true
	}
}
