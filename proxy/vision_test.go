package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"net"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/session"
)

type recordConn struct {
	net.Conn
	written bytes.Buffer
}

func (c *recordConn) Write(b []byte) (int, error) { return c.written.Write(b) }

type recordWriter struct{ mb buf.MultiBuffer }

func (w *recordWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.mb = append(w.mb, mb...)
	return nil
}

func tlsRecord(typ byte, n int) []byte {
	r := make([]byte, 5+n)
	r[0], r[1], r[2], r[3], r[4] = typ, 3, 3, byte(n>>8), byte(n)
	rand.Read(r[5:])
	return r
}

func toMultiBuffer(b []byte) buf.MultiBuffer {
	var mb buf.MultiBuffer
	for len(b) > 0 {
		x := buf.New()
		n, _ := x.Write(b[:min(len(b), buf.Size)])
		b = b[n:]
		mb = append(mb, x)
	}
	return mb
}

// https://github.com/XTLS/Xray-core/issues/7164
func TestVisionWriterSwitchesOnBackToBackRecords(t *testing.T) {
	uuid := make([]byte, 16)
	rand.Read(uuid)

	// what the sender writes after its own handshake messages, then full-size
	// application data records with no pause in between
	up := append(tlsRecord(0x14, 1), tlsRecord(0x17, 53)...) // client: ChangeCipherSpec + Finished
	down := tlsRecord(0x16, 1679)                            // server: ServerHello and the rest of its flight
	for range 8 {
		up = append(up, tlsRecord(0x17, 16401)...)
		down = append(down, tlsRecord(0x17, 16401)...)
	}

	cases := []struct {
		name    string
		stream  []byte
		batches []int // then 64 KiB each
		want    int   // where the padding should end
	}{
		{"upload, first batch ends on the boundary", up, []int{64}, 64},
		{"upload, 8 KiB first batch", up, []int{8192}, 64},
		{"upload, boundary inside a short batch", up, []int{100}, 64},
		{"download, records cut by every batch", down, []int{1684, 8192, 16384}, 1684 + 16406},
		{"download, 64 KiB batches", down, []int{1684}, 1684 + 3*16406},
	}
	for _, c := range cases {
		state := NewTrafficState(uuid)
		state.NumberOfPacketToFilter = 0
		state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

		padded, raw := &recordWriter{}, &recordConn{}
		w := NewVisionWriter(padded, state, true, context.Background(), raw, nil, nil)
		for i, j := 0, 0; i < len(c.stream); j++ {
			n := 65536
			if j < len(c.batches) {
				n = c.batches[j]
			}
			n = min(n, len(c.stream)-i)
			if err := w.WriteMultiBuffer(toMultiBuffer(c.stream[i : i+n])); err != nil {
				t.Fatal(err)
			}
			i += n
		}

		reader := NewTrafficState(uuid)
		var content []byte
		for _, b := range padded.mb {
			content = append(content, XtlsUnpadding(b, reader, true, context.Background()).Bytes()...)
		}
		if reader.Inbound.CurrentCommand != int(CommandPaddingDirect) {
			t.Errorf("%s: padding did not end with CommandPaddingDirect", c.name)
		}
		if len(content) != c.want {
			t.Errorf("%s: padding ended at %d, want %d", c.name, len(content), c.want)
		}
		if !bytes.Equal(append(content, raw.written.Bytes()...), c.stream) {
			t.Errorf("%s: padded %d + raw %d bytes do not match the stream", c.name, len(content), raw.written.Len())
		}
	}
}

func TestTlsRecordEnd(t *testing.T) {
	hs := tlsRecord(0x16, 100)
	ad := tlsRecord(0x17, 100)
	join := func(b ...[]byte) []byte { return bytes.Join(b, nil) }
	cases := []struct {
		name           string
		data           []byte
		skip           int32
		typ            byte
		end, remaining int32
		lastType       byte
	}{
		{"aligned", join(ad, ad), 0, 0, 210, 0, 0x17},
		{"cut", join(ad, ad[:50]), 0, 0, 105, 55, 0x17},
		{"carried data", join(ad[60:], ad), 45, 0x17, 150, 0, 0x17},
		{"carried data, cut", join(ad[60:], ad[:50]), 45, 0x17, 45, 55, 0x17},
		{"carried handshake", join(hs[60:], ad), 45, 0x16, 0, 0, 0x17},
		{"inside a record", ad[:50], 80, 0x17, 0, 30, 0x17},
		{"handshake", join(hs, ad), 0, 0, 0, 0, 0x17},
		{"cut header", join(ad, ad[:3]), 0, 0, 105, -1, 0},
		{"not tls", []byte("GET / HTTP/1.1\r\n\r\n"), 0, 0, 0, -1, 0},
	}
	for _, c := range cases {
		mb := toMultiBuffer(c.data)
		end, remaining, lastType := tlsRecordEnd(mb, c.skip, c.typ)
		buf.ReleaseMulti(mb)
		if end != c.end || remaining != c.remaining || lastType != c.lastType {
			t.Errorf("%s: got (%d, %d, %#x), want (%d, %d, %#x)", c.name, end, remaining, lastType, c.end, c.remaining, c.lastType)
		}
	}
}

func legacyTlsRecordEndReference(raw []byte, skip int32, typ byte) (end int32, remaining int32, lastType byte) {
	i := int(skip)
	handshake := skip > 0 && typ == 0x16
	if skip > 0 && typ == 0x17 && i <= len(raw) {
		end = skip
	}
	for i+5 <= len(raw) {
		typ = raw[i]
		if typ < 0x14 || typ > 0x17 || raw[i+1] != 0x03 {
			return 0, -1, 0
		}
		handshake = handshake || typ == 0x16
		next := i + 5 + (int(raw[i+3])<<8 | int(raw[i+4]))
		if typ == 0x17 && next <= len(raw) {
			end = int32(next)
		}
		i = next
	}
	if handshake {
		end = 0
	}
	if i < len(raw) {
		return end, -1, 0
	}
	return end, int32(i - len(raw)), typ
}

func splitTinyMultiBuffer(raw []byte, step int, withEmptyAndNil bool) buf.MultiBuffer {
	var mb buf.MultiBuffer
	if withEmptyAndNil {
		mb = append(mb, nil, buf.New())
	}
	for pos := 0; pos < len(raw); {
		n := min(step, len(raw)-pos)
		b := buf.New()
		_, _ = b.Write(raw[pos : pos+n])
		mb = append(mb, b)
		if withEmptyAndNil {
			mb = append(mb, nil, buf.New())
		}
		pos += n
	}
	return mb
}

func TestTlsRecordEndSplitHeadersAndZeroAlloc(t *testing.T) {
	hs := tlsRecord(0x16, 17)
	ccs := tlsRecord(0x14, 1)
	alert := tlsRecord(0x15, 2)
	ad1 := tlsRecord(0x17, 11)
	ad2 := tlsRecord(0x17, 29)
	adZero := []byte{0x17, 0x03, 0x03, 0x00, 0x00}
	join := func(b ...[]byte) []byte { return bytes.Join(b, nil) }

	cases := []struct {
		name string
		data []byte
		skip int32
		typ  byte
	}{
		{"empty", nil, 0, 0},
		{"single_ad", ad1, 0, 0},
		{"back_to_back_ad", join(ad1, ad2), 0, 0},
		{"ccs_then_ad_then_partial", join(ccs, ad1, ad2[:12]), 0, 0},
		{"zero_len_ad_then_ad", join(adZero, ad1), 0, 0},
		{"alert_then_ad", join(alert, ad1), 0, 0},
		{"hs_then_ad", join(hs, ad1), 0, 0},
		{"carried_ad_then_ad_then_cut_hdr", join(ad1[5:], ad2, ad1[:3]), int32(len(ad1) - 5), 0x17},
		{"carried_hs_then_ad", join(hs[7:], ad1), int32(len(hs) - 7), 0x16},
		{"skip_beyond_buffer", ad1[:6], 40, 0x17},
		{"cut_first_header_1b", ad1[:1], 0, 0},
		{"cut_first_header_4b", ad1[:4], 0, 0},
		{"non_tls_http", []byte("POST /api HTTP/1.1\r\nHost: x\r\n\r\n"), 0, 0},
		{"bad_tls_major", []byte{0x17, 0x02, 0x03, 0x00, 0x01, 0xaa}, 0, 0},
	}

	for _, tc := range cases {
		wantEnd, wantRem, wantTyp := legacyTlsRecordEndReference(tc.data, tc.skip, tc.typ)
		for _, step := range []int{1, 2, 3, 4, 5, 7, 64} {
			for _, sparse := range []bool{false, true} {
				mb := splitTinyMultiBuffer(tc.data, step, sparse)
				gotEnd, gotRem, gotTyp := tlsRecordEnd(mb, tc.skip, tc.typ)
				buf.ReleaseMulti(mb)
				if gotEnd != wantEnd || gotRem != wantRem || gotTyp != wantTyp {
					t.Fatalf("%s (step=%d sparse=%t): got (%d, %d, %#x), want (%d, %d, %#x)",
						tc.name, step, sparse, gotEnd, gotRem, gotTyp, wantEnd, wantRem, wantTyp)
				}
			}
		}
	}

	// Verify 0 heap allocations per call on both contiguous and 2-byte split MultiBuffers.
	splitMB := splitTinyMultiBuffer(join(ccs, ad1, ad2, ad1[:9]), 2, true)
	defer buf.ReleaseMulti(splitMB)
	if allocs := testing.AllocsPerRun(1000, func() {
		end, rem, typ := tlsRecordEnd(splitMB, 0, 0)
		if end == 0 || rem <= 0 || typ != 0x17 {
			t.Fatalf("unexpected tlsRecordEnd result: (%d, %d, %#x)", end, rem, typ)
		}
	}); allocs != 0 {
		t.Fatalf("tlsRecordEnd allocated %v times/op, want 0", allocs)
	}
}

func TestVisionWriterFragmentedTLSRecordsAcrossWrites(t *testing.T) {
	uuid := make([]byte, 16)
	rand.Read(uuid)

	hs := tlsRecord(0x16, 120)
	ad1 := tlsRecord(0x17, 400)
	ad2 := tlsRecord(0x17, 300)
	ad3 := tlsRecord(0x17, 250)

	cases := []struct {
		name     string
		stream   []byte
		batches  []int
		segStep  int
		wantEnd  int
		isUplink bool
	}{
		{
			name:     "handshake then fragmented appdata across tiny multi-segment writes",
			stream:   bytes.Join([][]byte{hs, ad1, ad2}, nil),
			batches:  []int{len(hs) + 17, 113, 140, 200, len(ad2)},
			segStep:  7,
			wantEnd:  len(hs) + len(ad1),
			isUplink: true,
		},
		{
			name:     "appdata record split across 4 writes with trailing record in last write",
			stream:   bytes.Join([][]byte{ad1, ad2, ad3}, nil),
			batches:  []int{90, 110, 100, 150, len(ad2) + len(ad3)},
			segStep:  13,
			wantEnd:  len(ad1),
			isUplink: true,
		},
		{
			name:     "downlink split with trailing rest arms CanSpliceCopy after recursive write",
			stream:   bytes.Join([][]byte{ad1, ad2}, nil),
			batches:  []int{100, len(ad1) - 100 + 80, len(ad2) - 80},
			segStep:  19,
			wantEnd:  len(ad1),
			isUplink: false,
		},
		{
			name:     "header cut across write boundary recovers cleanly on next record",
			stream:   bytes.Join([][]byte{ad1, ad2, ad3}, nil),
			batches:  []int{len(ad1) + 2, len(ad2) - 2 + len(ad3)},
			segStep:  5,
			wantEnd:  len(ad1),
			isUplink: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := NewTrafficState(uuid)
			state.NumberOfPacketToFilter = 0
			state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

			inbound := &session.Inbound{CanSpliceCopy: 2}
			ctx := session.ContextWithInbound(context.Background(), inbound)

			padded, raw := &recordWriter{}, &recordConn{}
			w := NewVisionWriter(padded, state, tc.isUplink, ctx, raw, nil, nil)

			for pos, idx := 0, 0; pos < len(tc.stream); idx++ {
				n := len(tc.stream) - pos
				if idx < len(tc.batches) && tc.batches[idx] < n {
					n = tc.batches[idx]
				}
				mb := splitTinyMultiBuffer(tc.stream[pos:pos+n], tc.segStep, false)
				if err := w.WriteMultiBuffer(mb); err != nil {
					t.Fatalf("WriteMultiBuffer(%d..%d) failed: %v", pos, pos+n, err)
				}
				pos += n
			}

			reader := NewTrafficState(uuid)
			var content []byte
			for _, b := range padded.mb {
				content = append(content, XtlsUnpadding(b, reader, tc.isUplink, context.Background()).Bytes()...)
			}
			gotCmd := reader.Inbound.CurrentCommand
			if !tc.isUplink {
				gotCmd = reader.Outbound.CurrentCommand
			}
			if gotCmd != int(CommandPaddingDirect) {
				t.Fatalf("CurrentCommand = %d, want %d (CommandPaddingDirect)", gotCmd, CommandPaddingDirect)
			}
			if len(content) != tc.wantEnd {
				t.Fatalf("padding ended at %d, want %d", len(content), tc.wantEnd)
			}
			if !tc.isUplink && inbound.CanSpliceCopy != 1 {
				t.Fatalf("downlink CanSpliceCopy = %d, want 1 after recursive rest write", inbound.CanSpliceCopy)
			}
			reconstructed := append(content, raw.written.Bytes()...)
			if !bytes.Equal(reconstructed, tc.stream) {
				t.Fatalf("reconstructed %d bytes (padded %d + raw %d) != stream %d bytes",
					len(reconstructed), len(content), raw.written.Len(), len(tc.stream))
			}
		})
	}
}

type failingWriter struct {
	err   error
	calls int
}

func (w *failingWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.calls++
	buf.ReleaseMulti(mb)
	return w.err
}

func TestVisionWriterFragmentedEdgeCases(t *testing.T) {
	uuid := make([]byte, 16)
	rand.Read(uuid)

	t.Run("write error with trailing rest aborts without recursing or arming splice", func(t *testing.T) {
		ad1 := tlsRecord(0x17, 200)
		ad2 := tlsRecord(0x17, 150)
		// Partial trailing ad2 forces tlsRecordEnd to return end=len(ad1) < mb.Len(),
		// producing a non-empty rest slice.
		stream := append(append([]byte(nil), ad1...), ad2[:60]...)

		state := NewTrafficState(uuid)
		state.NumberOfPacketToFilter = 0
		state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

		inbound := &session.Inbound{CanSpliceCopy: 2}
		ctx := session.ContextWithInbound(context.Background(), inbound)

		wantErr := errors.New("injected write failure")
		fw, raw := &failingWriter{err: wantErr}, &recordConn{}
		w := NewVisionWriter(fw, state, false, ctx, raw, nil, nil)

		if err := w.WriteMultiBuffer(splitTinyMultiBuffer(stream, 17, false)); !errors.Is(err, wantErr) {
			t.Fatalf("WriteMultiBuffer() error = %v, want %v", err, wantErr)
		}
		if fw.calls != 1 {
			t.Fatalf("padded writer calls = %d, want 1", fw.calls)
		}
		if raw.written.Len() != 0 {
			t.Fatalf("raw conn wrote %d bytes after padded write error, want 0", raw.written.Len())
		}
		if inbound.CanSpliceCopy != 2 {
			t.Fatalf("CanSpliceCopy = %d, want 2 (unchanged on error)", inbound.CanSpliceCopy)
		}
	})

	t.Run("uplink split never arms inbound CanSpliceCopy", func(t *testing.T) {
		ad1 := tlsRecord(0x17, 180)
		ad2 := tlsRecord(0x17, 120)
		first := append(append([]byte(nil), ad1...), ad2[:50]...)
		second := ad2[50:]

		state := NewTrafficState(uuid)
		state.NumberOfPacketToFilter = 0
		state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

		inbound := &session.Inbound{CanSpliceCopy: 2}
		ctx := session.ContextWithInbound(context.Background(), inbound)

		padded, raw := &recordWriter{}, &recordConn{}
		w := NewVisionWriter(padded, state, true, ctx, raw, nil, nil)

		if err := w.WriteMultiBuffer(splitTinyMultiBuffer(first, 11, false)); err != nil {
			t.Fatalf("WriteMultiBuffer(first) failed: %v", err)
		}
		if err := w.WriteMultiBuffer(splitTinyMultiBuffer(second, 11, false)); err != nil {
			t.Fatalf("WriteMultiBuffer(second) failed: %v", err)
		}
		if inbound.CanSpliceCopy != 2 {
			t.Fatalf("uplink modified inbound.CanSpliceCopy = %d, want 2", inbound.CanSpliceCopy)
		}
		if !bytes.Equal(raw.written.Bytes(), ad2) {
			t.Fatalf("raw conn wrote %d bytes, want full trailing ad2 (%d bytes)", raw.written.Len(), len(ad2))
		}
	})

	t.Run("non-XTLS TLS finishes with CommandPaddingEnd and stays on padded writer", func(t *testing.T) {
		ad1 := tlsRecord(0x17, 160)
		ad2 := tlsRecord(0x17, 140)
		first := append(append([]byte(nil), ad1...), ad2[:55]...)
		second := ad2[55:]
		stream := append(append([]byte(nil), ad1...), ad2...)

		state := NewTrafficState(uuid)
		state.NumberOfPacketToFilter = 0
		state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, false

		inbound := &session.Inbound{CanSpliceCopy: 2}
		ctx := session.ContextWithInbound(context.Background(), inbound)

		padded, raw := &recordWriter{}, &recordConn{}
		w := NewVisionWriter(padded, state, false, ctx, raw, nil, nil)

		if err := w.WriteMultiBuffer(splitTinyMultiBuffer(first, 23, false)); err != nil {
			t.Fatalf("WriteMultiBuffer(first) failed: %v", err)
		}
		if err := w.WriteMultiBuffer(splitTinyMultiBuffer(second, 23, false)); err != nil {
			t.Fatalf("WriteMultiBuffer(second) failed: %v", err)
		}
		if raw.written.Len() != 0 {
			t.Fatalf("non-XTLS wrote %d bytes to raw conn, want 0", raw.written.Len())
		}
		if inbound.CanSpliceCopy != 2 {
			t.Fatalf("non-XTLS armed CanSpliceCopy = %d, want 2", inbound.CanSpliceCopy)
		}

		reader := NewTrafficState(uuid)
		var out []byte
		for _, b := range padded.mb {
			if reader.Outbound.CurrentCommand == int(CommandPaddingEnd) {
				out = append(out, b.Bytes()...)
				continue
			}
			out = append(out, XtlsUnpadding(b, reader, false, context.Background()).Bytes()...)
		}
		if reader.Outbound.CurrentCommand != int(CommandPaddingEnd) {
			t.Fatalf("CurrentCommand = %d, want %d (CommandPaddingEnd)", reader.Outbound.CurrentCommand, CommandPaddingEnd)
		}
		if !bytes.Equal(out, stream) {
			t.Fatalf("reconstructed %d bytes != original %d bytes", len(out), len(stream))
		}
	})

	t.Run("large handshake split across 3 writes stays padded until subsequent appdata completes", func(t *testing.T) {
		hs := tlsRecord(0x16, 450)
		ad1 := tlsRecord(0x17, 220)
		ad2 := tlsRecord(0x17, 180)
		stream := bytes.Join([][]byte{hs, ad1, ad2}, nil)

		state := NewTrafficState(uuid)
		state.NumberOfPacketToFilter = 0
		state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

		padded, raw := &recordWriter{}, &recordConn{}
		w := NewVisionWriter(padded, state, false, context.Background(), raw, nil, nil)

		// Split handshake across 3 writes; 3rd write ends with hs tail + full ad1,
		// so tlsRecordEnd must see carried handshake (end==0) and only switch on ad2.
		batches := []int{150, 150, len(hs) - 300 + len(ad1), len(ad2)}
		for pos, idx := 0, 0; pos < len(stream); idx++ {
			n := batches[idx]
			if err := w.WriteMultiBuffer(splitTinyMultiBuffer(stream[pos:pos+n], 19, false)); err != nil {
				t.Fatalf("batch %d failed: %v", idx, err)
			}
			pos += n
		}

		reader := NewTrafficState(uuid)
		var content []byte
		for _, b := range padded.mb {
			content = append(content, XtlsUnpadding(b, reader, false, context.Background()).Bytes()...)
		}
		if reader.Outbound.CurrentCommand != int(CommandPaddingDirect) {
			t.Fatalf("CurrentCommand = %d, want %d (CommandPaddingDirect)", reader.Outbound.CurrentCommand, CommandPaddingDirect)
		}
		if len(content) != len(stream) || raw.written.Len() != 0 {
			t.Fatalf("expected handshake+ad1+ad2 padded (%d bytes) and 0 raw, got padded=%d raw=%d",
				len(stream), len(content), raw.written.Len())
		}
		if !bytes.Equal(content, stream) {
			t.Fatalf("unpadded stream mismatch")
		}
	})
}
