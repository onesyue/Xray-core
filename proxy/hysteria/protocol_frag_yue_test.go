package hysteria

import "testing"

func TestInvalidUDPFragments(t *testing.T) {
	for _, test := range []struct {
		name      string
		id, count uint8
	}{
		{"zero count", 0, 0},
		{"invalid single fragment", 1, 1},
		{"out of range", 2, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			msg := &UDPMessage{FragID: test.id, FragCount: test.count, Addr: "example.org:53", Data: []byte{1}}
			packet := make([]byte, msg.Size())
			if msg.Serialize(packet) != -1 {
				t.Fatal("serializer accepted invalid fragment")
			}
			// Exercise the parser with an otherwise valid wire packet.
			valid := *msg
			valid.FragID, valid.FragCount = 0, 1
			valid.Serialize(packet)
			packet[6], packet[7] = test.id, test.count
			if _, err := ParseUDPMessage(packet); err == nil {
				t.Error("parser accepted invalid fragment")
			}
			if new(Defragger).Feed(msg) != nil {
				t.Error("invalid fragment was delivered")
			}
		})
	}
}

func TestValidUDPFragments(t *testing.T) {
	msg := &UDPMessage{PacketID: 7, FragCount: 1, Addr: "[::1]:53", Data: []byte("abcd")}
	for _, size := range []int{msg.Size(), msg.HeaderSize() + 2} {
		var d Defragger
		var got *UDPMessage
		for _, frag := range FragUDPMessage(msg, size) {
			packet := make([]byte, frag.Size())
			frag.Serialize(packet)
			parsed, err := ParseUDPMessage(packet)
			if err != nil {
				t.Fatal(err)
			}
			got = d.Feed(parsed)
		}
		if got == nil || got.Addr != msg.Addr || string(got.Data) != "abcd" {
			t.Fatalf("max size %d: got %v", size, got)
		}
	}
}

func TestFragUDPMessageOverflowReturnsNil(t *testing.T) {
	base := &UDPMessage{
		SessionID: 1,
		PacketID:  7,
		Addr:      "example.com:443",
	}
	maxSize := base.HeaderSize() + 100

	okMsg := *base
	okMsg.Data = make([]byte, 255*100)
	if frags := FragUDPMessage(&okMsg, maxSize); len(frags) != 255 {
		t.Fatalf("len(frags) = %d, want 255", len(frags))
	}

	overflow := *base
	overflow.Data = make([]byte, 256*100)
	if frags := FragUDPMessage(&overflow, maxSize); frags != nil {
		t.Fatalf("FragUDPMessage on 256 fragments = %d, want nil", len(frags))
	}
}
