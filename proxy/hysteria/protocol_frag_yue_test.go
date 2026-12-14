package hysteria

import "testing"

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
