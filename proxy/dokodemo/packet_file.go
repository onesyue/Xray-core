package dokodemo

import (
	"net"
	"os"
)

// takePacketFile owns the original descriptor on both success and error.
// FilePacketConn returns a separate descriptor when conversion succeeds.
func takePacketFile(file *os.File) (net.PacketConn, error) {
	defer file.Close()
	return net.FilePacketConn(file)
}
