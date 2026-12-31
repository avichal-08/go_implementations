package reliabletransport

import (
	"net"
	"net/netip"
	"time"
)

// use one reader per socket. sends can run concurrently with reads.
type UDPTransport struct {
	conn *net.UDPConn
	// read the full datagram so oversized packets produce a format error even
	// on systems that report truncation as a socket error.
	readBuffer [1 << 16]byte
}

// pass an unconnected socket. the caller owns it.
func NewUDPTransport(conn *net.UDPConn) *UDPTransport {
	return &UDPTransport{conn: conn}
}

func (t *UDPTransport) setReadDeadline(deadline time.Time) error {
	return t.conn.SetReadDeadline(deadline)
}

func (t *UDPTransport) SendPacket(packet Packet, to netip.AddrPort) error {
	wire, err := packet.MarshalBinary()
	if err != nil {
		return err
	}

	return t.sendDatagram(wire, to)
}

func (t *UDPTransport) sendDatagram(wire []byte, to netip.AddrPort) error {
	_, err := t.conn.WriteToUDPAddrPort(wire, to)
	return err
}

func (t *UDPTransport) ReceivePacket() (Packet, netip.AddrPort, error) {
	n, from, err := t.conn.ReadFromUDPAddrPort(t.readBuffer[:])
	if err != nil {
		return Packet{}, netip.AddrPort{}, err
	}

	packet, err := ParsePacket(t.readBuffer[:n])
	return packet, from, err
}
