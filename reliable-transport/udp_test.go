package reliabletransport

import (
	"bytes"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestUDPTransport(t *testing.T) {
	senderSocket := listenLoopback(t)
	receiverSocket := listenLoopback(t)
	sender := NewUDPTransport(senderSocket)
	receiver := NewUDPTransport(receiverSocket)
	senderAddr := senderSocket.LocalAddr().(*net.UDPAddr).AddrPort()
	receiverAddr := receiverSocket.LocalAddr().(*net.UDPAddr).AddrPort()

	malformed := make([]byte, 2*MaxDatagram)
	malformed[0] = byte(Data)
	if _, err := senderSocket.WriteToUDPAddrPort(malformed, receiverAddr); err != nil {
		t.Fatal(err)
	}
	_, from, err := receiver.ReceivePacket()
	if !errors.Is(err, ErrInvalidPacket) || from != senderAddr {
		t.Fatalf("malformed receive returned source %v, error %v", from, err)
	}

	data := Packet{Type: Data, Sequence: 42, Payload: bytes.Repeat([]byte{0xff}, MaxPayload)}
	if err := sender.SendPacket(data, receiverAddr); err != nil {
		t.Fatal(err)
	}
	got, from, err := receiver.ReceivePacket()
	if err != nil {
		t.Fatal(err)
	}
	if from != senderAddr || got.Type != Data || got.Sequence != data.Sequence || !bytes.Equal(got.Payload, data.Payload) {
		t.Fatalf("received unexpected DATA from %v: type %d, sequence %d, payload length %d", from, got.Type, got.Sequence, len(got.Payload))
	}

	ack := Packet{Type: Ack, Sequence: got.Sequence}
	if err := receiver.SendPacket(ack, from); err != nil {
		t.Fatal(err)
	}
	got, from, err = sender.ReceivePacket()
	if err != nil {
		t.Fatal(err)
	}
	if from != receiverAddr || got.Type != Ack || got.Sequence != ack.Sequence || len(got.Payload) != 0 {
		t.Fatalf("received unexpected ACK from %v: %+v", from, got)
	}
}

func listenLoopback(t *testing.T) *net.UDPConn {
	t.Helper()
	addr := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0"))
	conn, err := net.ListenUDP("udp4", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}
