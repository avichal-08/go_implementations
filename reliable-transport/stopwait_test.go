package reliabletransport

import (
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestStopAndWaitRecoversFromLostDataAndACK(t *testing.T) {
	senderSocket := listenLoopback(t)
	receiverSocket := listenLoopback(t)
	relaySocket := listenLoopback(t)
	senderAddr := senderSocket.LocalAddr().(*net.UDPAddr).AddrPort()
	receiverAddr := receiverSocket.LocalAddr().(*net.UDPAddr).AddrPort()
	relayAddr := relaySocket.LocalAddr().(*net.UDPAddr).AddrPort()
	relay := NewUDPTransport(relaySocket)

	sender, err := NewSender(NewUDPTransport(senderSocket), relayAddr, 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	receiver := NewReceiver(NewUDPTransport(receiverSocket), relayAddr)
	delivered := make(chan string, 8)
	receiverDone := make(chan error, 1)
	go func() {
		receiverDone <- receiver.Run(func(payload []byte) error {
			delivered <- string(payload)
			return nil
		})
	}()
	senderDone := make(chan error, 1)
	go func() {
		if err := sender.Send([]byte("first")); err != nil {
			senderDone <- err
			return
		}
		senderDone <- sender.Send([]byte("second"))
	}()

	read := func(from netip.AddrPort, kind PacketType, sequence uint64, payload string) Packet {
		t.Helper()
		packet, source, err := relay.ReceivePacket()
		if err != nil {
			t.Fatal(err)
		}
		if source != from || packet.Type != kind || packet.Sequence != sequence || string(packet.Payload) != payload {
			t.Fatalf("received %+v from %v, want type %d sequence %d payload %q from %v", packet, source, kind, sequence, payload, from)
		}
		return packet
	}
	forward := func(packet Packet, to netip.AddrPort) {
		t.Helper()
		if err := relay.SendPacket(packet, to); err != nil {
			t.Fatal(err)
		}
	}

	read(senderAddr, Data, 0, "first") // drop the first data packet.

	// hold the first retry past its timeout and inject a future packet.
	delayed := read(senderAddr, Data, 0, "first")
	forward(Packet{Type: Data, Sequence: 1, Payload: []byte("too early")}, receiverAddr)
	forward(read(senderAddr, Data, 0, "first"), receiverAddr)
	read(receiverAddr, Ack, 0, "") // drop this ack.

	forward(read(senderAddr, Data, 0, "first"), receiverAddr)
	forward(read(receiverAddr, Ack, 0, ""), senderAddr)
	read(senderAddr, Data, 1, "second")

	// release the delayed copy while the second send is waiting for its ack.
	forward(delayed, receiverAddr)
	forward(read(receiverAddr, Ack, 0, ""), senderAddr)
	forward(read(senderAddr, Data, 1, "second"), receiverAddr)
	forward(read(receiverAddr, Ack, 1, ""), senderAddr)

	select {
	case err := <-senderDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sender did not finish after ACK(1)")
	}

	if err := receiverSocket.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-receiverDone:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("receiver stopped with %v, want net.ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receiver did not stop after socket close")
	}

	close(delivered)
	var messages []string
	for message := range delivered {
		messages = append(messages, message)
	}
	if len(messages) != 2 || messages[0] != "first" || messages[1] != "second" {
		t.Fatalf("delivered %q, want [first second]", messages)
	}
}
