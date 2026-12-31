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
	if err := sender.Send(make([]byte, MaxPayload+1)); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("oversized send returned %v, want ErrInvalidPacket", err)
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

	packetNames := map[PacketType]string{Data: "DATA", Ack: "ACK"}
	peerNames := map[netip.AddrPort]string{senderAddr: "sender", receiverAddr: "receiver"}
	read := func(from netip.AddrPort, kind PacketType, sequence uint64, payload string) Packet {
		t.Helper()
		packet, source, err := relay.ReceivePacket()
		if err != nil {
			t.Fatal(err)
		}
		if source != from || packet.Type != kind || packet.Sequence != sequence || string(packet.Payload) != payload {
			t.Fatalf("received %+v from %v, want type %d sequence %d payload %q from %v", packet, source, kind, sequence, payload, from)
		}
		t.Logf("relay received %s(%d) from %s, payload=%q", packetNames[kind], sequence, peerNames[source], packet.Payload)
		return packet
	}
	forward := func(packet Packet, to netip.AddrPort) {
		t.Helper()
		if err := relay.SendPacket(packet, to); err != nil {
			t.Fatal(err)
		}
		t.Logf("relay forwarded %s(%d) to %s", packetNames[packet.Type], packet.Sequence, peerNames[to])
	}

	read(senderAddr, Data, 0, "first")
	t.Log("relay dropped the first DATA(0)")

	delayed := read(senderAddr, Data, 0, "first")
	t.Log("relay held the first retry of DATA(0) and injected an out-of-order DATA(1)")
	forward(Packet{Type: Data, Sequence: 1, Payload: []byte("too early")}, receiverAddr)
	retry := read(senderAddr, Data, 0, "first")
	t.Log("sender retried DATA(0) while the previous attempt was held")
	forward(retry, receiverAddr)
	read(receiverAddr, Ack, 0, "")
	t.Log("relay dropped the first ACK(0)")

	retry = read(senderAddr, Data, 0, "first")
	t.Log("sender retried DATA(0) after the lost ACK")
	forward(retry, receiverAddr)
	forward(read(receiverAddr, Ack, 0, ""), senderAddr)
	read(senderAddr, Data, 1, "second")
	t.Log("relay dropped the first DATA(1) and released the delayed DATA(0)")

	forward(delayed, receiverAddr)
	forward(read(receiverAddr, Ack, 0, ""), senderAddr)
	retry = read(senderAddr, Data, 1, "second")
	t.Log("sender retried DATA(1) after receiving stale ACK(0)")
	forward(retry, receiverAddr)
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
	t.Logf("application delivered %q in order, once each", messages)
}
