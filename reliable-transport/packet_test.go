package reliabletransport

import (
	"bytes"
	"errors"
	"testing"
)

func TestPacketWireFormat(t *testing.T) {
	packet := Packet{Type: Data, Sequence: 0x0102030405060708, Payload: []byte{0, 255}}
	want := []byte{1, 1, 2, 3, 4, 5, 6, 7, 8, 0, 255}

	wire, err := packet.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wire, want) {
		t.Fatalf("wire bytes = %x, want %x", wire, want)
	}

	got, err := ParsePacket(wire)
	if err != nil {
		t.Fatal(err)
	}
	wire[headerSize] = 99
	if got.Type != packet.Type || got.Sequence != packet.Sequence || !bytes.Equal(got.Payload, packet.Payload) {
		t.Fatalf("decoded packet = %+v, want %+v", got, packet)
	}
}

func TestParseRejectsMalformedPackets(t *testing.T) {
	tests := map[string][]byte{
		"short header": make([]byte, headerSize-1),
		"unknown type": make([]byte, headerSize),
		"ACK payload":  append([]byte{byte(Ack)}, make([]byte, headerSize)...),
		"oversize":     append([]byte{byte(Data)}, make([]byte, MaxDatagram)...),
	}
	for name, wire := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := ParsePacket(wire); !errors.Is(err, ErrInvalidPacket) {
				t.Fatalf("ParsePacket error = %v, want ErrInvalidPacket", err)
			}
		})
	}
}
