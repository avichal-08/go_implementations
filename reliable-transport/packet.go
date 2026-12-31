package reliabletransport

import (
	"encoding/binary"
	"errors"
	"fmt"
)

type PacketType uint8

const (
	Data PacketType = 1
	Ack  PacketType = 2
)

const (
	headerSize  = 1 + 8
	MaxDatagram = 1200
	MaxPayload  = MaxDatagram - headerSize
)

var ErrInvalidPacket = errors.New("invalid transport packet")

// wire layout: one type byte, eight big-endian sequence bytes, then the data payload.
type Packet struct {
	Type     PacketType
	Sequence uint64
	Payload  []byte
}

func (p Packet) MarshalBinary() ([]byte, error) {
	if err := validatePacket(p.Type, len(p.Payload)); err != nil {
		return nil, err
	}

	wire := make([]byte, headerSize+len(p.Payload))
	wire[0] = byte(p.Type)
	binary.BigEndian.PutUint64(wire[1:headerSize], p.Sequence)
	copy(wire[headerSize:], p.Payload)
	return wire, nil
}

// copy the payload so it survives reuse of the receive buffer.
func ParsePacket(wire []byte) (Packet, error) {
	if len(wire) < headerSize {
		return Packet{}, fmt.Errorf("%w: datagram is shorter than the %d-byte header", ErrInvalidPacket, headerSize)
	}

	kind := PacketType(wire[0])
	if err := validatePacket(kind, len(wire)-headerSize); err != nil {
		return Packet{}, err
	}

	return Packet{
		Type:     kind,
		Sequence: binary.BigEndian.Uint64(wire[1:headerSize]),
		Payload:  append([]byte(nil), wire[headerSize:]...),
	}, nil
}

func validatePacket(kind PacketType, payloadSize int) error {
	switch kind {
	case Data:
		if payloadSize > MaxPayload {
			return fmt.Errorf("%w: DATA payload exceeds %d bytes", ErrInvalidPacket, MaxPayload)
		}
	case Ack:
		if payloadSize != 0 {
			return fmt.Errorf("%w: ACK carries a payload", ErrInvalidPacket)
		}
	default:
		return fmt.Errorf("%w: unknown type %d", ErrInvalidPacket, kind)
	}
	return nil
}
