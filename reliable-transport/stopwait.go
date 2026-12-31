package reliabletransport

import (
	"errors"
	"fmt"
	"math"
	"net/netip"
	"os"
	"sync"
	"time"
)

// reserve the last sequence number so neither counter can wrap.
var ErrSequenceExhausted = errors.New("stop-and-wait sequence numbers exhausted")

// the sender owns reads and read deadlines on its transport.
type Sender struct {
	transport *UDPTransport
	peer      netip.AddrPort
	timeout   time.Duration

	mu     sync.Mutex
	next   uint64
	failed error
}

func NewSender(transport *UDPTransport, peer netip.AddrPort, timeout time.Duration) (*Sender, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("retransmission timeout must be positive: %v", timeout)
	}
	return &Sender{transport: transport, peer: peer, timeout: timeout}, nil
}

// keep the payload unchanged until this call returns. close the socket to
// interrupt retries.
func (s *Sender) Send(payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failed != nil {
		return s.failed
	}
	if s.next == math.MaxUint64 {
		return ErrSequenceExhausted
	}
	if err := validatePacket(Data, len(payload)); err != nil {
		return err
	}

	packet := Packet{Type: Data, Sequence: s.next, Payload: payload}
	defer s.transport.setReadDeadline(time.Time{})
	for {
		if err := s.transport.SendPacket(packet, s.peer); err != nil {
			s.failed = fmt.Errorf("send DATA(%d): %w", packet.Sequence, err)
			return s.failed
		}

		err := s.waitForAck(packet.Sequence)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		if err != nil {
			// the peer may have accepted this sequence number already.
			s.failed = fmt.Errorf("wait for ACK(%d): %w", packet.Sequence, err)
			return s.failed
		}

		s.next++
		return nil
	}
}

func (s *Sender) waitForAck(sequence uint64) error {
	// unrelated traffic must never extend the deadline.
	if err := s.transport.setReadDeadline(time.Now().Add(s.timeout)); err != nil {
		return err
	}
	for {
		packet, from, err := s.transport.ReceivePacket()
		if errors.Is(err, ErrInvalidPacket) {
			continue
		}
		if err != nil {
			return err
		}
		if samePeer(from, s.peer) && packet.Type == Ack && packet.Sequence == sequence {
			return nil
		}
	}
}

type Receiver struct {
	transport *UDPTransport
	peer      netip.AddrPort
	expected  uint64
}

func NewReceiver(transport *UDPTransport, peer netip.AddrPort) *Receiver {
	return &Receiver{transport: transport, peer: peer}
}

// return nil from deliver only after accepting the message. keep the receiver
// running after delivery so it can resend a lost ack.
func (r *Receiver) Run(deliver func([]byte) error) error {
	for {
		packet, from, err := r.transport.ReceivePacket()
		if errors.Is(err, ErrInvalidPacket) {
			continue
		}
		if err != nil {
			return err
		}
		if !samePeer(from, r.peer) || packet.Type != Data ||
			packet.Sequence > r.expected || packet.Sequence == math.MaxUint64 {
			continue
		}

		if packet.Sequence == r.expected {
			if err := deliver(packet.Payload); err != nil {
				return err
			}
			r.expected++
		}
		if err := r.transport.SendPacket(Packet{Type: Ack, Sequence: packet.Sequence}, from); err != nil {
			return err
		}
	}
}

func samePeer(from, peer netip.AddrPort) bool {
	return from.Port() == peer.Port() && from.Addr().Unmap() == peer.Addr().Unmap()
}
