# reliable transport over UDP

a stop-and-wait transport in Go. two peers with known UDP addresses can send messages in one direction, up to 1,191 bytes each.

`Sender.Send` keeps one message in flight and retransmits it with the same sequence number if its ACK misses a fixed timeout. `Receiver.Run` delivers messages in order and acknowledges retries without delivering them twice.

run `go test ./...` from this directory. the loopback test drops data and ACKs and reorders packets to check recovery and in-order delivery.

[reading and exercises](RESOURCES.md)
