# reliable transport resources

## reading list

checkboxes track what the build implements or tests.

- [x] **stop-and-wait over UDP.** skim §3.3 for UDP and follow §3.4 through sequence numbers, ACKs, and fixed-timeout retries. [kurose & ross, chapter 3](https://gaia.cs.umass.edu/kurose_ross/videos/3/)
- [ ] **sliding windows and out-of-order buffering.** compare go-back-N with selective repeat. trace what happens when packets `4` and `5` arrive before `3`. [bonaventure, a reliable transport protocol](https://4ed.computer-networking.info/syllabus/default/hosts/reliability.html)
- [ ] **adaptive retransmission timeout.** read §§2–3 and §5 for RTT smoothing, karn's algorithm, and timeout backoff. [RFC 6298](https://www.rfc-editor.org/rfc/rfc6298.html)
- [ ] **basic congestion control.** read §3.1 for slow start and congestion avoidance. follow how ACKs grow the congestion window. [RFC 5681](https://www.rfc-editor.org/rfc/rfc5681.html#section-3)
- [ ] **QUIC-style loss detection.** read §§4–6 for RTT sampling, packet and time thresholds, and probe timeouts. [RFC 9002](https://www.rfc-editor.org/rfc/rfc9002.html)
