# Various Protocol Design Notes

## TCP

- Standard protocol, presents a stream of data that ensures in-order delivery, retries, congestion and flow control, with state set up from a three-way handshake
- Header is 20+ bytes: Src/dest port numbers (2B each), Seq num and Ack

## Enet

- Prioritize low latency, frequent messages, necessitating reliability, sequencing, unrestricted packet sizes, connection management

- Necessitated multiple streams in one connection, TCP buffering "complicated delineation of packets". UDP had no sequencing, connection management, flow control/congestion control, and limits size of packets

### Conection Management

Enet provides simple connetion interface

- Liveness monitored via frequent periodic heal pings
- Monitors network conditions form local host --> foreign host (mean RTT, packet loss)

### Sequencing

- Connections are multiple sequenced packet streams. Packets are assigned a seqnum, incremented as they are sent. 
- Guarantee in-order delivery using seqnum
- Discards lower sequm if higher seqnum has been delivered for unreliable packets, meaning **no buffering**, reducing latency of unreliable packets to absolute minimum. Reliable packets have some buffering

### Reliability

- Enet provides multiple **channels** per connection,each individually sequenced
- Optional reliability of packets by ensuring ACKs for all reliable packets, with exponential falloff for retry sending
- Larger packets are fragmented and reassembled
- Protocol commands (ACKs and packet transfer) are aggregated into larger protoocl packets to maximize utilization of conenction and reduce packetloss
- Provides congestion and flow control.


## QUIC

TCP necessitates an intiial 3-way handshake, followed by a 1-round-trip TLS handshake, which negotiates encryoption parameters, authenticates server via certificates, and exchanges keys.

QUIC includes TLS with the first send, thus reducing latency on startup (1 RTT total)

QUIC also offers QUIC 0-RTT which uses cached credentials

Each QUIC packet has one header with per-packet PN, and multiple frames. Only frames are resent, not packets, if no ACKs are received. Frames can contain
payload data or other control functions (ACK, etc)

ACKs contain delay information from receival of packet to ACK sent (better RTT estimation). ACK ranges (SACK) and time-based loss detections are built in.

QUIC uses "long" header (20-40 octets) during setup for additional info and "short" (10-12 octets) otherwise