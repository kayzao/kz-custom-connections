# Various Protocol Design Notes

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
