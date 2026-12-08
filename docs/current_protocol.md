# Current UDP transport

This is the implementation of the v0.2 lab design, with wire version **2**. Client and server must use the same build. One IPv4 UDP socket can drive multiple independent peers. The transport has no cryptographic authentication and is intended for loopback or controlled LAN tests.

## Implementation map

| File | Responsibility |
|---|---|
| [`connection.hpp`](../connection.hpp) and [`connection.cpp`](../connection.cpp) | Public endpoint, CID routing, address pinning, CID quarantine, and the nonblocking socket loop. `service_for()` processes input, runs timers, and flushes a bounded send batch. |
| [`packet.cpp`](../packet.cpp) | Big-endian wire codec. It validates bounds, packet and frame types, lengths, and ACK range order before returning a decoded packet. |
| [`peer.cpp`](../peer.cpp) | Per-peer lifecycle, timers, send queues and close. `wakeup()` selects the earliest actionable deadline. |
| [`peer_receive.cpp`](../peer_receive.cpp) | Handshake validation, ACK processing, reliable admission and channel delivery. `admit()` checks the full packet's credit before delivery. |
| [`peer_send.cpp`](../peer_send.cpp) | Handshake retransmission, fair channel selection, ACK and probe construction. `prepare()` builds a candidate and `submitted()` commits its packet number, message numbers and credit after a successful `sendto()`. |
| [`recovery.cpp`](../recovery.cpp) | Bounded receive history and ACK ranges, a sent-packet ledger, RTT, threshold loss, PTO, pacing and NewReno. |
| [`inbox.cpp`](../inbox.cpp) | Preallocated reliable receive bytes, message slots and ready queue, plus a separate bounded unreliable queue. Reliable storage returns to the pool when the application takes its delivery event. |

## Wire format

The OS supplies the IPv4 header and the eight-byte UDP header. This library builds the UDP payload, capped at **1,200 bytes**. Each payload is one numbered packet. All multibyte values are unsigned and big-endian. A destination CID identifies the receiving endpoint's connection. Each sender starts its own per-connection 32-bit packet number at zero. Packets use fresh numbers for retries and terminate before wraparound.

```text
+----------+----------+-------------------------------------------+
| IPv4     | UDP (8 B)| Protocol packet (up to 1,200 B)           |
+----------+----------+-------------------------------------------+
                        one of CONNECT, CONNECT_ACCEPT or SHORT
```

The one-byte packet prefix has PN length in bits 7–6, packet type in bits 5–4 and zero in bits 3–0. Only PN length code `10` (4 B) is supported. `CONNECT`, `CONNECT_ACCEPT` and `SHORT` use prefixes `0x80`, `0x90` and `0xA0`. `RETRY` is reserved.

| Packet | Ordered fields, with widths in bytes | Size |
|---|---|---:|
| `CONNECT` | Prefix (1), version (1), destination CID zero (4), source CID (4), PN (4), parameters (14), token length zero (2) | 30 B |
| `CONNECT_ACCEPT` | Prefix (1), version (1), destination CID (4), source CID (4), PN (4), parameters (14), exactly one ACK frame | 42 B with one ACK range |
| `SHORT` | Prefix (1), destination CID (4), PN (4), one or more frames | 9 B plus frames |

Parameters are maximum receive UDP payload (2 B), initial reliable byte credit (4 B), initial reliable message credit (4 B), and idle timeout in milliseconds (4 B). The lab requires a receive limit of at least 1,200 B and uses 1,200 B as its fixed send limit. Each connection uses the smaller of the peers' idle timeouts.

Every frame starts with a one-byte prefix and a two-byte body length. The frame prefix encodes the channel in bits 7–6, frame type in bits 5–3, and zeros in bits 2–0. Control frames use channel bits `00`.

| Frame | Type bits | Body | Total frame bytes |
|---|---|---|---:|
| `DATA` | `000` | Message SEQ (4 B on numbered channels), then nonempty payload | 7 or 3 B overhead |
| `ACK` | `001` | Range count (1 B), delay in microseconds (2 B), then inclusive `[first, last]` pairs (4 B per bound) | `6 + 8 × ranges` B |
| `MAX_CREDIT` | `010` | Cumulative byte limit (8 B), cumulative message limit (8 B) | 19 B |
| `PING` | `011` | Empty | 3 B |
| `CLOSE` | `100` | Reason (2 B), zero for graceful close | 5 B |

An ACK frame has 1–32 descending, disjoint, nonadjacent ranges. Every PN named must have been sent. ACK-only PNs are valid ACK targets and do not prompt their own ACK. Payload limits reserve space for the client's 14-byte handshake proof, so they are **1,170 B** on numbered channels and **1,174 B** on channel 2.

## Handshake and routing

The client sends `CONNECT` with a new local CID and validates that `CONNECT_ACCEPT` acknowledges a CONNECT from that attempt. It can queue application messages once it receives that response. Until the client observes a valid server `SHORT`, each outgoing `SHORT` includes proof that it received the server's `ACCEPT`. The server establishes only after validating that proof and any co-bundled frames. When there is no other ACK-eliciting traffic, it sends a `PING` to demonstrate establishment. An ACK-only proof does not elicit an ACK by itself.

```mermaid
sequenceDiagram
    participant C as Client CID 100
    participant S as Server CID 200
    C->>S: CONNECT dst 0, src 100, PN 0
    S->>C: CONNECT_ACCEPT dst 100, src 200, PN 0, ACK [0,0]
    C--xS: SHORT dst 200, PN 1, ACK [0,0] lost
    S->>C: Retry ACCEPT with same CIDs, new PN 1, ACK [0,0]
    C->>S: SHORT dst 200, PN 2, ACK [1,1]
    S->>C: SHORT dst 100, PN 2, PING
    C->>S: ACK elicited by PING
```

Retries keep the same CIDs and parameters and use new packet numbers. Handshake timers start at 1 s, double up to 4 s, and have a 10 s deadline. The peer table pins traffic to its original source address and local CID. Duplicate CONNECT requests use the `(source address, client CID)` lookup. The endpoint allows up to 64 live or draining peers, bounds retired IDs, and quarantines released IDs for 60 s.

## Delivery and recovery

| Channel | Semantics |
|---|---|
| 0 · Reliable ordered | Deduplicate by SEQ. Buffer future messages and release consecutive messages in order. |
| 1 · Reliable unordered | Deduplicate by SEQ. Deliver independently of gaps. |
| 2 · Unreliable unordered | Deliver on arrival if there is room. Suppress duplicates of a packet while its PN remains in receive history. |
| 3 · Unreliable sequenced | Deliver only SEQs newer than the last delivered. A new message supersedes older messages on the channel. |

A packet ACK means the receiver took responsibility for all reliable messages in the packet. A receiver may accept a packet and drop its unreliable frames under queue pressure. Sending new reliable data consumes byte and message credit once. Retrying it consumes congestion budget but no new credit. `MAX_CREDIT` carries monotonic cumulative limits and is itself retransmitted using the latest relevant snapshot. The receiver reserves actual capacity for 256 KiB of reliable bytes and 4,096 reliable message slots per peer.

```mermaid
sequenceDiagram
    participant A as Sender
    participant B as Receiver
    A--xB: PN 20 with RO SEQ 5 and UU effect lost
    A->>B: PN 21 with RO SEQ 6 and UU effect
    Note over B: Buffer RO 6 and deliver the effect
    B->>A: ACK [21,21]
    A->>B: PN 22 with RO SEQ 5 after loss detection
    Note over B: Deliver RO 5 then RO 6
    B->>A: ACK [21,22]
```

Receive history covers the last 4,096 PN positions. ACKs report retained ranges, schedule older pending blocks fairly, and use a five-millisecond intentional delay cap. Loss detection requires a later acknowledged packet and a packet or time threshold. PTO sends one congestion-accounted packet containing `PING`. It can carry reliable work when it fits with any required handshake proof. For a maximum-size message with proof, the probe carries `PING` and proof and the message stays eligible for recovery. PTO alone neither declares loss nor reduces the congestion window.

NewReno shares one send budget per direction across all channels. It counts entire ACK-eliciting protocol packets, including unreliable data. A late ACK can complete reliable data without releasing flight bytes twice. ACKs for the old flight do not increase the congestion window during recovery. Pacing limits bursts. Application delivery timers fail stalled reliable connections explicitly, including silent fixed-MTU black holes.

## Close and tests

Graceful close stops accepting new sends, flushes reliable work, and waits for a packet ACK of a `CLOSE` transmission. The peer keeps bounded drain state to re-ACK fresh-PN close retries. Simultaneous closes acknowledge both directions. Ready messages remain available to the application, and an unresolved ordered receive gap is reported on disconnection. The implementation has no migration, fragmentation, path MTU discovery or cryptographic handshake.

[`transport_test.cpp`](../tests/transport_test.cpp) drives protocol state with synthetic time and explicit loss/reordering. [`socket_test.cpp`](../tests/socket_test.cpp) verifies concurrent peer sessions through real IPv4 loopback sockets. See the [README](../README.md) for build and run instructions.
