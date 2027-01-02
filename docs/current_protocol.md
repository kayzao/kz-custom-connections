# Current UDP transport reference

This repository implements a C++20, message-oriented transport over IPv4 UDP. The current wire version is **6**. One endpoint owns one UDP socket and can service multiple peers. Each peer has four fixed delivery channels, independent send and receive state, and timers driven by the application. The wire exchange is plaintext and unauthenticated, so the intended environment is loopback or a controlled LAN.

- [Wire format](#wire-format)
- [Endpoint and handshake](#endpoint-and-handshake)
- [Sending and receiving](#sending-and-receiving)
- [ACKs, loss and probes](#acks-loss-and-probes)
- [Congestion control](#congestion-control)
- [Flow control](#flow-control)
- [Shutdown and failure](#shutdown-and-failure)
- [Using the library](#using-the-library)
- [Comparison with other UDP transports](#comparison-with-other-udp-transports)

## Wire format

```text
[ IPv4 header ][ UDP header (8 B) ][ One transport packet (up to 1,200 B) ]
                                     [ transport header ][ frames if allowed ]
```

The OS supplies the IPv4 and UDP headers. All multibyte fields in the UDP payload are unsigned and big-endian. Numbers in the diagrams are byte widths unless labeled as offsets. Fixed-width fields simplify bounds checks and decoding. The 1,200-byte UDP payload budget bounds parsing and reduces reliance on IP fragmentation. The library can split reliable messages across datagrams and pack slices from different messages together. It uses a fixed send limit and has no path MTU discovery.

### Packet prefix and kinds

```text
bit        7 6 | 5 4  | 3 2 1 0
meaning    PN  | kind | reserved
v6 value   1 0 | k k  | 0 0 0 0
```

| Kind bits | Prefix | Code | Header | Legal contents |
|---|---|---|---|---|
| `00` | `80` | `Kind::Connect` | Long | Parameters and a zero token length. No frames or trailing bytes. |
| `01` | `90` | `Kind::Accept` | Long | Parameters and exactly one ACK frame. The local sender emits a single ACK range, while the decoder allows a valid multirange ACK. |
| `10` | `A0` | `Kind::Short` | Short | One or more frames. FIN and CLOSE each travel alone or with ACKs. |
| `11` | `B0` | `Kind::Retry` | Reserved | Rejected by the decoder. |

Each sender starts its own 32-bit packet number (PN) space at zero for a connection. Every successfully submitted datagram uses a new PN, including ACK-only packets and retries. A PN identifies a transmission. A channel sequence number (SEQ) identifies a message, so a reliable retry keeps its channel and SEQ while changing PN. The peer closes or reports exhaustion before wrapping its counters.

### CONNECT, CONNECT_ACCEPT and SHORT

```text
CONNECT · 30 bytes
offset  0    1    2              6           10     14               28
        [80][06][dst CID = 0:4][src CID:4][PN:4][parameters:14][token len = 0:2]

CONNECT_ACCEPT · 42 bytes with the emitted one-range ACK
offset  0    1    2           6           10     14               28
        [90][06][dst CID:4][src CID:4][PN:4][parameters:14][ACK frame:14]

SHORT · 9-byte header plus frames
offset  0    1           5      9
        [A0][dst CID:4][PN:4][frame 1][frame 2] ... [last frame]
```

A CID is a connection ID. Each endpoint chooses a nonzero local CID, and its peer uses that value as the destination CID in replies. CONNECT uses zero as its destination because the client has yet to learn the server's CID. The long headers exchange source CIDs and parameters during setup. The short header can omit both because the destination CID locates established state. SHORT also omits the version byte because the long exchange already checked the version.

```text
Parameters · 14 bytes in both long headers
[ receive UDP limit:2 ][ initial reliable byte credit:4 ]
[ initial reliable message credit:4 ][ idle timeout in ms:4 ]
```

The advertised UDP limit must be at least 1,200 bytes, and the decoder accepts idle times from 1,000 through 300,000 ms. Default receive credit is 256 KiB and 4,096 messages. The default idle timeout is 30 seconds, and the peer uses the smaller timeout offered by the two endpoints. These are directional receive credits. Each side advertises its own capacity.

### Frame prefix and bodies

```text
bit        7 6     | 5 4 3 | 2 1 0
meaning    channel | type  | reserved (zero)

[ prefix:1 ][ body length:2 ][ body:body length ]
```

Body length excludes the three-byte frame header. Lengths let the decoder check frame boundaries, and a datagram's end marks the end of the frame list. Unknown frame types, reserved bits and invalid body lengths cause rejection. Control frames use channel bits zero and act on the connection. A zero channel field on an ACK, for example, places no restriction on which channels the acknowledged packet carried.

| Type bits | Frame and C++ type | Prefix in hex | Body length |
|---|---|---|---|
| `000` | DATA (`Data`) | `00`, `40`, `80`, `C0` for channels 0–3 | Payload, plus 4 bytes of SEQ on channels 0, 1 and 3 |
| `001` | ACK (`Ack`) | `08` | `3 + 8 × range_count` |
| `010` | MAX_CREDIT (`Credit`) | `10` | 16 |
| `011` | PING (`Ping`) | `18` | 0 |
| `100` | CLOSE (`Close`) | `20` | 2 |
| `101` | FIN (`Fin`) | `28` | 8 |
| `110` | FRAGMENT (`Fragment`) | `30` or `70` for reliable channels 0 and 1 | 12 plus slice bytes |
| `111` | Reserved | — | Rejected |

```text
DATA, channels 0, 1, 3
[ prefix:1 ][ length:2 ][ message SEQ:4 ][ nonempty payload:N ]

DATA, channel 2
[ 80 ][ length:2 ][ nonempty payload:N ]

ACK
[ 08 ][ length:2 ][ range count:1 ][ ACK delay in µs:2 ]
                 [ first PN:4 ][ last PN:4 ]   × range count

MAX_CREDIT
[ 10 ][ 00 10 ][ cumulative reliable byte limit:8 ][ cumulative message limit:8 ]

PING
[ 18 ][ 00 00 ]

CLOSE
[ 20 ][ 00 02 ][ reason:2 ]   zero = graceful close

FIN
[ 28 ][ 00 08 ][ reliable ordered final SEQ:4 ][ reliable unordered final SEQ:4 ]

FRAGMENT
[ 30 or 70 ][ body length:2 ][ message SEQ:4 ][ total bytes:4 ][ byte offset:4 ][ slice payload ]
```

An ACK contains 1–32 inclusive ranges. Each starts at or below its end. Ranges are encoded from highest to lowest and must be disjoint and nonadjacent. Adjacent ranges can be represented by one range. ACK delay describes how long the largest PN in that frame waited since arrival. The 16-bit field saturates at 65,535 µs, which the sender treats as unsuitable for an RTT sample.

The DATA limit reserves space for a 14-byte handshake ACK in a 1,200-byte SHORT. With the nine-byte short header, that leaves **1,170 bytes** of user payload on numbered channels and **1,174 bytes** on channel 2. The same ceiling applies after establishment to each DATA frame. Larger reliable messages use FRAGMENT. A smaller reliable message can also use FRAGMENT to use space left in the current packet.

Here is a complete 18-byte SHORT carrying reliable ordered SEQ 0 with the two ASCII bytes `hi`. The server CID is 200 (`C8`) and the sending PN is 2.

```text
A0 | 00 00 00 C8 | 00 00 00 02   SHORT, destination CID 200, PN 2
00 | 00 06 | 00 00 00 00 | 68 69 DATA channel 0, length 6, SEQ 0, "hi"
```

## Endpoint and handshake

### Code map

| Code | Role |
|---|---|
| [connection.hpp](../connection.hpp) | `Endpoint` exposes the API. `Ipv4Address` holds the IP and UDP port. A `PeerHandle` holds the saved remote address and local CID. `EndpointEvent` carries connect, message or disconnect events. |
| [connection.cpp](../connection.cpp) | `UdpSocket` owns the nonblocking socket. `Datagram` pairs a source tuple with a decoded packet when decoding succeeds. `Endpoint::Impl::Entry` stores the address and `Peer` under the local CID. |
| [packet.hpp](../packet.hpp) and [packet.cpp](../packet.cpp) | `Packet`, `Kind`, `Parameters`, `Frame`, `Ack` and `Range` describe and encode the exchange. The same ACK type handles handshake proofs and ordinary packet ACKs. |
| [peer.hpp](../peer.hpp), [peer.cpp](../peer.cpp), [peer_receive.cpp](../peer_receive.cpp) and [peer_send.cpp](../peer_send.cpp) | `Peer` owns protocol state independently of sockets. `Phase` tracks setup. `Proof` stores a PN and arrival time. `Outbound` holds a candidate packet and internal probe/proof flags. |
| [recovery.hpp](../recovery.hpp) and [recovery.cpp](../recovery.cpp) | `ReceiveHistory` remembers accepted PNs and generates ACK ranges. `Recovery` tracks `Transmission` records, RTT, pacing, congestion and loss. `MessageId` indexes reliable data by channel and SEQ. |
| [inbox.hpp](../inbox.hpp) and [inbox.cpp](../inbox.cpp) | `Inbox` reserves storage before credit is offered and holds ready `Delivery` entries for the application. |

### How a connection becomes usable

```mermaid
sequenceDiagram
    participant C as Client (local CID 100)
    participant S as Server (local CID 200)
    C->>S: CONNECT dst=0 src=100 PN=0
    Note over S: Reserve state and enter Accepting
    S->>C: CONNECT_ACCEPT dst=100 src=200 PN=0 ACK [0,0]
    Note over C: Validate ACK, enter Unconfirmed, report PeerConnected
    C->>S: SHORT dst=200 PN=1 ACK [0,0] with optional DATA
    Note over S: Validate proof and admission, enter Established, report PeerConnected
    S->>C: Valid SHORT with server traffic or establishment PING
    Note over C: Enter Established and stop attaching proof routinely
```

1. **Client opens.** `connect()` creates a `Connecting` peer and returns a handle immediately. `prepare_long()` builds CONNECT. `submitted()` remembers the PN in `handshake_sent_` only after the socket accepts the datagram. This keeps an unsent candidate from becoming valid handshake evidence.
2. **Server allocates pending state.** It checks the decoded CONNECT and looks up an existing attempt by source IP, source port and client CID. A new attempt gets its own server CID and reserved receive storage. A duplicate with the same parameters can trigger another ACCEPT. Changing parameters within the same attempt is ignored. The server's ACCEPT acknowledges a specific CONNECT PN.
3. **Client validates ACCEPT.** The endpoint requires the expected source tuple and the client's destination CID. The peer checks that the ACK tops out below its next PN and covers at least one PN in its sent CONNECT set. It saves the server CID and advertised parameters. The application can send after its `PeerConnected` event even though the client's protocol phase is still `Unconfirmed`.
4. **Server validates the reply.** While unconfirmed, the client attaches an ACK for an ACCEPT PN to each SHORT it sends. An `Accepting` server requires an ACK covering one of its sent ACCEPT PNs, then validates admission for any reliable DATA in the same packet before reporting `PeerConnected`. A DATA packet without proof cannot open the connection. Combining data and proof lets the client send its first message without waiting another round trip.
5. **Client learns the server established.** When otherwise idle, the server sends an establishment PING. A valid new server SHORT confirms the client. An ACK-only proof does not itself trigger a normal ACK. PING supplies an ACK-eliciting response without introducing an ACK loop.

A **handshake proof** is an ordinary ACK frame. The private `Proof` object saves the PN and arrival timestamp so the peer can construct a one-range ACK even if ordinary history rolls forward. There is no separate proof frame. CID and address checks plus ACK matching defend the state machine against common stale and mismatched packets. They supply no cryptographic identity or replay protection against a party that can forge matching traffic.

### Lost or repeated handshake packets

```text
Client                                         Server
  |-- CONNECT (client PN 0) -------------------->|
  |<-- ACCEPT (server PN 0, ACK client PN 0) -----|
  |-- SHORT proof (client PN 1) ----------X       |
  |<-- ACCEPT retry (server PN 1) ----------------|
  |-- SHORT (client PN 2, ACK server PN 1) ------>|
  |<-- established SHORT, e.g. PING --------------|
```

Retries keep the CIDs and parameters but use a new PN. Responses may acknowledge any matching submitted handshake PN from the attempt, which allows reordering and delayed replies. A matching repeated ACCEPT re-arms proof without producing a second client connect event. The retry interval starts at 1 second and doubles up to 4 seconds, duplicate-triggered ACCEPTs are rate limited, and the handshake deadline is 10 seconds. These bounds trade recovery time for limited traffic and pending state.

The endpoint routes subsequent packets by destination CID **and** the original source IP and port. A change to either address component prevents the packet from reaching the peer. Up to 64 peers, including pending and draining peers, share one endpoint. Active and quarantined CID entries together are capped at 4,096, and retired entries remain quarantined for 60 seconds. Quarantine reduces the chance that late packets or a duplicate CONNECT reopen recently discarded state.

## Sending and receiving

### Sending

```text
send_message(peer, channel, payload)
  -> channel FIFO (Queued)
  -> prepare() selects frames and stages PN, SEQ and credit
  -> encode() -> nonblocking sendto()
       | accepted: submitted() commits counters and recovery state
       | blocked: keep queues/counters intact and wait for writable socket
       | hard failure: report disconnection
```

`send_message()` copies the payload into the channel's FIFO. Each peer can hold up to 1 MiB plus 4 KiB of outbound payload and 8,256 messages. The two reliable channels share a 1 MiB and 8,192-message limit that includes full payload buffers retained for retransmission. This leaves 4 KiB and 64 slots for the two unreliable channels when reliable traffic reaches its limits. Unreliable traffic can use capacity beyond that reserve when available, up to 512 KiB and 8,192 messages.

Reliable admission also checks a 512 KiB limit on payload bytes waiting for their first submission or a scheduled retry. Successful socket submission removes those bytes from the pending total. A late ACK can remove a scheduled retry from that total before it is sent again. Loss may take the pending total above 512 KiB, in which case new reliable sends wait for capacity while recovery continues. The full message buffer still counts against retained memory until every fragment is acknowledged.

A full local queue yields `false`. Wire submission also depends on packet space, congestion, pacing, and any required receiver credit. Invalid channel, invalid size, unknown handle and invalid peer state are errors.

Peers rotate through send opportunities. After required control frames, a due ACK can claim one range before application traffic. The first fitting unreliable update has priority, followed by fitting reliable retries across both channels, fresh reliable data and additional updates in leftover space. Only PTO probes may then repeat outstanding data. Each class rotates its starting channel after successful submission. If an update leaves pending reliable work without a turn or an intact retry still waiting, the next packet gives a fitting reliable frame first choice.

Bulk is limited to the available congestion window minus a persistent update reserve (256 bytes by default). The bulk allowance includes the header, proof, preceding control and any piggybacked ACK bytes. In mixed packets only the encoded update frames can draw on the additional room for application data. The full datagram counts toward bytes in flight. Pacing and the packet ledger still apply. Configure with `-DUPDATE_RESERVE_BYTES=0` for the priority-only control, or choose a value up to 1,200 bytes. Even the minimum window can carry an intact retry after the flight drains.

A new reliable message must pass the remote byte and slot grants as well as the per-channel reliable sequence span. The packet also needs room under the datagram budget, pacing deadline, congestion window and sent-ledger cap. ACK-only and probe packets have separate rules described below.

`prepare()` is a snapshot of what could be sent now. A successful `sendto()` commits the PN, SEQ and new reliable credit. Reliable payload moves to `ReliableSend` and stays there until acknowledged or the peer fails. Unreliable payload leaves the send queue on submission. This separation avoids consuming IDs or credit when the shared nonblocking socket cannot send.

### Receiving

```text
recvmsg() -> reject truncation -> decode fields and frames
          -> route by CID and source tuple -> validate phase and ACKs
          -> check PN history -> admit all new reliable DATA
          -> record accepted PN, process ACKs and frames
          -> buffer by channel -> return one application event
```

A datagram need not be the next PN to be received. The socket can take input whenever it is readable, and the transport applies its checks per datagram. Wrong addresses, unknown CIDs, malformed lengths and unsupported packet kinds are discarded. An ordinary duplicate PN is discarded without redelivery or any change to ACK scheduling. Handshake and shutdown retries have separate handling. A PN outside the history window is dropped.

`Peer::admit()` checks the entire packet's new reliable messages for duplicate SEQs, the reliable sequence window and available advertised credit before committing delivery. This prevents an ACK from claiming responsibility for a reliable message the inbox cannot store. A valid packet may still lose an unreliable frame if its separate queue is full.

| Channel | Delivery rule | Reason to choose it |
|---|---|---|
| 0, reliable ordered | Buffer messages ahead of a gap and release consecutive SEQs in order. | Commands whose meaning depends on earlier commands. |
| 1, reliable unordered | Make a new SEQ ready immediately and track it in a deduplication bitmap. | Independent work that must arrive without waiting on an earlier message. |
| 2, unreliable unordered | No message SEQ. Queue messages in arrival order, evicting the oldest when full. | Independent, disposable events. PN history deduplicates repeated datagrams. |
| 3, unreliable sequenced | Ignore stale or duplicate sequences. Append newer updates in FIFO order. If full, evict the oldest queued update before admitting a newer sequence. | Replaceable updates where an older arrival would overwrite newer state. |

Each reliable channel uses a 4,096-position sequence window relative to its first missing SEQ. A sender checks its span against the oldest unacknowledged SEQ on that channel. The receiver can use bounded circular storage or a bitmap because it rejects SEQs beyond the supported span. Each unreliable channel has its own 128-entry FIFO. Delivery alternates between nonempty unreliable queues, with no cross-channel ordering guarantee.

### How the endpoint decides when to do work

Each call to `service_for()` services up to 64 receives per receive pass, runs per-peer timers, and attempts a bounded send batch. It returns one ready event, or waits using `poll()` for input, a blocked socket to become writable, or the earliest actionable timer or caller deadline. It can repeat that work within one call. Bounded batches let timers and other peers get turns during busy input. Per peer, a pending connect event comes before deliveries, and ready deliveries come before the disconnect event. The application must keep calling `service_for()` for all I/O, ACKs, timers and credit updates to progress.

## ACKs, loss and probes

An ordinary packet ACK signals transport acceptance. In particular, the receiver has taken responsibility for its reliable DATA. It may have buffered an ordered message behind a gap or dropped an unreliable frame. An ACK supplies no application processing confirmation.

`ReceiveHistory` retains the most recent 4,096 PN positions, including accepted ACK-only packets. In the ordinary case it schedules an ACK at the second pending ACK-eliciting packet or after 5 ms. Reordering, gaps, and eligible control packets can trigger earlier reporting. It maintains contiguous arrival intervals incrementally as packets arrive and expire. When space is limited, it selects older pending blocks first and serializes the ranges in descending order. ACKs can be piggybacked on data. Standalone ACKs bypass congestion accounting so feedback can make progress even when the congestion window is full, and are limited to 32 submissions per rolling 5 ms. ACK-only packets do not elicit an ACK themselves.

```mermaid
sequenceDiagram
    participant A as Sender
    participant B as Receiver
    A--xB: PN 20 with RO SEQ 5 and an unreliable event
    A->>B: PN 21 with RO SEQ 6
    Note over B: Accept and ACK PN 21, hold SEQ 6 behind the gap
    B->>A: ACK [21,21]
    Note over A: Time threshold declares PN 20 lost
    A->>B: PN 22 with RO SEQ 5
    Note over B: Deliver SEQ 5 then SEQ 6
    B->>A: ACK [21,22]
```

Loss detection requires evidence of a later acknowledged PN. A still-outstanding older packet is lost when either its distance from the largest ACKed PN is at least 3 or its age reaches `max(1 ms, 9/8 × max(latest_RTT, smoothed_RTT))`. The time rule can fire on a timer after the later ACK. This tolerates some reordering while allowing a gap to be recovered without waiting indefinitely. The sender reschedules relevant reliable messages and unconfirmed credit. A retransmission uses a fresh PN, and the lost unreliable event in the diagram is not resent. Retained lost entries can still match a late ACK and complete the reliable message, without releasing flight bytes twice. Retired transmission records are bounded by 4,096 entries and a 30-second lifetime. The persistent congestion check can cross recorded, unacknowledged ACK-only packet numbers. An acknowledged packet or an unknown gap breaks the loss span.

A **probe** is a SHORT built when the probe timeout (PTO) expires with ACK-eliciting traffic outstanding and no threshold-loss deadline. It always contains PING. PING makes the receiver promptly report retained receive ranges, so it can recover ACK feedback even when ordinary ACKs vanished. The probe attaches handshake proof if needed and can carry an outstanding credit update. It then uses the same priority packer as normal sends, first considering eligible data and then trying copies of still outstanding reliable data in the remaining space. A maximum-size message may fit with proof alone but fail to fit once the mandatory PING is included. That message remains eligible for later recovery. `Outbound::probe` is local metadata. PING also serves ordinary establishment, so a PING frame does not imply that its sender's PTO fired.

```text
base PTO = smoothed RTT + max(4 × RTT variation, 1 ms) + 5 ms
deadline = time of last ACK-eliciting send + base PTO × 2^probe_count
```

The exponent is capped at 10. Newly acknowledged tracked transmissions reset the backoff. A PTO probe can bypass ordinary pacing and available-window checks, but still needs ledger capacity and adds bytes in flight. PTO solicits feedback and does not by itself declare loss or cut the congestion window.

## Congestion control

Each peer has one **NewReno-style** controller for its outbound direction, shared by every channel. It charges the encoded protocol packet size of ACK-eliciting SHORTs against bytes in flight, including their headers, any piggybacked frames and unreliable DATA. Long handshake retries and standalone ACKs have separate scheduling. Counting unreliable traffic matters because it uses network capacity just like reliable traffic.

| Mechanism | Current implementation |
|---|---|
| Starting point | Initial congestion window is 10 × 1,200 = 12,000 bytes. RTT defaults to 333 ms and variation starts at half that. The client can seed pacing and recovery timers with the elapsed time from a submitted CONNECT to the first valid ACCEPT that acknowledges it. A saturated ACK delay leaves the fallback in place. |
| RTT update | The first suitable ACK of a tracked transmission replaces the handshake seed and initializes the minimum RTT. The sampler caps reported ACK delay compensation at 5 ms and preserves the minimum observed RTT. Later samples use 1/8 weight for smoothed RTT and 1/4 for variation. |
| Normal send gate | Packet fits in `max(cwnd − in_flight, 0)` and the 1,200-byte cap, pacing permits a send, and the ledger has fewer than 4,096 active entries. |
| Pacing | A submission schedules the next send roughly `smoothed_RTT × packet_bytes / cwnd` later, with a minimum clock tick. Idle time does not accrue a send burst. |
| Growth | Slow start increases the window by newly ACKed in-flight bytes. Congestion avoidance accumulates approximately `1,200 × acked_bytes / cwnd`, roughly one datagram of growth per window acknowledged. |
| Loss response | New loss beyond the existing recovery boundary halves the window down to a minimum of 2,400 bytes and sets the slow-start threshold. The boundary is the last tracked PN sent at the cut. ACKs for that prior flight release outstanding bytes but do not grow the window. |
| Persistent congestion | A consecutive retained run of lost PNs after RTT sampling, spanning at least three base PTO periods, collapses the window to 2,400 bytes. A gap in retained evidence breaks the qualifying run. |

Congestion control answers how much may be outstanding on the path. Receiver flow control answers how much fresh reliable work may be committed to the remote inbox. A packet normally needs to satisfy both.

## Flow control

The two reliable channels share one budget per receiving peer, and each direction has its own budget. One counter tracks reliable **payload bytes**, and the other tracks **messages**. The second bound protects message slots and metadata even when messages contain very few bytes.

```text
sender grant remaining = latest peer grant − cumulative fresh reliable data sent
receiver grant target  = initial reserved capacity + cumulative data taken by app
```

For example, with an initial grant of 100 bytes and 3 messages, sending one 60-byte message leaves 40 bytes and 2 messages available. After the receiver's application takes that message, the cumulative grant can rise to 160 bytes and 4 messages. The totals sent stay at 60 bytes and 1 message, so the sender again has room for 100 bytes and 3 messages. A retry of that message spends no new credit. Credit rises cumulatively so delayed control frames cannot accidentally withdraw a promise already used by data in flight.

| Peer field | Meaning |
|---|---|
| `peer_credit_`, `sent_total_` | Largest grants seen from the remote receiver, and what this sender has spent on first submissions. |
| `advertised_credit_`, `received_total_` | Grants this receiver already sent, and what it has admitted as unique reliable data. |
| `local_credit_`, `acknowledged_credit_` | Latest grant the receiver can offer, and the highest grant whose transmission the peer has ACKed. |

Taking a reliable `MessageReceived` out of the library returns inbox capacity. A network ACK alone does not return credit. The receiver schedules MAX_CREDIT for 5 ms after the application takes a reliable message, coalescing updates. The builder may include it earlier when it sees its own local outgoing queue is nonempty. Actual submission still requires packet space, socket availability and the applicable congestion and pacing checks. Loss recovery can reschedule the latest unconfirmed grant, and a probe can carry it when eligible. There is no explicit sender-blocked frame. The sender can briefly stall if the grant is used before the update arrives.

With 64 peers and default settings, the reliable payload reservations alone can reach 16 MiB, plus message metadata, other queues and transport state. Reservations are per peer, so another peer's messages cannot consume this peer's promised inbox capacity. There is no adaptive endpoint-wide credit pool. A receiver that observes a reliable DATA credit overrun fails the peer with `FlowControl`. Unreliable DATA is governed by the congestion budget and its separate, droppable inbox.

### Reliable fragmentation

The application sends one message and receives one event for it. Both reliable
channels support messages up to 256 KiB, with a lower cap if the peer advertises a
smaller initial reliable byte credit. The sender uses DATA for messages that
already fit. FRAGMENT carries a message sequence number, its total size, and the
byte offset of the slice. The frame length determines the slice size. A new
slice uses the available packet space, with a 256-byte minimum except at the
end of a message. Retransmissions preserve the original slice boundaries.
Unreliable messages use single-frame DATA.

```text
Datagram PN 42: [ SHORT ][ FRAGMENT (SEQ 7, total 1,171, offset 0, 1,000 B) ]
Datagram PN 43: [ SHORT ][ FRAGMENT (SEQ 7, offset 1,000, 171 B) ]
                        [ FRAGMENT (SEQ 8, offset 0, 900 B) ]
```

The first successful send charges full message byte and slot credit. The first
slice to arrive reserves the full inbox slot regardless of its offset. The
receiver merges covered byte ranges and copies only bytes it has not yet accepted.
The packet ledger identifies transmitted slices by offset. A late ACK can cancel
a retry, and the sender retains the message until all its bytes are acknowledged.
Ordered messages still wait for earlier sequence numbers. Unordered messages
become ready as soon as they are complete.
Taking the completed message returns the full credit. In a disconnect,
abandoned partial assemblies release their reservations and set
`incomplete_receive`.

## Shutdown and failure

`disconnect(peer)` stops new local application sends and discards unsent unreliable work. The peer flushes its **own** reliable queues and awaits their packet ACKs, then originates a zero-reason CLOSE. The receiver ACKs the CLOSE PN. The sender retries CLOSE with fresh PNs until an ACK covers one of them or a deadline expires. A draining peer retains enough state to re-ACK a repeated CLOSE. An incoming graceful CLOSE normally ends the whole connection. If the receiver still has reliable sends pending or is flushing, it can report `PeerClosedDuringFlush`. There is handling for simultaneous CLOSEs when both sides have already reached the close phase.

Use `finish_sending(peer)` for directional shutdown. It rejects new local
application sends, lets already queued unreliable messages be submitted, and
waits for every outstanding reliable message to be ACKed, including every
fragment. FIN declares the next unused reliable SEQ for each reliable channel.
The receiver verifies both ends against its receive state, ACKs FIN and emits
`PeerInputClosed` after ready deliveries. Late unreliable DATA may be dropped.
The opposite direction remains open for application sends. The peer completes
gracefully once its own FIN is ACKed and its ACK of the remote FIN has been
submitted. FIN retries use fresh PNs, and retained drain state can ACK a repeat
without emitting a second input-closed event.

```text
Client                                      Server
  |---------- requests ---------------------->|
  |<--------- ACKs ---------------------------|
  |---------- FIN --------------------------->| PeerInputClosed
  |<--------- ACK + echoes (separate packets)-|
  |---------- ACKs -------------------------->|
  |<--------- FIN ----------------------------|
  |---------- ACK --------------------------->|
```

The simple demo uses this exchange. The server calls `finish_sending()` after
its input closes. Reliable echoes are required, while unreliable echoes are
best effort. Keep driving the endpoint during drain if it must answer retries
after the local disconnect event.

| Limit or failure | Effect |
|---|---|
| Handshake, idle or close deadline | Reports that setup, liveness or close confirmation failed. The handshake and local close phases each have a 10-second deadline. |
| Send queue, reliable delivery or flush deadline | Approximately 30 seconds per applicable timer. An expired reliable obligation fails the peer. An expired unsent unreliable message can be discarded. |
| Malformed or unmatched datagram | Drop at decoding or routing. ACKs for unsent PNs and invalid CLOSE combinations are discarded during peer validation. |
| Reliable SEQ too far ahead or exceeded advertised credit | Fail with `Protocol` or `FlowControl`, respectively. |
| Socket send failure, oversized path or exhaustion | Report the applicable reason. A small path can return `EMSGSIZE` or manifest as loss until a timer expires. |

Ready received messages remain available before the final disconnect event. If the peer must discard received ordered messages behind an unresolved gap, the disconnect event sets `incomplete_receive`. The normal close path confirms transport acceptance and bounded cleanup. An application that needs confirmation of a business operation must define that response itself.

## Using the library

Build the project and run the simple server and client in separate terminals.

```sh
cmake -S . -B build
cmake --build build
./build/simple_server  # terminal 1
./build/simple_client  # terminal 2
```

1. A server constructs an `Endpoint` with a local `Ipv4Address` and `Endpoint::Mode::Server`. It repeatedly calls `service_for()` and uses the peer handle attached to each event.
2. A client constructs an endpoint in client mode, commonly binding port 0, then calls `connect(remote)`. It retains the handle and waits for `PeerConnected` before queuing messages.
3. Use `send_message(handle, channel, payload)` with a byte span. A successful call queues data locally. If it returns false, keep servicing the endpoint and decide whether to retry or discard that application work.
4. Handle `MessageReceived` using its peer, channel and owned payload vector. The event also carries the packet number for diagnostics. The application defines its own serialization and request IDs, and must split larger objects itself.
5. Coordinate any final application messages, call `disconnect()` on the side that should initiate closing, and continue servicing I/O until disconnection. Keep the endpoint alive to respond to close retries if the application requires that opportunity.

The [simple client](../examples/simple_client.cpp) and [simple server](../examples/simple_server.cpp) demonstrate all four modes and coordinated shutdown. The [configurable client](../examples/client.cpp) and [server](../examples/server.cpp) allow address selection. The [simulation tests](../tests/transport_test.cpp) exercise codec and peer behavior with synthetic time. The [socket test](../tests/socket_test.cpp) exercises concurrent peers through IPv4 loopback.

## Comparison with other UDP transports

| Transport | How an application uses it | Difference from this repository |
|---|---|---|
| ENet | Service a host for connection and receive events, then send packets on a peer/channel with delivery flags. | Similar event pump and message API. ENet has configurable channels, fragmentation and a reliable in-flight window. Here there are four fixed delivery modes and a separate byte-and-slot receive grant that increases as the app takes data. [ENet API and implementation](https://github.com/lsalzman/enet) |
| QUIC | Use a QUIC library's connection and stream APIs, typically with asynchronous I/O. | QUIC has multiplexed byte streams, per-stream and connection flow control, TLS protection and path migration. The similarities here are separate packet numbers, CID routing, range ACKs and a PTO-style recovery model. QUIC stream FIN closes a sending direction, while CONNECTION_CLOSE ends the connection. [RFC 9000](https://www.rfc-editor.org/rfc/rfc9000.html) |
| GameNetworkingSockets | Open or accept a connection, send reliable or unreliable messages, and poll for messages or state changes. | Both expose message choices. Valve's library also provides fragmentation and reassembly, prioritized/weighted lanes and packet encryption. Its local receive buffer limits have different semantics from the explicit cumulative grants here. [Valve overview](https://github.com/ValveSoftware/GameNetworkingSockets) |
| KCP | Supply packet input, drive update timers and provide an output callback for a conversation. | KCP is a reliability engine that the caller integrates with its own datagram transport. Its windows count segments. This project owns the UDP socket, peer handshake and event loop integration, and exposes both reliable and unreliable channels on one connection. [KCP integration and configuration](https://github.com/skywind3000/kcp/blob/master/README.en.md) |

These projects use distinct wire formats. A peer for this repository must implement the current v6 packet and frame rules, maintain the handshake and PN state, and obey the ACK and credit semantics. A C++ application using this library gets those behaviors from the `udp_transport` target and only needs to drive the public endpoint API.
