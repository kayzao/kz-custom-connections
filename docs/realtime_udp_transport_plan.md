# Real-Time UDP Transport Protocol
## Engineering design, implementation roadmap, and verification plan

**Status:** Proposed v0.1 design • **Target:** C++20 / Linux • **Scope:** From raw UDP sockets, no existing transport engine

This document is a working specification for building a userspace transport library for interactive applications. It describes proposed behavior, not a protocol that has already been implemented or benchmarked. Defaults, limits, and performance targets are starting points to validate experimentally. The wire format is a draft, not an interoperability standard.

## Contents

1. [Purpose and scope](#1-purpose-and-scope)
2. [Design requirements and feature rationale](#2-design-requirements-and-feature-rationale)
3. [Application semantics and API](#3-application-semantics-and-api)
4. [Architecture and code organization](#4-architecture-and-code-organization)
5. [Wire protocol](#5-wire-protocol)
6. [Connection lifecycle](#6-connection-lifecycle)
7. [Packet tracking, acknowledgments and recovery](#7-packet-tracking-acknowledgments-and-recovery)
8. [Message delivery, fragmentation and flow control](#8-message-delivery-fragmentation-and-flow-control)
9. [Congestion control and pacing](#9-congestion-control-and-pacing)
10. [Real-time scheduling and freshness](#10-real-time-scheduling-and-freshness)
11. [Runtime, observability and resource bounds](#11-runtime-observability-and-resource-bounds)
12. [Security and deployment constraints](#12-security-and-deployment-constraints)
13. [Implementation milestones](#13-implementation-milestones)
14. [Verification strategy](#14-verification-strategy)
15. [Network integration lab](#15-network-integration-lab)
16. [Performance evaluation](#16-performance-evaluation)
17. [Demonstration application](#17-demonstration-application)
18. [References and learning sequence](#18-references-and-learning-sequence)
19. [Open decisions and definition of done](#19-open-decisions-and-definition-of-done)

---

## 1. Purpose and scope

### 1.1 Problem statement

TCP delivers a single ordered, reliable byte stream. If one segment is missing, later bytes cannot be delivered to the application until the gap is repaired. UDP preserves datagram boundaries and avoids imposing this transport-level ordering, but leaves reliability, congestion control, connection management, and many other concerns to the application.

Interactive applications often carry heterogeneous data on the same connection. A state snapshot is valuable only while fresh; a transaction or session event must not be silently lost; unrelated messages should not delay each other. A single uniform transport policy is poorly suited to this mix.

### 1.2 Project goal

> Build a low-latency, message-oriented transport over UDP that maintains responsive and fresh real-time communication alongside reliable traffic, even under packet loss, reordering, and constrained bandwidth.

The primary engineering question is whether freshness-aware queue management, independent delivery channels, and latency-conscious scheduling can improve interactive performance without violating reliable delivery semantics or monopolizing the network.

**Primary metrics:** age of information (AoI) and p95/p99 delivery latency of time-sensitive messages. **Secondary metrics:** deadline satisfaction, reliable completion time, useful goodput, retransmission overhead, and resource consumption. **Constraints:** bounded buffers, congestion responsiveness, correct delivery semantics, and reasonable fairness to competing flows.

This is not a hard real-time protocol: no network implementation can guarantee a deadline across an unconstrained best-effort Internet. The goal is better observed performance and explicit handling of expired data, not deterministic end-to-end timing.

### 1.3 Reference workload

| Channel | Example | Delivery mode | Suggested workload |
|---|---|---|---|
| 0: control/events | Join, inventory event, session transition | Reliable ordered | 64–256 B, 5–20/s |
| 1: world state | Complete position snapshots | Unreliable sequenced | 128–512 B, 60/s |
| 2: independent events | Independent requests or notifications | Reliable unordered | 128–512 B, 5/s |
| 3: ephemeral effects | Noncritical independent effects | Unreliable unordered | 64–256 B, 10–30/s |
| 4: chat | Text chat | Reliable ordered | 32–512 B, sporadic |
| 5: bulk | Map or asset transfer | Reliable ordered | 64 KiB messages, continuous |
| 6: expirable data (extension) | Time-sensitive media-like blocks | Partial reliability | 256–2,048 B, 20–50/s |

The application must choose modes based on semantics. For example, a delta-compressed snapshot may depend on an earlier snapshot and cannot necessarily be replaced. Use self-contained snapshots in the initial demonstration. Voice/media codecs and prediction/interpolation are application concerns, not transport requirements.

### 1.4 Existing designs and differentiation

| Reference | What to borrow conceptually | What this project investigates |
|---|---|---|
| TCP [R1–R3] | Sliding windows, congestion response, RTT | Avoid global ordered-byte delivery |
| ENet [R13] | Lightweight reliable UDP, channels | Explicit freshness policies and measurable scheduler behavior |
| KCP [R14] | Clock-driven reliability core separated from I/O | Mixed delivery modes, not exclusively reliable streams |
| QUIC [R5–R7] | Separate packet and data identities, recovery, multiplexing | Message-centric semantics with a small from-scratch implementation |
| Valve GameNetworkingSockets [R15] | Game-oriented messages, lanes, weights | Compare supersession and deadline-aware policies under identical workloads |
| PR-SCTP/WebRTC [R8–R10] | Partial reliability, independent ordered/unordered messages, interleaving | Simpler educational implementation with explicit metrics |
| Copa/SCReAM [R18–R19] | Latency-oriented congestion-control ideas | Evaluate delay-sensitive control as a separate experiment |

Many proposed features already exist. The contribution is the original implementation and controlled evaluation of a particular combination of policies, not an assertion that the protocol is the first of its kind. Consult the references before implementing; do not use their transport engines as dependencies.

### 1.5 Scope boundaries

**MVP:** IPv4 client/server, full duplex, multiple logical connections, static negotiated channels, four basic delivery modes, selective packet ACKs, reliable retransmission, bounded fragmentation, credit-based flow control, Reno-style congestion control, pacing, deterministic simulator, Linux network tests.

**Core differentiator release:** message expiry and supersession, partial reliability (unordered first), weighted scheduling with an explicit urgency policy, latency-sensitive congestion-control experiment, telemetry and comparative benchmarks.

**Out of scope initially:** new cryptography, production deployment, NAT traversal, connection migration, multipath, multicast, compression, kernel bypass, FEC, 0-RTT, application prediction, mobile integration, guaranteed deadlines. Security is a deployment gate, not an optional production feature.

## 2. Design requirements and feature rationale

| ID | Feature | Why it matters | Phase |
|---|---|---|---|
| F01 | Message-oriented API | Preserves application boundaries and metadata | 1 |
| F02 | Connection IDs and handshake | Associates packets with logical peer state | 1 |
| F03 | Packet numbers and ACK ranges/bitmap | Detects loss and permits selective recovery | 2 |
| F04 | Message/fragment IDs | Retransmit data independently of packet identity | 2 |
| F05 | RTT and recovery timers | Adjusts to changing network delay | 2 |
| F06 | Reliable ordered delivery | Preserves required causal order | 2 |
| F07 | Shared congestion control and pacing | Controls network load and queue buildup | 3 |
| F08 | Independent channels and reliable unordered mode | Isolates unrelated ordered traffic | 4 |
| F09 | Unreliable sequenced and unordered modes | Avoids waiting for obsolete or independent data | 4 |
| F10 | Fragmentation and interleaving | Prevents large messages from monopolizing a connection | 4 |
| F11 | Credit-based flow control and buffer limits | Protects receiver and sender memory | 4 |
| F12 | Message expiry | Avoids transmission/recovery of no-longer-useful data | 5 |
| F13 | Supersession keys | Replaces queued obsolete state updates | 5 |
| F14 | Weighted, urgency-aware scheduling | Gives interactive traffic prompt service without indefinite starvation | 5 |
| F15 | Partial reliability and abandonment | Allows selective retransmission until a limit is reached | 5–6 |
| F16 | Latency-sensitive congestion control | Investigates lower queueing delay versus standard loss-based control | 6 |
| F17 | Observability and reproducible tests | Makes correctness and performance inspectable | 0 onward |
| F18 | Address validation, authentication, encryption | Required for use outside a controlled lab | Production gate |

### 2.1 Non-negotiable invariants

1. A delivered reliable message is byte-identical to the submitted message and delivered at most once within its connection lifetime; a reliable ordered channel never emits a later message before an earlier one, except explicitly permitted partial-reliability skips.
2. A missing message on channel A does not logically prevent delivery of an otherwise eligible message on channel B. Shared bandwidth and congestion may still delay both.
3. Reliability is conditional on a live connection and progressing network/application. On terminal failure, pending accepted reliable sends receive an explicit outcome; no exactly-once application processing or durable delivery is promised.
4. Every transmission of application data, including unreliable traffic and retransmissions, consumes the shared congestion budget. Expiration does not manufacture new congestion credit.
5. Memory, timer counts, queues, and parsing work are bounded. Invalid or duplicate inputs cannot trigger unbounded allocations or repeated delivery.
6. ACKs confirm accepted transport data, not execution of an application operation. The sender never releases a reliable fragment merely because a different packet was acknowledged.
7. Application messages are delivered only after complete reassembly. Loss of a fragment never results in partial application data.
8. A strict reliable message is not silently expired, superseded, or evicted to relieve overload.

## 3. Application semantics and API

### 3.1 Delivery modes

| Mode | Loss policy | Delivery rule | Duplicates |
|---|---|---|---|
| Reliable ordered (RO) | Retry until accepted or terminal failure | Per-channel ascending message IDs; buffer gaps | Suppress |
| Reliable unordered (RU) | Retry until accepted or terminal failure | Complete messages immediately, regardless of other IDs | Suppress |
| Unreliable sequenced (US) | No retry | Deliver only newer complete snapshots for the sequencing scope | Suppress |
| Unreliable unordered (UU) | No retry | Complete messages as they arrive | Suppress within bounded receive history |
| Partial unordered (PU), extension | Retry until sender deadline or attempt limit | Complete messages without waiting for gaps | Suppress |
| Partial ordered (PO), optional | Retry until limit; reliably signal abandoned ID | Ascending IDs with explicit skips | Suppress |

Use a fixed mode per channel/direction for v1. Do not switch modes midstream or mix strict and partial ordered messages in one ordering domain initially. Both directions can send independently. There is no global application ordering across channels. The unordered modes are not promises to deliver messages out of order, merely permission to do so.

For unreliable traffic, old IDs outside the configured receive window can be dropped. RU requires a stronger rule: retain knowledge of accepted IDs through a contiguous completion frontier plus a bounded sparse set; limit the span of outstanding IDs so an ancient retransmission cannot be misclassified or forgotten. Strict ordered messages similarly use a frontier. A connection restart establishes a new identity, not a continuation of old message IDs.

### 3.2 Proposed public API (illustrative C++)

```cpp
Endpoint endpoint(config);
auto conn = endpoint.connect(server_address, channel_config);

// Mode is negotiated on the channel, not chosen per packet.
SendResult result = conn.send(0, event_bytes, {});
conn.send(1, snapshot_bytes, SendOptions{
    .lifetime = 50ms,
    .supersession_key = player_id
});

// Application pumps or owns the event loop.
endpoint.poll();
for (auto& event : endpoint.drain_events()) {
    // Connected, MessageReceived, SendOutcome, Writable, Disconnected
}
conn.close(CloseMode::DrainReliable);
```

`send()` is nonblocking: it copies or takes ownership of a message into a bounded queue and returns Accepted(message_id), WouldBlock, InvalidOptions, TooLarge, or NotConnected. Define ownership explicitly (no dangling span). Message IDs for strict reliable channels are allocated only on successful admission, so rejected sends do not create permanent ordering gaps.

`SendOutcome` distinguishes TransportAccepted (all required fragments confirmed at receiver), Expired, Superseded, ConnectionFailed, and Unknown/Unconfirmed (unreliable sends). Optional application-level receipts are separate. Transport acceptance can precede application delivery in ordered channels; a reliable operation must not be assumed committed merely because it is acknowledged. An expiration outcome describes local abandonment, not proof that an in-flight copy never arrived.

### 3.3 Freshness semantics

- A lifetime begins at local successful enqueue time, measured with a monotonic clock. For strict reliability, reject lifetime and supersession options rather than silently weakening the guarantee.
- Sender expiry stops *future* scheduling/recovery. It cannot recall packets already in the network. Receiver-enforced absolute deadlines require clock synchronization or an explicitly defined approximation; defer them initially.
- For US without supersession keys, freshness is per channel. With keyed US, use a separate key sequence/high-water mark (or compare per-key received message IDs); a new update for player A cannot invalidate player B. Bound key count and define no key reuse until channel reset or safe epoch change.
- Initial supersession only removes unsent US snapshots with matching key. Extend to partly sent/partially reliable data only after defining reassembly cleanup and outcomes.
- Unreliable messages are best effort, not reliable sends with a zero-length timeout. Expiry and sender-side supersession are optional policies.

## 4. Architecture and code organization

### 4.1 Layered design

```text
Application (game / benchmark / demo)
       | send, events, configuration
Endpoint + Connection Manager
       | connection state, channel tables
Message Layer
       | queues, receive ordering, reassembly, flow credit
Scheduler + Packet Builder  <---- Recovery (eligible data/control)
       | candidate frames             ^
Congestion Controller + Pacer         | ACKs / timers
       | send allowance               |
Packet Codec + Packet History --------+
       | immutable datagrams / received bytes
I/O Adapter (POSIX UDP) OR Simulated Network
```

The scheduler chooses *what* to send; the congestion controller and pacer determine *whether and when* data may be sent. The packet codec does not decide application ordering. The receiver can process a later packet immediately even if an earlier packet is missing.

### 4.2 Modules and state ownership

| Component | State / responsibility |
|---|---|
| Endpoint | UDP socket, peer map, readiness, timers, application event queue |
| Connection | IDs, peer address, handshake state, tx/rx state per direction |
| Channel | Mode, send queue, receive frontier, dedup, credits |
| Message store | Payload ownership, fragments, reliability, expiry, outcomes |
| Sent packet history | Packet number, send time, size, frame references, recovery state |
| Ack tracker | Recently accepted packet IDs, ACK ranges, pending ACK deadline |
| Loss detector | RTT/min RTT, packet/time thresholds, probe timeout |
| Congestion controller | cwnd, ssthresh, in-flight accounting, recovery epoch |
| Pacer | Next send time/token budget, burst limit |
| Scheduler | Weights, deficits, urgency, control/recovery selection |
| Codec | Explicit endian serialization, checked parsing, frame validation |
| Clock and I/O interfaces | Inject real or virtual time and datagram delivery |
| Metrics | Counters, samples, structured trace events |

One thread owns all mutable connection state in v1. Timers use absolute monotonic deadlines. Cross-thread use is explicitly unsupported or marshalled through a later command queue. No socket calls or wall-clock sleeps in the protocol core.

### 4.3 Suggested repository layout

```text
realtime-transport/
  CMakeLists.txt
  include/rt_transport/      # public API
  src/core/                 # endpoint, connection, channel, message store
  src/wire/                 # codec, header, frame types
  src/recovery/             # ACK tracker, history, timers
  src/congestion/           # Reno, pacer, experimental controller
  src/scheduling/           # FIFO, DRR, urgency policies
  src/io/                   # socket adapter, epoll reactor
  src/metrics/
  simulator/                # virtual clock, link, event queue, seeded faults
  tests/unit/               # deterministic component tests
  tests/model/              # oracle and randomized state-machine tests
  tests/integration/        # actual socket/process tests
  tests/fuzz/               # packet parser and state machine fuzz targets
  benchmarks/               # traffic generator, adapters, analysis
  examples/                 # echo, file transfer, synthetic game workload
  scripts/netlab/           # namespace setup/teardown, impairments
  docs/                     # protocol specification, decisions, test reports
```

Use a project name distinct from RTP (Real-time Transport Protocol, RFC 3550); use a distinct repository name. Tooling: CMake + Ninja, GCC/Clang, CTest and GoogleTest or Catch2, ASan/UBSan, clang-tidy, libFuzzer, Python for plots and experiment orchestration. Linux is the primary platform; WSL2 can be used for development if kernel facilities are available, but use a native Linux VM for repeatable networking tests if needed.

## 5. Wire protocol

### 5.1 Datagram structure

Use a fixed base header followed by length-delimited frames. All integers are unsigned, big-endian; no native structs, padding, implicit casts or unaligned loads on the wire. A UDP datagram contains exactly one transport packet. IP/UDP checksums are not authentication. Choose a unique magic value for local debugging, not as a security boundary.

| Field | Bytes | Meaning |
|---|---:|---|
| Magic | 4 | Identify this experimental protocol |
| Version | 1 | Wire compatibility |
| Flags | 1 | Reserved bits zero; handshake/data distinction if needed |
| Payload length | 2 | Total frame bytes after header |
| Destination connection ID | 8 | Receiver-assigned session identifier; zero for initial HELLO |
| Packet number | 8 | Monotonic per direction, never reused within a session |
| **Base header** | **24** | Before frame headers and payload |

Each frame starts with `type:u8, length:u16`, where length excludes the 3-byte frame prefix. Packet type is inferred from frames unless explicitly required for handshake dispatch. A packet can combine ACK, control and data frames. For v1 reject unknown frame types and nonzero reserved flags; version changes require negotiation. A later extensible version can define skip-safe unknown types.

| Frame | Fields (illustrative) | Notes |
|---|---|---|
| HELLO | client CID, random nonce, version, configuration | Initial request |
| ACCEPT | server CID, echoed nonce, configuration | Idempotent response |
| CONFIRM | handshake nonce / token | Completes handshake |
| ACK | largest:u64, ack_delay_us:u32, bitmap:u64 | Bit 0 acknowledges largest−1; bit 63 largest−64 |
| DATA | channel:u16, message:u64, total:u32, offset:u32, bytes | Frame length determines fragment size |
| MAX_DATA | absolute cumulative credit:u64 | Connection flow credit |
| MAX_CHANNEL_DATA | channel:u16, credit:u64 | Channel flow credit |
| MAX_MESSAGE_ID | channel:u16, upper limit:u64 | Bounded outstanding ID span for reliable channels |
| PING | none | ACK-eliciting probe or keepalive |
| CLOSE / CLOSE_ACK | reason, optional bounded diagnostics | Idempotent teardown |
| ABANDON (extension) | channel, message ID, total size if reserved, reason | Reliable abandonment of partial data |
| STATE_KEY (extension) | keyed DATA variant with key ID | Receiver freshness scope; exact format to freeze in phase 5 |

A bitmap covers only the most recent 65 packet numbers. It is useful for early phases, but do not interpret unrepresented packets as definitively lost simply because they are absent. For high-rate or highly reordered traffic, add bounded ACK ranges (largest plus explicit nonoverlapping intervals) before performance release. Re-emit ACK information for relevant duplicates, and ensure old reliable fragments can be re-sent with fresh packet IDs. Keep the receive packet-number history wider than the ACK bitmap; record its bound in negotiated configuration. For interoperability, write golden byte vectors and specify exact frame fields and maximum lengths before each phase freezes its format.

### 5.2 Packetization and validation

Initial maximum UDP payload = 1,200 bytes (including protocol header). This avoids many common MTU issues but is not universal. Enforce a configurable smaller cap; later use DPLPMTUD [R11]. If using Linux PMTU behavior, handle EMSGSIZE and reduce/reprobe packet size; never assume sending an oversized datagram succeeded. Avoid IP fragmentation and treat truncated receives as invalid. The UDP layer adds 8 bytes; IPv4 adds at least 20 bytes; Ethernet adds further link overhead not included in the cap.

For a single DATA frame, the base header (24 B), frame prefix (3 B), and metadata (18 B) leave 1,155 B at the 1,200-byte cap before any other frames. Small-message aggregation amortizes overhead, but must not delay urgent data unnecessarily.

Decoder checks: minimum header, magic/version, exact declared size, frame count, per-frame lengths, known channel, message size, nonoverflowing offset + fragment length, fragment consistency, valid ACK bounds, valid state/frame combinations. Parse into bounded temporary descriptors, validate all admission/credit requirements, then commit; malformed trailing data must not partially change protocol state. Reject oversized datagrams without allocating based on attacker-controlled lengths. No reliance on null-terminated strings.

## 6. Connection lifecycle

### 6.1 Handshake and session state

```text
Client                                   Server
CLOSED                                   LISTEN
  | HELLO(client CID, nonce, config) ------>|
  |<------ ACCEPT(server CID, nonce, cfg)  | PENDING
  | CONFIRM(echoed token/nonce) ---------->|
  |<---------------- ACK(CONFIRM) --------| ESTABLISHED
ESTABLISHED
```

Maintain per-peer address and randomly generated local CID; HELLO carries a client CID and ACCEPT supplies the server CID. Bind established CIDs to expected source address/port in v1; no migration. Retransmit handshake control with fresh packet numbers and stable handshake identity, using bounded exponential backoff and a total deadline. Server repeats the same ACCEPT on duplicate HELLO; duplicate CONFIRM causes another ACK rather than a second connection. Client can process valid server data in the final handshake state if its configuration is already installed, but does not report Connected until CONFIRM is acknowledged. Timeout and cleanup half-open sessions; cap pending/active connections. Handshake is plaintext and unauthenticated in the lab MVP.

States: CLOSED, HELLO_SENT, ACCEPT_SENT (server), CONFIRM_SENT (client), ESTABLISHED, DRAINING, CLOSING, CLOSED/TOMBSTONE. Use an explicit transition table in code and test every invalid event. Channel config is a fixed list with mode and receive limits; reject mismatched or unsupported configs rather than silently changing behavior. Each direction owns its own packet history and congestion state.

### 6.2 Liveness and teardown

Idle timeout and keepalive are configurable; illustrative idle timeout 15 s, optional keepalive 5 s, handshake timeout 5 s. Keepalives are not required when active traffic already proves liveness. Distinguish graceful drain (reject new sends; wait until required fragments are transport-accepted or deadline expires) from abort (fail pending operations immediately). CLOSE is retried until CLOSE_ACK or timeout. Peer close terminates remaining sends with explicit outcomes; do not promise bidirectional graceful delivery without an explicit two-sided drain contract. Retain bounded tombstones briefly so late CLOSE retries can be acknowledged. Late packets from an old session never enter a newly established one.

## 7. Packet tracking, acknowledgments and recovery

### 7.1 Keep packet identity separate from data identity

Example: packet 100 contains reliable message 42 and unreliable state 183. It is lost. Send packet 105 containing the remaining required fragment of message 42 plus a fresh state update; do not resend state 183. Packet 100 and 105 have different send times and packet IDs but may reference the same message bytes.

Sent history stores `{packet_id, sent_at, wire_size, ack_eliciting, in_flight, state, frame_refs}`. Frame references identify a stable message and byte interval, not raw pointers that can dangle after expiry. Fragment store tracks confirmed ranges and pending retransmissions. A late ACK of packet 100 may still confirm data; avoid double credit, double congestion accounting, or duplicate completion callbacks. Retain bounded metadata for late ACKs and retire it safely; loss of retired metadata must not lose the remaining reliable data.

### 7.2 ACK semantics and timing

- ACK only well-formed packets whose reliable data/control frames have been accepted into bounded receiver state (or recognized as duplicates/explicitly abandoned). Reject entire packet on inconsistent admission; compliant peers should not exceed negotiated credit. Unreliable content may be dropped by policy even when its packet is ACKed.
- Piggyback ACKs; send standalone ACKs if no outbound data is ready. Suggested initial ACK policy: immediately on a new gap or second ACK-eliciting packet; otherwise within 5 ms. Measure overhead and tune.
- ACK-only packets are not ACK-eliciting and do not create ACK loops; rate-limit them. Do not count ACK-only packets as congestion-controlled application bytes in flight, but record wire overhead. Control frames that elicit ACKs participate in bounded transmission accounting.
- Ignore duplicate ACK information; reject or ignore ACKs for packet IDs never successfully sent. ACK processing updates RTT and congestion only once per newly acknowledged transmission.
- Loss of an ACK does not imply the data was lost. Repeated feedback and probe timers allow recovery. Receiver repeats acknowledgment on duplicate ACK-eliciting data; never ACK a malformed packet.

### 7.3 RTT estimator and loss detector

Use RFC 9002 [R6] as the reference for the production-quality design; use RFC 6298 [R2] for background. Initial RTT estimate (e.g. 100 ms for the lab) and ACK delay cap are explicit configuration, not universal defaults. Sample RTT from a newly ACKed eligible packet, subtract only a bounded peer ACK delay when consistent with minimum RTT, retain the raw minimum RTT. First sample initializes SRTT and RTTVAR; subsequent samples use alpha=1/8 and beta=1/4, updating RTTVAR against the old SRTT.

```text
RTTVAR = 0.75 * RTTVAR + 0.25 * abs(old_SRTT - sample)
SRTT   = 0.875 * old_SRTT + 0.125 * sample
PTO    = SRTT + max(4 * RTTVAR, timer_granularity) + max_ack_delay
```

Use a monotonic clock with a sensible timer floor. Loss detection: after a newer packet is ACKed, declare older outstanding packets lost when they cross a packet threshold (initially 3 packet numbers) or time threshold (initially 9/8 × max(latest RTT, SRTT), with a floor). Treat reordering as possible; count spurious loss. Never infer loss solely from receiving one out-of-order packet. When no suitable ACK arrives, PTO triggers a small, bounded ACK-eliciting probe, optionally including outstanding required data; use exponential backoff, not wholesale retransmission or automatic congestion collapse on every PTO. RFC 9002 provides detailed timer and recovery guidance; do not claim compliance with QUIC.

On declared loss, remove the packet's bytes from in-flight exactly once, notify congestion control, requeue only unconfirmed reliable/eligible partial fragments and still-required control frames. An ACK or loss for a packet referencing an abandoned message still updates congestion accounting. Retransmissions get new packet IDs. On a terminal timeout, fail connection and release outstanding resources.

## 8. Message delivery, fragmentation and flow control

### 8.1 Receiver processing

1. Parse and validate packet, verify connection and state.
2. Check packet replay/duplicate window; repeat ACK when appropriate.
3. Validate all reliable fragment IDs and cumulative credit reservations.
4. Insert fragments idempotently into bounded message reassembly; overlapping bytes must agree, conflicting overlaps are a protocol error.
5. When complete, apply delivery mode: RO drains contiguous IDs; RU delivers immediately; US accepts only newer completed snapshots for the scope; UU delivers independently.
6. Queue the complete message for application consumption and record dedup state. Mark packet accepted and schedule ACK.
7. Return receive credit only when reliable storage is actually released by application consumption or valid abandonment, not merely upon ACK or moving the message between internal queues.

Track delivered RU IDs as a completed frontier plus sparse set. Bound the sparse set using MAX_MESSAGE_ID and sender admission. US can release incomplete older snapshots after a newer complete snapshot is accepted, but not merely after a fragment of a newer message arrives unless the contract explicitly allows that loss. Unreliable reassembly has a short configured timeout; incomplete reliable reassembly is retained until completion or terminal failure. Never evict reliable acknowledged bytes silently.

### 8.2 Fragmentation and interleaving

Initial max message size: 64 KiB (configurable). MVP supports arbitrary frame offsets within total size; use bounded interval sets or fixed-size fragment chunks and define overlap rules consistently. For memory simplicity, reserve a reliable message's total declared size once on first admission and require the sender to reserve the same credit before first transmitting any fragment. Retransmissions reuse the original reservation. Allow fragments to arrive in any order, and interleave them between channels. Initial unreliable modes may be restricted to single-frame messages; fragmented unreliable delivery is optional and must have separate bounded reassembly budgets and expiry. An unreliable message with a lost fragment is never delivered partially.

### 8.3 Flow-control model

Use monotonically increasing absolute byte credits at both connection and channel level. Initial grant = configured receive capacity. Sender tracks cumulative unique bytes reserved (whole reliable message at first send, not each transmission). New reservations must satisfy both connection and channel grants. Receiver independently tracks reserved bytes/IDs; MAX_DATA and MAX_CHANNEL_DATA report initial grant plus bytes released. Ignore stale lower credit values; retransmit the newest credit on request, loss or periodic feedback. Reserve a small control budget so credit recovery does not depend on application data availability. Message-count/ID-window limits protect metadata even with tiny or empty payloads; disallow empty messages in v1 or charge a minimum reservation. Unreliable traffic uses separate capped buffers and drop policies, not reliable credits.

When application stops reading, reliable queues fill and sender eventually returns WouldBlock; other channels continue within their own and shared budgets. Use per-channel limits and optionally reserve receive capacity for control/interactive traffic so bulk cannot consume all connection credit. No peer can force unbounded memory by sending many unique IDs or fragmented messages.

## 9. Congestion control and pacing

### 9.1 Baseline: Reno-style controller

Congestion control is per sending direction of a connection, shared across every channel. Count all ACK-eliciting data/control packet bytes in flight, including unreliable data and retransmissions; use a consistent accounting definition (e.g., UDP payload bytes). Use RFC 9002 section 7 and TCP RFC 5681 as design references [R3, R6].

```text
allowance = max(0, cwnd - bytes_in_flight)
```

Illustrative starting cwnd = 10 maximum datagrams; min cwnd = 2 datagrams. In slow start, increase cwnd by newly ACKed eligible bytes; in congestion avoidance, increase approximately one datagram per RTT using byte-counting AIMD. On congestion loss, reduce cwnd approximately by half once per recovery epoch rather than once per lost packet. Implement persistent-congestion handling, recovery epoch guards, and bounded PTO probes following the chosen documented reference. ACK-only and handshake exceptions must be tightly bounded. Do not increase cwnd for duplicate ACKs or grow aggressively while application-limited. Use fake-clock tests for every accounting transition.

Use pacing to spread transmissions rather than dumping an entire congestion window at once. A first approximation is `pacing_rate = cwnd / SRTT`, with a bounded burst allowance and safe handling for zero/unknown RTT. Timer granularity and application-generated bursts matter for small real-time messages. Never let high-priority messages bypass network congestion restrictions except narrowly defined control/probe allowances.

### 9.2 Experimental controller

Keep an interface for pluggable `on_packet_sent`, `on_ack`, `on_loss`, `can_send`, and `next_send_time`. After the baseline works, study Copa, Vegas-style delay estimation, and SCReAM [R18–R19]. Estimate RTT inflation relative to minimum RTT as an imperfect queue signal, respond before sustained queue buildup, and measure whether the controller unfairly yields to loss-based TCP or monopolizes low-delay links. RTT can change for noncongestion reasons; minimum RTT should age/reset after path changes. Avoid claiming a new controller is safe for production based solely on simulation. Keep Reno and experimental scheduler variations independently switchable.

## 10. Real-time scheduling and freshness

### 10.1 Proposed scheduler

1. Process timeouts and discard eligible expired/superseded data from queues.
2. Schedule pending essential control/ACK frames with bounded control budget; do not allow them to starve data indefinitely.
3. Select among channels with eligible fragments and available flow credits. Baseline FIFO is an explicit comparison; default use deficit round robin (DRR) with weights, bytes as the accounting unit, bounded deficits, and quantum large enough for a fragment.
4. Within a channel, respect ordered-message semantics; prioritize outstanding necessary fragments over new bulk data without globally stalling other channels. Allow different messages to be interleaved where the receive semantics permit.
5. For expirable traffic, prefer higher urgency among eligible messages, but limit urgency overrides or reserve a share for reliable progress. Use earliest deadline / least slack as optional policies, not an unconditional guarantee.
6. Fill a datagram up to the current cap with eligible frames; do not wait for extra frames beyond a small configurable batching interval. Respect pacing and congestion allowance before handing it to UDP.

Example weights: control/events 4, state 4, independent events 2, chat 1, bulk 1. These represent relative service, not fixed bandwidth reservations; test starvation and tune. For deterministic results, tie-break by enqueue sequence then channel ID. Avoid strict priority as the only policy because a busy high-priority channel can permanently block background reliable data.

### 10.2 Expiration and supersession

Sender-side expiry removes queued expirable messages and disables future retransmissions. Local predicted arrival may be estimated with queue delay + serialization + SRTT/2, but RTT/2 is not measured one-way delay. Do not discard a strictly reliable message because a prediction says it will be late. Compare a conservative no-future-retry-after-expiry policy against estimated-slack scheduling.

Maintain a hash index from `(channel, supersession_key)` to newest unsent message. When an explicitly replaceable snapshot is admitted, remove the old pending one and notify the application. Do not silently remove a message if it contains an event or prerequisite delta. Supersession can reduce queue length without changing congestion limits. Receiver independently suppresses older completed keyed snapshots.

### 10.3 Partial reliability extension

Implement PU before PO. A partial message has an optional deadline or retransmission-count limit; once exceeded, abandon future transmission. If any reliable credit was reserved, reliably transmit ABANDON to resolve receiver state, including a validated total length/ID for accounting even if all DATA was lost. Reserve and release credit exactly once; ABANDON is itself retransmitted until confirmed or failure. If a message already completed, abandonment is idempotent and cannot retract delivery. PO additionally marks an ID as skipped and drains the ordered frontier only when earlier IDs are resolved. Use an explicit per-ID skip initially rather than cumulative skip that might accidentally discard still-needed messages. Test ABANDON before DATA, after DATA, duplicate ABANDON, lost ABANDON, and partial recovery. PR-SCTP [R8] is an essential design reference.

## 11. Runtime, observability and resource bounds

Use nonblocking UDP sockets (`socket`, `bind`, `sendto`, `recvmsg`), `epoll` and optionally `timerfd`. Drain readable datagrams up to a bounded work quantum, process due timers, then send paced packets. With edge-triggered readiness, drain to EAGAIN or explicitly reschedule unfinished work; level-triggered epoll is simpler initially. `sendto` success means datagram accepted by kernel, not delivered. UDP sends are atomic at the datagram interface; do not implement TCP-style partial-byte loops. On EAGAIN/ENOBUFS, retain/rebuild pending work without claiming a packet was transmitted. Handle EINTR and EMSGSIZE. Record send time and congestion accounting only after successful submission; never reuse a packet number that may have been transmitted. `recvmsg` can expose MSG_TRUNC; discard truncated datagrams. Use `steady_clock` for all local timers.

| Resource | Starting lab limit (tunable) |
|---|---|
| Connections | 128 established; 64 pending |
| Channels | 16 per connection |
| Reliable receive capacity | 512 KiB connection, per-channel caps totaling/limited by connection budget |
| Sender reliable queue | 1 MiB per connection; cap messages separately |
| Unreliable queue | 128 KiB per connection, expiry/replaceable drop policy |
| Outstanding reliable IDs | 1,024/channel, negotiated bound |
| Maximum keys | 1,024/channel, explicit reset policy |
| Sent packet metadata | bounded by configured history and in-flight state; no unsafe eviction |
| Frame count | 64/packet |
| Reassembly | bounded bytes and message count, separate unreliable TTL |

All budgets must be configurable and accounted globally as well as per connection. A history limit must never evict required retransmission state; apply backpressure or terminate explicitly on an unrecoverable resource condition. Use bounded event queues so application consumption controls flow credit.

### 11.1 Instrumentation

Counters: packets/bytes sent, received, lost, duplicates, malformed, retransmitted bytes, app delivered unique bytes, expired/superseded/abandoned messages, would-block events, probe count, dropped unreliable frames. Gauges: SRTT/min RTT/RTTVAR, cwnd, bytes in flight, pacing rate, available credits, per-channel queue bytes and oldest age, reassembly count. Record packet and message events as structured JSONL/CSV with monotonic timestamps, run ID, connection/channel/message IDs and reasons; disable verbose trace in performance measurements or quantify its overhead. Export summary histograms and raw samples for reproducibility. Use Wireshark/tcpdump for wire inspection; optionally write a dissector after the format stabilizes.

## 12. Security and deployment constraints

The initial implementation is an educational protocol for loopback, private namespaces, and trusted isolated test machines. A connection ID and nonce are not authentication. Plaintext peers can forge ACKs, inject messages, or cause denial of service. Do not expose the prototype on the public Internet or use it for sensitive/critical traffic.

Before any public deployment, require an audited authenticated-encryption and key-establishment design using existing cryptographic libraries/standards (not homemade crypto), replay protection, address validation, anti-amplification limits, authenticated connection teardown, resource limits and rate limiting, version negotiation protections, fuzzing, and independent security review. Use RFC 9000/9001 and RFC 8085 as design guidance. Bound malformed input processing even in the lab. Define a protocol version for security changes; do not claim interoperability with QUIC or DTLS without implementing their specifications.

## 13. Implementation milestones

Treat each phase as a release with a runnable demonstration and passing tests. Do not wait until the full protocol exists to test it. Implement simple algorithms first, then replace them behind stable interfaces.

| Phase | Deliverables | Exit criteria |
|---|---|---|
| 0 — Tooling | CMake, CI, virtual clock, fake link, test fixtures, trace format | Two test endpoints exchange simulated datagrams; same seed reproduces same trace; sanitizers run |
| 1 — UDP and sessions | POSIX echo, codec, CIDs, handshake/close, multi-peer dispatch | Golden codec vectors pass; dropped/duplicated handshake messages recover or time out; 16 clients exchange data independently |
| 2 — Reliable channel | One RO channel, message IDs, ACK bitmap, packet history, stop-and-wait then selective repeat, RTT/PTO | Deliver 10,000 small messages exactly once and in order under deterministic loss/reorder/duplication; no hangs after final packet loss |
| 3 — Responsible sending | Reno-style cwnd, pacing, loss recovery, bounded send/receive windows | Congestion accounting invariants hold; bottleneck rate reduction triggers bounded response; no uncontrolled flood during outage |
| 4 — Mixed-mode MVP | Four delivery modes, negotiated channels, fragmentation, DRR baseline, full flow credit and backpressure | Mixed traffic meets mode-specific oracles; large reliable message does not logically block state channel; buffers stay bounded with stalled consumer |
| 5 — Freshness | Sender expiration, keyed supersession, scheduling policies, partial unordered with ABANDON | No future data transmissions for expired messages; keys isolated; partial abandonment releases credits exactly once; compare against same-engine FIFO |
| 6 — Experiments | Optional PO, ACK ranges, alternative latency-oriented controller, optimized packetization | Benchmark matrix reproducible; report trade-offs and cases where proposed changes lose; do not ship controller beyond lab without stronger validation |
| 7 — Demo and release | Example application, docs, versioned wire spec, reproducible scripts | Clean checkout builds; CI passes; benchmark artifacts available; security limitations prominently documented |

### 13.1 Suggested order of work within phases

- Phase 1: write a standalone UDP echo client/server; inspect with tcpdump; implement explicit serialization; add connection table and timeout-driven handshake.
- Phase 2: begin with stop-and-wait, then allow multiple outstanding fragments; separate message and packet IDs before adding selective recovery. Use virtual time from the start.
- Phase 3: introduce congestion accounting before increasing offered load or running shared-network experiments. Temporary phase-2 flow windows must still be bounded; use only isolated links before congestion control is complete.
- Phase 4: implement RU, UU, then US and per-channel ordering; next fragmentation and credit accounting; add weighted fragment scheduling. Test single-fragment messages before large ones.
- Phase 5: implement unsent supersession and sender expiry for US/UU first; add partial reliability with credit-safe abandonment only when reliable reassembly is correct.
- Phase 6: profile, measure, then change one scheduling/control policy at a time. Do not optimize serialization or introduce multithreading without evidence.

For each feature, write a short architecture decision record (ADR): problem, alternatives, selected semantics, rationale, failure behavior, test IDs, and trade-offs. Update the wire specification and golden vectors whenever incompatible fields change.

---

## 14. Verification strategy

Correctness tests must precede claims about performance. A loss-free localhost echo does not establish reliable transport correctness. Use several complementary layers.

### 14.1 Unit tests

| ID | Component | Cases and expected result |
|---|---|---|
| U01 | Packet codec | Known byte vectors, endian checks, maximum sizes, zero/truncated/oversized lengths, unknown types, reserved flags; decode/encode round trip |
| U02 | ACK bitmap/ranges | First ACK, gaps, duplicate ACK, shifts by 1/64/65+, old packets, empty history, forged future ID; no invalid shifts or double credit |
| U03 | Sent history | ACK packet with multiple fragments, late ACK after loss, retransmitted fragment in multiple packets, history pressure; idempotent completion |
| U04 | RTT/PTO | Initialization, known samples, jitter, ACK delay cap, timer floor, backoff, reset after progress; exact fake-clock expectations |
| U05 | Loss detector | Threshold boundary, reordered-but-not-lost packet, tail loss, delayed ACK, spurious loss; no mass retransmission solely on PTO |
| U06 | Congestion | Slow start, additive increase, once-per-epoch decrease, persistent congestion, late ACK, app-limited flow; no negative in-flight or overflow |
| U07 | Pacer | Burst limit, empty queue, timer jitter, rate change, no busy loop; data transmission follows allowance |
| U08 | Message modes | RO gap buffer; RU early delivery; US stale rejection; UU arrival order; duplicates and boundaries |
| U09 | Reassembly | Out-of-order fragments, overlap, conflicting length, duplicate fragment, holes, large payload, invalid offset; no partial delivery |
| U10 | Flow credit | Exact reservation, repeat fragment, consumption, stale credit, lost update, full queue, max ID; no double allocation or release |
| U11 | Scheduler | DRR weights, variable sizes, empty channels, blocked channel, control budget, deadline tie-break, sustained urgent load; reliable channel progress under feasible load |
| U12 | Expiry/supersession | At deadline boundary, multiple keys, rejected reliable options, new key update after old in flight; correct outcomes |
| U13 | Lifecycle | All permitted/invalid transitions, repeated handshake, late CLOSE, reset, timeouts and reconnection |
| U14 | Partial reliability | DATA/ABANDON permutations, loss of ABANDON, repeated skip, credit accounting, completed message cannot be recalled |

For deterministic test fixtures, assert exact event order and counter changes. Test counter limits near uint64 maximum by injecting state; either terminate before exhaustion or explicitly reject overflow. Add golden byte vectors independent of the implementation encoder so two matching bugs cannot hide behind a round-trip test.

### 14.2 Deterministic network simulator

Implement the simulator as a first-class test harness, not a visualization. It uses the exact same protocol core as production I/O.

```text
VirtualClock -> priority queue of timestamped events
    Endpoint A -> Link A→B -> Endpoint B
    Endpoint A <- Link B→A <- Endpoint B
```

Each directional link independently models propagation delay, serialization delay, bottleneck bandwidth, finite FIFO queue, random/burst loss, duplication and reordering. For a packet of L bytes at R bits/s, its serialization duration is 8L/R; update the link's next available time to model queueing. Schedule delivery after serialization + propagation + optional jitter. Define queue capacity in bytes and drop policy. Decide whether loss is a queue drop, post-transmission random loss, or scripted fault; report the distinction. Use a stable event ordering `(timestamp, event_index)` and seeded RNG; store seeds and scenario parameters. Advance to the next timer, application enqueue, or network event; no real sleeps. Limit events and simulated time per test to detect deadlock/livelock.

I/O interface example: `submit(datagram, peer, now) -> Accepted/Retry/Error`; `on_datagram(bytes, peer, now)`; `on_timer(now)`; `next_deadline()`. Keep the virtual clock external. Include injection of socket-like EAGAIN, MTU errors and event-loop stalls. Record first failure as a replayable trace containing seed, message inputs, fault schedule, and state snapshots.

### 14.3 End-to-end semantic oracles

Generate unique application messages with deterministic payload bytes. Keep an independent expected-message ledger; verify receiver output and sender outcomes without trusting protocol counters.

- RO: output IDs strictly contiguous in submitted order, matching payloads, no duplicates. Under a finite recoverable fault schedule and draining consumer, all accepted messages arrive.
- RU: output set equals accepted message set after drain; order may differ. A later message can be observed before an intentionally withheld earlier one.
- US: output IDs increase within their defined sequencing/key scope; stale snapshots never overwrite a newer delivered snapshot. No completeness guarantee.
- UU: output is a subset of sent messages with exact payloads; no duplicates within retained history and no ordering requirement.
- Partial: delivered messages are a valid subset; after abandonment or terminal failure, no remaining credit/reassembly leak. Late in-flight copies can have arrived before abandonment; oracle must respect this race.
- Connection failure: no fabricated success, all accepted pending reliable sends eventually receive an explicit terminal outcome, all resources eventually released.

Property-based/randomized tests should vary event sequences, payload sizes, loss schedules and channel configurations. Run 100 fixed seeds in CI and larger campaigns locally; treat these as suggested test counts. Reliable liveness assertions require eventual network delivery opportunities and application consumption; under permanent outage, expect bounded failure, not successful delivery.

### 14.4 Scripted regression scenarios

| ID | Fault / workload | Required assertion |
|---|---|---|
| S01 | Drop first HELLO, ACCEPT, CONFIRM or final ACK individually | At most one logical connection; eventually establishes or bounded timeout |
| S02 | Send 1–5 on RO, drop first transmission of 2 | 3–5 wait; final output 1–5 exactly once |
| S03 | Same sequence on RU | 3–5 may deliver before 2; final set complete |
| S04 | US arrives 1,3,5,4; 2 lost | Output 1,3,5; no retransmit of 2 or 4 |
| S05 | UU arrives 1,3,5,4; 2 lost | Output 1,3,5,4, each at most once |
| S06 | RO loss plus independent US state | US updates deliver before RO gap is recovered |
| S07 | Lose packet containing RO, RU and US frames | Recover only required reliable fragments; US not retried |
| S08 | Drop all ACKs for first few packets | Retry/probe recovers; receiver does not duplicate reliable delivery |
| S09 | Drop final data packet or final ACK | PTO makes progress even without newer packets |
| S10 | Deliver old packet after retransmission ACK | No duplicate delivery, no double in-flight reduction |
| S11 | Burst losses, duplication and reordering beyond ACK bitmap span | Reliable data eventually recovers; bounded history; spurious loss recorded |
| S12 | Lose one fragment of 64 KiB RO message; send small US messages | No partial delivery; urgent channel continues; recover missing bytes |
| S13 | Stop receiver application reads | Credit exhausts; bounded memory; sender WouldBlock; progress after reads resume |
| S14 | Offered load > link capacity for 30 s | Bounded send/reassembly queues; strict reliable sends not silently dropped |
| S15 | Queue 5 keyed snapshots while blocked; reopen send capacity | Only newest unsent snapshot for each key transmitted; separate keys unaffected |
| S16 | Expire a partial message while its fragments are in flight | No future retransmission after expiry; reliable ABANDON resolves credit and receive state |
| S17 | Lose ABANDON then deliver it twice; deliver old DATA afterward | One release/skip; no invalid frontier advance or duplicate outcome |
| S18 | Cross traffic / bandwidth suddenly decreases | Controller responds, no send beyond documented window/probe exception; queues bounded |
| S19 | Simulate 100% loss for longer than timeout | Finite termination, pending reliable failure outcomes, resource reclamation |
| S20 | Old connection packets delivered after reconnect | Never associated with new session |
| S21 | Bidirectional traffic and independent clock offsets | No reliance on shared wall clock for recovery/expiry; no ACK loop |
| S22 | Packet malformed after an otherwise valid frame | No partial mutation, ACK or unexpected allocation |
| S23 | 16–128 concurrent clients with one stalled consumer | Resource bounds and per-connection progress; no cross-peer delivery |
| S24 | Socket EAGAIN, EINTR, EMSGSIZE, receive truncation | Correct retry/error behavior and accounting; no partial datagram semantics |

### 14.5 Fuzzing and tooling

Use libFuzzer on a standalone decoder and a bounded state-machine harness with structured valid seed packets. Include malformed lengths, overlapping fragments, invalid ACKs, state transitions, duplicate control frames, and extreme values. Run ASan/UBSan on unit, simulator and integration suites; optionally use TSan when introducing concurrency. Use assertions for invariants in debug builds and explicit validation in release builds. A CI job should build with GCC and Clang, execute unit/model tests, run loopback integration tests, and perform a short fuzz smoke test. Keep privileged namespace experiments separate or run in a dedicated VM; never require root for basic tests.

Example future commands (define these targets in CMake; they do not exist yet):

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
cmake -S . -B build-san -G Ninja -DCMAKE_CXX_COMPILER=clang++ \
  -DCMAKE_BUILD_TYPE=Debug -DENABLE_SANITIZERS=ON
cmake --build build-san
ctest --test-dir build-san --output-on-failure
```

## 15. Network integration lab

### 15.1 Test tiers

1. **Loopback:** start server/client as separate processes; validate socket code, handshake, full duplex, loss-free large-message transfer and graceful close. Use ephemeral ports and process deadlines.
2. **Two namespaces:** isolated veth pair with `tc netem` egress on either endpoint; verify delay/loss/reordering and actual datagram boundaries. Suitable for most feature integration tests.
3. **Three namespaces:** sender–router–receiver, two veth pairs, explicit bottleneck queue/rate at router egress, separate propagation delay. Use for competition with TCP, queueing and fairness experiments; ensure competing flows traverse the exact same shaped egress queue.
4. **Optional two physical machines:** private wired/Wi-Fi lab with controlled traffic; document hardware and synchronize clocks if measuring one-way delay. Do not use public hosts for impairment or stress testing.

### 15.2 Minimal isolated two-namespace setup

Requires Linux, iproute2, netem kernel support and privileges. Use a dedicated VM if unavailable. The following is a proposed lab recipe, not a script executed as part of this document. It creates isolated interfaces rather than modifying your host's primary network interface. Namespace names must not already exist.

```sh
sudo ip netns add rt-client
sudo ip netns add rt-server
sudo ip link add rtc0 type veth peer name rts0
sudo ip link set rtc0 netns rt-client
sudo ip link set rts0 netns rt-server
sudo ip -n rt-client addr add 10.200.1.1/24 dev rtc0
sudo ip -n rt-server addr add 10.200.1.2/24 dev rts0
sudo ip -n rt-client link set lo up
sudo ip -n rt-server link set lo up
sudo ip -n rt-client link set rtc0 up
sudo ip -n rt-server link set rts0 up
sudo ip netns exec rt-client ping -c 3 10.200.1.2

# 25 ms one-way delay in each direction (~50 ms added base RTT),
# independent 2% packet loss and 5 ms jitter on each egress.
sudo ip netns exec rt-client tc qdisc replace dev rtc0 root netem \
  delay 25ms 5ms loss 2% limit 256
sudo ip netns exec rt-server tc qdisc replace dev rts0 root netem \
  delay 25ms 5ms loss 2% limit 256

# Inspect actual counters and configured impairment.
sudo ip netns exec rt-client tc -s qdisc show dev rtc0
sudo ip netns exec rt-server tc -s qdisc show dev rts0
```

Run your future binaries from separate terminals using absolute paths, or a harness that captures exit status, logs, and readiness. Example intended interface:

```sh
sudo ip netns exec rt-server /absolute/path/build/rt_server --bind 10.200.1.2:9000
sudo ip netns exec rt-client /absolute/path/build/rt_bench --peer 10.200.1.2:9000 --scenario mixed
```

Additional impairment examples (replace existing settings, rather than stacking them unintentionally):

```sh
# Reordering requires a delay model.
sudo ip netns exec rt-client tc qdisc replace dev rtc0 root netem \
  delay 25ms 5ms reorder 10% 25% duplicate 1% limit 256
# Simple rate-limited link (not a substitute for a calibrated router bottleneck).
sudo ip netns exec rt-client tc qdisc replace dev rtc0 root netem \
  delay 25ms rate 5mbit limit 256
# Capture traffic in the isolated namespace; stop capture before cleanup.
sudo ip netns exec rt-server tcpdump -i rts0 -w /tmp/rt-lab.pcap udp port 9000
```

Cleanup after stopping processes: `sudo ip netns del rt-client` and `sudo ip netns del rt-server`. Verify the veth pair and namespaces disappeared. Implement trap-based cleanup in the eventual script, record `tc -s` output, and only delete namespaces created by that run. See `tc-netem(8)` [R20] and `ip-netns(8)` [R21]. Netem timing is subject to kernel scheduling; observed impairments may differ from configured values. Record supported seed options and kernel version; exact determinism belongs to the virtual simulator.

### 15.3 Calibrated bottleneck experiments

Use a router namespace for shared capacity testing. Put a rate shaper (e.g., HTB or TBF, documented with burst and queue settings) and appropriate finite queue on the bottleneck egress. Apply propagation delay on separate interfaces where practical so the queue being measured is distinct from delay emulation. Verify forward and reverse routes; run both custom traffic and iperf3 TCP across the same bottleneck. Measure baseline throughput, queue drops and RTT with the intended configuration; vary queue capacity explicitly (e.g., 0.5, 1 and 4 bandwidth-delay products). Check NIC offloads (GSO/GRO/TSO) and capture settings; they can distort packet-level impairment/measurements. Use equal settings for all candidates and document any changes. Never apply the rate/loss commands to the host's regular interface.

## 16. Performance evaluation

### 16.1 Hypotheses and comparisons

| Hypothesis | Controlled experiment | Main evidence |
|---|---|---|
| H1: Independent channels reduce application HOL delay | Same-engine single RO channel vs mixed modes and independent RO channels, with one scripted loss | Time-sensitive delivery latency, delivery gap, reliable completion |
| H2: Supersession/expiry improve state freshness under overload | Same transport, identical workload and congestion controller; feature off vs on | Time-weighted AoI, stale sends, deadline miss rate, unique state delivery |
| H3: Weighted scheduling isolates urgent traffic from bulk | FIFO vs DRR vs urgency-aware DRR, same offered load and loss recovery | Urgent p99 latency and bulk completion, starvation checks |
| H4: Latency-aware congestion control reduces standing queues | Same scheduler, Reno vs experimental controller, calibrated bottleneck with and without competing TCP | RTT inflation, goodput, queue drops, fairness |

Use these as hypotheses, not guaranteed outcomes. If a feature does not improve its intended metric, document the conditions and why; negative results are useful.

### 16.2 Baselines and fairness of comparison

Implement adapters behind the same benchmark application interface. Use TCP single stream with explicit message length framing, TCP separate connections (e.g. reliable control and state), raw UDP with equivalent payload generation plus rate-limited sender, ENet, and optionally Valve GameNetworkingSockets. QUIC reliable streams plus unreliable datagrams is a useful later reference. Configure each library's delivery modes as closely as possible; note that ENet/Valve may not match every RU or expiry semantic, and TCP cannot provide true unreliable delivery. Compare overlapping subsets rather than claim semantic equivalence. TCP_NODELAY should be enabled for an interactive TCP baseline; report any batching options, encryption, retransmission and rate-control differences. Never treat unconstrained UDP flooding as a fair transport baseline; either use the same offered load under capacity or apply a documented rate cap. Separate functional and performance comparisons when guarantees differ.

### 16.3 Workloads

| Name | Input | Purpose |
|---|---|---|
| W1 Small interactive | Bidirectional 128 B messages, 60 Hz per peer | Baseline latency and jitter |
| W2 Mixed game | §1.3 channels 0–4, periodic and seeded burst events | Realistic independent semantics |
| W3 Mixed + bulk | W2 plus a 16 MiB reliable transfer in 64 KiB messages | HOL/scheduling and fairness within connection |
| W4 Overload | Replaceable state generation ramps from 50% to 200% of available payload capacity | Freshness, backpressure, queues |
| W5 Bursty recovery | Reliable bursts with deterministic dropped packets/ACKs | Recovery time and tail latency |
| W6 Many clients | 1, 16, 64, 128 logical peers; mix chat and state | CPU, memory and dispatch scaling |
| W7 Competing flow | W3 with iperf3 TCP or second transport flow at common bottleneck | Network fairness and latency |
| W8 Churn | Repeated connect/disconnect and abrupt peer loss | Resource reclamation and handshake performance |

### 16.4 Network test matrix

Run selected representative combinations rather than the full Cartesian product initially. Start with one reference case (50 ms RTT, 1% independent per-direction loss, 5 Mbps bottleneck, 5 ms one-way jitter), then vary one factor, then selected difficult combinations. Include no-impairment control cases.

| Dimension | Suggested values |
|---|---|
| Added RTT | 0, 20, 50, 100, 200 ms (symmetric one-way delay half each) |
| Independent packet loss per direction | 0%, 0.5%, 1%, 2%, 5%, 10% |
| Burst loss | Scripted 3–10 consecutive packets; 200 ms outage; Gilbert–Elliott model later |
| Jitter | 0, 5, 20 ms per direction (record distribution) |
| Reordering / duplicates | 0%, 1%, 5%, 10% / 0%, 1% |
| Bottleneck | 1, 5, 10, 100 Mbps |
| Queue capacity | 0.5, 1, 4 BDP, measured/configured in bytes or packets |
| Asymmetry | Higher reverse delay/loss or lower reverse bandwidth |
| Dynamic capacity | 10→2→10 Mbps at predefined times |
| Offered load | 25%, 75%, 100%, 150%, 200% of calibrated payload capacity |

Report packet loss settings per direction; 2% in both directions does not mean exactly 2% end-to-end message loss. For comparative tests replay application inputs and simulator fault seeds; OS-level traffic variation means netem seeds do not force identical loss of each application message across protocols.

### 16.5 Metrics and how to measure them

| Metric | Calculation / interpretation |
|---|---|
| Message latency | Receiver application delivery timestamp minus sender enqueue timestamp; include queueing and ordered wait; also record first-send-to-deliver separately |
| Tail latency | p50/p95/p99 of delivered messages per channel; publish sample count and losses alongside it to avoid survivor bias |
| Deadline satisfaction | Unique messages delivered before deadline / all offered eligible messages; separately report accepted, rejected, superseded, expired and lost counts |
| Age of information (AoI) | At time t: t − generation time of newest valid delivered snapshot; time-weight average via area under sawtooth / observation duration, plus peak/p95 AoI and initial no-information interval |
| Reliable completion | Completion time and accepted/succeeded/failed counts; verify content and no duplicates using app ledger |
| Useful goodput | Unique useful application payload bytes delivered / measurement interval; define usefulness consistently per workload |
| Wire throughput | Total bytes transmitted / interval (declare UDP-payload vs IP/link accounting); measure both directions and overhead |
| Retransmission overhead | Retransmitted payload/frame bytes and fraction of total sent bytes; report spurious retransmissions separately |
| Queueing | Sender queue residence time, maximum queue bytes, RTT inflation above baseline; router queue stats where available |
| Jitter | Interarrival/delivery interval variation or percentile of absolute delay variation; use one definition consistently |
| Fairness | Jain index J=(sum x)^2/(n*sum x^2) for comparable sustained backlogged flows; also individual throughput and delay, not index alone |
| Resource cost | CPU time, peak RSS, allocated buffer bytes, messages/s, system calls and event-loop lag |

Use a shared virtual monotonic clock in the simulator. On a single Linux host across network namespaces, instrument both processes with the same `CLOCK_MONOTONIC` timebase (verify no time namespace offsets); Python orchestration may use `time.monotonic_ns()` with matching clock. Across physical hosts, use PTP/NTP with measured synchronization error or report RTT-only metrics; do not pretend RTT/2 is measured one-way latency. Stamp application generation time separately from enqueue time. For AoI, use generation time of the newest accepted snapshot per entity, not simply latest arrival time.

### 16.6 Trial protocol and output

Suggested starting procedure: predefine scenarios and thresholds; build optimized release binaries with identical compiler flags where practical; run a 10 s warm-up, 60 s steady-state observation, then a bounded drain for reliable completion (report separately). Reset state and shaper between trials. Run 10 seeds/repetitions per scenario initially; randomize candidate run order, store versions, flags, hardware, kernel, qdisc, seeds, workload, clock and raw event data. Compute per-run statistics and report median/dispersion or bootstrap confidence intervals over runs; avoid treating thousands of correlated messages as independent trials. Use longer runs where p99 sample counts are inadequate. For connection churn, measure from start without warm-up. For no-load latency, include both tiny messages and idle periods.

Recommended result structure:

```text
results/<run_id>/
  manifest.json        # git SHA, config, environment, seed, candidate
  offered.csv          # generated message IDs, sizes, deadlines, timestamps
  delivered.csv        # receiver events with generation and delivery time
  transport.jsonl      # optional ACK/loss/cwnd/queue trace
  summary.json         # counters + computed metrics
  qdisc.txt            # network configuration and counters
  stdout.log
  stderr.log
```

Plot per-channel latency CDF, AoI over time, deadline hit rate vs offered load, cwnd/RTT over time, reliable completion vs urgent p99, and fairness vs competing throughput. Keep scripts versioned and produce a single command that regenerates the report. For overhead, run a no-trace baseline and compare profiling-enabled runs separately.

### 16.7 Provisional acceptance criteria

Correctness gates: zero semantic violations across scripted tests and seeded simulator suite; no sanitizer findings; no silent reliable loss in recoverable scenarios; bounded state under overload and outage; correct cleanup after failure. The numerical targets below are *research goals to validate*, not measured results or promises.

| Experiment | Initial target / decision rule |
|---|---|
| W3: mixed + bulk at moderate loss | Urgent p99 lower than single-stream TCP, with reliable transfer completing; report multi-connection TCP and ENet comparisons |
| W4: overload | Supersession reduces time-weighted AoI versus same-engine FIFO; target ≥20% improvement as an exploratory goal |
| Scheduling | Improve urgent p95/p99 while bulk makes progress; target no >20% bulk completion regression versus DRR unless explicitly justified |
| Congestion | Under sustained comparable backlogged competing flows, no persistent starvation; report Jain index and throughput ratio, not an arbitrary pass threshold alone |
| Resource bounds | Peak protocol buffer allocations remain within configured caps; memory returns near baseline after churn (allocator caching may persist) |

Do not tune against a single seed and then report it as validation. Keep a separate scenario/seed set for evaluation. If strict reliability and deadline traffic cannot both be served under overload, communicate overload explicitly; no scheduler can overcome insufficient capacity.

## 17. Demonstration application

Build a simple headless simulated multiplayer world first, not a full game. Server updates 10–100 entities at 60 Hz; clients receive self-contained keyed snapshots, send reliable session events and independent requests, and download a background asset. A CLI monitor shows current RTT, state age, loss, per-channel queue, cwnd and reliable transfer progress. Add an optional terminal or simple graphical visualization after the networking core is stable.

Demonstrate three toggles with the same prerecorded workload: single ordered reliable channel vs mixed channels; supersession off vs on; FIFO vs weighted/urgency scheduling. Inject the same simulated loss and bandwidth reductions, display actual state ages and recovered events, and verify asset hash. Use a simple colored moving square or numerical position trace to show responsiveness, without conflating rendering/interpolation with transport performance. Record short demo and include reproducible commands in README. The benchmark must remain independently runnable without the visualization.

## 18. References and learning sequence

Read the resources in milestone order. RFCs are design references, not requirements to implement the full referenced standard. The following links point to primary specifications, author documentation and project repositories. Some references (notably codebases) evolve; pin a commit when using them for comparisons.

| ID | Resource | What to study / when |
|---|---|---|
| R1 | [RFC 9293 – TCP](https://www.rfc-editor.org/rfc/rfc9293.html) | Byte stream, sequencing, state machine (phases 0–2) |
| R2 | [RFC 6298 – Computing TCP's Retransmission Timer](https://www.rfc-editor.org/rfc/rfc6298.html) | RTT smoothing and retransmission timing (2) |
| R3 | [RFC 5681 – TCP Congestion Control](https://www.rfc-editor.org/rfc/rfc5681.html) | Slow start, AIMD and recovery baseline (3) |
| R4 | [RFC 8085 – UDP Usage Guidelines](https://www.rfc-editor.org/rfc/rfc8085.html) | Congestion responsibility, sizes, application requirements (0–3) |
| R5 | [RFC 9000 – QUIC](https://www.rfc-editor.org/rfc/rfc9000.html) | Packet/frame split, connection IDs, flow control, stream isolation (1–4) |
| R6 | [RFC 9002 – QUIC Loss Detection and Congestion Control](https://www.rfc-editor.org/rfc/rfc9002.html) | Sections 5–7: RTT, loss thresholds, PTO, congestion accounting (2–3) |
| R7 | [RFC 9221 – QUIC Datagrams](https://www.rfc-editor.org/rfc/rfc9221.html) | Unreliable datagrams sharing congestion controller (4) |
| R8 | [RFC 3758 – SCTP Partial Reliability](https://www.rfc-editor.org/rfc/rfc3758.html) | Explicit abandonment and forward progress (5) |
| R9 | [RFC 8260 – SCTP Schedulers and Message Interleaving](https://www.rfc-editor.org/rfc/rfc8260.html) | Interleaving and independent scheduler policies (4–5) |
| R10 | [RFC 8831 – WebRTC Data Channels](https://www.rfc-editor.org/rfc/rfc8831.html) | Reliable/unreliable and ordered/unordered messages (4) |
| R11 | [RFC 8899 – Datagram PMTU Discovery](https://www.rfc-editor.org/rfc/rfc8899.html) | Avoid IP fragmentation; path sizing (1, later extension) |
| R12 | [Gaffer On Games – Building a Game Network Protocol](https://gafferongames.com/categories/building-a-game-network-protocol/) | Serialization, fragmentation, handshake, reliable messages (0–4) |
| R13 | [ENet source](https://github.com/lsalzman/enet) | Read protocol.c, peer.c, host.c and protocol.h for practical channel and peer design (1–4) |
| R14 | [KCP source](https://github.com/skywind3000/kcp) | Read ikcp.h and ikcp.c; learn clock-driven ARQ decoupled from socket I/O (2) |
| R15 | [Valve GameNetworkingSockets](https://github.com/ValveSoftware/GameNetworkingSockets) and [lane API](https://partner.steamgames.com/doc/api/ISteamNetworkingSockets) | Message-oriented game transport, lane weights, fragmentation, security trade-offs (4–5) |
| R16 | [RFC 8836 – Congestion Control Requirements for Interactive Real-Time Media](https://www.rfc-editor.org/rfc/rfc8836.html) | Real-time latency requirements (3, 6) |
| R17 | [Age of Information: An Introduction and Survey](https://arxiv.org/abs/2007.08564) | Freshness metric and research background (5–6) |
| R18 | [Copa: Practical Delay-Based Congestion Control](https://web.mit.edu/copa/) | Delay vs throughput trade-offs (6) |
| R19 | [RFC 8298 – SCReAM](https://www.rfc-editor.org/rfc/rfc8298.html) | Rate adaptation for real-time traffic (6) |
| R20 | [tc-netem manual](https://www.man7.org/linux/man-pages/man8/tc-netem.8.html) | Network impairment syntax and limitations (0 onward) |
| R21 | [ip-netns manual](https://man7.org/linux/man-pages/man8/ip-netns.8.html) | Isolated Linux networking lab (1 onward) |
| R22 | [RFC 9001 – Using TLS to Secure QUIC](https://www.rfc-editor.org/rfc/rfc9001.html) | Security architecture reference, not drop-in crypto design (deployment gate) |
| R23 | [Deadline-aware Transport Protocol draft](https://datatracker.ietf.org/doc/html/draft-shi-quic-dtp-10) | Related deadline-aware scheduling work; research draft, not a standard (5–6) |
| R24 | [RFC 9622 – Transport Services API](https://www.rfc-editor.org/rfc/rfc9622.html) | Application-defined transport properties (design/API review) |

### 18.1 Reading and video sequence

1. [Kurose and Ross, transport-layer video lectures](https://www-net.cs.umass.edu/kurose_ross/videos/3/) — watch reliable data transfer, flow control and congestion control. Start with [Principles of Reliable Data Transfer, Part 1 (YouTube)](https://www.youtube.com/watch?v=nyUHUtmxWg0), then the remaining reliable transfer lectures on the course page. Implement stop-and-wait and selective repeat as exercises.
2. [Gaffer: UDP vs TCP](https://gafferongames.com/post/udp_vs_tcp/) and [Reliability and Congestion Avoidance over UDP](https://gafferongames.com/post/reliability_ordering_and_congestion_avoidance_over_udp/) — understand why packets and messages have separate IDs. Treat older congestion heuristics as educational, not modern Internet-safe algorithms.
3. [Gaffer: Client Server Connection](https://gafferongames.com/post/client_server_connection/) and [Reliable Ordered Messages](https://gafferongames.com/post/reliable_ordered_messages/) — translate concepts into your own state machines and data structures.
4. [MIT OpenCourseWare: Lecture 21, Reliable Transport](https://ocw.mit.edu/courses/6-02-introduction-to-eecs-ii-digital-communication-systems-fall-2012/resources/lecture-21-reliable-transport/) — reinforce window-based reliable transfer.
5. Read QUIC RFC 9000 and 9002 selectively; trace a packet from transmission to ACK/loss to frame recovery. Study ENet and KCP to compare actual implementations before adding channels.
6. Read RFC 3758, 8260, 8831 and Valve lane documentation before committing partial reliability and scheduling semantics. Study AoI and real-time congestion papers only after the baseline protocol functions.

### 18.2 Developer tooling references

- [GoogleTest primer](https://google.github.io/googletest/primer.html), [CTest](https://cmake.org/cmake/help/latest/manual/ctest.1.html): unit and integration test orchestration.
- [LLVM libFuzzer](https://llvm.org/docs/LibFuzzer.html), [AddressSanitizer](https://clang.llvm.org/docs/AddressSanitizer.html): malformed packet and memory testing.
- [Linux udp(7)](https://man7.org/linux/man-pages/man7/udp.7.html), [epoll(7)](https://man7.org/linux/man-pages/man7/epoll.7.html), [recvmsg(2)](https://man7.org/linux/man-pages/man2/recvmsg.2.html): socket/runtime details.
- [iperf3](https://software.es.net/iperf/): calibrate bottlenecks and competing TCP traffic; it is not a message-latency benchmark for this custom protocol.
- [Wireshark User's Guide](https://www.wireshark.org/docs/wsug_html_chunked/): packet capture and analysis. Use Linux `perf` and heap profiling only once correctness is established.

## 19. Open decisions and definition of done

### 19.1 Decisions to freeze before implementation

| Decision | Proposed initial answer | Revisit when |
|---|---|---|
| Protocol purpose | Mixed reliable + fresh interactive traffic | Workload study changes objective |
| API abstraction | Discrete messages, independent channels, per-channel mode | Application needs dynamic channel creation |
| Connection direction | Full duplex, client/server, fixed peer address | NAT/migration requirements arise |
| Wire framing | Fixed 24 B header, TLV frames, 64-bit IDs | Before phase 1 wire spec freeze |
| ACK encoding | 64-bit bitmap then bounded ranges | High-rate/reordered experiments |
| Reliable admission | Whole-message credit, bounded ID span | Before phase 4; verify all corner cases |
| Unreliable fragmentation | Single frame initially | Specific large expirable workload warrants it |
| Partial reliability | Unordered first, ordered skip optional | After phase 4 correctness |
| Expiry clock | Sender-local enqueue-relative lifetime | Receiver-enforced deadline requirements |
| Queue discipline | FIFO baseline; weighted DRR default; urgency extension | Benchmark data guides policy |
| Congestion controller | Reno-style baseline; optional latency-sensitive experiment | Phase 6 evaluation |
| Security | Isolated plaintext lab only | Before any deployment outside trusted environment |
| Name / license | Choose repository name and license before release | Before publishing |

Before freezing v1, write a separate normative wire specification defining all field encodings, maximum sizes, transition tables, timer parameters, error codes, and compatibility rules. This plan intentionally does not settle every byte-level extension or specify a cryptographic handshake. It is the engineering roadmap from which those specifications should be developed.

### 19.2 MVP definition of done

- A clean checkout builds a C++ library and runnable UDP client/server without depending on an existing transport stack.
- All four core modes coexist on one full-duplex logical connection with independent channel state, bounded memory and correct loss recovery.
- Reliable messages survive finite loss, duplication, reordering and fragmented delivery under progressing network/application conditions.
- Congestion control, pacing, flow control, and termination are implemented and tested, including failure outcomes and backpressure.
- Deterministic simulation reproduces failures; unit, model, socket integration and sanitizer tests pass.
- A versioned wire document and API examples explain semantics and limitations; lab-only security warning is clear.

### 19.3 Differentiator release definition of done

- Keyed supersession, expiry, weighted scheduling and at least partial unordered reliability are tested with explicit outcomes and resource accounting.
- Benchmark harness compares same-engine variants and external baselines under controlled loss, delay, bandwidth, reordering and mixed traffic.
- Results contain measured metrics, raw data, reproducible scripts, and adverse cases; no unsupported superiority or novelty claims.
- Demonstration shows fresh state communication continuing while reliable messages recover and bulk transfer progresses.

**First concrete task:** create a repository, implement the plain UDP echo pair and the virtual-clock datagram interface, add codec golden tests, then implement a one-channel stop-and-wait reliable transport. Everything else builds on these foundations. The first milestone is a reproducible loss-recovery test, not an elaborate packet header or a complete game.
