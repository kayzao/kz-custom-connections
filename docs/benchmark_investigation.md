# What is holding back the custom UDP transport?

## What I ran

I used the [existing benchmark harness](benchmark_plan.md) on one Apple Silicon
Mac, with both endpoints on IPv4 loopback. I used Release builds, a 500 ms
warmup, a 2,000 ms measurement window, and a 250 ms mixed-traffic drain grace.
Mixed and competing workloads offered 64-byte unreliable echo updates at 60 Hz
alongside reliable ordered bulk traffic. Each configuration ran three times.
The two flows in a competing trial share a server and count as one repeat.
**87 trials produced 117 successful flow records.** The analysis checked that
all queued reliable bytes were delivered and that all offered updates were
accounted for. [Full numeric summary](../output/bench/transport-investigation/summary.txt) ·
[Build hashes](../output/bench/transport-investigation/build-manifest.txt)

| Experiment | Controlled change |
|---|---|
| Reference comparison | Custom, ENet, GameNetworkingSockets and Picoquic, using 1 KiB mixed and competing workloads and 16 KiB reliable bulk. |
| ACK processing and socket timer A/B | An unchanged control build and two independent variants of the custom build. One cached contiguous received ranges, including a fast exit with no pending ACKs. The other replaced the millisecond socket wait with a `pselect()` timespec wait. No diagnostics in these runs. |
| Application backlog and fragment boundary | 64, 256 and 512 KiB application outstanding limits for 1 KiB competing and 16 KiB mixed. Separately, bulk at 1,170 and 1,171 bytes. The custom sender ran with diagnostics for these sweeps. |

The ACK and socket variants were built from separate copies of the current
source. Variant and backlog orders rotated across repeats. The reference comparison
rotated backend order. [Runner](../output/bench/transport-investigation/run_matrix.py) ·
[ACK prototype diff](../output/bench/transport-investigation/ack-ranges.patch) ·
[Socket prototype diff](../output/bench/transport-investigation/precise-wait.patch) ·
[Raw results and summary script](../output/bench/transport-investigation/)

## Reference result

Medians use per-flow goodput and per-flow p99 echo RTT. A competing cell
summarizes six flow observations across three trials.

| Backend | 1 KiB mixed Mbps / p99 | 1 KiB competing Mbps / p99 | 16 KiB bulk Mbps |
|---|---:|---:|---:|
| Custom | 73.2 / 20.8 ms | 46.1 / 67.8 ms | 53.1 |
| ENet | 176.0 / 1.4 ms | 145.8 / 20.9 ms | 208.3 |
| GameNetworkingSockets | 67.7 / 3.9 ms | 67.7 / 5.1 ms | 67.8 |
| Picoquic | 331.0 / 0.8 ms | 178.0 / 3.7 ms | 333.3 |

Custom delivered and echoed all 720 scheduled updates across its six competing
flows. It still had a 67.8 ms median p99, versus a 16.7 ms update interval. Even
the best custom flow p99 in that group was 65.6 ms. Custom also delivered every
admitted reliable byte in the reference trials. ENet missed 15 scheduled
updates before submission in the competing case, so its echo p99 is conditional
on the updates it sent. This rerun had the same broad result as the
[earlier three-second comparison](../output/bench/comparison-datagram.jsonl).

The reference ranking mixes scheduling, protocol implementation and host
costs. Picoquic's pinned build also defaults to NewReno. Its result gives no
reason to attribute the gap to the choice of congestion-control family alone.
[Picoquic congestion-control default](https://github.com/private-octopus/picoquic/blob/1b3e5f584c43730151eddfc744121970e3ebdf85/picoquic/picoquic.h#L1890)

## What the experiments isolated

### Excess backlog delays real-time updates

| Workload | Application cap | Goodput per flow | Echo p99 | Updates delivered |
|---|---:|---:|---:|---:|
| Competing, 1 KiB | 64 KiB | 48.4 Mbps | 14.1 ms | 720/720 |
| Competing, 1 KiB | 256 KiB | 49.2 Mbps | 99.6 ms | 717/720 |
| Competing, 1 KiB | 512 KiB | 50.1 Mbps | 91.1 ms | 713/720 |
| Mixed, 16 KiB | 64 KiB | 61.6 Mbps | 8.7 ms | 360/360 |
| Mixed, 16 KiB | 256 KiB | 78.4 Mbps | 17.5 ms | 352/360 |
| Mixed, 16 KiB | 512 KiB | 74.7 Mbps | 22.8 ms | 163/360 |

Restricting application backlog improved the competing workload's tail
latency far more than either code prototype did. The cap controls bulk bytes
awaiting the benchmark's application receipts. It leaves the protocol's
congestion window and receive-credit settings unchanged. In 16 KiB mixed
traffic, the lowest cap traded some bulk throughput for lower latency and
more delivered updates. The raised cap increased pressure without a
consistent throughput benefit. Missed update slots in this sweep were
reported by the client scheduler before send, so they measure an application
service problem. They are outside the p99 RTT calculation.

At 512 KiB, the 1 KiB competing diagnostic often found the fixed receive
credit gate. At lower caps most samples were labeled `other`. The sampler
looks at the sending peer once per application loop. It cannot identify
server inbox time, the delay inside an individual service call, or how long
queues at either endpoint took to drain. Reducing the cap is evidence that
backlog matters. Locating the queue requires timestamps on both peers.
[Application flight cap](../bench/workload.cpp#L353) ·
[Custom sender diagnostics](../peer_send.cpp#L352)

### ACK range reconstruction costs throughput

| Variant | 1 KiB mixed goodput | 16 KiB bulk goodput | 1 KiB competing p99 |
|---|---:|---:|---:|
| Unchanged control | 68.3 Mbps | 75.8 Mbps | 66.1 ms |
| Cached ACK ranges | 95.8 Mbps | 90.5 Mbps | 64.0 ms |
| Sub-millisecond wait | 75.3 Mbps | 69.9 Mbps | 60.9 ms |

Cached ranges improved median goodput by **40%** in mixed and **19%** in
bulk. All three cached-range runs beat all three control runs for each of
those workloads. The existing transport simulation suite also passed with
that prototype.

The control walks up to 4,096 receive history entries to reconstruct
contiguous ACK ranges whenever the packet builder asks for an ACK. In the
prototype, arrival and eviction update the range index once. The encoder
still selects pending ranges in the same order and keeps their existing
format. The A/B isolates the combined effect of range caching and the fast
exit for an empty pending set. The useful gains were under single-flow load.
Cached ACK construction alone did little for the competing workload's tail.

Those scans remain in other paths. ACK processing and loss detection scan
the sent ledger, and a readiness check can build a packet candidate just to
calculate the next wake deadline. Profile those separately before replacing
the data structures. The precise-wait experiment kept the pacer and window
rules in place. Its results do not support shipping a timer substitution
alone as the primary fix.
[ACK construction](../recovery.cpp#L89) ·
[Sent ledger walk](../recovery.cpp#L207) ·
[Readiness checks](../peer.cpp#L378) ·
[Millisecond socket wait](../connection.cpp#L165)

### Adding one byte at the fragmentation threshold almost halves goodput

| Reliable message | Expected datagrams per message | Goodput, median [range] | Client CPU, median | Sender UDP bytes / bulk bytes* |
|---|---:|---:|---:|---:|
| 1,170 B | 1 | 87.8 [82.0, 89.9] Mbps | 1,951 ms | 1.015 |
| 1,171 B | 2 | 45.3 [41.2, 45.3] Mbps | 1,934 ms | 1.039 |

*The diagnostic counts UDP payload during the offer window and bulk bytes
through drain. This is approximate and excludes IP/UDP headers. Both sizes
reported zero reliable frame retransmissions in all three trials.

The cutover from 1,170 to 1,171 bytes changes a reliable message from one
DATA frame to two FRAGMENT frames, with 1,024 and 147 payload bytes. The
builder takes at most one data frame per channel per packet. That forces
the two fragments into separate datagrams and prevents filling the short
tail with the next reliable message from that channel. The wire byte
overhead rises only a few percent. The extra packets also require separate
packet construction, UDP socket calls, receive handling and recovery
accounting. This is a concrete reason to pack multiple eligible frames from
one channel before increasing the datagram cap.
[DATA size limit](../packet.cpp#L282) · [Fragment sizing](../packet.hpp#L100) ·
[Frame selection](../peer_send.cpp#L291)

### Persistent congestion has a packet-number gap edge case

A deterministic Recovery probe dropped two ACK-eliciting packets sent
100 ms apart and acknowledged a later packet. With adjacent tracked packet
numbers, the window fell to the 2,400-byte minimum. Inserting one untracked
ACK-only packet number between the two losses left the window at 7,200 bytes.
The probe changed only the packet numbering.
[Probe source](../output/bench/transport-investigation/persistent_congestion_probe.cpp)

The congestion detector resets the loss span on any gap in its tracked
packet numbers. ACK-only sends increment packet numbers but skip the
recovery ledger. Record enough bounded metadata to distinguish a sent
ACK-only packet, an acknowledged packet and evicted history. Add coverage
for each case before trusting the persistent congestion response on a
bidirectional lossy link. This is a recovery correctness issue. The
loopback performance runs had no intentional loss.
[Packet send accounting](../peer_send.cpp#L400) ·
[Persistent congestion check](../recovery.cpp#L306) ·
[RFC 9002 loss-span rule](https://www.rfc-editor.org/rfc/rfc9002.html#section-7.6.2)

## Other limitations to verify before deployment

- **Priority is separate from reliability.** Custom rotates the first channel
  considered in each packet and takes at most one data frame per channel. A
  fresh update can still wait behind socket service, pacing or congestion
  window availability. GameNetworkingSockets exposes weighted and prioritized
  lanes. A useful custom feature is a bounded scheduler for latency-sensitive
  traffic, with a minimum share for reliable work and an expiry policy for
  stale updates. First measure queue-to-socket and socket-to-delivery times on
  both peers. The echo timer includes both directions and both event loops.
  [Custom packet selection](../peer_send.cpp#L257) ·
  [Valve lane configuration](https://github.com/ValveSoftware/GameNetworkingSockets/blob/v1.5.1/include/steam/isteamnetworkingsockets.h)
- **Fast local timers and queue credit are separate constraints.** Sender
  pacing advances from the later of the actual send time and the previous
  deadline, so a late wake does not leave send budget available to catch up.
  A bounded byte budget, charged against the congestion window, can absorb
  short scheduler delays. The receiver separately has a 256 KiB credit window
  and a 5 ms credit coalescing timer. A larger window can help at larger
  bandwidth-delay products if memory is reserved to back it. Measure the
  payoff on a shaped link, including ACK cadence and credit replenishment,
  before raising defaults. [Pacer](../recovery.cpp#L138) ·
  [Credit returned on application delivery](../peer_receive.cpp#L464) ·
  [RFC 9002 pacing](https://www.rfc-editor.org/rfc/rfc9002.html#section-7.7) ·
  [RFC 9000 flow control](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.3)
- **Path MTU handling is a portability gap.** A kernel `EMSGSIZE` closes the
  peer and a silent oversize drop can cause repeated sends at the same size.
  Keep a conservative datagram size initially. Use acknowledged size probes
  and a fallback before trying to exploit larger packets. Smaller path limits
  may require a future wire format with offset-based fragments. Packet
  authentication and address validation are separate deployment priorities.
  [Socket error handling](../connection.cpp#L145) ·
  [Protocol limitations](current_protocol.md) ·
  [RFC 8899](https://www.rfc-editor.org/rfc/rfc8899.html)

## Recommended order

1. **Bound backlog for the latency target.** Use 64 KiB as the next loopback
   comparison point. Add per-update enqueue, transmit, receive and application
   delivery timestamps on both peers. Report missed offer slots alongside
   RTT. Use the timestamps to choose where to add bounded priority and
   expiry. Aim for p99 below one 60 Hz update interval in the 1 KiB competing
   test while preserving delivery and goodput.
2. **Add the ACK range cache.** Keep the ACK wire format and test
   that sequential arrivals, reordered arrivals, duplicates and history
   eviction produce equivalent range selection. Recheck CPU per delivered
   MiB and p99 in the same matrix. Then profile the remaining recovery and
   speculative packet-building scans.
3. **Pack more than one frame per channel when there is room.** Start with
   the tail of a fragmented message and the next eligible frame. Preserve
   credit accounting, keep a chance for other channels, and compare packets
   per MiB across the 1,170/1,171-byte boundary.
4. **Fix the persistent congestion edge before lossy-path rollout.** Retain
   the synthetic case as a regression. Repeat on a controlled link with loss
   bursts, reordering and an application-side dequeue stall. Compare sender
   recovery time, update delivery, p99 and reliable goodput. Use those runs
   to decide whether to add adaptive credit or a bounded burst pacer.

Loopback primarily exercises the implementation and the host's scheduling.
The short repeats are useful for identifying large effects. They leave WAN
behavior, shared-link fairness, and the value of a different congestion
controller open.
