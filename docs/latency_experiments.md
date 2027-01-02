# Mixed update latency experiments

The goal is lower p99 update echo RTT under competing reliable traffic.
Track scheduled deadline misses, delivery and echo counts, goodput and CPU
alongside RTT. Use the [benchmark runbook](benchmark_plan.md#mixed-latency-runs).
Update-first scheduling and a configurable reserve are implemented in v6.
Compare identical builds with `-DUPDATE_RESERVE_BYTES=0` and
`-DUPDATE_RESERVE_BYTES=256` (default). Separate ready queues and endpoint
batch changes remain deferred. The steps below describe the experiment design.

## 1. Establish a baseline and test packet order

Record the unmodified scheduler first. Use 60 Hz, 64-byte updates, both
custom modes, 256 B through 16 KiB bulk messages and 64/256 KiB flight caps.
Run mixed traffic first, then two competing flows. Rotate backends, repeat
ten times and compare per-trial p99 distributions both at saturation and at
a shared achieved rate. Use separate timed trials to locate delays. At 16 KiB
with a 64 KiB cap only four messages fit before a receipt. The eight-message
receipt threshold then depends on the 5 ms timer. Keep this case labeled.

Test the following order in the packet builder and its eligibility check.

1. Honor required control, ACK deadlines, proof and probe rules. Preserve
   terminal packet restrictions and existing congestion and pacing limits.
2. Give one fitting pending update first choice of application space. Rotate
   between sequenced and unordered channels. Bound consecutive priority bytes
   so reliable work still progresses under a continuous update flood.
3. Try due reliable retransmissions, then fresh reliable work including the
   next unsent fragment. Rotate between reliable channels.
4. Fill spare space with additional fitting updates or reliable frames from
   another pass and piggyback optional ACKs. An intact retry that did not
   fit can leave room for a smaller message. Stop when a pass adds nothing.
   Repeat in-flight data only during a probe.

Check same-packet update plus shortened fresh fragment, full-sized retries,
credit exhaustion, pacing, blocked sends, priority fairness and no duplicate
commit. Re-run the baseline matrix with just this change.

## 2. Decide whether to split ready queues

The queue exposed to the application matters separately from reassembly.

| Backend | Receive path used here |
|---|---|
| Custom | Reliable reassembly and sequencing precede one ready FIFO. The version measured here replaced pending sequenced snapshots in place. The current implementation uses two ready rings and retains admitted snapshots. |
| ENet 1.3.18 | Separate incoming channel lists feed one per-peer dispatchedCommands list. See peer.c, enet_peer_dispatch_incoming_unreliable_commands, enet_peer_dispatch_incoming_reliable_commands and enet_peer_receive. |
| GameNetworkingSockets 1.5.1 | Completed messages link into shared connection and poll-group receive queues. Our adapter calls ReceiveMessagesOnPollGroup. See steamnetworkingsockets_connections.cpp and csteamnetworkingsockets.cpp. |
| Picoquic | Stream and DATAGRAM callbacks are distinct. Our adapter reassembles stream messages and routes both through queue_message into events_. This FIFO is an adapter choice. |
| TCP | One ordered stream feeds a framed message FIFO. There is no unreliable lane. |

Use the server and client ready-to-delivery timings to decide whether a split
is justified. If delays grow with bulk backlog, compare the single queue
with separate reliable and unreliable ready queues and a bounded update burst.
Preserve per-channel ordering, sequenced replacement, credit release on
application delivery, and FIN/disconnect ordering. Check for starvation.
Keep the endpoint batch sizes and service order fixed throughout this study.
Defer endpoint changes until the queue decision has been reviewed.

## 3. Isolate the congestion-window reservation

Keep the ready queue and endpoint unchanged and run the full matrix with zero reservation. Then change
only the reserve and repeat the same matrix, alternating control and treatment.
Start with 128, 256 and 512 bytes held back from bulk even between updates.
Clamp the reserve so at least one maximum-size reliable retry can progress.
Apply it to bulk admission on the wire, accounting for packet overhead.
Updates may consume the reserved space within the real congestion window.
Charge every eliciting packet normally and preserve pacing and recovery.
Verify that bulk cannot consume the reserve through mixed packet packing,
that a blocked sender cannot spin and that idle reservations do not stall
retransmissions. Keep the smallest reserve with a repeatable tail improvement
and acceptable delivery, goodput and CPU costs. Keep zero if none qualifies.
