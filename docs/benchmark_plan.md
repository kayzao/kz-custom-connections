# Benchmark plan

Use C++ for the clients, servers, workload clock, and transport adapters. Keep
them in this repository under a future `bench/` target so every run can be tied
to a transport commit and reproduced with the same CMake build. Use Python to
start and stop runs, vary parameters, aggregate results, and plot them. Keep
Python outside the timed send and receive loop. Add comparison libraries as
optional build dependencies and pin their versions.

## Benchmark stages

| Stage | Workload | Record |
|---|---|---|
| Baseline | One small request at a time with an echo | Connection setup, application RTT percentiles, and CPU. |
| Reliable bulk | Continuously send reliable ordered messages, including messages larger than one datagram | Delivered payload goodput, wire bytes, retransmissions, queue depth, and CPU. |
| Mixed load | Reliable bulk plus fixed-rate small unreliable updates | Update delivery ratio, p50/p95/p99 echo RTT, and reliable goodput. |
| Competing flows | Two controlled senders share a rate-limited path | Goodput per flow and latency under queueing. |

Give each message a workload ID and sequence. Timestamp using
`std::chrono::steady_clock`. Measure RTT on the machine that originated a
request. To measure one-way delay, first establish a clock synchronization error
bound small enough for the result to be meaningful. Measure bypassed messages
or drops separately from latency for delivered messages.

Implement the first adapter against the public `Endpoint` API. Add adapters for
ENet and GameNetworkingSockets. Match payload size, arrival schedule, ordering,
and reliability options as closely as the APIs allow. Add a QUIC adapter for
workloads with a comparable stream or datagram configuration. Record which
transports use encryption, fragmentation, batching, or relays. These can change
results even when the application messages are identical.

Export one JSON Lines record per run with the commit and library versions,
build type, host and path description, workload settings, offered and delivered
counts and bytes, duration, and latency distribution. Record packet captures or
transport counters separately to explain differences. For this transport,
instrument time blocked on flow credit, congestion-window capacity, pacing, and
socket writability before tuning those controls.

## Run the same workload over an internet path

1. Start with loopback and a LAN to confirm correctness and establish host
   overhead. Add repeatable delay, loss, reordering and rate constraints with a
   Linux network namespace or dedicated link using
   [tc netem](https://www.man7.org/linux/man-pages/man8/netem.8.html).
2. Run the same benchmark executables on two controlled hosts with a routed
   internet path between them. Bind the server on a reachable address and port,
   and point the client at it. Restrict the listener to the test peer. Use a
   private tunnel for a run with the current unauthenticated transport and record
   the tunnel overhead and MTU in the results.
3. Keep the hosts and path fixed while alternating which transport runs. Separate
   warm-up from measurement and repeat each configuration. Record when and
   where each run took place, and report the spread across runs.
4. Compare transports sequentially to measure isolated behavior, then run a
   separate shared-bottleneck experiment to measure competition. A WAN run
   represents the observed path and time. Controlled impairment runs help
   establish which network conditions caused the result.

Start with the custom adapter and one equivalent reliable comparison. Add
large-message and mixed-mode workloads before tuning the congestion, pacing,
or credit constants.
