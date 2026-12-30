# Transport benchmark plan and runbook

The benchmark compares application delivery under the same offered workload.
Results describe the selected library, build, transport settings, hosts, and
path. They combine protocol design and implementation costs.

## Priorities for future runs

Use **p99 update echo RTT under mixed traffic at 60 Hz** as the primary
metric. Report reliable bulk goodput alongside it for each message size and
flight cap. Compare at similar delivered bulk rates as well as at saturation.
Keep higher update rates for targeted experiments.

Run the custom transport twice per mixed or competing configuration, once
with `UnreliableUnordered` (unsequenced) and once with `UnreliableSequenced`.
Use the same mode for updates and echoes. Label and summarize the modes
separately. The runner selects both by default. The client requests the mode
at phase start and the server confirms it. Rebuild both endpoints together.
See [the latency experiment plan](latency_experiments.md) for the
transport experiments and their measurement order.

Report delivery fraction, echo sample count, scheduler misses and queue
refusals beside p99. For sequenced traffic, track superseded snapshots
separately where observable. A missing echo alone cannot identify the cause.

## Design and implementation

The harness lives in `bench/`. Run it in this repository so each result can
record the transport revision and build type.

| Layer | Responsibility |
|---|---|
| `main.cpp` | Parse settings, start the selected endpoint, and print one JSON object per completed client run. |
| `protocol.cpp` | Encode a small benchmark envelope with a message kind, phase ID, and sequence. The same application bytes go through every adapter. |
| `workload.cpp` | Run warmup and measurement, make send decisions on a monotonic clock, and collect receipts, RTTs, and server delivery counts. |
| `adapters/` | Expose connection events and complete messages, and declare which delivery mode carries periodic updates. |
| `run.py` and `report.py` | Launch and alternate trials, append JSON Lines, and summarize or plot their spread. Python stays outside the workload loop. |

The default benchmark build includes the custom and TCP adapters and needs
only this repository. ENet 1.3.18 and
GameNetworkingSockets 1.5.1 are opt-in source dependencies. The QUIC adapter
uses pinned Picoquic and PicoTLS sources with OpenSSL for cryptography.
Builds with different dependency versions belong in separate result groups.

| Transport | Bulk and control | Periodic updates and echoes | Other comparison details |
|---|---|---|---|
| Custom | `ReliableOrdered` | `UnreliableUnordered` or `UnreliableSequenced` | Plaintext direct UDP, 1,200-byte UDP payload cap, byte-offset slices of reliable messages, and update-first packing. The send policy records the configured congestion-window reserve. |
| TCP | One reliable ordered stream with a four-byte big-endian message length prefix | Reliable ordered on the same stream as bulk and control messages | Plaintext IPv4, `TCP_NODELAY` at both endpoints, a 1 MiB adapter send queue per peer, and OS socket buffer and congestion-control defaults. |
| ENet | Reliable on channel 0 | Unsequenced on channel 1 | Plaintext direct UDP, native fragmentation, command batching, and unreliable throttling. |
| GameNetworkingSockets | Reliable messages on lane 0 | Unreliable messages on lane 1 | Encrypted direct IP, two equally weighted lanes, native segmentation, and Nagle disabled. |
| QUIC | One bidirectional QUIC stream with a four-byte message length prefix | RFC 9221 DATAGRAM frames | TLS certificate and IP verification, native QUIC packetization. |

## Workloads and measurement

| Stage | Workload | Measurements |
|---|---|---|
| `baseline` | One small reliable request at a time. Send the next after the echo or the request deadline. | Setup time, echo RTT percentiles, misses, and client CPU. |
| `bulk` | Continuous reliable ordered messages. Sweep sizes below and above the single-datagram limit. | Delivered bytes, receiver goodput, sender outstanding bytes, and client CPU. |
| `mixed` | The same reliable bulk plus fixed-rate small updates and their echoes, using the backend's update delivery mode. | Reliable goodput, update delivery fraction, echo RTT, and missed or rejected offers. |
| `competing` | Two connections run the mixed workload together. The server releases each phase when both clients are ready. | Per-flow goodput and update RTT under contention. Add a shared rate limit to study a network bottleneck. |

- **Warmup.** Each client establishes a connection and runs a separate warmup
  phase on it before recording results. Phase IDs keep late warmup echoes out
  of the measured phase.
- **Bulk backpressure.** The server sends batched cumulative application
  receipts. The same configurable outstanding byte cap applies to every
  adapter. A reliable end marker on the same channel follows all queued
  messages. A successful run requires the server's reported bulk count to
  match the client’s queued count. The receipt loop and the adapter's own
  queue limits can both affect results. For high bandwidth or high RTT paths,
  sweep `--flight-bytes` to check whether this cap is holding throughput down.
- **Goodput.** The server measures elapsed time from delivery of the first
  bulk message to delivery of the last. Goodput divides the bytes delivered
  after the first message by that interval. This includes stalls in the
  receiver's delivery stream and can include queued data that drains after
  the client stops offering new messages. The report includes that span,
  total delivered bytes, the configured offer window, and client-side drain
  time. Application byte counts include the common 17-byte benchmark
  envelope and exclude transport headers.
- **Update accounting.** Every scheduled update counts as offered.
  A missed scheduler slot and a local send refusal have separate counters.
  The server counts distinct update IDs through the grace period after the
  end marker. Echo samples are separate, so a missing return echo does not
  imply the request went undelivered. RTT percentiles include observed echoes.
  Compute update delivery as server deliveries divided by scheduled offers.
  TCP uses the same grace period for comparison runs. Its end marker follows
  all admitted updates on the stream, so a completed TCP trial verifies that
  the server received each admitted update. Scheduler misses and local send
  refusals still lower the percentage of scheduled updates delivered. On TCP
  an update can wait behind queued bulk and retransmissions. Watch echo RTT
  and the echo sample count alongside delivery percentage.
- **Clocks and CPU.** RTT uses `steady_clock` on the sender. CPU is client
  process CPU over measurement and drain. A one-way delay experiment needs a
  synchronized clock with a known error bound. Record a longer run and
  repeat before drawing conclusions from percentiles.
- **Wire and queue diagnostics.** Run a separate pass with `--diagnostics` for
  the custom sender's UDP payload bytes, retransmitted reliable frames,
  sampled retained bytes/messages, and sampled time attributed to flow
  credit, congestion window, pacing, or socket blocking. These are local
  observations from the offer window, excluding drain. A sample assigns one
  cause in priority order and ignores control-frame packing. Queue telemetry
  includes reliable payload retained for ACK. For comparable wire totals,
  collect packet captures on the same interface and layer for every backend.

## Build and run

From the repository root:

```sh
cmake -S . -B build/bench -DCMAKE_BUILD_TYPE=Release -DBUILD_BENCHMARKS=ON
cmake --build build/bench --target transport_bench -j
python3 bench/run.py --binary build/bench/bench/transport_bench \
  --output output/bench/loopback.jsonl --repeats 3
python3 bench/report.py output/bench/loopback.jsonl --csv output/bench/summary.csv
```

Add `--backend custom --backend tcp` for a side-by-side comparison, or pass
`--backend tcp` on its own. Local TCP runs let the listener select a port. To
run against an already-started TCP server, use `--remote tcp=IP:PORT` and
describe the path and server as in the remote example below.

Add `-DBENCH_ENET=ON` or `-DBENCH_GNS=ON` at configure time to build each
comparison. CMake fetches their release sources. GNS needs OpenSSL and a working
Protobuf SDK with `protoc`. Point `CMAKE_PREFIX_PATH` to the dependency
installation if CMake cannot find it. The GNS build was exercised with
Protobuf 3.21.12. Direct IP is used with ICE disabled. The GNS adapter lets the
OS select its client bind address and port.
The pinned GNS release defaults both send-rate bounds to 256 KiB/s. The adapter
widens them to 1 KiB/s and 256 MiB/s so the native rate estimator can respond to
the path. Each record identifies this comparison configuration.

For QUIC, install `pkgconf` and add `-DBENCH_QUIC=ON`. If CMake needs help
finding OpenSSL, add `-DOPENSSL_ROOT_DIR=/path/to/openssl`. The adapter
verifies the server against the supplied PEM trust file and its IP address.
Create a short-lived certificate with the loopback IP:

```sh
mkdir -p output/bench/tls
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -noenc -days 3 -subj /CN=transport-bench -addext subjectAltName=IP:127.0.0.1 \
  -keyout output/bench/tls/key.pem -out output/bench/tls/cert.pem
python3 bench/run.py --binary build/bench/bench/transport_bench \
  --backend custom --backend tcp --backend enet --backend gns --backend quic \
  --workload baseline --workload bulk --workload mixed --workload competing \
  --quic-cert output/bench/tls/cert.pem --quic-key output/bench/tls/key.pem \
  --quic-trust output/bench/tls/cert.pem --output output/bench/comparison.jsonl
```

All five backends run all four workloads. The runner rotates backend order
between repetitions. Pass `--bulk-bytes` more than once to sweep message
sizes. Failed trials are recorded separately in JSONL and the runner returns
a nonzero exit status after completing the matrix.

Add `--timeout-retries 2` to allow up to two additional attempts after a
server readiness, connection, or trial timeout. The runner waits two seconds
before retrying and restarts both clients for a competing trial. Retries are
off by default. A trial that completes with low goodput or missing echoes
keeps its measurements. When retries are enabled, each result includes an
`attempts` history under the original trial ID. The report counts recovered
timeouts once per trial, including two-flow trials.

## Mixed latency runs

```sh
python3 bench/run.py --binary build/bench/bench/transport_bench \
  --workload mixed --bulk-bytes 4096 --duration-ms 10000 --repeats 10 \
  --output output/bench/mixed.jsonl
python3 bench/run.py --binary build/bench/bench/transport_bench \
  --workload mixed --bulk-bytes 4096 --duration-ms 10000 --repeats 10 \
  --update-timing --output output/bench/mixed-timing.jsonl
python3 bench/report.py output/bench/mixed.jsonl output/bench/mixed-timing.jsonl \
  --csv output/bench/mixed.csv --plots-dir output/bench/mixed-plots
```

The runner defaults to 60 Hz and 64-byte updates. Use `--update-mode unordered`
or `--update-mode sequenced` to restrict custom trials. Baseline and bulk-only
runs have no periodic updates. Direct C++ clients run a single configuration,
defaulting to unordered custom updates and uncapped bulk.

- **Bulk load.** The Python runner defaults to `--bulk-mbps 0 --bulk-mbps 20`
  for every workload with bulk. Zero offers as fast as the flight limit and
  adapter allow. Positive integers pace admitted application bytes per flow.
  The clock allows up to 4 ms of catch-up after a late poll. A paced trial
  qualifies as matched only when receiver goodput and bytes admitted per
  offer window both fall within 5% of the target. Off-target results remain
  separate, including both members of a competing pair if either misses.
  Choose a shared rate below the slowest measured capacity and repeat the
  same targets on all backends. Report misses, including off-target repeats.
- **Update deadlines.** An echo is on time if the client handles it by the
  next scheduled update. The deadline miss percentage includes missed offers,
  refusals, absent echoes and late echoes. The ordinary RTT starts at the
  offer attempt and counts only observed echoes.
- **Timing pass.** `--update-timing` records per-stage sample counts and
  nearest-rank p99 in milliseconds for mixed and competing traffic. All
  adapters measure scheduler lag for admitted offers, scheduled time to echo,
  and successful client and server send-call duration. For custom updates
  and echoes, the benchmark additionally measures local queue entry to socket
  submission, successful recvmsg to inbox admission, and inbox admission
  to endpoint delivery. Receive samples cover delivered messages. Each
  duration uses one host's monotonic clock. Stages can overlap and their
  p99s cannot be summed. Compare timed runs separately from ordinary runs.
  The benchmark hooks are absent from the production transport library.

## Generate PNG reports

Install Matplotlib in your Python environment to generate figures. You can
pass multiple JSONL files to compare recorded backends, builds, and workloads.

```sh
python3 bench/report.py output/bench/comparison.jsonl \
  --plots-dir output/bench/comparison-png
```

The overview writes up to six images per run configuration: goodput, p99
echo RTT, update delivery, client CPU and connection setup, throughput over
time, and an optional sender diagnostics overview. Sweep plots show all
available message sizes at the smallest and largest caps. Solid and dashed
lines distinguish the lowest and highest update rates. When a sweep has
several update sizes, the overview uses the smallest. Competing flows are
averaged within each trial before the median is taken across trials.

For throughput over time, run the benchmark with `--sample-ms 250`. The chart
chooses one setting per workload shared by the most backends. It then favors
the largest backlog cap and bulk message size and the lowest update rate.
Each point represents the median across trials for a complete one-second bin.
A sample that overlaps two bins contributes in proportion to the time it
overlaps each bin. The rate comes from application receipts observed by the
client, so it estimates delivery over time and includes receipt feedback
delay. The final goodput summary uses the server's measured delivery span.

`--detail-plots-dir DIR` writes the full set of per-metric and per-workload
figures. `--plot FILE --metric METRIC` selects one metric and adds numbered
sibling files when it needs more pages. Runs without interval samples can
still produce summary PNGs. With `--diagnostics`, the detailed report also
includes more custom sender charts for queues, retransmissions, datagrams,
and sampled send blockers.

## Sweep offered load and packet sizes

Repeat `--bulk-bytes`, `--flight-bytes`, or `--update-hz` to run combinations
of those settings. The flight cap limits application bytes awaiting receipts,
and the update rate controls scheduled unreliable offers. The runner skips cap
sweeps for baseline and update-rate sweeps for baseline and bulk, where those
settings do not change traffic.

```sh
# Expose packetization overhead without periodic updates.
python3 bench/run.py --binary build/bench-datagram/bench/transport_bench \
  --workload bulk --bulk-bytes 1170 --bulk-bytes 1171 \
  --repeats 3 --diagnostics --output output/bench/fragment-boundary.jsonl

# Measure the latency and goodput tradeoff under two concurrent clients.
python3 bench/run.py --binary build/bench-datagram/bench/transport_bench \
  --workload competing --bulk-bytes 1024 \
  --flight-bytes 65536 --flight-bytes 262144 --update-hz 60 \
  --repeats 3 --diagnostics --output output/bench/load-sweep.jsonl
```

Compare goodput with echo p99, scheduler misses, local queue refusals, and
observed outstanding bytes. More outstanding data with little extra goodput
and higher p99 points to queueing pressure. If goodput rises with the cap, both
metrics matter when choosing a cap. A higher update rate can expose scheduler
misses even when the updates that are sent have low RTT. The custom diagnostic
`offer_dgrams_per_bulk_mib` divides sender datagrams during the offer interval
by server bulk bytes including drain. It includes control traffic and is an
approximate packetization indicator for bulk trials.

## Run on a controlled network or the internet

1. Run the loopback matrix, then use separate machines on a LAN. For repeatable
   impairment, use a dedicated Linux link or network namespace in the test
   topology. For example, apply `tc qdisc replace dev veth-bench root netem
   delay 20ms 2ms loss 0.2% rate 25mbit` to the egress of a link shared by both
   flows. Apply a separate rule to the reverse path when needed. Remove the
   fixture with `tc qdisc del dev veth-bench root`. Record the direction and
   actual setup. See [tc netem](https://www.man7.org/linux/man-pages/man8/netem.8.html).
2. Build from the same revisions on both controlled WAN hosts. Bind the server
   to its test address. Restrict the listener to the test peers and use a
   private routed tunnel for the plaintext transports. Enter the tunnel MTU,
   server revision, host details, and path in your run metadata.
3. Keep endpoints and routing fixed while rotating the backend order. For
   remote servers, start a process per backend on its own port. For example:

   ```sh
   # On the server, using its tunnel IP.
   build/bench/bench/transport_bench server --backend custom --bind 10.8.0.2 --port 9500
   # On the client.
   python3 bench/run.py --binary build/bench/bench/transport_bench \
     --backend custom --remote custom=10.8.0.2:9500 --path wan-test-tunnel \
     --server-description 'server A, Linux arm64, same Release build, tunnel MTU 1420' \
     --workload mixed --repeats 5 --output output/bench/wan.jsonl
   ```

   For two physically separate senders, run `transport_bench client --workload
   competing --host 10.8.0.2 --port 9500 --trial-id wan-01 --flow 1` on
   the first and use `--flow 2` on the second with the same trial ID and
   workload settings. The server pairs their phases. Save both clients'
   one-line JSON outputs. The Python runner launches both clients on the
   machine where it runs, optionally with two `--sender-bind` addresses.
4. Capture a separate diagnostic trial when explaining a difference. Use a
   capture filter for the selected transport and port, record whether the capture is
   from the physical or tunnel interface, and associate the file with the run
   using `--artifact`. Compare isolated trials before interpreting results
   from a shared bottleneck. WAN results describe the observed path and time.

   ```sh
   tcpdump -i veth-bench -n -s 0 -w output/bench/custom-trial.pcap 'udp port 9500'
   tcpdump -i veth-bench -n -s 0 -w output/bench/tcp-trial.pcap 'tcp port 9500'
   ```

Start by validating the message counts and timing on loopback. Use controlled
loss and rate limits before using any metric to tune the protocol.
