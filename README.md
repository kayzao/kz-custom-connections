# Custom protocol over UDP

This repository contains a C++20 transport library over IPv4 UDP. The current
wire format is version `6`. It supports multiple peers, four delivery modes,
packet ACK ranges, reliable retries, receiver credit, paced congestion control,
reliable message fragmentation with byte-offset slices, and directional
graceful close. See [the current protocol guide](docs/current_protocol.md) for
the wire format and code map.

## Build and run

Build with CMake from the repository root:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Start the server and client in separate terminals:

```sh
./build/custom_server
./build/custom_client 127.0.0.1 hello ro
```

The client accepts `ro`, `ru`, `uu`, or `us` after the message to select a
delivery channel. For an argument-free example, run `./build/simple_server`
and `./build/simple_client` in separate terminals. The client sends a message
on each channel and gracefully finishes its sending direction. The server
echoes received messages and finishes its sending direction after receiving
`PeerInputClosed`. Unreliable echoes are best effort.

For a controlled LAN test, run `./build/custom_server 0.0.0.0` on the server.
The server listens on UDP port `9000`. Use its IPv4 address as the client's
host. Both endpoints must use the same wire version. The protocol currently
uses plaintext and an unauthenticated handshake, so use it only on trusted
test networks.

The application starts a connection with `Endpoint::connect()`, waits for
`PeerConnected` through `service_for()`, and queues messages with
`send_message()`. Continue calling `service_for()` to drive I/O and timers.
Taking a reliable `MessageReceived` event returns its byte and message credit
to the peer. Reliable messages may be up to 256 KiB, subject to peer credit.
Unreliable messages must fit in one datagram. UDP payloads are capped at 1,200
bytes.

By default, each peer delivers up to four consecutive unreliable messages
before a waiting reliable message. The two unreliable channels alternate when both
have data, preserving FIFO order within each channel. Each has 128 slots.
Each full queue drops its oldest entry to admit a new arrival. Sequenced
updates must pass sequence validation before eviction. To select a class, call
`Endpoint::take_reliable()` or `Endpoint::take_unreliable()`. Both are
nonblocking by default and accept the same millisecond timeout as
`service_for()`. Both return optional endpoint events, including lifecycle
events. Poll both classes or resume `service_for()` to avoid starving the
other class and delaying close notifications.

## Benchmarks

The optional benchmark compares the custom transport with TCP, ENet,
GameNetworkingSockets, and QUIC on shared application workloads. It supports
`baseline`, `bulk`, `mixed`, and two-flow `competing` workloads. The benchmark
runner and report scripts are Python 3 programs. The C++ benchmark binary runs
the timed workload.

Build the custom and TCP benchmarks in Release mode:

```sh
cmake -S . -B build/bench -DCMAKE_BUILD_TYPE=Release -DBUILD_BENCHMARKS=ON
cmake --build build/bench --target transport_bench -j
```

Run all default workloads with three repeats and summarize the JSONL results:

```sh
python3 bench/run.py --binary build/bench/bench/transport_bench \
  --output output/bench/custom-loopback.jsonl --repeats 3
python3 bench/report.py output/bench/custom-loopback.jsonl \
  --csv output/bench/custom-summary.csv
```

Pass `--backend tcp` to run plaintext TCP, or pass `--backend custom --backend tcp`
to compare both. TCP uses one connection per client and sends bulk data and
small updates on the same ordered stream. The runner defaults to `custom`.

Enable ENet, GameNetworkingSockets, and QUIC at configure time. Their source dependencies are
fetched by CMake. GameNetworkingSockets needs OpenSSL and Protobuf. QUIC uses
Picoquic and needs a PEM certificate and key for the server plus a trust file
for the client. See [the benchmark runbook](docs/benchmark_plan.md) for full
setup, remote-host instructions, and certificate creation.

```sh
cmake -S . -B build/bench-all -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_BENCHMARKS=ON -DBENCH_ENET=ON -DBENCH_GNS=ON -DBENCH_QUIC=ON
cmake --build build/bench-all --target transport_bench -j
```

For QUIC, pass `--quic-cert`, `--quic-key`, and `--quic-trust` to `bench/run.py`.
Add one `--backend` per comparison. The runner rotates their order between repeats.

Useful runner options include:

- `--workload baseline|bulk|mixed|competing`, repeatable to select workloads.
- `--bulk-bytes N`, repeatable to sweep application message sizes.
- `--flight-bytes N`, repeatable to sweep the application bulk backlog cap.
- `--update-hz N`, repeatable to sweep the update offer rate.
- `--duration-ms N` and `--warmup-ms N` to set measurement and warmup time.
- `--repeats N` to set trial count. The default is three.
- `--diagnostics` to collect extra custom-sender queue and packet counters.
- `--path LABEL`, `--remote BACKEND=IP:PORT`, and `--server-description TEXT`
  when using remote servers.

For example, compare two fragment-boundary message sizes and sweep competing
load by backlog cap and update rate:

```sh
python3 bench/run.py --binary build/bench-all/bench/transport_bench \
  --workload bulk --bulk-bytes 1170 --bulk-bytes 1171 --repeats 3 \
  --diagnostics --output output/bench/fragment-boundary.jsonl
python3 bench/run.py --binary build/bench-all/bench/transport_bench \
  --workload competing --bulk-bytes 1024 \
  --flight-bytes 65536 --flight-bytes 262144 \
  --update-hz 60 --update-hz 120 --repeats 3 --diagnostics --plots-dir\
  --output output/bench/competing-load.jsonl
python3 bench/report.py output/bench/competing-load.jsonl \
  --csv output/bench/competing-load.csv
```

```sh
python3 bench/run.py --binary build/bench-all/bench/transport_bench \
  --backend custom --backend tcp --backend enet --backend gns --backend quic \
  --quic-cert output/bench/tls/cert.pem \
  --quic-key output/bench/tls/key.pem \
  --quic-trust output/bench/tls/cert.pem \
  --output output/bench/all-protocols.jsonl --repeats 3 --sample-ms 250 --diagnostics
```

The runner appends JSONL records. Generate a compact PNG overview for goodput, latency,
delivery, and CPU time with Matplotlib installed in
your Python environment.

```sh
python3 bench/report.py output/bench/all-protocols.jsonl \
  --plots-dir output/bench/all-protocols-png
```

Pass multiple JSONL paths to compare saved runs. Add `--sample-ms 250` to
`bench/run.py` to record samples for the median throughput-per-second chart. Add `--diagnostics` for
custom sender plots such as queue retention, datagrams, retransmissions, and
time spent waiting on flow credit, congestion, pacing, or the socket. Use
`--detail-plots-dir DIR` for the full chart set. See the
[benchmark runbook](docs/benchmark_plan.md#generate-png-reports) for details.

## Cube 2: Sauerbraten

The optional [Cube 2 integration](cube2/README.md) builds the Sauerbraten
dedicated server and graphical client with selectable ENet, TCP, and custom
transports. A scripted two-client trial measures movement relay, reliable
chat delivery, and game ping against the dedicated server.
