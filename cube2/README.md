# Cube 2: Sauerbraten transport comparison

The optional build links this repository's UDP transport into the Sauerbraten
client and dedicated server. It intercepts the engine's game-connection calls
at build time, leaving the upstream checkout intact. `CUBE2_TRANSPORT` selects
`enet` (the default), `tcp`, or `custom` on both endpoints. The ENet option
calls the game's bundled ENet 1.3.17 directly.

The tested source is the [Sauerbraten SVN mirror at
`b6f40b3`](https://github.com/piernov/sauerbraten/tree/b6f40b3a1d93d91f75020076c19acc79e085d111).
It contains the game code and omits the `packages/` directory. The graphical
client needs the packages from a local Sauerbraten installation. The server
and scripted trial use a blank co-op edit session and need no game packages.

## Build and compare

From the custom transport repository:

```sh
git clone https://github.com/piernov/sauerbraten.git build/cube2-upstream
git -C build/cube2-upstream checkout b6f40b3a1d93d91f75020076c19acc79e085d111
cmake -S . -B build/cube2-transport -DCMAKE_BUILD_TYPE=Release \
  -DCUBE2_SOURCE_DIR="$PWD/build/cube2-upstream"
cmake --build build/cube2-transport --target cube2_server cube2_game_trial -j
python3 cube2/run.py \
  --server build/cube2-transport/cube2/cube2_server \
  --client build/cube2-transport/cube2/cube2_game_trial \
  --seconds 10 --repeats 5 --output output/bench/cube2-game-loopback.jsonl
```

The runner starts a fresh dedicated server on IPv4 loopback for each trial
with master registration disabled. Two scripted clients join and enter
co-op edit mode, send movement at 30 Hz each, and exercise Cube's normal
server relay. One client sends reliable chat events at 2 Hz and
application pings at 4 Hz. The runner rotates backend order between repeats
and writes one JSON line per trial to a new file.

- Movement and chat latency runs from a client offer to the other client's
  receipt after the game server relays it. The clients share one monotonic
  clock. Movement delivery includes the effects of Cube's world-state
  coalescing and transport delivery. A missing position can occur on TCP too.
- Ping latency is Cube's application ping round-trip time. Percentiles
  describe delivered samples. Each trial allows 500 ms after the last
  scheduled offer for outstanding messages to arrive.
- Client CPU covers the timed window plus drain for both scripted clients.
  Server CPU covers the dedicated process's lifetime, including setup.
  Setup time runs through both clients' game joins and the map selection.
- The loopback test uses two players, a blank map, and the host's default
  network conditions. It measures game networking for that workload.
  WAN latency, loss, rendering, and full matches require separate trials.

## Run a graphical session

Configure with `-DCUBE2_BUILD_CLIENT=ON` and build the `cube2_client` target.
The graphical build uses OpenGL and SDL2, SDL2_image, and SDL2_mixer. It uses
pkg-config for SDL by default and also accepts
`-DCUBE2_SDL_FRAMEWORK_DIR=/path/to/Frameworks` on macOS. The frameworks in the
tested upstream checkout are x86_64, so configure their build in a separate
directory with `-DCMAKE_OSX_ARCHITECTURES=x86_64`.

Run the dedicated server from a test directory with `updatemaster 0` in
`server-init.cfg`. Launch the client from the directory of an existing
Sauerbraten installation so it can find its game packages:

```sh
CUBE2_TRANSPORT=custom /path/to/build/cube2-transport/cube2/cube2_server -i127.0.0.1 -j28785 -m
CUBE2_TRANSPORT=custom /path/to/build/cube2-client/cube2/cube2_client
```

Enter `/connect 127.0.0.1 28785` in the game console. Use the same backend on
both endpoints. Alternate backends require direct IPv4 connections.
Server-info queries and other discovery code still use the game's original
sockets.

TCP carries all game channels over one ordered connection with
`TCP_NODELAY`. The custom wire-v6 backend uses one reliable ordered lane for flagged
game packets. The periodic client position bundle uses native
`UnreliableSequenced`, which filters late or duplicate sequences and queues
accepted snapshots in arrival order. Immediate position messages, independent updates, and server
relay batches use `UnreliableUnordered`. A server relay batch can cover
different players from the prior batch. Large unflagged packets use reliable
delivery. TCP and custom
currently accept game packets up to 256 KiB minus one byte. Larger map and
demo transfers need additional framing. The TCP adapter supports up to 64
connected peers. ENet bandwidth and throttle settings apply to the ENet
backend. The alternate backends use their own transport flow control.
