# Custom protocol over UDP

The current wire format is v0.2 (wire version `2`). It supports multiple IPv4
peers, four delivery modes, packet ACK ranges, reliable retries, receiver credit,
paced congestion control, and graceful close. See the [wire format and code
map](docs/current_protocol.md).

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

Run `./build/custom_server` in one terminal and `./build/custom_client` in
another. The client defaults to reliable ordered. Pass `ro`, `ru`, `uu`, or
`us` after the message to select a channel.

For a fixed, argument-free example, run `./build/simple_server` and
`./build/simple_client` in separate terminals. The client sends one message on
each channel. After receiving all four echoes, it sends a reliable shutdown
confirmation; the server then flushes and closes the connection gracefully.

```sh
./build/custom_client 127.0.0.1 hello ru
```

For a controlled LAN test, run `./build/custom_server 0.0.0.0` on the server
and substitute its IPv4 address in the client command. The server uses UDP
port `9000`. Both endpoints need the current wire format. This lab version
uses plaintext and an unauthenticated handshake.

The application starts a connection with `Endpoint::connect()`, waits for
`PeerConnected` via `service_for()`, and queues a message with `send_message()`.
Keep calling `service_for()` to drive I/O and timers. Taking a reliable
`MessageReceived` event returns its payload byte and slot credit to the peer.
