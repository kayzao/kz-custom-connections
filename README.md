# Custom protocol over UDP

Build the library, client, server, and tests with:

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

In one terminal, run `./build/custom_server`. In another, run
`./build/custom_client`. The server listens on `127.0.0.1:9000` and echoes each
client message. Run another client to open an independent peer session.

For a trusted LAN test, start `./build/custom_server 0.0.0.0` on the server. On
a client machine, run `./build/custom_client 192.168.1.10 hello`, substituting
the server's IPv4 address. The server must be reachable on UDP port 9000.

`Endpoint::service_for()` drives handshakes and message delivery on the shared
server socket. The handshake is unauthenticated, and application messages use
best-effort delivery.

`handshake_restart` simulates a server restart between CONNECT and CONFIRM. It
replays the stale confirmation, checks that it cannot establish a peer, then
completes a fresh handshake using a new server session ID.
