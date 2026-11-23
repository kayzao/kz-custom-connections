# Custom protocol over UDP

```sh
cmake -S . -B build
cmake --build build
```

In one terminal, run `./build/receiver`. In another, run `./build/sender`. The
server keeps listening on `127.0.0.1:9000` and echoes each client's message.
Run the sender again or from a second terminal to use the same server socket.

To try it across a trusted LAN, run `./build/receiver 0.0.0.0` on the server or
pass its specific local IPv4 address. On another machine, run
`./build/sender 192.168.1.10 hello`, substituting the server's IPv4 address.
The server must be reachable on UDP port 9000. Stop the receiver with Ctrl+C.

`Endpoint::service_for()` drives the server's handshake and receives messages.
A peer handle identifies a remote IP and port and its session. Use the handle
from a message event to reply to that same peer. The handshake is unauthenticated,
and application messages use best-effort delivery.
