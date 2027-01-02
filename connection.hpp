#pragma once

#include "channel.hpp"

#include <chrono>
#include <compare>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

/** IPv4 address and UDP port, with the IP stored as a host-byte-order integer. */
struct Ipv4Address
{
    std::uint32_t ip; /// IPv4 address in host byte order.
    std::uint16_t port; /// UDP port in host byte order.

    static Ipv4Address parse(std::string_view ip, std::uint16_t port);
    std::string to_string() const;
    auto operator<=>(const Ipv4Address &) const = default;
};

/** Stable application handle identifying a peer by its pinned address and local CID. */
struct PeerHandle
{
    Ipv4Address address; /// Remote IPv4 address and port associated with this peer.
    std::uint32_t local_cid; /// Local connection ID used to route packets to the peer.
    bool operator==(const PeerHandle &) const = default;
};

/** Reasons reported when a peer disconnects or the transport fails. */
enum class DisconnectReason : std::uint16_t
{
    None,
    HandshakeTimeout,
    IdleTimeout,
    DeliveryTimeout,
    QueueTimeout,
    FlushTimeout,
    CloseTimeout,
    Protocol,
    FlowControl,
    ResourceLimit,
    PathMtuTooSmall,
    NumberExhausted,
    PeerClosedDuringFlush,
    RemoteError,
    SocketError
};
// Returns a human-readable string describing the given disconnect reason.
std::string_view disconnect_reason_name(DisconnectReason reason);

/** Endpoint event emitted when the handshake has established a peer. */
struct PeerConnected
{
    PeerHandle peer; /// Handle for the newly connected peer.
};
/** Endpoint event containing one message delivered by the peer's selected channel. */
struct MessageReceived
{
    PeerHandle peer; /// Peer that delivered the message.
    Channel channel; /// Channel and its delivery semantics.
    std::uint32_t packet_number; /// Packet number that carried the message.
    std::vector<std::uint8_t> payload; /// Owned application payload bytes.
};
/** Endpoint event emitted when a peer finishes or fails its connection. */
// All preceding reliable messages in this direction have been delivered as events.
struct PeerInputClosed
{
    PeerHandle peer;
};

struct PeerDisconnected
{
    PeerHandle peer; /// Disconnected peer handle.
    DisconnectReason reason; /// Graceful-close or failure reason.
    bool incomplete_receive; /// Whether an ordered reliable receive gap remained unresolved.
};
/** Event alternatives returned by Endpoint::service_for(). */
using EndpointEvent = std::variant<PeerConnected, MessageReceived, PeerDisconnected, PeerInputClosed>;

/** Current limiting condition for queued application data, sampled on the endpoint thread. */
enum class SendBlocker { None, FlowCredit, CongestionWindow, Pacing, Socket };

struct PeerSendStatistics
{
    std::uint64_t udp_datagrams_sent = 0; ///< Successful UDP submissions, including control-only packets.
    std::uint64_t udp_payload_bytes_sent = 0; /// Protocol bytes accepted by the socket, excluding IP and UDP headers.
    std::uint64_t reliable_frames_retransmitted = 0; /// Repeated DATA and FRAGMENT transmissions, including probes.
    std::size_t retained_payload_bytes = 0; /// Queued payloads plus reliable payloads retained through ACK.
    std::size_t retained_messages = 0;
    SendBlocker blocker = SendBlocker::None;
};

// Public API for the Application-driven, single-threaded UDP transport. service_for() drives all timers and I/O.
class Endpoint
{
public:
    /** Endpoint role; clients initiate connections and servers accept CONNECT packets. */
    enum class Mode
    {
        Client,
        Server
    };
    explicit Endpoint(Ipv4Address local, Mode mode = Mode::Client);
    ~Endpoint();

    Endpoint(const Endpoint &) = delete;
    Endpoint &operator=(const Endpoint &) = delete;

    Ipv4Address local_address() const;
    // Intializes a peer with the given Ipv4 (does not send message, use `service_for`).
    PeerHandle connect(Ipv4Address destination);
    // Returns false on send-queue backpressure. A true result means queued locally.
    bool send_message(PeerHandle peer, Channel channel, std::span<const std::uint8_t> payload);
    // Flush this sending direction and keep receiving until the peer finishes its own.
    void finish_sending(PeerHandle peer);
    void disconnect(PeerHandle peer);
    // Optional diagnostics. Reset cumulative counters before sampling.
    void enable_send_statistics(PeerHandle peer);
    PeerSendStatistics send_statistics(PeerHandle peer) const;
    // Services the endpoint by processing incoming datagrams, updating peer states, and generating events. It runs until the specified timeout is reached or an event occurs.
    // Per peer, serve at most four consecutive updates while reliable messages are ready.
    std::optional<EndpointEvent> service_for(std::chrono::milliseconds timeout);

    // These service calls filter message events only. Both still drive I/O and return lifecycle
    // events. Drain both classes to release reliable credit and allow close events to surface.
    std::optional<EndpointEvent> take_reliable(std::chrono::milliseconds timeout = {});
    std::optional<EndpointEvent> take_unreliable(std::chrono::milliseconds timeout = {});

private:
    class Impl;
    // Holds the implementation details of the Endpoint class, including socket management, peer connections, and event handling.
    std::unique_ptr<Impl> impl_;
};
