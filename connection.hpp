#pragma once

#include "channel.hpp"

#include <chrono>
#include <compare>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

/**
 * Represents an IPv4 address with a 32-bit integer for the IP in host byte order and a 16-bit integer for the port. 
 * 
 * Includes a static method for parsing an IP address from a string and a method for converting the address to a string format, along with a default comparison operator.
 */
struct Ipv4Address
{
    std::uint32_t ip; // Host byte order.
    std::uint16_t port;

    static Ipv4Address parse(std::string_view ip, std::uint16_t port);
    std::string to_string() const;
    auto operator<=>(const Ipv4Address &) const = default;
};

/**
 * Represents a handle to a peer in the transport system, consisting of an IPv4 address and a local connection ID.
 */
struct PeerHandle
{
    Ipv4Address address;
    std::uint32_t local_cid;
    bool operator==(const PeerHandle &) const = default;
};

// Represents the reason for a peer disconnection in the transport system, with various enumerated values indicating specific causes.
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

struct PeerConnected
{
    PeerHandle peer;
};
struct MessageReceived
{
    PeerHandle peer;
    Channel channel;
    std::uint32_t packet_number;
    std::vector<std::uint8_t> payload;
};
struct PeerDisconnected
{
    PeerHandle peer;
    DisconnectReason reason;
    bool incomplete_receive;
};
using EndpointEvent = std::variant<PeerConnected, MessageReceived, PeerDisconnected>;

// Public API for the Application-driven, single-threaded UDP transport. service_for() drives all timers and I/O.
class Endpoint
{
public:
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
    // Starts a handshake. PeerConnected or PeerDisconnected reports its result.
    PeerHandle connect(Ipv4Address destination);
    // Returns false on send-queue backpressure. A true result means queued locally.
    bool send_message(PeerHandle peer, Channel channel, std::span<const std::uint8_t> payload);
    void disconnect(PeerHandle peer);
    // Services the endpoint by processing incoming datagrams, updating peer states, and generating events. It runs until the specified timeout is reached or an event occurs.
    std::optional<EndpointEvent> service_for(std::chrono::milliseconds timeout);

private:
    class Impl;
    // Holds the implementation details of the Endpoint class, including socket management, peer connections, and event handling.
    std::unique_ptr<Impl> impl_;
};
