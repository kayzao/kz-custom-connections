#pragma once

#include <chrono>
#include <compare>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

struct Ipv4Address
{
    std::uint32_t ip; // Host byte order.
    std::uint16_t port;

    static Ipv4Address parse(std::string_view ip, std::uint16_t port);
    std::string to_string() const;
    auto operator<=>(const Ipv4Address &) const = default;
};

struct ReceivedPacket
{
    std::uint32_t sequence;
    Ipv4Address source;
    std::vector<std::uint8_t> payload;
};

// Contains peer's Ipv4 Address and the session id, used for returning to caller public details
struct PeerHandle
{
    Ipv4Address address;
    std::uint32_t session;
};

struct PeerConnected
{
    PeerHandle peer;
};

struct MessageReceived
{
    PeerHandle peer;
    ReceivedPacket packet;
};

using EndpointEvent = std::variant<PeerConnected, MessageReceived>;

class Endpoint
{
public:
    enum class Mode { Client, Server };

    // Binds a local IPv4 address. Port 0 lets the OS choose a port.
    explicit Endpoint(Ipv4Address local, Mode mode = Mode::Client);

    // Closes the socket owned by this endpoint.
    ~Endpoint();

    // disables copying (deletes copy constructor and copy assignment op)
    Endpoint(const Endpoint &) = delete;
    Endpoint &operator=(const Endpoint &) = delete;

    // Blocks for one datagram and returns an owning copy of its payload.
    // Throws on a socket error or an invalid datagram.
    ReceivedPacket receive();

    // Returns nullopt on timeout. Socket and invalid datagram errors throw.
    std::optional<ReceivedPacket> receive_for(std::chrono::milliseconds timeout);

    // Sends a sequence-numbered datagram without establishing a session.
    void send_to(Ipv4Address destination,
                 std::span<const std::uint8_t> payload);

    // Client side: waits for the server to acknowledge confirmation.
    PeerHandle connect_to(Ipv4Address destination,
                          std::chrono::milliseconds timeout = std::chrono::seconds{1});

    // Sends application data to the established peer; throws if not connected or too large.
    void send_message(PeerHandle peer, std::span<const std::uint8_t> payload);

    // Drives handshakes and data delivery on the shared socket. Returns nullopt on timeout.
    std::optional<EndpointEvent> service_for(std::chrono::milliseconds timeout);

private:
    /**
     * Represents a peer connection, containing unique handshake_id, session identifier, bool `established` to indicate connection status, and a time_point for tracking when the connection expires. 
     */    
    struct Peer
    {
        std::uint32_t handshake_id;
        std::uint32_t session;
        bool established;
        std::chrono::steady_clock::time_point expires_at;
    };

    // Receives until a deadline, skipping malformed datagrams.
    std::optional<ReceivedPacket> receive_until(std::chrono::steady_clock::time_point deadline);

    int fd_ = -1;
    Mode mode_;
    std::uint32_t next_sequence_ = 0;
    // Mapping for each connection, Address:Port to connection state
    std::map<Ipv4Address, Peer> peers_;
};
