#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

struct ReceivedPacket
{
    std::uint32_t sequence;
    std::uint16_t src_port;
    std::vector<std::uint8_t> payload;
};

class Endpoint
{
public:
    // Opens a UDP socket and binds it to the requested loopback port; 0 selects an OS-assigned port.
    explicit Endpoint(std::uint16_t local_port);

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

    // Sends application bytes to a loopback port with a sequence header.
    void send_to(std::uint16_t destination_port,
                 std::span<const std::uint8_t> payload);

    // Client side: waits for the server to acknowledge confirmation.
    void connect_to(std::uint16_t destination_port,
                    std::chrono::milliseconds timeout = std::chrono::seconds{1});

    // Server side: waits for a client handshake and returns its source port.
    std::uint16_t accept(std::chrono::milliseconds timeout = std::chrono::seconds{10});

    // Sends application data to the established peer; throws if not connected or too large.
    void send_message(std::span<const std::uint8_t> payload);

    // Waits for a data message from the established peer; returns nullopt on timeout.
    std::optional<ReceivedPacket> receive_message_for(std::chrono::milliseconds timeout);

private:
    struct Peer
    {
        std::uint16_t port;
        std::uint32_t handshake_id;
        std::uint32_t session;
        bool accepted;
    };

    // Receives until a deadline, skipping malformed datagrams.
    std::optional<ReceivedPacket> receive_until(std::chrono::steady_clock::time_point deadline);

    int fd_ = -1;
    std::uint32_t next_sequence_ = 0;
    std::optional<Peer> peer_;
};
