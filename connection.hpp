#pragma once

#include <cstdint>
#include <span>
#include <vector>

struct ReceivedPacket {
    std::uint32_t sequence;
    std::uint16_t src_port;
    std::vector<std::uint8_t> payload;
};

class Endpoint {
public:
    // binds to given port on LOOPBACK_ADDR
    explicit Endpoint(std::uint16_t local_port);
    ~Endpoint();

    // disables copying (deletes copy constructor and copy assignment op)
    Endpoint(const Endpoint&) = delete;
    Endpoint& operator=(const Endpoint&) = delete;

    // Blocks for one datagram and returns an owning copy of its payload.
    // Throws on a socket error or an invalid datagram.
    ReceivedPacket receive();

    // Blocks for one datagram and returns and owning copy of its payload.
    // Throws on a socket error, invalid datagram, or timeout
    std::optional<ReceivedPacket> receive_for(std::chrono::milliseconds timeout);

    // Sends application bytes to a loopback port with a sequence header.
    void send_to(std::uint16_t destination_port,
                 std::span<const std::uint8_t> payload);

private:
    int fd_ = -1;
    std::uint32_t next_sequence_ = 0;
};
