#pragma once

#include <cstdint>
#include <vector>

struct ReceivedPacket {
    std::uint32_t sequence;
    std::vector<std::uint8_t> payload;
};

class Endpoint {
public:
    explicit Endpoint(std::uint16_t local_port);
    ~Endpoint();

    // disables copying (deletes copy constructor and copy assignment op)
    Endpoint(const Endpoint&) = delete;
    Endpoint& operator=(const Endpoint&) = delete;

    // Blocks for one datagram and returns an owning copy of its payload.
    // Throws on a socket error or an invalid datagram.
    ReceivedPacket receive();

private:
    int fd_ = -1;
};
