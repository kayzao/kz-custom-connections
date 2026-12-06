#include "connection.hpp"
#include "packet.hpp"

#include <array>
#include <cerrno>
#include <cstddef>
#include <stdexcept>
#include <system_error>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

Endpoint::Endpoint(std::uint16_t local_port) {
    fd_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd_ < 0) {
        throw std::system_error(errno, std::generic_category(), "socket");
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(local_port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(fd_, reinterpret_cast<const sockaddr*>(&address),
             sizeof(address)) < 0) {
        const int error = errno;
        close(fd_);
        throw std::system_error(error, std::generic_category(), "bind");
    }
}

Endpoint::~Endpoint() {
    close(fd_);
}

ReceivedPacket Endpoint::receive() {
    // The 1,200-byte budget includes the sequence header.
    std::array<std::uint8_t, 1200> buffer;
    iovec bytes{buffer.data(), buffer.size()};
    msghdr message{};
    message.msg_iov = &bytes;
    message.msg_iovlen = 1;

    const auto received = recvmsg(fd_, &message, 0);
    if (received < 0) {
        throw std::system_error(errno, std::generic_category(), "recvmsg");
    }
    if ((message.msg_flags & MSG_TRUNC) != 0) {
        throw std::runtime_error("Datagram exceeds the 1200-byte demo limit");
    }

    const auto packet = decode_packet({buffer.data(), static_cast<std::size_t>(received)});
    if (!packet) {
        throw std::runtime_error("Datagram is shorter than the four-byte sequence header");
    }

    return ReceivedPacket{
        packet->sequence,
        std::vector<std::uint8_t>(packet->payload.begin(), packet->payload.end())
    };
}
