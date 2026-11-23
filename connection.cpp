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
#include <poll.h>

namespace {
constexpr std::size_t max_datagram_size = 1200;
constexpr std::size_t sequence_size = 4;
}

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

/**
 * Receives IPv4 message on given socket and returns the received packet
 */
ReceivedPacket Endpoint::receive() {
    // The 1,200-byte budget includes the sequence header.
    std::array<std::uint8_t, max_datagram_size> buffer;
    iovec bytes{buffer.data(), buffer.size()};

    // store source address
    sockaddr_in src{};
    src.sin_family = AF_INET;

    msghdr message{};
    message.msg_name = &src; // stores src address
    message.msg_namelen = sizeof(src);
    message.msg_iov = &bytes; // stores datagram bytes
    message.msg_iovlen = 1;

    const auto received = recvmsg(fd_, &message, 0);

    if (received < 0) {
        throw std::system_error(errno, std::generic_category(), "recvmsg");
    }
    if ((message.msg_flags & MSG_TRUNC) != 0) {
        throw std::runtime_error("Datagram exceeds the 1200-byte demo limit");
    }

    const auto packet = decode_payload({buffer.data(), static_cast<std::size_t>(received)});
    if (!packet) {
        throw std::runtime_error("Datagram is shorter than the four-byte sequence header");
    }

    return ReceivedPacket{
        packet->sequence,
        ntohs(src.sin_port),
        std::vector<std::uint8_t>(
            packet->payload.begin(),
            packet->payload.end()
        )
    };
}

/**
 * Receives IPv4 message on given socket and returns the received packet
 * Throws on timeout
 */
std::optional<ReceivedPacket> Endpoint::receive_for(std::chrono::milliseconds timeout) {
    if (timeout.count() < 0) {
        throw std::invalid_argument("timeout cannot be negative");
    }
    if (timeout.count() > std::numeric_limits<int>::max()) {
        throw std::invalid_argument("timeout is too large for poll");
    }

    pollfd socket_event{};
    socket_event.fd = fd_;
    socket_event.events = POLLIN;

    const int ready = poll(&socket_event, 1, static_cast<int>(timeout.count()));

    if (ready == 0) {
        // Timeout exceeded
        return std::nullopt;
    }
    if (ready < 0) {
        throw std::system_error(errno, std::generic_category(), "poll");
    }

    return receive();
}

/**
 * Auto encodes next seqnum and sends to given destination port on LOOPBACK_ADDR
 */
void Endpoint::send_to(std::uint16_t destination_port,
                       std::span<const std::uint8_t> payload) {
    if (payload.size() > max_datagram_size - sequence_size) {
        throw std::length_error("Payload exceeds the 1196-byte demo limit");
    }

    auto packet = encode_num_in_payload(next_sequence_);
    packet.insert(packet.end(), payload.begin(), payload.end());

    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = htons(destination_port);
    destination.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    const auto sent = sendto(
        fd_,
        packet.data(),
        packet.size(),
        0,
        reinterpret_cast<const sockaddr*>(&destination),
        sizeof(destination)
    );
    if (sent < 0) {
        throw std::system_error(errno, std::generic_category(), "sendto");
    }
    ++next_sequence_;
}
