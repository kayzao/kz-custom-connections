// Receive and print one UDP datagram on loopback port 9000.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <span>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include "packet.hpp"

int main() {
    const int fd = socket(AF_INET, SOCK_DGRAM, 0);

    if (fd < 0) {
        perror("socket");
        return 1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(9000);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) < 0) {
        perror("bind");
        close(fd);
        return 1;
    }

    // The demo's 1,200-byte UDP payload budget includes the sequence header.
    std::array<std::uint8_t, 1200> buffer;

    // iovec: memory region containing buffer
    iovec bytes{buffer.data(), buffer.size()};
    // msghdr: header passed to recvmsg
    msghdr message{};
    message.msg_iov = &bytes;
    message.msg_iovlen = 1;

    const auto received = recvmsg(fd, &message, 0);
    if (received < 0) {
        perror("recvmsg");
        close(fd);
        return 1;
    }
    close(fd);

    if ((message.msg_flags & MSG_TRUNC) != 0) {
        std::cerr << "Datagram exceeds the 1200-byte demo limit\n";
        return 1;
    }

    const auto datagram = std::span<const std::uint8_t>{
        buffer.data(), static_cast<std::size_t>(received)
    };
    const auto packet = decode_packet(datagram);
    if (!packet) {
        std::cerr << "Datagram is shorter than the four-byte sequence header\n";
        return 1;
    }

    std::cout << "sequence: 0x" << std::hex << packet->sequence << '\n';
    std::cout << "payload: ";
    std::cout.write(reinterpret_cast<const char*>(packet->payload.data()),
                    static_cast<std::streamsize>(packet->payload.size()));
    std::cout << '\n';
}
