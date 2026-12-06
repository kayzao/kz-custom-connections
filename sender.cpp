/* Builds buffer, uses sendto() targetting 9000*/

#include <iostream>
#include <string>
#include <cstring>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>

#include "packet.hpp"

int main() {
    const int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
        return 1;
    }

    const std::uint32_t seqnum = 0x01020304;
    auto packet = encode_quad_in_arr(seqnum);

    packet.push_back('h');
    packet.push_back('i');
    

    // define destination ip/host
    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = htons(9000);
    destination.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    const auto sent = sendto(
        fd,
        packet.data(),
        packet.size(),
        0,
        reinterpret_cast<const sockaddr*>(&destination),
        sizeof(destination)
    );

    if (sent < 0) {
        perror("sendto");
    }

    close(fd);
}