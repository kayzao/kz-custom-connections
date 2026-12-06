// Receive and print one UDP datagram on loopback port 9000.

#include <exception>
#include <iostream>

#include "connection.hpp"

int main() {
    try {
        Endpoint endpoint{9000};
        const auto packet = endpoint.receive();

        std::cout << "sequence: 0x" << std::hex << packet.sequence << '\n';
        std::cout << "payload: ";
        if (!packet.payload.empty()) {
            std::cout.write(reinterpret_cast<const char*>(packet.payload.data()),
                            static_cast<std::streamsize>(packet.payload.size()));
        }
        std::cout << '\n';
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
