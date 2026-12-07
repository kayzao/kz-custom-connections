#include <array>
#include <cstdint>
#include <exception>
#include <iostream>

#include "connection.hpp"

// Connects to the loopback receiver, sends "hi", and prints its reply.
int main() {
    try {
        // binds to random port
        Endpoint endpoint{0};
        const std::array<std::uint8_t, 2> payload{'h', 'i'};
        endpoint.connect_to(9000);
        endpoint.send_message(payload);

        auto reply_packet = endpoint.receive_message_for(std::chrono::seconds{1});
        if (!reply_packet) {
            std::cerr << "Timed out waiting for a reply\n";
            return 1;
        }
        if (!reply_packet->payload.empty()) {
            std::cout.write(reinterpret_cast<const char*>(reply_packet->payload.data()),
                            static_cast<std::streamsize>(reply_packet->payload.size()));
        }
        std::cout << std::endl;

    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
