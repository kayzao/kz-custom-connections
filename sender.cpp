#include <array>
#include <cstdint>
#include <exception>
#include <iostream>

#include "connection.hpp"

int main() {
    try {
        // binds to random port
        Endpoint endpoint{0};
        const std::array<std::uint8_t, 2> payload{'h', 'i'};
        // sends to port 9000 given payload
        endpoint.send_to(9000, payload);

        auto reply_packet = endpoint.receive_for(std::chrono::seconds{1});
        if (!reply_packet) {
            std::cout << "No packet recieved in reply\n";
            return 0;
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
