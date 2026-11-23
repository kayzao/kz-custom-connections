// Receive and print one UDP datagram on loopback port 9000.

#include <exception>
#include <iostream>
#include <vector>

#include "connection.hpp"

// Accepts one client, receives its message, prefixes it, and sends it back.
int main() {
    try {
        // declares an endpoint binded to 9000
        Endpoint endpoint{9000};
        const auto peer_port = endpoint.accept();
        std::cout << "Connected peer on port " << peer_port << '\n';
        const auto message = endpoint.receive_message_for(std::chrono::seconds{5});
        if (!message) {
            std::cerr << "Timed out waiting for a message\n";
            return 1;
        }
        const auto& packet = *message;

        std::cout << "sequence: 0x" << std::hex << packet.sequence << '\n';
        std::cout << "source port:" << std::hex << packet.src_port << '\n';
        std::cout << "payload: ";
        if (!packet.payload.empty()) {
            std::cout.write(reinterpret_cast<const char*>(packet.payload.data()),
                            static_cast<std::streamsize>(packet.payload.size()));
        }
        std::cout << '\n';

        constexpr char reply_prefix[] = "received: ";
        std::vector<std::uint8_t> reply_payload(
            reply_prefix,
            reply_prefix + sizeof(reply_prefix) - 1
        );
        reply_payload.insert(
            reply_payload.end(),
            packet.payload.begin(),
            packet.payload.end()
        );

        std::cout << "replying to source...\n";
        endpoint.send_message(reply_payload);

    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
