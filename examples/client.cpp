#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <string_view>

#include "connection.hpp"

int main(int argc, char *argv[])
{
    if (argc > 3)
    {
        std::cerr << "Usage: sender [server-ip [message]]\n";
        return 1;
    }

    try
    {
        const auto server = Ipv4Address::parse(argc > 1 ? argv[1] : "127.0.0.1", 9000);
        Endpoint endpoint{Ipv4Address::parse("0.0.0.0", 0)};
        const auto peer = endpoint.connect_to(server);
        const std::string_view message = argc > 2 ? argv[2] : "hi";
        endpoint.send_message(peer, {reinterpret_cast<const std::uint8_t *>(message.data()),
                                     message.size()});

        const auto reply = endpoint.service_for(std::chrono::seconds{1});
        if (!reply)
        {
            std::cerr << "Timed out waiting for a reply\n";
            return 1;
        }

        const auto &payload = std::get<MessageReceived>(*reply).packet.payload;
        std::cout << "received: ";
        if (!payload.empty())
        {
            std::cout.write(reinterpret_cast<const char *>(payload.data()),
                            static_cast<std::streamsize>(payload.size()));
        }
        std::cout << '\n';
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
