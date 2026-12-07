#include <chrono>
#include <exception>
#include <iostream>

#include "connection.hpp"

int main(int argc, char *argv[])
{
    if (argc > 2)
    {
        std::cerr << "Usage: receiver [bind-ip]\n";
        return 1;
    }

    try
    {
        const auto local = Ipv4Address::parse(argc > 1 ? argv[1] : "127.0.0.1", 9000);
        Endpoint endpoint{local, Endpoint::Mode::Server};
        std::cout << "Listening on " << local.to_string() << std::endl;

        while (true)
        {
            const auto event = endpoint.service_for(std::chrono::seconds{1});
            if (!event)
            {
                continue;
            }
            if (const auto *connected = std::get_if<PeerConnected>(&*event))
            {
                std::cout << "Connected peer " << connected->peer.address.to_string() << std::endl;
                continue;
            }

            const auto &message = std::get<MessageReceived>(*event);
            const auto &packet = message.packet;
            std::cout << packet.source.to_string() << " sequence " << packet.sequence << std::endl;
            endpoint.send_message(message.peer, packet.payload);
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
