#include "connection.hpp"
#include "demo_config.hpp"

#include <exception>
#include <iostream>

int main(int argc, char *argv[])
{
    if (argc > 2)
    {
        std::cerr << "Usage: custom_server [bind-ip]\n";
        return 1;
    }
    try
    {
        Endpoint endpoint{Ipv4Address::parse(argc > 1 ? argv[1] : demo::loopback_ip, demo::server_port), Endpoint::Mode::Server};
        std::cout << "Listening on " << endpoint.local_address().to_string() << std::endl;
        for (;;)
        {
            const auto event = endpoint.service_for(demo::service_interval);
            if (!event) continue;
            if (const auto *connected = std::get_if<PeerConnected>(&*event))
                std::cout << "Connected " << connected->peer.address.to_string() << std::endl;
            else if (const auto *message = std::get_if<MessageReceived>(&*event))
            {
                if (!endpoint.send_message(message->peer, message->channel, message->payload))
                    std::cerr << "Echo send queue full for " << message->peer.address.to_string() << '\n';
            }
            else
            {
                const auto &closed = std::get<PeerDisconnected>(*event);
                std::cout << "Closed " << closed.peer.address.to_string() << " ("
                          << disconnect_reason_name(closed.reason) << ')' << std::endl;
            }
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
