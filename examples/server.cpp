#include "connection.hpp"
#include "demo_config.hpp"

#include <exception>
#include <iostream>
#include <string_view>
#include <vector>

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
                std::cout << "received: ";
                std::cout.write(reinterpret_cast<const char *>(message->payload.data()),
                                static_cast<std::streamsize>(message->payload.size()));
                std::cout << '\n';

                constexpr std::string_view response_prefix = "server: ";
                std::vector<std::uint8_t> response(response_prefix.begin(), response_prefix.end());
                response.insert(response.end(), message->payload.begin(), message->payload.end());
                if (!endpoint.send_message(message->peer, message->channel, response))
                    std::cerr << "Echo send queue full for " << message->peer.address.to_string() << '\n';
            }
            else if (const auto *input_closed = std::get_if<PeerInputClosed>(&*event))
            {
                // The peer has flushed its requests. Finish the echo direction after queued echoes drain.
                endpoint.finish_sending(input_closed->peer);
            }
            else if (const auto *closed = std::get_if<PeerDisconnected>(&*event))
            {
                std::cout << "Closed " << closed->peer.address.to_string() << " ("
                          << disconnect_reason_name(closed->reason) << ')' << std::endl;
            }
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
