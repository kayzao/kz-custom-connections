#include "connection.hpp"
#include "demo_config.hpp"

#include <exception>
#include <iostream>
#include <string_view>
#include <vector>

int main()
{
    try
    {
        // Bind only to loopback so this no-argument teaching example stays local.
        Endpoint endpoint{Ipv4Address::parse(demo::loopback_ip, demo::server_port), Endpoint::Mode::Server};
        std::cout << "Listening on " << endpoint.local_address().to_string() << '\n';

        while (true)
        {
            const auto event = endpoint.service_for(demo::service_interval);
            if (!event)
                continue;

            if (const auto *connected = std::get_if<PeerConnected>(&*event))
            {
                std::cout << "Client connected from " << connected->peer.address.to_string() << '\n';
            }
            else if (const auto *message = std::get_if<MessageReceived>(&*event))
            {
                std::cout << "received: ";
                std::cout.write(reinterpret_cast<const char *>(message->payload.data()),
                                static_cast<std::streamsize>(message->payload.size()));
                std::cout << '\n';

                // Prefix the echo while preserving its original delivery channel.
                constexpr std::string_view response_prefix = "server: ";
                std::vector<std::uint8_t> response(response_prefix.begin(), response_prefix.end());
                response.insert(response.end(), message->payload.begin(), message->payload.end());
                if (!endpoint.send_message(message->peer, message->channel, response))
                    std::cerr << "Echo queue is full\n";
            }
            else if (const auto *eof = std::get_if<PeerInputClosed>(&*event))
            {
                // All ready messages have already passed through the echo handler.
                endpoint.finish_sending(eof->peer);
            }
            else if (const auto *closed = std::get_if<PeerDisconnected>(&*event))
            {
                std::cout << "Client disconnected (" << disconnect_reason_name(closed->reason) << ")\n";
            }
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
