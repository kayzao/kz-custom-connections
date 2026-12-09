#include "connection.hpp"
#include "demo_config.hpp"

#include <exception>
#include <iostream>
#include <string_view>

namespace
{
    constexpr std::string_view done_message = "done"; // Matches the client's application-level shutdown confirmation.
}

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
                const std::string_view payload{reinterpret_cast<const char *>(message->payload.data()), message->payload.size()};
                if (message->channel == Channel::ReliableOrdered && payload == done_message)
                {
                    std::cout << "Received shutdown confirmation; flushing and closing\n";
                    endpoint.disconnect(message->peer);
                    continue;
                }

                std::cout << "Received: ";
                std::cout.write(reinterpret_cast<const char *>(message->payload.data()),
                                static_cast<std::streamsize>(message->payload.size()));
                std::cout << '\n';

                // Echo the payload on the same channel so the demo shows all four delivery modes.
                if (!endpoint.send_message(message->peer, message->channel, message->payload))
                    std::cerr << "Echo queue is full\n";
            }
            else
            {
                const auto &closed = std::get<PeerDisconnected>(*event);
                std::cout << "Client disconnected (" << disconnect_reason_name(closed.reason) << ")\n";
            }
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
