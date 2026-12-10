#include "connection.hpp"
#include "demo_config.hpp"

#include <chrono>
#include <exception>
#include <iostream>

using namespace std::chrono_literals;

namespace
{
    constexpr auto echo_and_close_timeout = 45s; // Allow time for handshake, message recovery, and directional close.
    constexpr std::string_view default_message = "hi"; // Payload for an argument-free demo run.
    constexpr std::string_view default_channel_name = "ro"; // Use reliable ordered delivery by default.
}

int main(int argc, char *argv[])
{
    if (argc > 4)
    {
        std::cerr << "Usage: custom_client [server-ip [message [ro|ru|uu|us]]]\n";
        return 1;
    }
    try
    {
        const std::string_view name = argc > 3 ? argv[3] : default_channel_name;
        Channel channel = Channel::ReliableOrdered;
        if (name == "ru") channel = Channel::ReliableUnordered;
        else if (name == "uu") channel = Channel::UnreliableUnordered;
        else if (name == "us") channel = Channel::UnreliableSequenced;
        else if (name != default_channel_name) throw std::invalid_argument("unknown channel");

        Endpoint endpoint{Ipv4Address::parse(demo::any_local_ip, demo::ephemeral_port)};
        const auto peer = endpoint.connect(Ipv4Address::parse(argc > 1 ? argv[1] : demo::loopback_ip, demo::server_port));
        const std::string_view message = argc > 2 ? argv[2] : default_message;
        bool received = false;
        bool input_closed = false;
        const auto deadline = std::chrono::steady_clock::now() + echo_and_close_timeout;
        while (std::chrono::steady_clock::now() < deadline)
        {
            const auto event = endpoint.service_for(demo::service_interval);
            if (!event) continue;
            if (std::holds_alternative<PeerConnected>(*event))
            {
                // The client can queue data after ACCEPT. The transport attaches proof until confirmed.
                if (!endpoint.send_message(peer, channel, {reinterpret_cast<const std::uint8_t *>(message.data()), message.size()}))
                    throw std::runtime_error("send queue full");
                // FIN says no more requests are coming. Keep receiving the server's echo direction.
                endpoint.finish_sending(peer);
            }
            else if (const auto *reply = std::get_if<MessageReceived>(&*event))
            {
                std::cout << "received: ";
                std::cout.write(reinterpret_cast<const char *>(reply->payload.data()),
                                static_cast<std::streamsize>(reply->payload.size()));
                std::cout << '\n';
                received = true;
            }
            else if (std::holds_alternative<PeerInputClosed>(*event))
            {
                input_closed = true;
            }
            else if (const auto *closed = std::get_if<PeerDisconnected>(&*event))
            {
                if (received && input_closed && closed->reason == DisconnectReason::None) return 0;
                std::cerr << disconnect_reason_name(closed->reason) << '\n';
                return 1;
            }
        }
        std::cerr << "Timed out waiting for an echo and close\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
    }
    return 1;
}
