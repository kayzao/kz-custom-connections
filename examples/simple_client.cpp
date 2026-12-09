#include "connection.hpp"
#include "demo_config.hpp"

#include <array>
#include <chrono>
#include <exception>
#include <iostream>
#include <string_view>

using namespace std::chrono_literals;

namespace
{
    constexpr auto demo_timeout = 15s; // Bound how long the example waits for the echo.

    struct ChannelMessage
    {
        Channel channel;
        std::string_view label;
        std::string_view text;
    };

    constexpr std::array demo_messages{
        ChannelMessage{Channel::ReliableOrdered, "reliable ordered", "Hello on reliable ordered"},
        ChannelMessage{Channel::ReliableUnordered, "reliable unordered", "Hello on reliable unordered"},
        ChannelMessage{Channel::UnreliableUnordered, "unreliable unordered", "Hello on unreliable unordered"},
        ChannelMessage{Channel::UnreliableSequenced, "unreliable sequenced", "Hello on unreliable sequenced"},
    };
}

int main()
{
    try
    {
        Endpoint endpoint{Ipv4Address::parse(demo::any_local_ip, demo::ephemeral_port)};
        const auto peer = endpoint.connect(Ipv4Address::parse(demo::loopback_ip, demo::server_port));
        const auto deadline = std::chrono::steady_clock::now() + demo_timeout;
        std::array<bool, demo_messages.size()> echoed{};
        bool messages_sent = false;

        while (std::chrono::steady_clock::now() < deadline)
        {
            const auto event = endpoint.service_for(demo::service_interval);
            if (!event)
                continue;

            // Checks if event is variant PeerConnected
            if (std::holds_alternative<PeerConnected>(*event))
            {
                // Send only after the handshake reports that the peer is connected.
                if (!messages_sent)
                {
                    for (const auto &item : demo_messages)
                    {
                        const auto *begin = reinterpret_cast<const std::uint8_t *>(item.text.data());
                        if (!endpoint.send_message(peer, item.channel, {begin, item.text.size()}))
                            throw std::runtime_error("send queue is full");
                        std::cout << "Sent on " << item.label << ": " << item.text << '\n';
                    }
                    // The server can still send echoes after receiving our FIN.
                    endpoint.finish_sending(peer);
                    messages_sent = true;
                }
            }
            else if (const auto *message = std::get_if<MessageReceived>(&*event))
            {
                std::cout << "Echo: ";
                std::cout.write(reinterpret_cast<const char *>(message->payload.data()),
                                static_cast<std::streamsize>(message->payload.size()));
                std::cout << '\n';

                const auto channel_index = static_cast<std::size_t>(message->channel);
                if (channel_index < echoed.size())
                    echoed[channel_index] = true;
            }
            else if (std::holds_alternative<PeerInputClosed>(*event))
            {
                std::cout << "Server finished sending\n";
            }
            else if (const auto *closed = std::get_if<PeerDisconnected>(&*event))
            {
                if (closed->reason != DisconnectReason::None)
                {
                    std::cerr << disconnect_reason_name(closed->reason) << '\n';
                    return 1;
                }
                // Unreliable echoes are best effort. Only the reliable echoes are required.
                if (echoed[static_cast<std::size_t>(Channel::ReliableOrdered)] &&
                    echoed[static_cast<std::size_t>(Channel::ReliableUnordered)])
                    return 0;
                std::cerr << "Closed before both reliable echoes arrived\n";
                return 1;
            }
        }

        std::cerr << "Timed out waiting for the echo exchange to close\n";
        return 1;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
