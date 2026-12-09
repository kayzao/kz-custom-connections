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
    constexpr std::string_view done_message = "done"; // Application-level confirmation that all echoes arrived.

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
        std::size_t echo_count = 0;
        bool messages_sent = false;
        bool done_sent = false;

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
                if (channel_index < echoed.size() && !echoed[channel_index])
                {
                    echoed[channel_index] = true;
                    ++echo_count;
                    if (echo_count == demo_messages.size())
                    {
                        // Tell the server the application received every echo; let it initiate close.
                        const auto *begin = reinterpret_cast<const std::uint8_t *>(done_message.data());
                        if (!endpoint.send_message(peer, Channel::ReliableOrdered, {begin, done_message.size()}))
                            throw std::runtime_error("shutdown confirmation queue is full");
                        done_sent = true;
                        std::cout << "Sent shutdown confirmation\n";
                    }
                }
            }
            else
            {
                const auto &closed = std::get<PeerDisconnected>(*event);
                if (closed.reason == DisconnectReason::None && done_sent && echo_count == demo_messages.size())
                    return 0;
                std::cerr << "Disconnected: " << disconnect_reason_name(closed.reason) << '\n';
                return 1;
            }
        }

        std::cerr << (done_sent ? "Timed out waiting for graceful shutdown\n"
                                : "Timed out waiting for all channel echoes\n");
        return 1;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
