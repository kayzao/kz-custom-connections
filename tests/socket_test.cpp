#include "connection.hpp"

#include <array>
#include <chrono>
#include <iostream>
#include <stdexcept>

namespace
{
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

void require(bool success, const char *message)
{
    if (!success) throw std::runtime_error(message);
}

void socket_roundtrip()
{
    Endpoint server{Ipv4Address::parse("127.0.0.1", 0), Endpoint::Mode::Server};
    Endpoint client{Ipv4Address::parse("127.0.0.1", 0)};
    Endpoint other{Ipv4Address::parse("127.0.0.1", 0)};
    const auto first = client.connect(server.local_address());
    const auto second = other.connect(server.local_address());
    const std::array roles{std::pair{&client, first}, std::pair{&other, second}};
    const std::array payloads{std::vector<std::uint8_t>(4097, 'r'), std::vector<std::uint8_t>{'u', 0, 'u'}};
    constexpr std::array channels{Channel::ReliableOrdered, Channel::UnreliableUnordered};
    std::array<bool, 2> closed{};
    std::array<bool, 2> echoed{};
    bool first_input_closed = false;
    std::size_t server_connections = 0;
    const auto deadline = Clock::now() + 3s;
    while (Clock::now() < deadline && !(closed[0] && closed[1]))
    {
        if (const auto event = server.service_for(1ms))
        {
            if (std::holds_alternative<PeerConnected>(*event)) ++server_connections;
            else if (const auto *message = std::get_if<MessageReceived>(&*event))
                require(server.send_message(message->peer, message->channel, message->payload), "echo backpressure");
            else if (const auto *eof = std::get_if<PeerInputClosed>(&*event))
                server.finish_sending(eof->peer);
        }
        for (std::size_t i = 0; i < roles.size(); ++i)
        {
            auto &[socket, handle] = roles[i];
            // Each client polls only its echo class and still receives lifecycle events.
            const auto event = i == 0 ? socket->take_reliable(1ms) : socket->take_unreliable(1ms);
            if (!event) continue;
            if (const auto *connected = std::get_if<PeerConnected>(&*event))
            {
                require(connected->peer == handle, "wrong client peer handle");
                require(socket->send_message(handle, channels[i], payloads[i]), "client backpressure");
                if (i == 0)
                    socket->finish_sending(handle);
            }
            else if (const auto *message = std::get_if<MessageReceived>(&*event))
            {
                require(!echoed[i] && message->channel == channels[i] && message->payload == payloads[i],
                        "misrouted, duplicate, or corrupt echo");
                echoed[i] = true;
                if (i != 0)
                    socket->disconnect(handle);
            }
            else if (std::holds_alternative<PeerInputClosed>(*event))
            {
                require(i == 0 && echoed[i] && !first_input_closed, "unexpected EOF event");
                first_input_closed = true;
            }
            else
            {
                require(std::get<PeerDisconnected>(*event).reason == DisconnectReason::None, "unexpected disconnect");
                closed[i] = true;
            }
        }
    }
    require(closed[0] && closed[1] && first_input_closed && echoed[0] && echoed[1] && server_connections == 2, "clients did not complete independent socket sessions");
}
} // namespace

int main()
{
    try { socket_roundtrip(); }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
