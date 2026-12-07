#include "connection.hpp"
#include "packet.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <span>
#include <stdexcept>
#include <vector>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <poll.h>
#include <unistd.h>

namespace
{
    using namespace std::chrono_literals;

    // Handshake frame types used by the test to build raw packets independently
    // of the Endpoint client API.
    enum class Type : std::uint8_t
    {
        Connect = 1,
        Accept,
        Confirm,
        Ready,
        Data
    };

    // Builds a wire-format datagram with one ID after the type and version.
    std::vector<std::uint8_t> datagram(Type type, std::uint32_t id)
    {
        std::vector<std::uint8_t> packet{0, 0, 0, 0, static_cast<std::uint8_t>(type), 3};
        append_u32_be(packet, id);
        return packet;
    }

    void send_packet(int fd, const sockaddr_in &server, std::span<const std::uint8_t> packet)
    {
        if (sendto(fd, packet.data(), packet.size(), 0,
                   reinterpret_cast<const sockaddr *>(&server), sizeof(server)) < 0)
            throw std::runtime_error("test sendto failed");
    }

    std::vector<std::uint8_t> receive_reply(int fd)
    {
        pollfd ready{fd, POLLIN, 0};
        if (poll(&ready, 1, 500) <= 0)
            throw std::runtime_error("timed out waiting for server response");
        std::array<std::uint8_t, 1200> response{};
        const auto size = recv(fd, response.data(), response.size(), 0);
        if (size < 10)
            throw std::runtime_error("short server response");
        return {response.begin(), response.begin() + size};
    }

    // Used for handshake packets that should get a reply without emitting an event.
    std::vector<std::uint8_t> exchange(Endpoint &endpoint, int fd, const sockaddr_in &server,
                                      std::span<const std::uint8_t> packet)
    {
        send_packet(fd, server, packet);
        if (endpoint.service_for(100ms))
            throw std::runtime_error("unexpected server event");
        return receive_reply(fd);
    }

    // Checks the response type, protocol version, and echoed attempt ID;
    // returns the session ID from the frame header.
    std::uint32_t check_frame(const std::vector<std::uint8_t> &packet, Type type,
                              std::uint32_t attempt = 0)
    {
        const bool is_accept = type == Type::Accept;
        if (packet.size() != (is_accept ? 14 : 10) ||
            packet[4] != static_cast<std::uint8_t>(type) || packet[5] != 3)
            throw std::runtime_error("unexpected handshake response");
        const std::span bytes(packet);
        if (is_accept && read_u32_be(bytes.subspan(6)) != attempt)
            throw std::runtime_error("ACCEPT did not echo the attempt ID");
        return *read_u32_be(bytes.subspan(is_accept ? 10 : 6));
    }
}

int main()
{
    // Use a fixed loopback port so the raw test client can target the server.
    constexpr std::uint16_t port = 19090;
    const auto server_address = Ipv4Address::parse("127.0.0.1", port);
    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = htons(port);
    destination.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    const int client = socket(AF_INET, SOCK_DGRAM, 0);
    if (client < 0)
        throw std::runtime_error("test socket failed");

    try
    {
        // A fixed attempt ID lets the test replay the same handshake after restart.
        constexpr std::uint32_t attempt = 0x12345678;
        const auto connect = datagram(Type::Connect, attempt);
        std::uint32_t first_session = 0;
        {
            // Start a server and send CONNECT. The server replies with ACCEPT
            // and allocates a session, but the test deliberately sends no CONFIRM.
            Endpoint server(server_address, Endpoint::Mode::Server);
            auto response = exchange(server, client, destination, connect);
            first_session = check_frame(response, Type::Accept, attempt);
            if (first_session == 0)
                throw std::runtime_error("server issued zero session ID");
            // Destroying the server discards its pending peer/session state.
        }

        {
            // A fresh server has no memory of the previous pending handshake.
            Endpoint restarted(server_address, Endpoint::Mode::Server);
            auto event = restarted.service_for(10ms);
            if (event)
                throw std::runtime_error("fresh server unexpectedly has a connected peer");

            // Replay CONFIRM from the old server instance. It must not establish
            // a peer because this server has no matching pending session.
            const auto stale_confirm = datagram(Type::Confirm, first_session);
            send_packet(client, destination, stale_confirm);
            event = restarted.service_for(50ms);
            if (event)
                throw std::runtime_error("old CONFIRM established a session after restart");

            // Repeat CONNECT with the same attempt ID. The restarted server must
            // create fresh state and issue a different session ID.
            auto response = exchange(restarted, client, destination, connect);
            const auto second_session = check_frame(response, Type::Accept, attempt);
            if (second_session == 0 || second_session == first_session)
                throw std::runtime_error("restart did not issue a fresh session ID");

            response = exchange(restarted, client, destination, connect);
            if (check_frame(response, Type::Accept, attempt) != second_session)
                throw std::runtime_error("duplicate CONNECT changed the pending session ID");

            // An old session ID must not confirm the newly created pending peer.
            send_packet(client, destination, stale_confirm);
            event = restarted.service_for(50ms);
            if (event)
                throw std::runtime_error("stale CONFIRM established the new pending session");

            // A CONFIRM containing the new session ID should establish the peer.
            const auto fresh_confirm = datagram(Type::Confirm, second_session);
            send_packet(client, destination, fresh_confirm);
            event = restarted.service_for(500ms);
            if (!event || !std::holds_alternative<PeerConnected>(*event))
                throw std::runtime_error("fresh CONFIRM did not establish the peer");
            // Consume the first READY so the retry must produce its own response.
            if (check_frame(receive_reply(client), Type::Ready) != second_session ||
                check_frame(exchange(restarted, client, destination, fresh_confirm), Type::Ready) != second_session)
                throw std::runtime_error("READY did not echo the confirmed session ID");

            send_packet(client, destination, connect);
            if (restarted.service_for(50ms))
                throw std::runtime_error("old CONNECT generated a server event");
            pollfd ready{client, POLLIN, 0};
            if (poll(&ready, 1, 0) != 0)
                throw std::runtime_error("old CONNECT got a reply after establishment");

            auto data = datagram(Type::Data, second_session);
            const std::vector<std::uint8_t> payload(1190, 0xab);
            data.insert(data.end(), payload.begin(), payload.end());
            send_packet(client, destination, data);
            event = restarted.service_for(500ms);
            const auto *message = event ? std::get_if<MessageReceived>(&*event) : nullptr;
            if (!message || message->packet.payload != payload)
                throw std::runtime_error("compact DATA frame lost payload bytes");

            restarted.send_message(message->peer, message->packet.payload);
            const auto echoed = receive_reply(client);
            const auto echo = decode_payload(echoed);
            if (!echo || !std::ranges::equal(echo->payload, std::span(data).subspan(4)))
                throw std::runtime_error("compact DATA reply did not match the wire layout");
        }

        // Release the raw UDP client socket on both success and exception paths.
        close(client);
        std::cout << "Handshake restart replay test passed\n";
    }
    catch (...)
    {
        close(client);
        throw;
    }
}
