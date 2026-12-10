#include "transport.hpp"

#include <enet/enet.h>
#include <stdexcept>

namespace bench
{
namespace
{
ENetAddress ip(const Address &address)
{
    ENetAddress result{};
    result.port = address.port;
    if (enet_address_set_host_ip(&result, address.ip.c_str()) != 0)
        throw std::invalid_argument("ENet requires a numeric IPv4 address");
    return result;
}

PeerId id(ENetPeer *peer) { return reinterpret_cast<std::uintptr_t>(peer); }
ENetPeer *handle(PeerId peer) { return reinterpret_cast<ENetPeer *>(static_cast<std::uintptr_t>(peer)); }

class EnetRuntime
{
public:
    EnetRuntime()
    {
        if (enet_initialize() != 0)
            throw std::runtime_error("ENet initialization failed");
    }
    ~EnetRuntime() { enet_deinitialize(); }
};

class Enet final : public Transport
{
public:
    Enet(const Address &local, bool server)
    {
        const auto address = ip(local);
        host_.reset(enet_host_create(&address, server ? 64 : 1, 2, 0, 0));
        if (!host_)
            throw std::runtime_error("could not bind ENet host");
    }

    TransportInfo info() const override
    {
        return {"enet", "1.3.18", "reliable message fragments", "native command batching", false};
    }

    void connect(const Address &remote) override
    {
        const auto address = ip(remote);
        if (!enet_host_connect(host_.get(), &address, 2, 0))
            throw std::runtime_error("could not start ENet connection");
    }

    std::optional<Event> poll(Milliseconds wait) override
    {
        ENetEvent event{};
        const int result = enet_host_service(host_.get(), &event, static_cast<enet_uint32>(wait.count()));
        if (result < 0)
            throw std::runtime_error("ENet I/O failed");
        if (result == 0)
            return std::nullopt;
        switch (event.type)
        {
        case ENET_EVENT_TYPE_CONNECT:
            return Event{EventType::Connected, id(event.peer)};
        case ENET_EVENT_TYPE_RECEIVE:
        {
            const std::unique_ptr<ENetPacket, decltype(&enet_packet_destroy)> packet(event.packet, enet_packet_destroy);
            return Event{EventType::Message, id(event.peer), Bytes(packet->data, packet->data + packet->dataLength)};
        }
        case ENET_EVENT_TYPE_DISCONNECT:
            return Event{EventType::Disconnected, id(event.peer), {}, "ENet disconnect or timeout"};
        default:
            return std::nullopt;
        }
    }

    bool send(PeerId peer, Delivery delivery, std::span<const std::uint8_t> bytes) override
    {
        const bool reliable = delivery == Delivery::ReliableOrdered;
        auto *packet = enet_packet_create(bytes.data(), bytes.size(),
                                         reliable ? ENET_PACKET_FLAG_RELIABLE : ENET_PACKET_FLAG_UNSEQUENCED);
        if (!packet)
            throw std::bad_alloc();
        if (enet_peer_send(handle(peer), reliable ? 0 : 1, packet) == 0)
            return true;
        enet_packet_destroy(packet);
        throw std::runtime_error("ENet rejected a benchmark message");
    }

    void close(PeerId peer) override { enet_peer_disconnect(handle(peer), 0); }

private:
    EnetRuntime runtime_;
    std::unique_ptr<ENetHost, decltype(&enet_host_destroy)> host_{nullptr, enet_host_destroy};
};
}

std::unique_ptr<Transport> make_enet(const Address &local, bool server)
{
    return std::make_unique<Enet>(local, server);
}
}
