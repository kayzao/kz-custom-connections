#include "transport.hpp"

#include "connection.hpp"
#include "recovery.hpp"
#include <map>

namespace bench
{
namespace
{
Ipv4Address ip(const Address &address)
{
    return Ipv4Address::parse(address.ip, address.port);
}

class Custom final : public Transport
{
public:
    Custom(const Address &local, bool server)
        : endpoint_(ip(local), server ? Endpoint::Mode::Server : Endpoint::Mode::Client) {}

    TransportInfo info() const override
    {
        static const auto policy = "priority, reserve " + std::to_string(transport::Recovery::update_reserve) + " B";
        return {"custom", "wire-v6", "reliable byte slices", "update-first packing", false, policy.c_str()};
    }

    void connect(const Address &remote) override { endpoint_.connect(ip(remote)); }

    std::optional<Event> poll(Milliseconds wait) override
    {
        auto event = endpoint_.service_for(wait);
        if (!event)
            return std::nullopt;
        if (auto *connected = std::get_if<PeerConnected>(&*event))
        {
            peers_.emplace(connected->peer.local_cid, connected->peer);
            return Event{EventType::Connected, connected->peer.local_cid};
        }
        if (auto *message = std::get_if<MessageReceived>(&*event))
            return Event{EventType::Message, message->peer.local_cid, std::move(message->payload)};
        if (auto *closed = std::get_if<PeerDisconnected>(&*event))
        {
            peers_.erase(closed->peer.local_cid);
            return Event{EventType::Disconnected, closed->peer.local_cid, {},
                         std::string(disconnect_reason_name(closed->reason))};
        }
        return std::nullopt;
    }

    bool send(PeerId peer, Delivery delivery, std::span<const std::uint8_t> bytes) override
    {
        const auto channel = delivery == Delivery::ReliableOrdered
            ? Channel::ReliableOrdered
            : delivery == Delivery::UnreliableSequenced ? Channel::UnreliableSequenced
                                                       : Channel::UnreliableUnordered;
        return endpoint_.send_message(peers_.at(peer), channel, bytes);
    }

    void close(PeerId peer) override { endpoint_.disconnect(peers_.at(peer)); }
    bool enable_diagnostics(PeerId peer) override
    {
        endpoint_.enable_send_statistics(peers_.at(peer));
        return true;
    }
    PeerSendStatistics diagnostics(PeerId peer) override { return endpoint_.send_statistics(peers_.at(peer)); }

private:
    Endpoint endpoint_;
    std::map<PeerId, PeerHandle> peers_;
};
}

std::unique_ptr<Transport> make_custom(const Address &local, bool server)
{
    return std::make_unique<Custom>(local, server);
}
}
