#include "transport.hpp"
#include "../bench/protocol.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <map>
#include <string_view>
#include <utility>

namespace
{
using namespace bench;

constexpr std::size_t game_channels = 3;
constexpr std::size_t custom_mtu = 1200;
constexpr std::size_t unreliable_limit = 1100;
constexpr enet_uint8 reliable_bit = 0x80;
constexpr enet_uint8 close_frame = 0xff;

Ipv4Address custom_address(ENetAddress address) { return {ntohl(address.host), address.port}; }
ENetAddress enet_address(Ipv4Address address) { return {htonl(address.ip), address.port}; }
Address tcp_address(ENetAddress address)
{
    char ip[INET_ADDRSTRLEN];
    enet_address_get_host_ip(&address, ip, sizeof(ip));
    return {ip, address.port};
}

struct Link
{
    PeerId id = 0;
    PeerHandle custom{};
    enet_uint32 close_reason = 0;
};

class GameHost
{
public:
    GameHost(const ENetAddress *address, std::size_t count, bool use_tcp)
        : peers_(count), links_(count), server_(address != nullptr)
    {
        const auto local = address ? *address : ENetAddress{};
        if (use_tcp)
            tcp_ = make_tcp(tcp_address(local), server_, 1);
        else
            custom_ = std::make_unique<Endpoint>(custom_address(local),
                server_ ? Endpoint::Mode::Server : Endpoint::Mode::Client);
        host.address = address ? local : ENetAddress{};
        host.mtu = custom_mtu;
        host.peerCount = count;
        host.duplicatePeers = count;
        host.peers = peers_.data();
        for (auto &peer : peers_)
            peer.host = &host;
    }

    ~GameHost()
    {
        release_packets();
        for (auto &event : events_)
            if (event.packet)
                enet_packet_destroy(event.packet);
    }

    ENetPeer *connect(ENetAddress address)
    {
        auto *peer = free_peer();
        if (!peer || address.host == ENET_HOST_BROADCAST)
            return nullptr;
        auto &link = link_for(*peer);
        if (tcp_)
            link.id = tcp_->connect_peer(tcp_address(address));
        else
        {
            link.custom = custom_->connect(custom_address(address));
            link.id = link.custom.local_cid;
        }
        peer->address = address;
        peer->state = ENET_PEER_STATE_CONNECTING;
        return peer;
    }

    int send(ENetPeer &peer, enet_uint8 channel, ENetPacket &packet, bool snapshot = false)
    {
        if (peer.state != ENET_PEER_STATE_CONNECTED || channel >= game_channels ||
            packet.dataLength >= bench::max_message_size)
            return -1;
        auto &link = link_for(peer);
        const bool reliable = (packet.flags & ENET_PACKET_FLAG_RELIABLE) ||
                              packet.dataLength + 1 > unreliable_limit;
        Channel delivery = Channel::UnreliableUnordered;
        if (reliable)
            delivery = Channel::ReliableOrdered;
        else if (snapshot)
            delivery = Channel::UnreliableSequenced;

        Bytes frame(1 + packet.dataLength);
        frame.front() = channel | (reliable ? reliable_bit : 0);
        if (packet.dataLength)
            std::copy_n(packet.data, packet.dataLength, frame.begin() + 1);
        if (!send_frame(link, frame, delivery))
        {
            if (reliable || tcp_)
                close(peer, 0);
            return -1;
        }
        retained_packets_.push_back(&packet);
        ++packet.referenceCount;
        host.totalSentData += packet.dataLength;
        return 0;
    }

    void close(ENetPeer &peer, enet_uint32 reason)
    {
        if (peer.state == ENET_PEER_STATE_DISCONNECTED || peer.state == ENET_PEER_STATE_DISCONNECTING)
            return;
        const std::array<enet_uint8, 5> frame{close_frame, static_cast<enet_uint8>(reason >> 24),
            static_cast<enet_uint8>(reason >> 16), static_cast<enet_uint8>(reason >> 8),
            static_cast<enet_uint8>(reason)};
        if (peer.state == ENET_PEER_STATE_CONNECTED)
            send_frame(link_for(peer), frame, Channel::ReliableOrdered);
        peer.state = ENET_PEER_STATE_DISCONNECTING;
        finish(link_for(peer));
    }

    void reset(ENetPeer &peer)
    {
        auto &link = link_for(peer);
        if (link.id && peer.state != ENET_PEER_STATE_DISCONNECTED)
        {
            if (tcp_)
                tcp_->close(link.id);
            else
                custom_->disconnect(link.custom);
        }
        std::erase_if(events_, [&peer](ENetEvent &event) {
            if (event.peer != &peer)
                return false;
            if (event.packet)
                enet_packet_destroy(event.packet);
            return true;
        });
        link = {};
        peer.state = ENET_PEER_STATE_DISCONNECTED;
        peer.data = nullptr;
    }

    int dispatch(ENetEvent *event)
    {
        if (!event || events_.empty())
            return 0;
        *event = events_.front();
        events_.pop_front();
        if (event->type == ENET_EVENT_TYPE_DISCONNECT)
        {
            event->peer->state = ENET_PEER_STATE_DISCONNECTED;
            link_for(*event->peer) = {};
        }
        return 1;
    }

    void pump(Milliseconds wait)
    {
        release_packets();
        for (unsigned i = 0; i < 64; ++i)
        {
            if (tcp_)
            {
                auto event = tcp_->poll(wait);
                if (!event)
                    break;
                handle_tcp(*event);
            }
            else
            {
                auto event = custom_->service_for(wait);
                if (!event)
                    break;
                std::visit([this](const auto &value) { handle_custom(value); }, *event);
            }
            wait = 0ms;
        }
    }

    ENetHost host{};

private:
    ENetPeer *free_peer()
    {
        for (auto &peer : peers_)
            if (peer.state == ENET_PEER_STATE_DISCONNECTED)
                return &peer;
        return nullptr;
    }

    Link &link_for(ENetPeer &peer) { return links_[&peer - peers_.data()]; }

    ENetPeer *find(PeerId id)
    {
        for (std::size_t i = 0; i < links_.size(); ++i)
            if (links_[i].id == id)
                return &peers_[i];
        return nullptr;
    }

    void connected(PeerId id, ENetAddress address, PeerHandle handle = {})
    {
        auto *peer = find(id);
        if (!peer)
        {
            peer = server_ ? free_peer() : nullptr;
            const auto duplicates = std::count_if(peers_.begin(), peers_.end(), [address](const ENetPeer &p) {
                return p.state != ENET_PEER_STATE_DISCONNECTED && p.address.host == address.host;
            });
            if (!peer || static_cast<std::size_t>(duplicates) >= host.duplicatePeers)
            {
                if (tcp_)
                    tcp_->close(id);
                else
                    custom_->disconnect(handle);
                return;
            }
            link_for(*peer) = {id, handle};
            peer->address = address;
            peer->data = nullptr;
        }
        if (peer->state != ENET_PEER_STATE_DISCONNECTING)
        {
            peer->state = ENET_PEER_STATE_CONNECTED;
            events_.push_back({ENET_EVENT_TYPE_CONNECT, peer, 0, 0, nullptr});
        }
    }

    void disconnected(PeerId id)
    {
        if (auto *peer = find(id))
        {
            auto &link = link_for(*peer);
            events_.push_back({ENET_EVENT_TYPE_DISCONNECT, peer, 0, link.close_reason, nullptr});
            link = {};
            peer->state = ENET_PEER_STATE_DISCONNECTING;
        }
    }

    void receive(PeerId id, std::span<const enet_uint8> frame)
    {
        auto *peer = find(id);
        if (!peer || frame.empty() || peer->state != ENET_PEER_STATE_CONNECTED)
            return;
        const auto tag = frame.front();
        if (tag == close_frame && frame.size() == 5)
        {
            link_for(*peer).close_reason = (enet_uint32(frame[1]) << 24) |
                (enet_uint32(frame[2]) << 16) | (enet_uint32(frame[3]) << 8) | frame[4];
            return;
        }
        const auto channel = static_cast<enet_uint8>(tag & ~reliable_bit);
        if (channel >= game_channels)
            return;
        auto *packet = enet_packet_create(frame.data() + 1, frame.size() - 1,
                                          tag & reliable_bit ? ENET_PACKET_FLAG_RELIABLE : 0);
        if (!packet)
            return;
        host.totalReceivedData += packet->dataLength;
        events_.push_back({ENET_EVENT_TYPE_RECEIVE, peer, channel, 0, packet});
    }

    bool send_frame(const Link &link, std::span<const enet_uint8> frame, Channel delivery)
    {
        if (tcp_)
            return tcp_->send(link.id, Delivery::ReliableOrdered, frame);
        return custom_->send_message(link.custom, delivery, frame);
    }

    void finish(const Link &link)
    {
        if (!link.id)
            return;
        if (tcp_)
            tcp_->finish(link.id);
        else
            custom_->finish_sending(link.custom);
    }

    void handle_tcp(const Event &event)
    {
        switch (event.type)
        {
        case EventType::Connected:
            connected(event.peer, enet_address(Ipv4Address::parse(event.remote->ip, event.remote->port)));
            break;
        case EventType::Message:
            receive(event.peer, event.bytes);
            break;
        case EventType::Disconnected:
            disconnected(event.peer);
            break;
        }
    }

    void handle_custom(const PeerConnected &event)
    {
        connected(event.peer.local_cid, enet_address(event.peer.address), event.peer);
    }
    void handle_custom(const MessageReceived &event) { receive(event.peer.local_cid, event.payload); }
    void handle_custom(const PeerDisconnected &event) { disconnected(event.peer.local_cid); }
    void handle_custom(const PeerInputClosed &event)
    {
        if (auto *peer = find(event.peer.local_cid))
            finish(link_for(*peer));
    }

    void release_packets()
    {
        for (auto *packet : retained_packets_)
            if (--packet->referenceCount == 0)
                enet_packet_destroy(packet);
        retained_packets_.clear();
    }

    std::vector<ENetPeer> peers_;
    std::vector<Link> links_;
    bool server_;
    std::unique_ptr<Endpoint> custom_;
    std::unique_ptr<TcpTransport> tcp_;
    std::deque<ENetEvent> events_;
    std::vector<ENetPacket *> retained_packets_;
};

std::map<ENetHost *, std::unique_ptr<GameHost>> alternate_hosts;

GameHost *alternate(ENetHost *host)
{
    const auto found = alternate_hosts.find(host);
    return found == alternate_hosts.end() ? nullptr : found->second.get();
}

void report_error(const std::exception &error) { std::fprintf(stderr, "Cube 2 transport: %s\n", error.what()); }
}

ENetHost *cube_host_create(const ENetAddress *address, size_t peers, size_t channels,
                           enet_uint32 incoming, enet_uint32 outgoing)
{
    const char *setting = std::getenv("CUBE2_TRANSPORT");
    const std::string_view backend = setting ? setting : "enet";
    if (backend == "enet")
        return enet_host_create(address, peers, channels, incoming, outgoing);
    if (backend != "custom" && backend != "tcp")
    {
        std::fprintf(stderr, "Cube 2 transport: expected enet, tcp, or custom\n");
        return nullptr;
    }
    try
    {
        auto host = std::make_unique<GameHost>(address, peers, backend == "tcp");
        auto *key = &host->host;
        alternate_hosts.emplace(key, std::move(host));
        return key;
    }
    catch (const std::exception &error) { report_error(error); return nullptr; }
}

void cube_host_destroy(ENetHost *host)
{
    if (!alternate_hosts.erase(host))
        enet_host_destroy(host);
}

ENetPeer *cube_host_connect(ENetHost *host, const ENetAddress *address, size_t channels, enet_uint32 data)
{
    try
    {
        if (auto *game = alternate(host))
            return game->connect(*address);
        return enet_host_connect(host, address, channels, data);
    }
    catch (const std::exception &error) { report_error(error); return nullptr; }
}

int cube_host_check_events(ENetHost *host, ENetEvent *event)
{
    if (auto *game = alternate(host))
        return game->dispatch(event);
    return enet_host_check_events(host, event);
}

int cube_host_service(ENetHost *host, ENetEvent *event, enet_uint32 timeout)
{
    try
    {
        if (auto *game = alternate(host))
        {
            if (game->dispatch(event))
                return 1;
            game->pump(Milliseconds(timeout));
            return game->dispatch(event);
        }
        return enet_host_service(host, event, timeout);
    }
    catch (const std::exception &error) { report_error(error); return -1; }
}

void cube_host_flush(ENetHost *host)
{
    if (auto *game = alternate(host))
    {
        try { game->pump(0ms); }
        catch (const std::exception &error) { report_error(error); }
    }
    else
        enet_host_flush(host);
}

void cube_host_bandwidth_limit(ENetHost *host, enet_uint32 incoming, enet_uint32 outgoing)
{
    if (!alternate(host))
        enet_host_bandwidth_limit(host, incoming, outgoing);
}

int cube_peer_send(ENetPeer *peer, enet_uint8 channel, ENetPacket *packet)
{
    try
    {
        if (auto *game = alternate(peer->host))
            return game->send(*peer, channel, *packet);
        return enet_peer_send(peer, channel, packet);
    }
    catch (const std::exception &error) { report_error(error); return -1; }
}

int cube_peer_send_snapshot(ENetPeer *peer, ENetPacket *packet)
{
    try
    {
        if (auto *game = alternate(peer->host))
            return game->send(*peer, 0, *packet, true);
        return enet_peer_send(peer, 0, packet);
    }
    catch (const std::exception &error) { report_error(error); return -1; }
}

void cube_peer_disconnect(ENetPeer *peer, enet_uint32 reason)
{
    if (auto *game = alternate(peer->host))
    {
        try { game->close(*peer, reason); }
        catch (const std::exception &error) { report_error(error); }
    }
    else
        enet_peer_disconnect(peer, reason);
}

void cube_peer_reset(ENetPeer *peer)
{
    if (auto *game = alternate(peer->host))
    {
        try { game->reset(*peer); }
        catch (const std::exception &error) { report_error(error); }
    }
    else
        enet_peer_reset(peer);
}

void cube_peer_throttle_configure(ENetPeer *peer, enet_uint32 interval, enet_uint32 acceleration,
                                  enet_uint32 deceleration)
{
    if (!alternate(peer->host))
        enet_peer_throttle_configure(peer, interval, acceleration, deceleration);
}
