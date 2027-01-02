#include "connection.hpp"
#include "peer.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <limits>
#include <new>
#include <random>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

namespace
{
    using namespace transport;
    constexpr std::size_t peer_limit = 64; // Cap memory reserved for live and draining peers.
    constexpr std::size_t cid_limit = 4096; // Bound active and quarantined CIDs together.
    constexpr unsigned io_batch = 64; // Give timers a turn even when the socket stays busy.
    constexpr auto cid_quarantine = 60s; // Keep retired CIDs unavailable to delayed datagrams.

    sockaddr_in socket_address(Ipv4Address address)
    {
        sockaddr_in result{};
        result.sin_family = AF_INET;
        result.sin_addr.s_addr = htonl(address.ip);
        result.sin_port = htons(address.port);
        return result;
    }

    Ipv4Address ipv4(sockaddr_in address) { return {ntohl(address.sin_addr.s_addr), ntohs(address.sin_port)}; }

    [[noreturn]] void socket_error(const char *operation)
    {
        throw std::system_error(errno, std::generic_category(), operation);
    }

    /** UDP source address paired with its decoded protocol packet, if valid. */
    struct Datagram
    {
        Ipv4Address source; ///< Address tuple observed by recvmsg().
        std::optional<Packet> packet; ///< Empty when the datagram was truncated or failed decoding.
    };

    // UDP socket wrapper that provides methods for sending and receiving datagrams, as well as waiting for events on the socket. It handles socket creation, binding, and error handling.
    class UdpSocket
    {
    public:
        /**
         * Creates a non-blocking UDP socket bound to the given local IPv4 address. Throws a std::system_error on failure.
         */
        explicit UdpSocket(Ipv4Address local)
        {
            fd_ = socket(AF_INET, SOCK_DGRAM, 0);
            if (fd_ < 0)
                socket_error("socket");
            try
            {
                // Set the socket to non-blocking mode
                if (fcntl(fd_, F_SETFL, O_NONBLOCK) < 0)
                    socket_error("fcntl");
#if defined(IP_MTU_DISCOVER) && defined(IP_PMTUDISC_DO)
                // Set the socket option to not fragment packets, if supported by the system.
                const int mode = IP_PMTUDISC_DO;
                if (setsockopt(fd_, IPPROTO_IP, IP_MTU_DISCOVER, &mode, sizeof(mode)) < 0)
                    socket_error("IP_MTU_DISCOVER");
#elif defined(IP_DONTFRAG)
                // If the system does not support IP_MTU_DISCOVER, try using IP_DONTFRAG instead.
                const int enabled = 1;
                if (setsockopt(fd_, IPPROTO_IP, IP_DONTFRAG, &enabled, sizeof(enabled)) < 0 && errno != ENOPROTOOPT)
                    socket_error("IP_DONTFRAG");
#endif
                const auto address = socket_address(local);
                if (bind(fd_, reinterpret_cast<const sockaddr *>(&address), sizeof(address)) < 0)
                    socket_error("bind");
            }
            catch (...)
            {
                close(fd_);
                throw;
            }
        }

        ~UdpSocket() { close(fd_); }
        UdpSocket(const UdpSocket &) = delete;
        UdpSocket &operator=(const UdpSocket &) = delete;

        /**
         * Returns the local IPv4 address of the socket by calling getsockname() and converting the result to an Ipv4Address object. Throws a std::system_error on failure.
         */
        Ipv4Address local_address() const
        {
            sockaddr_in address{};
            socklen_t size = sizeof(address);
            if (getsockname(fd_, reinterpret_cast<sockaddr *>(&address), &size) < 0)
                socket_error("getsockname");
            return ipv4(address);
        }

        /**
         * Receives a datagram from the socket, returning an optional Datagram object containing the source address and an optional decoded Packet if successful
         *  
         * If no datagram is available or if an error occurs, returns std::nullopt.
         * Throws a std::system_error on socket errors.
         */
        std::optional<Datagram> receive() const
        {
            std::array<std::uint8_t, datagram_limit> buffer;
            sockaddr_in address{};
            iovec data{buffer.data(), buffer.size()};
            msghdr message{};
            message.msg_name = &address;
            message.msg_namelen = sizeof(address);
            message.msg_iov = &data;
            message.msg_iovlen = 1;
            const auto count = recvmsg(fd_, &message, 0);
            if (count < 0)
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
                    return std::nullopt;
                socket_error("recvmsg");
            }
#ifdef BENCH_UPDATE_TRACE
            if (update_trace::observer)
                update_trace::received = Clock::now();
#endif
            Datagram datagram{ipv4(address), std::nullopt};
            if (!(message.msg_flags & MSG_TRUNC) && address.sin_family == AF_INET)
                datagram.packet = decode({buffer.data(), static_cast<std::size_t>(count)});
            return datagram;
        }

        // Send result enum for UDP socket operations, containing: Submitted, Blocked, TooLarge, and Failed.
        enum class Send
        {
            Submitted,
            Blocked,
            TooLarge,
            Failed
        };

        /**
         * Sends a datagram to the specified destination address using the provided byte span. Returns a Send enum indicating the result of the send operation.
         */
        Send send(Ipv4Address destination, std::span<const std::uint8_t> bytes) const
        {
            const auto address = socket_address(destination);
            const auto written = sendto(fd_, bytes.data(), bytes.size(), 0,
                                        reinterpret_cast<const sockaddr *>(&address), sizeof(address));
            if (written >= 0)
                return static_cast<std::size_t>(written) == bytes.size() ? Send::Submitted : Send::Failed;
            if (errno == EMSGSIZE)
                return Send::TooLarge;
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
                return Send::Blocked;
            return Send::Failed;
        }

        /**
         * Waits for events on the socket until the specified deadline, returning the event flags. If blocked is true, it also waits for the socket to be writable. Throws a std::runtime_error if the socket is invalid or a std::system_error on poll errors.
         */
        short wait(Time deadline, bool blocked) const
        {
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count();
            const int timeout = static_cast<int>(std::clamp<std::int64_t>(remaining, 0, std::numeric_limits<int>::max()));
            pollfd event{fd_, static_cast<short>(POLLIN | (blocked ? POLLOUT : 0)), 0};

            // Waits for socket to be ready for event (data receiving, or sending if blocked)
            if (poll(&event, 1, timeout) < 0 && errno != EINTR)
                socket_error("poll");
            if (event.revents & POLLNVAL)
                throw std::runtime_error("invalid UDP socket");
            return event.revents;
        }

    private:
        int fd_;
    };
} // namespace

/**
 * Parses an IPv4 address and port from a string view, returning an Ipv4Address object.
 */
Ipv4Address Ipv4Address::parse(std::string_view ip, std::uint16_t port)
{
    in_addr address{};
    if (ip.find('\0') != std::string_view::npos || inet_pton(AF_INET, std::string(ip).c_str(), &address) != 1)
        throw std::invalid_argument("invalid IPv4 address: " + std::string(ip));
    return {ntohl(address.s_addr), port};
}

/**
 * Converts the Ipv4Address object to a string representation in the format "IP:port".
 */
std::string Ipv4Address::to_string() const
{
    const in_addr address{htonl(ip)};
    char text[INET_ADDRSTRLEN];
    if (!inet_ntop(AF_INET, &address, text, sizeof(text)))
        socket_error("inet_ntop");
    return std::string(text) + ':' + std::to_string(port);
}

/**
 * Returns a human-readable string describing the given disconnect reason.
 */
std::string_view disconnect_reason_name(DisconnectReason reason)
{
    switch (reason)
    {
    case DisconnectReason::None:
        return "graceful close";
    case DisconnectReason::HandshakeTimeout:
        return "handshake timed out";
    case DisconnectReason::IdleTimeout:
        return "peer idle timeout";
    case DisconnectReason::DeliveryTimeout:
        return "reliable delivery timed out";
    case DisconnectReason::QueueTimeout:
        return "reliable send queue timed out";
    case DisconnectReason::FlushTimeout:
        return "close flush timed out";
    case DisconnectReason::CloseTimeout:
        return "close was not acknowledged";
    case DisconnectReason::Protocol:
        return "protocol violation";
    case DisconnectReason::FlowControl:
        return "flow credit exceeded";
    case DisconnectReason::ResourceLimit:
        return "resource limit exceeded";
    case DisconnectReason::PathMtuTooSmall:
        return "path cannot carry the datagram";
    case DisconnectReason::NumberExhausted:
        return "wire counter exhausted";
    case DisconnectReason::PeerClosedDuringFlush:
        return "peer closed with outgoing messages still pending";
    case DisconnectReason::RemoteError:
        return "peer closed with an error";
    case DisconnectReason::SocketError:
        return "UDP send failed";
    }
    return "unknown disconnect reason";
}

// Implementation details for the Endpoint class
class Endpoint::Impl
{
public:
    /**
     * Creates a new Endpoint::Impl instance with the specified local IPv4 address and mode (Client or Server). Initializes the UdpSocket and sets the mode.
     */
    Impl(Ipv4Address local, Mode mode) : socket(local), mode_(mode) {}

    /**
     * Returns the local IPv4 address of the endpoint by calling the local_address() method of the UdpSocket.
     */
    PeerHandle connect(Ipv4Address remote, Time now)
    {
        if (mode_ != Mode::Client)
            throw std::logic_error("only client endpoints initiate connections");
        if (remote.ip == 0 || remote.port == 0)
            throw std::invalid_argument("connection needs a unicast address and port");

        /**
         * Retire peers based on the current time. This ensures that the endpoint does not exceed its capacity for active and retired peers.
         */
        retire(now);
        const auto cid = allocate_cid();
        /**
         * Create a new Peer instance and associate it with the generated connection ID (cid) and the remote address.
         * The Peer is initialized with the local connection ID, the current time, and default parameters.
         * The new peer is added to the peers_ map, which tracks active peers by their connection IDs.
         */
        peers_.try_emplace(cid, remote, Peer{cid, now});
        return {remote, cid};
    }

    /**
     * Returns a reference to the Peer instance associated with the given PeerHandle. It looks up the connection ID in the peers_ map and checks if the remote address matches. If the peer is not found or the address does not match, it throws a std::logic_error.
     */
    Peer &peer(PeerHandle handle)
    {
        const auto entry = peers_.find(handle.local_cid);
        // TODO NOTE: Peers are keyed by connection as well as remote address, a new address will not be recognized
        if (entry == peers_.end() || entry->second.address != handle.address)
            throw std::logic_error("unknown peer handle");
        return entry->second.peer;
    }

    /**
     * Services the endpoint by processing incoming datagrams, updating peer states, and generating events. It runs until the specified timeout is reached or an event occurs.
     */
    std::optional<EndpointEvent> service(std::chrono::milliseconds timeout, Peer::ReceiveMode mode)
    {
        if (timeout < 0ms || timeout.count() > std::numeric_limits<int>::max())
            throw std::invalid_argument("invalid service timeout");
        const auto deadline = Clock::now() + timeout;
        while (true)
        {
            if (blocked_ && (socket.wait(Clock::now(), true) & (POLLOUT | POLLERR)))
                blocked_ = false;
            receive_batch();
            auto now = Clock::now();
            for (auto &[cid, entry] : peers_)
                entry.peer.tick(now);
            if (!blocked_)
                flush();
            now = Clock::now();
            if (auto event = next_event(now, mode))
                return event;
            retire(now);
            if (now >= deadline)
                return std::nullopt;
            const auto events = socket.wait(next_deadline(now, deadline), blocked_);
            if (events & (POLLOUT | POLLERR))
                blocked_ = false;
        }
    }

    UdpSocket socket;

    PeerSendStatistics send_statistics(PeerHandle handle)
    {
        return peer(handle).send_statistics(Clock::now(), blocked_);
    }

private:
    /** Active local connection: its pinned remote address and per-peer protocol state. */
    struct Entry
    {
        Ipv4Address address; ///< Remote address pinned when the peer was created.
        Peer peer; ///< Handshake, delivery, and recovery state for this connection.
    };
    /** Retired CID/address tuple kept temporarily to reject delayed connection traffic. */
    struct Retired
    {
        Ipv4Address address; ///< Address of the retired peer.
        Number remote_cid; ///< Remote CID paired with the retired local CID.
        Time until; ///< Expiration time for the CID quarantine.
    };

    /**
     * Checks if the endpoint has room for additional peers by comparing the current number of active peers and retired peers against predefined limits.
     */
    bool has_room() const { return peers_.size() < peer_limit && peers_.size() + retired_.size() < cid_limit; }

    /**
     * Allocates a new connection ID (CID) for a peer. It generates a random CID and checks if it is already in use by existing peers or retired peers. If the generated CID is already in use, it continues generating new CIDs until an available one is found. Throws a std::runtime_error if the endpoint has reached its capacity for active and retired peers.
     */
    Number allocate_cid()
    {
        if (!has_room())
            throw std::runtime_error("endpoint peer capacity exhausted");
        std::uniform_int_distribution<Number> generate(no_connection_id + 1);
        Number cid;
        do
        {
            cid = generate(random_);
        } while (peers_.contains(cid) || retired_.contains(cid));
        return cid;
    }

    /**
     * On receival of a datagram, this function routes the packet to the appropriate peer based on its source address and connection ID. 
     * 
     * If the packet is a CONNECT request, it checks if the endpoint is in server mode and either forwards it to an existing peer or creates a new peer if there is room. 
     * For other packets, it looks up the destination CID in the peers_ map and forwards the packet to the corresponding peer if found.
     */
    void route(Datagram datagram, Time now)
    {
        if (!datagram.packet)
            return;
        auto &packet = *datagram.packet;
        if (packet.kind == Kind::Connect)
        {
            if (mode_ != Mode::Server)
                return;
            for (auto &[cid, entry] : peers_)
            {
                if (entry.address == datagram.source && entry.peer.remote_id() == packet.source)
                {
                    receive_for(entry.peer, std::move(packet), now);
                    return;
                }
            }
            if (!has_room() || std::ranges::any_of(retired_, [&](const auto &item)
                                                   { return item.second.address == datagram.source && item.second.remote_cid == packet.source && item.second.until > now; }))
                return;
            const auto cid = allocate_cid();
            try
            {
                /**
                 * A pending peer cannot advertise credit if its backing capacity cannot be reserved.
                 */
                peers_.try_emplace(cid, datagram.source, Peer{cid, packet, now});
            }
            catch (const std::bad_alloc &)
            {
            }
            return;
        }
        /**
         * The destination CID selects state, and the pinned source tuple must also match.
         */
        const auto found = peers_.find(packet.destination);
        if (found != peers_.end() && found->second.address == datagram.source)
            receive_for(found->second.peer, std::move(packet), now);
    }

    /**
     * Calls the receive method on a Peer instance. It catches std::bad_alloc exceptions and fails the peer with a ResourceLimit failure if memory allocation fails during packet processing.
     */
    static void receive_for(Peer &peer, Packet packet, Time now)
    {
        try
        {
            peer.receive(std::move(packet), now);
        }
        catch (const std::bad_alloc &)
        {
            peer.fail(Failure::ResourceLimit, now);
        }
    }

    /**
     * Processes a batch of incoming datagrams from the socket. It attempts to receive up to io_batch datagrams, retiring peers and routing each received datagram to the appropriate peer based on its source address and connection ID. If no datagram is available or an error occurs, it stops processing further datagrams.
     */
    void receive_batch()
    {
        for (unsigned i = 0; i < io_batch; ++i)
        {
            auto datagram = socket.receive();
            if (!datagram)
                return;
            const auto now = Clock::now();
            retire(now);
            route(std::move(*datagram), now);
        }
    }

    /**
     * Flushes outgoing packets for all peers, sending them through the socket. It iterates over the peers in a round-robin fashion, preparing and sending packets until either the io_batch limit is reached or no more packets are available to send. If the socket is blocked, it sets the blocked_ flag and returns without sending further packets.
     */
    void flush()
    {
        for (unsigned i = 0; i < io_batch && !peers_.empty(); ++i)
        {
            auto current = peers_.upper_bound(send_cursor_);
            bool did_work = false;
            // Rotate between peers as well as between channels within each peer.
            // TODO NOTE: This is a simple round-robin approach that does not consider congestion control or fairness between peers. It may be improved in the future to implement more sophisticated scheduling algorithms.
            // ie, consdier using a priority queue or weighted round-robin based on peer activity or packet urgency.
            for (std::size_t checked = 0; checked < peers_.size(); ++checked, ++current)
            {
                if (current == peers_.end())
                    current = peers_.begin();
                auto &[cid, entry] = *current;

                /**
                 * The next outbound packet for this peer
                 */
                const auto out = entry.peer.prepare(Clock::now());
                if (!out)
                    continue;
                const auto bytes = encode(out->packet);
                const auto sent = socket.send(entry.address, bytes);
                const auto now = Clock::now();
                if (sent == UdpSocket::Send::Blocked)
                {
                    // The candidate was never committed. Its PN remains available for the next send.
                    blocked_ = true;
                    return;
                }
                if (sent == UdpSocket::Send::Submitted)
                {
                    try
                    {
                        entry.peer.submitted(*out, now);
                    }
                    catch (const std::bad_alloc &)
                    {
                        entry.peer.fail(Failure::ResourceLimit, now);
                    }
                }
                else
                    entry.peer.fail(sent == UdpSocket::Send::TooLarge ? Failure::PathMtuTooSmall : Failure::SocketError, now);
                send_cursor_ = cid;
                did_work = true;
                break;
            }
            if (!did_work)
                break;
        }
    }

    std::optional<EndpointEvent> next_event(Time now, Peer::ReceiveMode mode)
    {
        auto current = peers_.upper_bound(event_cursor_);
        for (std::size_t checked = 0; checked < peers_.size(); ++checked, ++current)
        {
            if (current == peers_.end())
                current = peers_.begin();
            auto &[cid, entry] = *current;
            const PeerHandle handle{entry.address, cid};
            if (entry.peer.take_connected())
            {
                event_cursor_ = cid;
                return PeerConnected{handle};
            }
            if (auto data = entry.peer.take_delivery(now, mode))
            {
                event_cursor_ = cid;
#ifdef BENCH_UPDATE_TRACE
                if (update_trace::observer && !reliable(data->channel))
                    update_trace::observer->delivered(cid, data->payload, data->received, data->ready, Clock::now());
#endif
                return MessageReceived{handle, data->channel, data->packet_number, std::move(data->payload)};
            }
            // A filtered poll may have skipped ready messages. Never let EOF or disconnect pass them.
            if (entry.peer.has_ready_delivery())
                continue;
            if (entry.peer.take_input_closed())
            {
                event_cursor_ = cid;
                return PeerInputClosed{handle};
            }
            if (const auto closed = entry.peer.take_disconnected())
            {
                event_cursor_ = cid;
                return PeerDisconnected{handle, closed->failure, closed->incomplete_receive};
            }
        }
        return std::nullopt;
    }

    /**
     * Removes peers that can be retired based on the current time, moving them to the retired list with a quarantine period. Also cleans up any retired peers whose quarantine period has expired.
     */
    void retire(Time now)
    {
        std::erase_if(retired_, [now](const auto &entry)
                      { return entry.second.until <= now; });
        for (auto it = peers_.begin(); it != peers_.end();)
        {
            if (!it->second.peer.can_retire(now))
            {
                ++it;
                continue;
            }
            retired_.emplace(it->first, Retired{it->second.address, it->second.peer.remote_id(), now + cid_quarantine});
            it = peers_.erase(it);
        }
    }

    Time next_deadline(Time now, Time deadline) const
    {
        for (const auto &[cid, entry] : peers_)
            if (const auto wakeup = entry.peer.wakeup(now, blocked_))
                deadline = std::min(deadline, *wakeup);
        return deadline;
    }

    Mode mode_;
    std::random_device random_;
    // Maps connection IDs to active peers and their associated remote addresses. Each entry contains the remote address and a Peer instance representing the state of the connection.
    std::map<Number, Entry> peers_;
    // Maps connection IDs to retired peers, which are no longer active but are kept in quarantine for a specified period. Each entry contains the remote address, the remote connection ID, and the time until which the peer is considered retired.
    std::map<Number, Retired> retired_;
    Number send_cursor_ = 0;
    Number event_cursor_ = 0;
    bool blocked_ = false;
};

Endpoint::Endpoint(Ipv4Address local, Mode mode) : impl_(std::make_unique<Impl>(local, mode)) {}
Endpoint::~Endpoint() = default;

Ipv4Address Endpoint::local_address() const { return impl_->socket.local_address(); }
PeerHandle Endpoint::connect(Ipv4Address destination) { return impl_->connect(destination, Clock::now()); }

bool Endpoint::send_message(PeerHandle peer, Channel channel, std::span<const std::uint8_t> payload)
{
    return impl_->peer(peer).queue(channel, payload, Clock::now());
}

void Endpoint::finish_sending(PeerHandle peer) { impl_->peer(peer).finish_sending(Clock::now()); }

void Endpoint::disconnect(PeerHandle peer) { impl_->peer(peer).disconnect(Clock::now()); }

void Endpoint::enable_send_statistics(PeerHandle peer) { impl_->peer(peer).enable_send_statistics(); }

PeerSendStatistics Endpoint::send_statistics(PeerHandle peer) const { return impl_->send_statistics(peer); }

std::optional<EndpointEvent> Endpoint::service_for(std::chrono::milliseconds timeout)
{
    return impl_->service(timeout, Peer::ReceiveMode::Scheduled);
}

std::optional<EndpointEvent> Endpoint::take_reliable(std::chrono::milliseconds timeout)
{
    return impl_->service(timeout, Peer::ReceiveMode::Reliable);
}

std::optional<EndpointEvent> Endpoint::take_unreliable(std::chrono::milliseconds timeout)
{
    return impl_->service(timeout, Peer::ReceiveMode::Unreliable);
}
