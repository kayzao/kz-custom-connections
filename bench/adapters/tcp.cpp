#include "protocol.hpp"

#include <algorithm>
#include <array>
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <map>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace bench
{
namespace
{
constexpr std::size_t length_bytes = sizeof(std::uint32_t);
constexpr std::size_t send_queue_limit = 1024 * 1024;
constexpr std::size_t max_peers = 64;
constexpr unsigned write_batch = 64;
constexpr std::size_t write_budget = 256 * 1024;
#ifdef MSG_NOSIGNAL
constexpr int send_flags = MSG_NOSIGNAL;
#else
constexpr int send_flags = 0;
#endif

[[noreturn]] void socket_error(const char *operation)
{
    throw std::system_error(errno, std::generic_category(), operation);
}

std::string error_message(const char *operation, int error)
{
    return std::string(operation) + ": " + std::generic_category().message(error);
}

sockaddr_in address_of(const Address &address)
{
    sockaddr_in result{};
    result.sin_family = AF_INET;
    result.sin_port = htons(address.port);
    if (inet_pton(AF_INET, address.ip.c_str(), &result.sin_addr) != 1)
        throw std::invalid_argument("TCP requires numeric IPv4 addresses");
    return result;
}

Address remote_address(const sockaddr_in &address)
{
    char ip[INET_ADDRSTRLEN];
    if (!inet_ntop(AF_INET, &address.sin_addr, ip, sizeof(ip)))
        socket_error("TCP peer address");
    return {ip, ntohs(address.sin_port)};
}

class Socket
{
public:
    explicit Socket(int fd) : fd_(fd)
    {
        if (fd_ < 0)
            socket_error("TCP socket");
    }
    ~Socket()
    {
        if (fd_ >= 0)
            ::close(fd_);
    }
    Socket(Socket &&other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Socket &operator=(Socket &&) = delete;
    int fd() const { return fd_; }

    void nonblocking() const
    {
        const int flags = ::fcntl(fd_, F_GETFL);
        if (flags < 0 || ::fcntl(fd_, F_SETFL, flags | O_NONBLOCK) < 0)
            socket_error("TCP nonblocking mode");
    }

    void set_option(int level, int option, const char *operation) const
    {
        const int enabled = 1;
        if (::setsockopt(fd_, level, option, &enabled, sizeof(enabled)) < 0)
            socket_error(operation);
    }

    void configure_stream() const
    {
        set_option(IPPROTO_TCP, TCP_NODELAY, "TCP_NODELAY");
#ifdef SO_NOSIGPIPE
        set_option(SOL_SOCKET, SO_NOSIGPIPE, "TCP SO_NOSIGPIPE");
#endif
    }

    void bind(const Address &local) const
    {
        const auto address = address_of(local);
        if (::bind(fd_, reinterpret_cast<const sockaddr *>(&address), sizeof(address)) < 0)
            socket_error("TCP bind");
    }

    int pending_error() const
    {
        int error = 0;
        socklen_t size = sizeof(error);
        if (::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &error, &size) < 0)
            return errno;
        return error;
    }

private:
    int fd_;
};

struct Peer
{
    Peer(Socket socket, bool connecting, Address remote)
        : socket(std::move(socket)), connecting(connecting), remote(std::move(remote)) {}

    Socket socket;
    bool connecting;
    Address remote;
    bool finishing = false;
    Bytes incoming;
    std::deque<Bytes> outgoing;
    std::size_t queued_bytes = 0;
    std::size_t send_offset = 0;
};

class Tcp final : public TcpTransport
{
public:
    Tcp(const Address &local, bool server, std::size_t minimum_frame_size)
        : local_(local), minimum_frame_size_(minimum_frame_size)
    {
        if (!server)
            return;

        listener_.emplace(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
        listener_->nonblocking();
        listener_->set_option(SOL_SOCKET, SO_REUSEADDR, "TCP SO_REUSEADDR");
        listener_->bind(local);
        if (::listen(listener_->fd(), max_peers) < 0)
            socket_error("TCP listen");
        sockaddr_in address{};
        socklen_t size = sizeof(address);
        if (::getsockname(listener_->fd(), reinterpret_cast<sockaddr *>(&address), &size) < 0)
            socket_error("TCP getsockname");
        local_.port = ntohs(address.sin_port);
    }

    TransportInfo info() const override
    {
        return {"tcp", "system TCP", "TCP byte stream with four-byte length framing",
                "kernel TCP segmentation", false, "one FIFO stream, TCP_NODELAY, 1 MiB send queue per peer",
                Delivery::ReliableOrdered};
    }

    std::optional<std::uint16_t> bound_port() const override
    {
        if (listener_)
            return local_.port;
        return std::nullopt;
    }

    void connect(const Address &remote) override
    {
        if (!peers_.empty())
            throw std::logic_error("TCP connect requires an idle client");
        connect_peer(remote);
    }

    PeerId connect_peer(const Address &remote) override
    {
        if (listener_ || peers_.size() >= max_peers)
            throw std::logic_error("TCP connect requires a client with a free peer slot");
        const auto address = address_of(remote);
        Socket socket(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
        socket.nonblocking();
        socket.configure_stream();
        socket.bind(local_);
        const bool pending = ::connect(socket.fd(), reinterpret_cast<const sockaddr *>(&address),
                                       sizeof(address)) < 0;
        if (pending && errno != EINPROGRESS && errno != EINTR)
            socket_error("TCP connect");
        return add_peer(std::move(socket), pending, remote);
    }

    bool send(PeerId id, Delivery delivery, std::span<const std::uint8_t> bytes) override
    {
        const auto found = peers_.find(id);
        if (delivery != Delivery::ReliableOrdered || found == peers_.end() || found->second.connecting ||
            found->second.finishing || bytes.size() < minimum_frame_size_ || bytes.size() > max_message_size)
            return false;

        auto &peer = found->second;
        const auto size = bytes.size() + length_bytes;
        if (size > send_queue_limit - peer.queued_bytes)
            return false;

        Bytes frame(size);
        const auto length = htonl(static_cast<std::uint32_t>(bytes.size()));
        std::memcpy(frame.data(), &length, length_bytes);
        std::copy(bytes.begin(), bytes.end(), frame.begin() + length_bytes);
        peer.outgoing.push_back(std::move(frame));
        peer.queued_bytes += size;
        return true;
    }

    std::optional<Event> poll(Milliseconds wait) override
    {
        if (events_.empty())
            service(wait);
        if (events_.empty())
            return std::nullopt;
        auto event = std::move(events_.front());
        events_.pop_front();
        return event;
    }

    void close(PeerId id) override
    {
        if (peers_.contains(id))
            disconnect(id, "closed locally");
    }

    void finish(PeerId id) override
    {
        const auto found = peers_.find(id);
        if (found == peers_.end())
            return;
        if (found->second.outgoing.empty())
            close(id);
        else
            found->second.finishing = true;
    }

private:
    PeerId add_peer(Socket socket, bool connecting, Address remote)
    {
        const auto id = next_peer_++;
        const auto peer = peers_.try_emplace(id, std::move(socket), connecting, std::move(remote)).first;
        if (!connecting)
            events_.push_back({EventType::Connected, id, {}, {}, peer->second.remote});
        return id;
    }

    void disconnect(PeerId id, std::string reason)
    {
        peers_.erase(id);
        events_.push_back({EventType::Disconnected, id, {}, std::move(reason)});
    }

    void accept_peer()
    {
        sockaddr_in address{};
        socklen_t size = sizeof(address);
        const int fd = ::accept(listener_->fd(), reinterpret_cast<sockaddr *>(&address), &size);
        if (fd < 0)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED)
                return;
            socket_error("TCP accept");
        }
        Socket socket(fd);
        if (peers_.size() >= max_peers)
            return;
        socket.nonblocking();
        socket.configure_stream();
        add_peer(std::move(socket), false, remote_address(address));
    }

    void service(Milliseconds wait)
    {
        std::array<pollfd, max_peers + 1> fds;
        std::array<PeerId, max_peers + 1> ids;
        std::size_t count = 0;
        if (listener_)
            fds[count++] = {listener_->fd(), POLLIN, 0};
        for (const auto &[id, peer] : peers_)
        {
            short interests = POLLIN;
            if (peer.connecting || !peer.outgoing.empty())
                interests |= POLLOUT;
            ids[count] = id;
            fds[count++] = {peer.socket.fd(), interests, 0};
        }

        const int ready = ::poll(fds.data(), count, static_cast<int>(wait.count()));
        if (ready < 0 && errno != EINTR)
            socket_error("TCP poll");
        if (ready <= 0)
            return;

        const std::size_t first_peer = listener_ ? 1 : 0;
        if (listener_ && fds[0].revents)
        {
            if (fds[0].revents & (POLLERR | POLLHUP | POLLNVAL))
                throw std::runtime_error("TCP listener failed");
            accept_peer();
        }
        for (std::size_t i = first_peer; i < count; ++i)
            if (fds[i].revents)
                service_peer(ids[i], fds[i].revents);
    }

    void service_peer(PeerId id, short ready)
    {
        auto &peer = peers_.at(id);
        if (ready & POLLNVAL)
        {
            disconnect(id, "invalid TCP socket");
            return;
        }
        if (peer.connecting)
        {
            const int error = peer.socket.pending_error();
            if (error)
                disconnect(id, error_message("TCP connect", error));
            else
            {
                peer.connecting = false;
                events_.push_back({EventType::Connected, id, {}, {}, peer.remote});
            }
            return;
        }
        // Read any buffered bytes before reporting a hangup.
        if ((ready & (POLLIN | POLLHUP | POLLERR)) && !receive(id, peer))
            return;
        if ((ready & POLLOUT) && !(ready & (POLLHUP | POLLERR)))
            flush(id, peer);
    }

    bool receive(PeerId id, Peer &peer)
    {
        std::array<std::uint8_t, 16 * 1024> buffer;
        const auto count = ::recv(peer.socket.fd(), buffer.data(), buffer.size(), 0);
        if (count < 0)
        {
            const int error = errno;
            if (error == EAGAIN || error == EWOULDBLOCK || error == EINTR)
                return true;
            disconnect(id, error_message("TCP receive", error));
            return false;
        }
        if (count == 0)
        {
            disconnect(id, peer.incoming.empty() ? "TCP peer closed" : "TCP peer closed mid-frame");
            return false;
        }

        auto &input = peer.incoming;
        input.insert(input.end(), buffer.begin(), buffer.begin() + count);
        std::size_t consumed = 0;
        while (input.size() - consumed >= length_bytes)
        {
            std::uint32_t length;
            std::memcpy(&length, input.data() + consumed, length_bytes);
            const auto size = ntohl(length);
            if (size < minimum_frame_size_ || size > max_message_size)
            {
                disconnect(id, "invalid TCP frame length");
                return false;
            }
            if (input.size() - consumed - length_bytes < size)
                break;
            const auto start = input.begin() + consumed + length_bytes;
            events_.push_back({EventType::Message, id, Bytes(start, start + size)});
            consumed += length_bytes + size;
        }
        input.erase(input.begin(), input.begin() + consumed);
        return true;
    }

    void flush(PeerId id, Peer &peer)
    {
        std::size_t budget = write_budget;
        for (unsigned i = 0; i < write_batch && budget && !peer.outgoing.empty(); ++i)
        {
            const auto &frame = peer.outgoing.front();
            const auto size = std::min(budget, frame.size() - peer.send_offset);
            const auto count = ::send(peer.socket.fd(), frame.data() + peer.send_offset, size, send_flags);
            if (count < 0)
            {
                const int error = errno;
                if (error != EAGAIN && error != EWOULDBLOCK && error != EINTR)
                    disconnect(id, error_message("TCP send", error));
                return;
            }
            if (count == 0)
                return;
            peer.send_offset += count;
            budget -= count;
            if (peer.send_offset == frame.size())
            {
                peer.queued_bytes -= frame.size();
                peer.outgoing.pop_front();
                peer.send_offset = 0;
            }
        }
        if (peer.finishing && peer.outgoing.empty())
            close(id);
    }

    Address local_;
    std::size_t minimum_frame_size_;
    std::optional<Socket> listener_;
    std::map<PeerId, Peer> peers_;
    std::deque<Event> events_;
    PeerId next_peer_ = 1;
};
}

std::unique_ptr<Transport> make_tcp(const Address &local, bool server)
{
    return make_tcp(local, server, header_size);
}

std::unique_ptr<TcpTransport> make_tcp(const Address &local, bool server, std::size_t minimum_frame_size)
{
    return std::make_unique<Tcp>(local, server, minimum_frame_size);
}
}
