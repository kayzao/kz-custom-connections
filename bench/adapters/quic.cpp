#include "protocol.hpp"

#include <algorithm>
#include <array>
#include <arpa/inet.h>
#include <cerrno>
#include <deque>
#include <exception>
#include <fcntl.h>
#include <map>
#include <picoquic.h>
#include <poll.h>
#include <stdexcept>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace bench
{
namespace
{
constexpr char alpn[] = "kz-bench";
constexpr std::uint64_t reliable_stream = 0;
constexpr std::size_t length_bytes = sizeof(std::uint32_t);
constexpr std::size_t stream_queue_limit = 1024 * 1024;
constexpr std::size_t datagram_queue_limit = 256;
constexpr std::size_t handshake_inbox_limit = 1024 * 1024;
constexpr unsigned io_batch = 64;

sockaddr_in address_of(const Address &address)
{
    sockaddr_in result{};
    result.sin_family = AF_INET;
    result.sin_port = htons(address.port);
    if (inet_pton(AF_INET, address.ip.c_str(), &result.sin_addr) != 1)
        throw std::invalid_argument("QUIC requires numeric IPv4 addresses");
    return result;
}

[[noreturn]] void socket_error(const char *operation)
{
    throw std::system_error(errno, std::generic_category(), operation);
}

class Socket
{
public:
    explicit Socket(const Address &address) : local(address_of(address)), fd(::socket(AF_INET, SOCK_DGRAM, 0))
    {
        if (fd < 0)
            socket_error("QUIC socket");
        socklen_t size = sizeof(local);
        if (::bind(fd, reinterpret_cast<const sockaddr *>(&local), sizeof(local)) < 0 ||
            ::getsockname(fd, reinterpret_cast<sockaddr *>(&local), &size) < 0 ||
            ::fcntl(fd, F_SETFL, O_NONBLOCK) < 0)
        {
            const int error = errno;
            ::close(fd);
            throw std::system_error(error, std::generic_category(), "QUIC bind");
        }
    }

    ~Socket() { ::close(fd); }
    Socket(const Socket &) = delete;
    Socket &operator=(const Socket &) = delete;

    sockaddr_in local;
    int fd;
};

struct Peer
{
    bool ready = false;
    Bytes incoming;
    std::deque<Bytes> handshake_inbox;
    std::size_t handshake_inbox_bytes = 0;
    std::deque<Bytes> stream;
    std::size_t queued_stream_bytes = 0;
    std::size_t stream_offset = 0;
    std::deque<Bytes> datagrams;
};

using Engine = std::unique_ptr<picoquic_quic_t, decltype(&picoquic_free)>;

PeerId peer_id(picoquic_cnx_t *cnx) { return reinterpret_cast<std::uintptr_t>(cnx); }

class Quic final : public Transport
{
public:
    Quic(const Address &local, bool server, const TlsFiles &tls) : socket_(local)
    {
        if (server && (tls.certificate.empty() || tls.key.empty()))
            throw std::invalid_argument("QUIC server requires --cert and --key");
        if (!server && tls.trust.empty())
            throw std::invalid_argument("QUIC client requires --trust with a PEM CA or test certificate");

        engine_.reset(picoquic_create(64, server ? tls.certificate.c_str() : nullptr,
            server ? tls.key.c_str() : nullptr, server ? nullptr : tls.trust.c_str(),
            alpn, &Quic::callback, this, nullptr, nullptr, nullptr, picoquic_current_time(),
            nullptr, nullptr, nullptr, 0));
        if (!engine_ || picoquic_set_default_tp_value(engine_.get(),
                picoquic_tp_max_datagram_frame_size, PICOQUIC_MAX_PACKET_SIZE) != 0)
            throw std::runtime_error("could not initialize Picoquic with DATAGRAM support");
    }

    TransportInfo info() const override
    {
        return {"quic", "Picoquic " PICOQUIC_VERSION " " BENCH_PICOQUIC_REVISION,
                "STREAM byte ranges with length framing", "Picoquic packetization", true,
                "one reliable stream and RFC 9221 DATAGRAM frames"};
    }

    void connect(const Address &remote) override
    {
        auto address = address_of(remote);
        auto *cnx = picoquic_create_client_cnx(engine_.get(), reinterpret_cast<sockaddr *>(&address),
            picoquic_current_time(), 0, remote.ip.c_str(), alpn, &Quic::callback, this);
        if (!cnx)
            throw std::runtime_error("could not start Picoquic connection");
        peers_.try_emplace(peer_id(cnx));
    }

    bool send(PeerId id, Delivery delivery, std::span<const std::uint8_t> bytes) override
    {
        auto &peer = peers_.at(id);
        auto *cnx = reinterpret_cast<picoquic_cnx_t *>(static_cast<std::uintptr_t>(id));
        if (delivery == Delivery::UnreliableUnordered)
        {
            if (peer.datagrams.size() >= datagram_queue_limit || bytes.size() > max_update_size)
                return false;
            peer.datagrams.emplace_back(bytes.begin(), bytes.end());
            if (picoquic_mark_datagram_ready(cnx, 1) != 0)
            {
                peer.datagrams.pop_back();
                return false;
            }
            return true;
        }

        if (bytes.size() + length_bytes > stream_queue_limit - peer.queued_stream_bytes)
            return false;
        Bytes frame(bytes.size() + length_bytes);
        auto size = static_cast<std::uint32_t>(bytes.size());
        for (std::size_t i = length_bytes; i > 0; --i)
        {
            frame[i - 1] = static_cast<std::uint8_t>(size);
            size >>= 8;
        }
        std::copy(bytes.begin(), bytes.end(), frame.begin() + length_bytes);
        peer.stream.push_back(std::move(frame));
        if (picoquic_mark_active_stream(cnx, reliable_stream, 1, nullptr) != 0)
        {
            peer.stream.pop_back();
            return false;
        }
        peer.queued_stream_bytes += bytes.size() + length_bytes;
        return true;
    }

    void close(PeerId id) override
    {
        if (peers_.contains(id))
            picoquic_close(reinterpret_cast<picoquic_cnx_t *>(static_cast<std::uintptr_t>(id)), 0);
    }

    std::optional<Event> poll(Milliseconds wait) override
    {
        service();
        if (events_.empty() && wait > 0ms)
        {
            const auto delay = picoquic_get_next_wake_delay(engine_.get(), picoquic_current_time(),
                std::chrono::duration_cast<std::chrono::microseconds>(wait).count());
            const auto interests = static_cast<short>(POLLIN | (send_size_ ? POLLOUT : 0));
            pollfd descriptor{socket_.fd, interests, 0};
            const auto timeout = send_size_ ? wait.count() : (delay + 999) / 1000;
            if (::poll(&descriptor, 1, static_cast<int>(timeout)) < 0 && errno != EINTR)
                socket_error("QUIC poll");
            service();
        }
        if (callback_error_)
            std::rethrow_exception(callback_error_);
        if (events_.empty())
            return std::nullopt;
        auto event = std::move(events_.front());
        events_.pop_front();
        return event;
    }

private:
    void service()
    {
        for (unsigned i = 0; i < io_batch; ++i)
        {
            std::array<std::uint8_t, PICOQUIC_MAX_PACKET_SIZE> packet;
            sockaddr_storage from{};
            socklen_t size = sizeof(from);
            const auto received = ::recvfrom(socket_.fd, packet.data(), packet.size(), 0,
                reinterpret_cast<sockaddr *>(&from), &size);
            if (received < 0)
            {
                if (errno == EINTR)
                    continue;
                if (errno != EAGAIN && errno != EWOULDBLOCK)
                    socket_error("QUIC recvfrom");
                break;
            }
            picoquic_incoming_packet(engine_.get(), packet.data(), static_cast<std::size_t>(received),
                reinterpret_cast<sockaddr *>(&from), reinterpret_cast<sockaddr *>(&socket_.local),
                0, 0, picoquic_current_time());
        }

        for (unsigned i = 0; i < io_batch; ++i)
        {
            if (!send_size_)
            {
                sockaddr_storage source{};
                int interface_index = 0;
                const int result = picoquic_prepare_next_packet(engine_.get(), picoquic_current_time(),
                    outgoing_.data(), outgoing_.size(), &send_size_, &destination_, &source,
                    &interface_index, nullptr, nullptr);
                if (result != 0 || !send_size_)
                {
                    send_size_ = 0;
                    break;
                }
            }
            const auto sent = ::sendto(socket_.fd, outgoing_.data(), send_size_, 0,
                reinterpret_cast<sockaddr *>(&destination_), sizeof(sockaddr_in));
            if (sent < 0)
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
                    break;
                socket_error("QUIC sendto");
            }
            send_size_ = 0;
        }
    }

    static int callback(picoquic_cnx_t *cnx, std::uint64_t stream, std::uint8_t *bytes,
                        std::size_t length, picoquic_call_back_event_t kind, void *context, void *) noexcept
    {
        auto &self = *static_cast<Quic *>(context);
        try
        {
            return self.on_event(cnx, stream, bytes, length, kind);
        }
        catch (...)
        {
            self.callback_error_ = std::current_exception();
            return -1;
        }
    }

    int on_event(picoquic_cnx_t *cnx, std::uint64_t stream, std::uint8_t *bytes,
                 std::size_t length, picoquic_call_back_event_t kind)
    {
        const auto id = peer_id(cnx);
        switch (kind)
        {
        case picoquic_callback_ready:
        {
            auto &peer = peers_[id];
            const auto *remote = picoquic_get_transport_parameters(cnx, 0);
            if (!remote || remote->max_datagram_frame_size < max_update_size + 3)
                return picoquic_close(cnx, 1);
            if (!peer.ready)
            {
                peer.ready = true;
                events_.push_back({EventType::Connected, id});
                for (auto &message : peer.handshake_inbox)
                    events_.push_back({EventType::Message, id, std::move(message)});
                peer.handshake_inbox.clear();
                peer.handshake_inbox_bytes = 0;
            }
            return 0;
        }
        case picoquic_callback_stateless_reset:
        case picoquic_callback_close:
        case picoquic_callback_application_close:
        {
            std::string reason = kind == picoquic_callback_stateless_reset
                ? "QUIC stateless reset" : "QUIC connection closed";
            const auto local_error = picoquic_get_local_error(cnx);
            const auto remote_error = picoquic_get_remote_error(cnx);
            const auto application_error = picoquic_get_application_error(cnx);
            if (local_error != 0 || remote_error != 0 || application_error != 0)
                reason += " (local " + std::to_string(local_error) + ", remote " +
                          std::to_string(remote_error) + ", application " +
                          std::to_string(application_error) + ")";
            events_.push_back({EventType::Disconnected, id, {}, std::move(reason)});
            peers_.erase(id);
            return 0;
        }
        default:
            break;
        }

        switch (kind)
        {
        case picoquic_callback_stream_data:
            return stream == reliable_stream ? read_stream(cnx, peers_[id], {bytes, length})
                                             : picoquic_close(cnx, 1);
        case picoquic_callback_stream_fin:
        case picoquic_callback_stream_reset:
        case picoquic_callback_stop_sending:
            return picoquic_close(cnx, 1);
        case picoquic_callback_datagram:
            if (length >= header_size && length <= max_update_size)
                queue_message(cnx, peers_[id], Bytes(bytes, bytes + length));
            return 0;
        case picoquic_callback_prepare_to_send:
            return write_stream(peers_.at(id), bytes, length);
        case picoquic_callback_prepare_datagram:
            return write_datagram(peers_.at(id), bytes, length);
        default:
            return 0;
        }
    }

    int read_stream(picoquic_cnx_t *cnx, Peer &peer, std::span<const std::uint8_t> bytes)
    {
        auto &input = peer.incoming;
        input.insert(input.end(), bytes.begin(), bytes.end());
        std::size_t consumed = 0;
        while (input.size() - consumed >= length_bytes)
        {
            std::uint32_t size = 0;
            for (std::size_t i = 0; i < length_bytes; ++i)
                size = (size << 8) | input[consumed + i];
            if (size < header_size || size > max_message_size)
                return picoquic_close(cnx, 1);
            if (input.size() - consumed - length_bytes < size)
                break;
            auto start = input.begin() + consumed + length_bytes;
            if (!queue_message(cnx, peer, Bytes(start, start + size)))
                return -1;
            consumed += length_bytes + size;
        }
        input.erase(input.begin(), input.begin() + consumed);
        return 0;
    }

    bool queue_message(picoquic_cnx_t *cnx, Peer &peer, Bytes message)
    {
        if (peer.ready)
            events_.push_back({EventType::Message, peer_id(cnx), std::move(message)});
        else
        {
            // A protected packet can arrive before Picoquic reports handshake completion.
            if (message.size() > handshake_inbox_limit - peer.handshake_inbox_bytes)
            {
                picoquic_close(cnx, 1);
                return false;
            }
            peer.handshake_inbox_bytes += message.size();
            peer.handshake_inbox.push_back(std::move(message));
        }
        return true;
    }

    static int write_stream(Peer &peer, void *context, std::size_t available)
    {
        if (peer.stream.empty())
            return picoquic_provide_stream_data_buffer(context, 0, 0, 0) ? 0 : -1;
        const auto &front = peer.stream.front();
        const auto count = std::min(available, front.size() - peer.stream_offset);
        const bool finished = count == front.size() - peer.stream_offset;
        auto *buffer = picoquic_provide_stream_data_buffer(context, count, 0,
            !finished || peer.stream.size() > 1);
        if (!buffer)
            return -1;
        std::copy_n(front.data() + peer.stream_offset, count, buffer);
        peer.queued_stream_bytes -= count;
        if (finished)
        {
            peer.stream.pop_front();
            peer.stream_offset = 0;
        }
        else
            peer.stream_offset += count;
        return 0;
    }

    static int write_datagram(Peer &peer, void *context, std::size_t available)
    {
        auto &queue = peer.datagrams;
        if (queue.empty() || queue.front().size() > available)
        {
            picoquic_provide_datagram_buffer_ex(context, 0,
                queue.empty() ? picoquic_datagram_not_active : picoquic_datagram_active_any_path);
            return 0;
        }
        const auto &bytes = queue.front();
        auto *buffer = picoquic_provide_datagram_buffer_ex(context, bytes.size(),
            queue.size() > 1 ? picoquic_datagram_active_any_path : picoquic_datagram_not_active);
        if (!buffer)
            return 0;
        std::copy(bytes.begin(), bytes.end(), buffer);
        queue.pop_front();
        return 0;
    }

    Socket socket_;
    std::map<PeerId, Peer> peers_;
    std::deque<Event> events_;
    std::exception_ptr callback_error_;
    std::array<std::uint8_t, PICOQUIC_MAX_PACKET_SIZE> outgoing_{};
    sockaddr_storage destination_{};
    std::size_t send_size_ = 0;
    Engine engine_{nullptr, picoquic_free};
};
}

std::unique_ptr<Transport> make_quic(const Address &local, bool server, const TlsFiles &tls)
{
    return std::make_unique<Quic>(local, server, tls);
}
}
