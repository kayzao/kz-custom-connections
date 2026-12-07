#include "connection.hpp"
#include "packet.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <limits>
#include <random>
#include <stdexcept>
#include <system_error>
#include <utility>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>
#include <poll.h>

namespace
{

    // Max UDP datagram size (including seqnum, frames, etc)
    constexpr std::size_t max_datagram_size = 1200;

    // Size of packet seqnum in bytes
    constexpr std::size_t sequence_size = 4;

    // Type, version, and one ID. Accept carries both the attempt and session IDs.
    constexpr std::size_t single_id_header_size = 6;
    constexpr std::size_t accept_header_size = 10;

    // Version number, written into each frame
    constexpr std::uint8_t protocol_version = 3;

    // Rety timeout between handshake retries
    constexpr auto retry_interval = std::chrono::milliseconds{200};
    constexpr auto pending_timeout = std::chrono::seconds{5};
    constexpr auto peer_idle_timeout = std::chrono::minutes{2};
    constexpr std::size_t max_peers = 64;

    // Monotonic clock used for timeout deadlines
    using Clock = std::chrono::steady_clock;

    // Identifies frame kinds (Connect, Accept, Confirm, Ready, Data)
    enum class FrameType : std::uint8_t
    {
        Connect = 1,
        Accept,
        Confirm,
        Ready,
        Data
    };

    // Exception for malformed/oversized datagrams
    class InvalidDatagram : public std::runtime_error
    {
        using std::runtime_error::runtime_error;
    };

    // Struct holding frame type, handshake ID, and session ID.
    struct Frame
    {
        FrameType type;
        std::uint32_t attempt_id;
        std::uint32_t session;
    };

    std::vector<std::uint8_t> encode_frame(Frame frame)
    {
        std::vector<std::uint8_t> bytes{static_cast<std::uint8_t>(frame.type), protocol_version};
        // If connecting or accepting, attempt id must be tracked
        if (frame.type == FrameType::Connect || frame.type == FrameType::Accept)
        {
            append_u32_be(bytes, frame.attempt_id);
        }
        // all frames should have session id except Connect
        if (frame.type != FrameType::Connect)
        {
            append_u32_be(bytes, frame.session);
        }
        return bytes;
    }

    // Parses a frame header, and rejects short, wrong-version, or incorrectly sized control frames.
    std::optional<Frame> decode_frame(std::span<const std::uint8_t> bytes)
    {
        if (bytes.size() < single_id_header_size || bytes[1] != protocol_version)
        {
            return std::nullopt;
        }
        const auto type = static_cast<FrameType>(bytes[0]);
        const auto header_size = type == FrameType::Accept ? accept_header_size : single_id_header_size;
        if (type != FrameType::Data && bytes.size() != header_size)
        {
            return std::nullopt;
        }

        // First ID (attemptID or sessionID depending on frame type)
        const auto first_id = *read_u32_be(bytes.subspan(2));
        if (first_id == 0)
        {
            return std::nullopt;
        }
        switch (type)
        {
        case FrameType::Connect:
            return Frame{type, first_id, 0};
        case FrameType::Accept:
        {
            // session is the second id
            const auto session = *read_u32_be(bytes.subspan(single_id_header_size));
            if (session != 0)
            {
                return Frame{type, first_id, session};
            }
            break;
        }
        case FrameType::Confirm:
        case FrameType::Ready:
        case FrameType::Data:
            return Frame{type, 0, first_id};
        }
        return std::nullopt;
    }

    // Generates a nonzero random 32-bit ID for a handshake attempt or session.
    std::uint32_t fresh_id()
    {
        std::random_device random;
        return std::uniform_int_distribution<std::uint32_t>{1}(random);
    }

    /**
     * Creates and returns a sockaddr_in structure initialized with the provided Ipv4Address.
     * It sets the address family to IPv4, converts port to network byte order, and sets the address in network byte order.
     */
    sockaddr_in socket_address(Ipv4Address address)
    {
        sockaddr_in result{};
        result.sin_family = AF_INET;
        result.sin_port = htons(address.port);
        result.sin_addr.s_addr = htonl(address.ip);
        return result;
    }
}

/**
 *  Static method that takes a string view representing an IPv4 address and a port number.
 *  It validates the address format, and returns the representative Ipv4Address object.
 *  If the input is invalid, it throws an std::invalid_argument exception.
 */
Ipv4Address Ipv4Address::parse(std::string_view ip, std::uint16_t port)
{
    in_addr address{};
    if (ip.find('\0') != std::string_view::npos ||
        inet_pton(AF_INET, std::string(ip).c_str(), &address) != 1)
    {
        throw std::invalid_argument("invalid IPv4 address: " + std::string(ip));
    }
    return {ntohl(address.s_addr), port};
}

std::string Ipv4Address::to_string() const
{
    const in_addr address{htonl(ip)};
    char text[INET_ADDRSTRLEN];
    if (!inet_ntop(AF_INET, &address, text, sizeof(text)))
    {
        throw std::system_error(errno, std::generic_category(), "inet_ntop");
    }
    return std::string(text) + ':' + std::to_string(port);
}

Endpoint::Endpoint(Ipv4Address local, Mode mode) : mode_(mode)
{
    fd_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd_ < 0)
    {
        throw std::system_error(errno, std::generic_category(), "socket");
    }

    const auto address = socket_address(local);

    if (bind(fd_, reinterpret_cast<const sockaddr *>(&address),
             sizeof(address)) < 0)
    {
        const int error = errno;
        close(fd_);
        throw std::system_error(error, std::generic_category(), "bind");
    }
}

// Closes the socket owned by this endpoint.
Endpoint::~Endpoint()
{
    close(fd_);
}

// Blocks for one datagram and returns its payload and source address.
ReceivedPacket Endpoint::receive()
{
    // The 1,200-byte budget includes the sequence header.
    std::array<std::uint8_t, max_datagram_size> buffer;
    iovec bytes{buffer.data(), buffer.size()};

    // store source address
    sockaddr_in src{};
    src.sin_family = AF_INET;

    msghdr message{};
    message.msg_name = &src; // stores src address
    message.msg_namelen = sizeof(src);
    message.msg_iov = &bytes; // stores datagram bytes
    message.msg_iovlen = 1;

    const auto received = recvmsg(fd_, &message, 0);

    if (received < 0)
    {
        throw std::system_error(errno, std::generic_category(), "recvmsg");
    }
    if ((message.msg_flags & MSG_TRUNC) != 0)
    {
        throw InvalidDatagram("Datagram exceeds the 1200-byte demo limit");
    }

    const auto packet = decode_payload({buffer.data(), static_cast<std::size_t>(received)});
    if (!packet)
    {
        throw InvalidDatagram("Datagram is shorter than the four-byte sequence header");
    }

    return ReceivedPacket{
        packet->sequence,
        {ntohl(src.sin_addr.s_addr), ntohs(src.sin_port)},
        std::vector<std::uint8_t>(
            packet->payload.begin(),
            packet->payload.end())};
}

// Waits up to timeout for a datagram; returns nullopt on timeout and throws on socket/packet errors.
std::optional<ReceivedPacket> Endpoint::receive_for(std::chrono::milliseconds timeout)
{
    if (timeout.count() < 0)
    {
        throw std::invalid_argument("timeout cannot be negative");
    }
    if (timeout.count() > std::numeric_limits<int>::max())
    {
        throw std::invalid_argument("timeout is too large for poll");
    }

    pollfd socket_event{};
    socket_event.fd = fd_;
    socket_event.events = POLLIN;

    const int ready = poll(&socket_event, 1, static_cast<int>(timeout.count()));

    if (ready == 0)
    {
        // Timeout exceeded
        return std::nullopt;
    }
    if (ready < 0)
    {
        throw std::system_error(errno, std::generic_category(), "poll");
    }

    return receive();
}

void Endpoint::send_to(Ipv4Address destination,
                       std::span<const std::uint8_t> payload)
{
    if (payload.size() > max_datagram_size - sequence_size)
    {
        throw std::length_error("Payload exceeds the 1196-byte demo limit");
    }

    auto packet = encode_num_in_payload(next_sequence_);
    packet.insert(packet.end(), payload.begin(), payload.end());

    const auto address = socket_address(destination);

    const auto sent = sendto(
        fd_,
        packet.data(),
        packet.size(),
        0,
        reinterpret_cast<const sockaddr *>(&address),
        sizeof(address));
    if (sent < 0)
    {
        throw std::system_error(errno, std::generic_category(), "sendto");
    }
    ++next_sequence_;
}

// Receives until a deadline, ignoring malformed datagrams encountered along the way.
std::optional<ReceivedPacket> Endpoint::receive_until(Clock::time_point deadline)
{
    while (Clock::now() < deadline)
    {
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
            deadline - Clock::now());
        if (remaining.count() <= 0)
        {
            break;
        }
        constexpr auto max_poll_timeout = std::chrono::milliseconds{std::numeric_limits<int>::max()};
        try
        {
            return receive_for(std::min(remaining, max_poll_timeout));
        }
        catch (const InvalidDatagram &)
        {
            // Ignore malformed datagrams within this operation's deadline.
        }
    }
    return std::nullopt;
}

// Performs the client handshake, retrying until the peer is ready or the timeout expires.
PeerHandle Endpoint::connect_to(Ipv4Address destination,
                                std::chrono::milliseconds timeout)
{
    if (mode_ != Mode::Client)
    {
        throw std::logic_error("only client endpoints can initiate connections");
    }
    // Remove expired peer from table
    std::erase_if(peers_, [](const auto &entry)
                  { return entry.second.expires_at <= Clock::now(); });
    // Prevents client endpoints from connecting to another peer while active
    if (!peers_.empty())
    {
        throw std::logic_error("endpoint already has a peer");
    }
    if (timeout.count() <= 0 || timeout.count() > std::numeric_limits<int>::max())
    {
        throw std::invalid_argument("handshake timeout must fit a positive poll timeout");
    }

    const auto deadline = Clock::now() + timeout;
    const auto attempt_id = fresh_id();
    Frame outgoing{FrameType::Connect, attempt_id, 0};

    while (Clock::now() < deadline)
    {
        send_to(destination, encode_frame(outgoing));
        const auto retry_at = std::min(deadline, Clock::now() + retry_interval);
        while (auto packet = receive_until(retry_at))
        {
            const auto frame = decode_frame(packet->payload);
            if (packet->source != destination || !frame)
            {
                continue;
            }
            if (outgoing.type == FrameType::Connect && frame->type == FrameType::Accept &&
                frame->attempt_id == attempt_id)
            {
                outgoing = Frame{FrameType::Confirm, 0, frame->session};
                break;
            }
            if (outgoing.type == FrameType::Confirm && frame->type == FrameType::Ready &&
                frame->session == outgoing.session)
            {
                peers_.emplace(destination, Peer{0, frame->session, true,
                                                 Clock::now() + peer_idle_timeout});
                return {destination, frame->session};
            }
        }
    }
    throw std::runtime_error("connection handshake timed out");
}

void Endpoint::send_message(PeerHandle handle, std::span<const std::uint8_t> payload)
{
    const auto peer = peers_.find(handle.address);
    if (peer == peers_.end() || !peer->second.established ||
        peer->second.session != handle.session || peer->second.expires_at <= Clock::now())
    {
        throw std::logic_error("peer session is no longer connected");
    }
    if (payload.size() > max_datagram_size - sequence_size - single_id_header_size)
    {
        throw std::length_error("message exceeds the connected payload limit");
    }

    auto bytes = encode_frame({FrameType::Data, 0, handle.session});
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    send_to(handle.address, bytes);
}
/**
 * Waits for network traffic until the timeout. Will either return a newly created Peer or a received message
 */
std::optional<EndpointEvent> Endpoint::service_for(std::chrono::milliseconds timeout)
{
    if (timeout.count() <= 0 || timeout.count() > std::numeric_limits<int>::max())
    {
        throw std::invalid_argument("service timeout must fit a positive poll timeout");
    }

    const auto deadline = Clock::now() + timeout;
    while (auto packet = receive_until(deadline))
    {
        const auto frame = decode_frame(packet->payload);
        if (!frame)
        {
            continue;
        }

        const auto source = packet->source;
        const auto now = Clock::now();

        // If we are a Server, and the frame is trying a Connect for the first step:
        if (mode_ == Mode::Server && frame->type == FrameType::Connect)
        {
            // remove expired peer records if their connection is expired
            std::erase_if(peers_, [now](const auto &entry)
                          { return entry.second.expires_at <= now; });
            auto peer = peers_.find(source);

            // if we aren't already connected with this peer, and we have space,
            if (peer == peers_.end() && peers_.size() < max_peers)
            {
                // Add this peer with random session ID, set its state respectively
                // Update peer variable to keep track of inserted peer
                peer = peers_.emplace(source, Peer{frame->attempt_id, fresh_id(), false,
                                                   now + pending_timeout})
                           .first;
            }
            if (peer != peers_.end() && !peer->second.established &&
                peer->second.attempt_id == frame->attempt_id)
            {
                send_to(source, encode_frame({FrameType::Accept, frame->attempt_id, peer->second.session}));
            }

            // move onto next datagram
            continue;
        }

        // if packet is from unrecognized source, drop
        const auto entry = peers_.find(source);
        if (entry == peers_.end())
        {
            continue;
        }

        auto &peer = entry->second;
        if (peer.expires_at <= now || peer.session != frame->session)
        {
            continue;
        }

        const PeerHandle handle{source, peer.session};
        if (mode_ == Mode::Server && frame->type == FrameType::Confirm)
        {
            // A duplicate Confirm can mean the client missed Ready.
            send_to(source, encode_frame({FrameType::Ready, 0, peer.session}));
            peer.expires_at = now + peer_idle_timeout;
            if (!peer.established)
            {
                peer.established = true;
                peer.attempt_id = 0;
                return PeerConnected{handle};
            }
        }
        else if (peer.established && frame->type == FrameType::Data)
        {
            // update connection expiration time, save payload
            peer.expires_at = now + peer_idle_timeout;
            packet->payload.erase(packet->payload.begin(), packet->payload.begin() + single_id_header_size);
            return MessageReceived{handle, std::move(*packet)};
        }
    }
    return std::nullopt;
}
