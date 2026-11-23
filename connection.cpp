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

    // Size of protocol frame header in bytes (type, version, handshake ID, session ID)
    constexpr std::size_t frame_header_size = 10;

    // Version number, written into each frame
    constexpr std::uint8_t protocol_version = 1;

    // Rety timeout between handshake retries
    constexpr auto retry_interval = std::chrono::milliseconds{200};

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
        std::uint32_t handshake_id;
        std::uint32_t session;
    };

    // Serializes a frame header, including its type, version, handshake ID, and session ID.
    std::vector<std::uint8_t> encode_frame(Frame frame)
    {
        std::vector<std::uint8_t> bytes{static_cast<std::uint8_t>(frame.type), protocol_version};
        append_u32_be(bytes, frame.handshake_id);
        append_u32_be(bytes, frame.session);
        return bytes;
    }

    // Parses a frame header, and rejects short, wrong-version, or incorrectly sized control frames.
    std::optional<Frame> decode_frame(std::span<const std::uint8_t> bytes)
    {
        if (bytes.size() < frame_header_size || bytes[1] != protocol_version)
        {
            return std::nullopt;
        }
        const auto type = static_cast<FrameType>(bytes[0]);
        if (type != FrameType::Data && bytes.size() != frame_header_size)
        {
            return std::nullopt;
        }
        const auto handshake_id = read_u32_be(bytes.subspan(2, 4));
        const auto session = read_u32_be(bytes.subspan(6, 4));
        if (!handshake_id || !session)
        {
            return std::nullopt;
        }
        return Frame{type, *handshake_id, *session};
    }

    // Generates a nonzero random 32-bit ID for a handshake attempt or session.
    std::uint32_t fresh_id()
    {
        std::random_device random;
        return std::uniform_int_distribution<std::uint32_t>{1}(random);
    }
}

// Opens a UDP socket and binds it to the requested loopback port (0 asks the OS to choose one).
Endpoint::Endpoint(std::uint16_t local_port)
{
    fd_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd_ < 0)
    {
        throw std::system_error(errno, std::generic_category(), "socket");
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(local_port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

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

// Blocks for one datagram, validates its sequence header, and returns its payload and source port.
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
        ntohs(src.sin_port),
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

// Adds the next sequence header and sends the payload to a loopback destination port.
void Endpoint::send_to(std::uint16_t destination_port,
                       std::span<const std::uint8_t> payload)
{
    if (payload.size() > max_datagram_size - sequence_size)
    {
        throw std::length_error("Payload exceeds the 1196-byte demo limit");
    }

    auto packet = encode_num_in_payload(next_sequence_);
    packet.insert(packet.end(), payload.begin(), payload.end());

    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = htons(destination_port);
    destination.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    const auto sent = sendto(
        fd_,
        packet.data(),
        packet.size(),
        0,
        reinterpret_cast<const sockaddr *>(&destination),
        sizeof(destination));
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
void Endpoint::connect_to(std::uint16_t destination_port,
                          std::chrono::milliseconds timeout)
{
    if (peer_)
    {
        throw std::logic_error("endpoint already has a peer");
    }
    if (timeout.count() <= 0 || timeout.count() > std::numeric_limits<int>::max())
    {
        throw std::invalid_argument("handshake timeout must fit a positive poll timeout");
    }

    const auto deadline = Clock::now() + timeout;
    const auto handshake_id = fresh_id();
    Frame outgoing{FrameType::Connect, handshake_id, 0};

    while (Clock::now() < deadline)
    {
        // sends to dest with given handshake_id and session_id=0
        send_to(destination_port, encode_frame(outgoing));
        const auto retry_at = std::min(deadline, Clock::now() + retry_interval);
        while (auto packet = receive_until(retry_at))
        {
            const auto frame = decode_frame(packet->payload);
            // if received packet is from different src, or frame is invalid
            if (packet->src_port != destination_port || !frame || frame->handshake_id != handshake_id)
            {
                continue;
            }
            if (outgoing.type == FrameType::Connect && frame->type == FrameType::Accept &&
                frame->session != 0)
            {
                outgoing = Frame{FrameType::Confirm, handshake_id, frame->session};
                break;
            }
            if (outgoing.type == FrameType::Confirm && frame->type == FrameType::Ready &&
                frame->session == outgoing.session)
            {
                peer_ = Peer{destination_port, handshake_id, frame->session, false};
                return;
            }
        }
    }
    throw std::runtime_error("connection handshake timed out");
}

// Performs the server side of the handshake and returns the connected client's source port.
std::uint16_t Endpoint::accept(std::chrono::milliseconds timeout)
{
    if (peer_)
    {
        throw std::logic_error("endpoint already has a peer");
    }
    if (timeout.count() <= 0 || timeout.count() > std::numeric_limits<int>::max())
    {
        throw std::invalid_argument("handshake timeout must fit a positive poll timeout");
    }

    const auto deadline = Clock::now() + timeout;

    // nullopt until it has begun a handshake (received valid Connect frame)
    std::optional<Peer> pending;
    while (auto packet = receive_until(deadline))
    {
        const auto frame = decode_frame(packet->payload);

        // disregard invalid received frame
        if (!frame)
        {
            continue;
        }
        // if frame is Connect, and it is the first in the handshake, update state and create sesson ID
        if (!pending && frame->type == FrameType::Connect && frame->session == 0)
        {
            pending = Peer{packet->src_port, frame->handshake_id, fresh_id(), true};
        }
        // if handshake not started yet, or pending handshake's port is diff than this packet, or different handshake id, ignore this one
        if (!pending || packet->src_port != pending->port || frame->handshake_id != pending->handshake_id)
        {
            continue;
        }
        // if first part of handshake received, respond with ACCEPT
        if (frame->type == FrameType::Connect && frame->session == 0)
        {
            send_to(pending->port, encode_frame({FrameType::Accept, pending->handshake_id, pending->session}));
        }
        // received last part of handhshake, send READY and update peer
        else if (frame->type == FrameType::Confirm && frame->session == pending->session)
        {
            send_to(pending->port, encode_frame({FrameType::Ready, pending->handshake_id, pending->session}));
            peer_ = pending;
            return peer_->port;
        }
    }
    throw std::runtime_error("timed out waiting for a confirmed connection");
}

// Sends application data in a session-tagged Data frame to the established peer.
void Endpoint::send_message(std::span<const std::uint8_t> payload)
{
    if (!peer_)
    {
        throw std::logic_error("endpoint has no connected peer");
    }
    if (payload.size() > max_datagram_size - sequence_size - frame_header_size)
    {
        throw std::length_error("message exceeds the connected payload limit");
    }

    auto bytes = encode_frame({FrameType::Data, peer_->handshake_id, peer_->session});
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    send_to(peer_->port, bytes);
}

// Waits for a valid Data frame from the established peer; returns nullopt on timeout.
std::optional<ReceivedPacket> Endpoint::receive_message_for(std::chrono::milliseconds timeout)
{
    if (!peer_)
    {
        throw std::logic_error("endpoint has no connected peer");
    }
    if (timeout.count() <= 0 || timeout.count() > std::numeric_limits<int>::max())
    {
        throw std::invalid_argument("message timeout must fit a positive poll timeout");
    }

    const auto deadline = Clock::now() + timeout;
    while (auto packet = receive_until(deadline))
    {
        const auto frame = decode_frame(packet->payload);
        if (packet->src_port != peer_->port || !frame || frame->handshake_id != peer_->handshake_id ||
            frame->session != peer_->session)
        {
            continue;
        }
        if (frame->type == FrameType::Data)
        {
            packet->payload.erase(packet->payload.begin(), packet->payload.begin() + frame_header_size);
            return packet;
        }
        if (peer_->accepted && frame->type == FrameType::Confirm)
        {
            send_to(peer_->port, encode_frame({FrameType::Ready, peer_->handshake_id, peer_->session}));
        }
    }
    return std::nullopt;
}
