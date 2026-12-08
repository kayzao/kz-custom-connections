#pragma once

#include "channel.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <variant>
#include <vector>

/**
 * Public API for the protocol's structs and constants. It implements serialization and deserialization of packets and datagrams.
 *
 * Defines:
 * - Types such as Bytes and Number, various structs for parameters, ranges, acknowledgments, credits, and data frame.
 * - Functions for frame and packet size calculations, and encoding/decoding operations.
 */
namespace transport
{
    using Bytes = std::vector<std::uint8_t>;
    using Number = std::uint32_t;

    inline constexpr std::size_t datagram_limit = 1200; // UDP payload budget including the protocol header.
    inline constexpr std::size_t short_header_size = sizeof(std::uint8_t) + 2 * sizeof(Number); // Prefix, destination CID, PN.
    inline constexpr std::size_t frame_header_size = sizeof(std::uint8_t) + sizeof(std::uint16_t); // Prefix and body length.
    inline constexpr std::size_t numbered_data_header_size = frame_header_size + sizeof(Number); // DATA with a message SEQ.
    inline constexpr std::size_t ack_base_size = frame_header_size + sizeof(std::uint8_t) + sizeof(std::uint16_t); // Header, range count, ACK delay.
    inline constexpr std::size_t ack_range_size = 2 * sizeof(Number); // Inclusive start and end PNs.
    inline constexpr std::size_t proof_size = ack_base_size + ack_range_size; // One-range ACK for handshake proof.
    inline constexpr std::size_t credit_frame_size = frame_header_size + 2 * sizeof(std::uint64_t); // Byte and message limits.
    inline constexpr std::size_t close_frame_size = frame_header_size + sizeof(std::uint16_t); // Header and reason code.
    inline constexpr std::size_t ping_frame_size = frame_header_size; // PING has an empty body.
    inline constexpr std::size_t max_ack_ranges = 32; // Largest legal range count in one ACK.
    inline constexpr std::uint8_t wire_version = 2; // Protocol version in both long headers.
    inline constexpr Number no_connection_id = 0; // CONNECT has no remote CID yet. Allocated CIDs are nonzero.

    bool reliable(Channel channel);
    bool numbered(Channel channel);
    std::size_t data_header_size(Channel channel);
    std::size_t message_limit(Channel channel);

    struct Parameters
    {
        std::uint16_t max_payload = datagram_limit;
        static constexpr std::uint32_t default_byte_credit = 256 * 1024; // Reserved reliable payload bytes per peer.
        static constexpr std::uint32_t default_message_credit = 4096; // Reserved reliable message slots per peer.
        static constexpr std::uint32_t default_idle_ms = 30'000; // Idle timeout offered during setup.

        std::uint32_t byte_credit = default_byte_credit;
        std::uint32_t message_credit = default_message_credit;
        std::uint32_t idle_ms = default_idle_ms;
        bool operator==(const Parameters &) const = default;
    };

    struct Range
    {
        Number first;
        Number last;
    };
    struct Ack
    {
        std::uint16_t delay_us;
        std::vector<Range> ranges;
        bool covers(Number pn) const;
    };
    struct Credit
    {
        std::uint64_t bytes = 0;
        std::uint64_t messages = 0;
        bool operator==(const Credit &) const = default;
    };
    struct Ping
    {
    };
    struct Close
    {
        std::uint16_t reason;
    };
    struct Data
    {
        Channel channel;
        Number sequence;
        Bytes payload;
    };
    using Frame = std::variant<Data, Ack, Credit, Ping, Close>;

    enum class Kind : std::uint8_t
    {
        Connect = 0, // Client handshake request.
        Accept = 1, // Server handshake response.
        Short = 2, // Frames on a known destination CID.
        Retry = 3  // Reserved on the wire. This version rejects it.
    };
    struct Packet
    {
        Kind kind;
        Number destination;
        Number number;
        Number source = no_connection_id; // Short headers omit the source CID.
        Parameters parameters{};
        std::vector<Frame> frames{};
    };

    std::size_t frame_size(const Frame &frame);
    std::size_t packet_size(const Packet &packet);
    Bytes encode(const Packet &packet);
    std::optional<Packet> decode(std::span<const std::uint8_t> datagram);
} // namespace transport
