#pragma once

#include "channel.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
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
    /** Owned byte sequence used for application payloads and encoded datagrams. */
    using Bytes = std::vector<std::uint8_t>;
    /** 32-bit wire number used for packet numbers, connection IDs, and message sequences. */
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
    inline constexpr std::uint8_t wire_version = 4; // Protocol version in both long headers.
    inline constexpr Number no_connection_id = 0; // CONNECT has no remote CID yet. Allocated CIDs are nonzero.

    bool reliable(Channel channel);
    bool numbered(Channel channel);
    std::size_t data_header_size(Channel channel);
    std::size_t message_limit(Channel channel);

    /** Connection limits exchanged during the handshake and applied by both peers. */
    struct Parameters
    {
        std::uint16_t max_payload = datagram_limit; ///< Maximum UDP payload this endpoint accepts.
        static constexpr std::uint32_t default_byte_credit = 256 * 1024; // Reserved reliable payload bytes per peer.
        static constexpr std::uint32_t default_message_credit = 4096; // Reserved reliable message slots per peer.
        static constexpr std::uint32_t default_idle_ms = 30'000; // Idle timeout offered during setup.

        std::uint32_t byte_credit = default_byte_credit; ///< Cumulative reliable payload-byte capacity offered to the peer.
        std::uint32_t message_credit = default_message_credit; ///< Cumulative reliable-message capacity offered to the peer.
        std::uint32_t idle_ms = default_idle_ms; ///< Proposed idle timeout in milliseconds.
        bool operator==(const Parameters &) const = default;
    };

    /** Inclusive packet-number interval carried in an ACK frame. */
    struct Range
    {
        Number first; ///< Lowest acknowledged packet number in the interval.
        Number last; ///< Highest acknowledged packet number in the interval.
    };

    /** ACK frame containing the receiver delay and descending inclusive ranges of received packet numbers. */
    struct Ack
    {
        static constexpr auto saturated_delay_us = std::numeric_limits<std::uint16_t>::max();
        std::uint16_t delay_us; ///< Time from packet arrival to ACK construction, in microseconds.
        std::vector<Range> ranges; ///< Received PN ranges, highest range first.
        bool covers(Number pn) const;
    };

    /** MAX_CREDIT frame advertising monotonic cumulative reliable receive limits. */
    struct Credit
    {
        std::uint64_t bytes = 0; ///< Cumulative reliable payload-byte limit.
        std::uint64_t messages = 0; ///< Cumulative reliable-message limit.
        bool operator==(const Credit &) const = default;
    };
    /** Empty control frame used to elicit an ACK and demonstrate peer responsiveness. */
    struct Ping
    {
    };
    /** CLOSE control frame carrying a graceful or error reason code. */
    struct Close
    {
        std::uint16_t reason; ///< Zero denotes graceful close; nonzero values represent errors.
    };
    /** DATA frame with a channel-specific sequence number and application payload. */
    struct Data
    {
        Channel channel; ///< Delivery semantics for this message.
        Number sequence; ///< Message sequence on numbered channels; ignored on UnreliableUnordered.
        Bytes payload; ///< Nonempty application message bytes.
    };

    // Avoid creating many tiny pieces. A final piece may be shorter.
    inline constexpr std::size_t minimum_fragment_payload = 256;
    inline constexpr std::size_t reliable_message_limit = 256 * 1024;
    inline constexpr auto fragment_header_size = frame_header_size + 3 * sizeof(Number);
    static_assert(short_header_size + proof_size + fragment_header_size + minimum_fragment_payload + ping_frame_size
                  <= datagram_limit); // Leave room for a useful slice with proof and PTO PING.
    inline constexpr auto fin_frame_size = frame_header_size + 2 * sizeof(Number);

    /**
     * Contains channel, sequence, total message length, offset, and payload for a fragment of a larger message. The total field is used to reserve credit on first arrival.
     */
    struct Fragment
    {
        Channel channel;
        Number sequence;
        Number total; // Full message length, used to reserve credit on first arrival.
        Number offset; // Byte position in the original message.
        Bytes payload;
    };

    // FIN control frame carrying the exclusive end sequence number for reliable ordered and reliable unordered channels.
    struct Fin
    {
        std::array<Number, 2> end; // Exclusive SEQ on reliable ordered and reliable unordered.
        bool operator==(const Fin &) const = default;
    };

    using Frame = std::variant<Data, Ack, Credit, Ping, Close, Fin, Fragment>;

    /** Wire-level packet kinds; RETRY is reserved and rejected by this implementation. */
    enum class Kind : std::uint8_t
    {
        Connect = 0, // Client handshake request.
        Accept = 1, // Server handshake response.
        Short = 2, // Frames on a known destination CID.
        Retry = 3  // Reserved on the wire. This version rejects it.
    };

    /** Decoded or to-be-encoded protocol packet, including kind-specific header fields and frames. */
    struct Packet
    {
        Kind kind; ///< CONNECT, ACCEPT, or SHORT packet form.
        Number destination; ///< Receiving endpoint's connection ID; CONNECT uses zero.
        Number number; ///< Sender's per-connection packet number.
        Number source = no_connection_id; ///< Sender CID in long headers; SHORT omits this field.
        Parameters parameters{}; ///< Handshake parameters; present only in long headers.
        std::vector<Frame> frames{}; ///< Frames encoded after the packet header.
    };

    std::size_t frame_size(const Frame &frame);
    std::size_t packet_size(const Packet &packet);
    Bytes encode(const Packet &packet);
    std::optional<Packet> decode(std::span<const std::uint8_t> datagram);
} // namespace transport
