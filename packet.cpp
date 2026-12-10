#include "packet.hpp"

#include <algorithm>
#include <limits>
#include <type_traits>
#include <utility>

namespace transport
{
    namespace
    {
        constexpr auto bits_per_wire_byte = std::numeric_limits<std::uint8_t>::digits; // Number of bits in a byte, typically 8.
        constexpr unsigned packet_type_shift = 4;                                      // Bits 5–4 carry the packet kind.
        constexpr std::uint8_t packet_type_mask = 0x03;                                // Two packet-kind bits after shifting.
        constexpr std::uint8_t packet_pn_length_mask = 0xc0;                           // Bits 7–6 carry the packet number width.
        constexpr std::uint8_t four_byte_packet_number = 0x80;                         // Width code 10 is the only one this version accepts.
        constexpr std::uint8_t packet_reserved_mask = 0x0f;                            // Bits 3–0 must be zero.
        constexpr unsigned frame_channel_shift = 6;                                    // Bits 7–6 carry the channel ID.
        constexpr unsigned frame_type_shift = 3;                                       // Bits 5–3 carry the frame type.
        constexpr std::uint8_t frame_type_mask = 0x07;                                 // Three frame-type bits after shifting.
        constexpr std::uint8_t frame_reserved_mask = 0x07;                             // Bits 2–0 must be zero.
        constexpr auto control_channel = Channel::ReliableOrdered;                     // Channel bits 00 are reserved for control frames' encoding.
        constexpr std::uint16_t empty_token_length = 0;                                // The lab protocol has no address validation token.
        constexpr std::uint32_t minimum_idle_ms = 1'000;                               // Reject timeouts below one second.
        constexpr std::uint32_t maximum_idle_ms = 300'000;                             // Cap negotiated idle time at five minutes.

        constexpr auto parameters_size = sizeof(std::uint16_t) + 3 * sizeof(std::uint32_t);                              // UDP limit, both credits, idle timeout.
        constexpr auto accept_header_size = short_header_size + sizeof(wire_version) + sizeof(Number) + parameters_size; // Adds version, source CID, parameters.
        constexpr auto connect_header_size = accept_header_size + sizeof(empty_token_length);                            // CONNECT also has token length.

        enum class FrameType : std::uint8_t
        {
            Data = 0,
            Ack = 1,
            Credit = 2,
            Ping = 3,
            Close = 4,
            Fin = 5,
            Fragment = 6
        };

        // Returns the frame type corresponding to the given template parameter T, which must be one of the frame types defined in the protocol, checked at compile-time.
        template <typename T>
        constexpr FrameType frame_type()
        {
            if constexpr (std::is_same_v<T, Data>)
                return FrameType::Data;
            else if constexpr (std::is_same_v<T, Ack>)
                return FrameType::Ack;
            else if constexpr (std::is_same_v<T, Credit>)
                return FrameType::Credit;
            else if constexpr (std::is_same_v<T, Ping>)
                return FrameType::Ping;
            else if constexpr (std::is_same_v<T, Close>)
                return FrameType::Close;
            else if constexpr (std::is_same_v<T, Fin>)
                return FrameType::Fin;
            else
            {
                static_assert(std::is_same_v<T, Fragment>);
                return FrameType::Fragment;
            }
        }

        // Reads fixed-integers (bytes) in big-endian order into given type from given byte buffer
        class Reader
        {
        public:
            explicit Reader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}

            template <typename T>

            // Reads a value of type T from byte buffer, checking if there are enough bytes available and shifting the bytes into the value.
            bool read(T &value)
            {
                if (bytes_.size() < sizeof(T))
                    return false;
                value = 0;
                for (const auto byte : bytes_.first(sizeof(T)))
                    value = static_cast<T>((value << bits_per_wire_byte) | byte);
                bytes_ = bytes_.subspan(sizeof(T));
                return true;
            }

            // Extract `count` bytes from buffer
            std::optional<std::span<const std::uint8_t>> take(std::size_t count)
            {
                if (bytes_.size() < count)
                    return std::nullopt;
                const auto data = bytes_.first(count);
                bytes_ = bytes_.subspan(count);
                return data;
            }

            std::span<const std::uint8_t> remaining() const { return bytes_; }

        private:
            std::span<const std::uint8_t> bytes_;
        };

        template <typename T>
        // Appends the byte representation of a given value of type T to the given Bytes object in network oder
        void append(Bytes &bytes, T value)
        {
            for (auto i = sizeof(T); i > 0; --i)
                bytes.push_back(static_cast<std::uint8_t>(value >> ((i - 1) * bits_per_wire_byte)));
        }

        // Reads fields from given Reader object into given Parameters object, returning `true` if successful and `false` otherwise
        bool read_parameters(Reader &input, Parameters &p)
        {
            return input.read(p.max_payload) && input.read(p.byte_credit) && input.read(p.message_credit) &&
                   input.read(p.idle_ms) && p.max_payload >= datagram_limit &&
                   p.idle_ms >= minimum_idle_ms && p.idle_ms <= maximum_idle_ms;
        }

        // Appends the fields of a given Parameters object to the given Bytes object in network order
        void append_parameters(Bytes &bytes, const Parameters &p)
        {
            append(bytes, p.max_payload);
            append(bytes, p.byte_credit);
            append(bytes, p.message_credit);
            append(bytes, p.idle_ms);
        }

        // Decodes a frame from the given packet Reader object, returning an optional Frame object if successful and std::nullopt otherwise
        std::optional<Frame> decode_frame(Reader &packet)
        {
            std::uint8_t prefix{};
            std::uint16_t size{};
            if (!packet.read(prefix) || !packet.read(size) || (prefix & frame_reserved_mask) != 0)
                return std::nullopt;
            const auto bytes = packet.take(size);
            if (!bytes)
                return std::nullopt;
            Reader body(*bytes);
            const auto channel = static_cast<Channel>(prefix >> frame_channel_shift);
            const auto type = static_cast<FrameType>((prefix >> frame_type_shift) & frame_type_mask);
            if (type == FrameType::Data)
            {
                Data data{channel, 0, {}};
                if (numbered(channel) && !body.read(data.sequence))
                    return std::nullopt;
                const auto payload = body.remaining();
                if (payload.empty() || payload.size() > message_limit(channel))
                    return std::nullopt;
                data.payload.assign(payload.begin(), payload.end());
                return data;
            }
            if (type == FrameType::Fragment)
            {
                Fragment fragment{channel, 0, 0, 0, {}};

                // If fragment's fields are invalid or the payload is empty or exceeds the remaining bytes, return std::nullopt
                if (!reliable(channel) || !body.read(fragment.sequence) || !body.read(fragment.total) ||
                    !body.read(fragment.offset) || fragment.total > reliable_message_limit ||
                    fragment.offset >= fragment.total)
                    return std::nullopt;

                const auto payload = body.remaining();
                const auto remaining = fragment.total - fragment.offset;
                if (payload.empty() || payload.size() > remaining ||
                    (payload.size() < minimum_fragment_payload && payload.size() != remaining))
                    return std::nullopt;
                fragment.payload.assign(payload.begin(), payload.end());
                return fragment;
            }
            if (channel != control_channel)
                return std::nullopt;
            switch (type)
            {
            case FrameType::Ack:
            {
                std::uint8_t count{};
                Ack ack{};
                if (!body.read(count) || count == 0 || count > max_ack_ranges ||
                    !body.read(ack.delay_us) || body.remaining().size() != ack_range_size * count)
                    return std::nullopt;
                for (unsigned i = 0; i < count; ++i)
                {
                    Range range{};
                    if (!body.read(range.first) || !body.read(range.last) || range.first > range.last)
                        return std::nullopt;
                    // Widen before adding one to reject adjacent ranges without overflowing a wire PN.
                    if (!ack.ranges.empty() && std::uint64_t{range.last} + 1 >= ack.ranges.back().first)
                        return std::nullopt;
                    ack.ranges.push_back(range);
                }
                return ack;
            }
            case FrameType::Credit:
            {
                Credit credit;
                if (size == credit_frame_size - frame_header_size && body.read(credit.bytes) && body.read(credit.messages))
                    return credit;
                break;
            }
            case FrameType::Ping:
                if (body.remaining().empty())
                    return Ping{};
                break;
            case FrameType::Fin:
            {
                Fin end{};
                if (size == fin_frame_size - frame_header_size && body.read(end.end[0]) && body.read(end.end[1]))
                    return end;
                break;
            }
            case FrameType::Close:
            {
                Close close{};
                if (size == close_frame_size - frame_header_size && body.read(close.reason))
                    return close;
                break;
            }
            default:
                break;
            }
            return std::nullopt;
        }

        // Encodes a given frame into the given Bytes object, appending the frame header and body in network order
        void encode_frame(Bytes &bytes, const Frame &frame)
        {
            const auto *data = std::get_if<Data>(&frame);
            const auto *fragment = std::get_if<Fragment>(&frame);
            const auto channel = static_cast<std::uint8_t>(data ? data->channel : fragment ? fragment->channel : control_channel);
            std::visit([&](const auto &value)
                       {
                // T is the type held by the variant of the frame, decay it to remove references and cv-qualifiers
                using T = std::decay_t<decltype(value)>;
                const auto type = static_cast<std::uint8_t>(frame_type<T>());
                bytes.push_back(static_cast<std::uint8_t>((channel << frame_channel_shift) | (type << frame_type_shift)));
                append(bytes, static_cast<std::uint16_t>(frame_size(frame) - frame_header_size));
                if constexpr (std::is_same_v<T, Data>)
                {
                    // if the channel is numbered, append the sequence number before the payload
                    if (numbered(value.channel)) append(bytes, value.sequence);
                    bytes.insert(bytes.end(), value.payload.begin(), value.payload.end());
                }
                else if constexpr (std::is_same_v<T, Ack>)
                {
                    // append the number of ranges, the delay, and each range's first and last packet numbers
                    bytes.push_back(static_cast<std::uint8_t>(value.ranges.size()));
                    append(bytes, value.delay_us);
                    for (const auto range : value.ranges)
                    {
                        append(bytes, range.first);
                        append(bytes, range.last);
                    }
                }
                else if constexpr (std::is_same_v<T, Credit>)
                {
                    // append the byte and message credit values
                    append(bytes, value.bytes);
                    append(bytes, value.messages);
                }
                else if constexpr (std::is_same_v<T, Close>) append(bytes, value.reason);
                else if constexpr (std::is_same_v<T, Fin>)
                {
                    for (const auto end : value.end) append(bytes, end);
                }
                else if constexpr (std::is_same_v<T, Fragment>)
                {
                    append(bytes, value.sequence);
                    append(bytes, value.total);
                    append(bytes, value.offset);
                    bytes.insert(bytes.end(), value.payload.begin(), value.payload.end());
                } }, frame);
        }
    } // namespace

    /** Returns whether a channel provides reliable message delivery. */
    bool reliable(Channel channel)
    {
        return channel == Channel::ReliableOrdered || channel == Channel::ReliableUnordered;
    }

    /** Returns whether DATA on the channel carries a message sequence number. */
    bool numbered(Channel channel) { return channel != Channel::UnreliableUnordered; }

    /** Returns the DATA frame overhead for a numbered or unnumbered channel. */
    std::size_t data_header_size(Channel channel) { return numbered(channel) ? numbered_data_header_size : frame_header_size; }

    /** Returns the largest payload that fits one datagram with header, handshake proof reserve, and DATA overhead. */
    std::size_t message_limit(Channel channel) { return datagram_limit - short_header_size - proof_size - data_header_size(channel); }

    // Checks if given packet number falls in any range of given ACK
    bool Ack::covers(Number pn) const
    {
        return std::ranges::any_of(ranges, [pn](Range r)
                                   { return r.first <= pn && pn <= r.last; });
    }

    /** Returns the encoded wire size of a frame, including its three-byte frame header. */
    std::size_t frame_size(const Frame &frame)
    {
        return std::visit([](const auto &value) -> std::size_t
                          {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, Data>) return data_header_size(value.channel) + value.payload.size();
            else if constexpr (std::is_same_v<T, Ack>) return ack_base_size + ack_range_size * value.ranges.size();
            else if constexpr (std::is_same_v<T, Credit>) return credit_frame_size;
            else if constexpr (std::is_same_v<T, Close>) return close_frame_size;
            else if constexpr (std::is_same_v<T, Fin>) return fin_frame_size;
            else if constexpr (std::is_same_v<T, Fragment>) return fragment_header_size + value.payload.size();
            else return ping_frame_size; }, frame);
    }

    /** Returns the encoded size of a packet header plus all of its encoded frames. */
    std::size_t packet_size(const Packet &packet)
    {
        std::size_t size = packet.kind == Kind::Connect ? connect_header_size : packet.kind == Kind::Accept ? accept_header_size
                                                                                                            : short_header_size;
        for (const auto &frame : packet.frames)
            size += frame_size(frame);
        return size;
    }

    // Encodes given packet into byte vector `Bytes`
    /** Encodes a packet into its big-endian wire representation, including its prefix and frames. */
    Bytes encode(const Packet &packet)
    {
        Bytes bytes;
        bytes.reserve(packet_size(packet));
        bytes.push_back(static_cast<std::uint8_t>(four_byte_packet_number | (static_cast<unsigned>(packet.kind) << packet_type_shift)));
        if (packet.kind != Kind::Short)
            bytes.push_back(wire_version);
        append(bytes, packet.destination);
        if (packet.kind != Kind::Short)
            append(bytes, packet.source);
        append(bytes, packet.number);
        if (packet.kind != Kind::Short)
            append_parameters(bytes, packet.parameters);
        if (packet.kind == Kind::Connect)
            append(bytes, empty_token_length);
        for (const auto &frame : packet.frames)
            encode_frame(bytes, frame);
        return bytes;
    }

    // Decodes a packet from given byte span, returning an optional Packet object if successful and std::nullopt otherwise
    /** Decodes and validates one protocol datagram; returns no packet for malformed or unsupported input. */
    std::optional<Packet> decode(std::span<const std::uint8_t> datagram)
    {
        if (datagram.size() > datagram_limit)
            return std::nullopt;
        Reader input(datagram);
        std::uint8_t prefix{};
        if (!input.read(prefix) || (prefix & packet_pn_length_mask) != four_byte_packet_number ||
            (prefix & packet_reserved_mask) != 0)
            return std::nullopt;
        const auto kind = static_cast<Kind>((prefix >> packet_type_shift) & packet_type_mask);
        if (kind == Kind::Retry)
            return std::nullopt;
        Packet result{kind, no_connection_id, 0};
        if (result.kind != Kind::Short)
        {
            std::uint8_t version{};
            if (!input.read(version) || version != wire_version)
                return std::nullopt;
        }
        if (!input.read(result.destination) || ((result.kind == Kind::Connect) != (result.destination == no_connection_id)))
            return std::nullopt;
        if (result.kind != Kind::Short && (!input.read(result.source) || result.source == no_connection_id))
            return std::nullopt;
        if (!input.read(result.number))
            return std::nullopt;
        if (result.kind != Kind::Short && !read_parameters(input, result.parameters))
            return std::nullopt;

        // CONNECT packets must have an empty token and no additional bytes, otherwise they are invalid (TODO)
        if (result.kind == Kind::Connect)
        {
            std::uint16_t token_size{};
            if (input.read(token_size) && token_size == empty_token_length && input.remaining().empty())
                return result;
            return std::nullopt;
        }
        // Repeatedly decode frames from the remaining bytes of the packet, returning std::nullopt if any frame fails to decode or if no frames are present
        while (!input.remaining().empty())
        {
            auto frame = decode_frame(input);
            if (!frame)
                return std::nullopt;
            result.frames.push_back(std::move(*frame));
        }
        if (result.frames.empty())
            return std::nullopt;
        if (result.kind == Kind::Accept && (result.frames.size() != 1 || !std::holds_alternative<Ack>(result.frames.front())))
            return std::nullopt;
        return result;
    }
} // namespace transport
