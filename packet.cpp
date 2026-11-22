#include "packet.hpp"

#include <limits>
#include <optional>

std::vector<std::uint8_t> encode_quad_in_arr(std::uint32_t sequence) {
    return {
        static_cast<std::uint8_t>((sequence >> 24) & 0xFF),
        static_cast<std::uint8_t>((sequence >> 16) & 0xFF),
        static_cast<std::uint8_t>((sequence >> 8) & 0xFF),
        static_cast<std::uint8_t>(sequence & 0xFF)
    };
}

std::optional<PacketView> decode_packet(std::span<const std::uint8_t> datagram) {
    constexpr auto header_size = 4;
    if (datagram.size() < header_size) {
        return std::nullopt;
    }

    const auto sequence =
        (static_cast<std::uint32_t>(datagram[0]) << 24) |
        (static_cast<std::uint32_t>(datagram[1]) << 16) |
        (static_cast<std::uint32_t>(datagram[2]) << 8) |
        static_cast<std::uint32_t>(datagram[3]);
    return PacketView{sequence, datagram.subspan(header_size)};
}

std::uint32_t decode_quad_in_arr(const std::vector<std::uint8_t>& bytes) {
    const auto packet = decode_packet(bytes);
    return packet ? packet->sequence : std::numeric_limits<std::uint32_t>::max();
}
