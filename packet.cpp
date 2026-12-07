#include "packet.hpp"

#include <limits>
#include <optional>

std::vector<std::uint8_t> encode_num_in_payload(std::uint32_t sequence) {
    return {
        static_cast<std::uint8_t>((sequence >> 24) & 0xFF),
        static_cast<std::uint8_t>((sequence >> 16) & 0xFF),
        static_cast<std::uint8_t>((sequence >> 8) & 0xFF),
        static_cast<std::uint8_t>(sequence & 0xFF)
    };
}

std::optional<PacketView> decode_payload(std::span<const std::uint8_t> datagram) {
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
