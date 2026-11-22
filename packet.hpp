#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

struct PacketView {
    std::uint32_t sequence;
    // Borrows storage from the datagram passed to decode_packet.
    std::span<const std::uint8_t> payload;
};

// A datagram contains a four-byte big-endian sequence followed by payload bytes.
std::optional<PacketView> decode_packet(std::span<const std::uint8_t> datagram);

std::vector<std::uint8_t> encode_quad_in_arr(std::uint32_t sequence);

// Compatibility with packet_demo. Use decode_packet for untrusted datagrams.
std::uint32_t decode_quad_in_arr(const std::vector<std::uint8_t>& bytes);
