#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

struct PacketView {
    std::uint32_t sequence;
    // Borrows storage from the datagram passed to decode_payload.
    std::span<const std::uint8_t> payload;
};

// A datagram contains a four-byte big-endian sequence followed by payload bytes.
std::optional<PacketView> decode_payload(std::span<const std::uint8_t> datagram);

// Encodes given four-byte sequence at front of payload and returns payload
std::vector<std::uint8_t> encode_num_in_payload(std::uint32_t sequence);