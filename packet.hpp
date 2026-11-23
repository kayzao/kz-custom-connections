#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

struct PacketView
{
    std::uint32_t sequence;
    // Borrows storage from the datagram passed to decode_payload.
    std::span<const std::uint8_t> payload;
};

// Decodes a datagram's four-byte sequence header and returns a view of its payload;
// returns nullopt if the datagram is too short. The returned view borrows datagram.
std::optional<PacketView> decode_payload(std::span<const std::uint8_t> datagram);

// Encodes a sequence number as four big-endian bytes.
std::vector<std::uint8_t> encode_num_in_payload(std::uint32_t sequence);

// Appends a 32-bit integer to bytes in big-endian order.
void append_u32_be(std::vector<std::uint8_t> &bytes, std::uint32_t value);

// Reads the first four bytes as a big-endian integer, or returns nullopt if too short.
std::optional<std::uint32_t> read_u32_be(std::span<const std::uint8_t> bytes);
