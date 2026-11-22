#include "packet.hpp"

/**
 * Encodes given 4-byte int into array
 */
std::array<std::uint8_t, 4> encode_quad_in_arr(std::uint32_t sequence) {
    return {
        static_cast<std::uint8_t>((sequence >> 24) & 0xFF),  // only keeps last byte, FF
        static_cast<std::uint8_t>((sequence >> 16) & 0xFF),
        static_cast<std::uint8_t>((sequence >> 8) & 0xFF),
        static_cast<std::uint8_t>(sequence & 0xFF)
    };
}

/**
 * Decodes given array of 4 bytes, into its respective 4-byte int
 */
std::uint32_t decode_quad_in_arr(const std::array<std::uint8_t, 4>& bytes) {
    return 
        (static_cast<std::uint32_t>(bytes[0]) << 24) |
        (static_cast<std::uint32_t>(bytes[1]) << 16) |
        (static_cast<std::uint32_t>(bytes[2]) << 8) |
        static_cast<std::uint32_t>(bytes[3]);
}