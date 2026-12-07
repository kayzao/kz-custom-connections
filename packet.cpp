#include "packet.hpp"

#include <limits>
#include <optional>

// Creates the four-byte big-endian packet sequence header.
std::vector<std::uint8_t> encode_num_in_payload(std::uint32_t sequence)
{
    std::vector<std::uint8_t> bytes;
    append_u32_be(bytes, sequence);
    return bytes;
}

// Appends the integer's most significant byte first, as required by big-endian.
void append_u32_be(std::vector<std::uint8_t> &bytes, std::uint32_t value)
{
    bytes.push_back(static_cast<std::uint8_t>(value >> 24));
    bytes.push_back(static_cast<std::uint8_t>(value >> 16));
    bytes.push_back(static_cast<std::uint8_t>(value >> 8));
    bytes.push_back(static_cast<std::uint8_t>(value));
}

// Reads four bytes in network byte order. Short input is reported as nullopt.
std::optional<std::uint32_t> read_u32_be(std::span<const std::uint8_t> bytes)
{
    if (bytes.size() < 4)
    {
        return std::nullopt;
    }
    return (static_cast<std::uint32_t>(bytes[0]) << 24) |
           (static_cast<std::uint32_t>(bytes[1]) << 16) |
           (static_cast<std::uint32_t>(bytes[2]) << 8) |
           static_cast<std::uint32_t>(bytes[3]);
}

// Splits the sequence header from the payload without copying payload bytes.
std::optional<PacketView> decode_payload(std::span<const std::uint8_t> datagram)
{
    constexpr auto header_size = 4;
    const auto sequence = read_u32_be(datagram);
    if (!sequence)
    {
        return std::nullopt;
    }
    return PacketView{*sequence, datagram.subspan(header_size)};
}
