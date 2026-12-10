#pragma once

#include "transport.hpp"

namespace bench
{
/// The same application envelope is used over every transport. All sizes include it.
enum class Kind : std::uint8_t { Begin = 1, Ready, Ping, Pong, Bulk, Update, Echo, Receipt, End, Report };
constexpr std::size_t header_size = 1 + 2 * sizeof(std::uint64_t);
constexpr std::size_t max_message_size = 256 * 1024;
constexpr std::size_t max_update_size = 1100;

struct Message
{
    Kind kind;
    std::uint64_t phase;
    std::uint64_t sequence;
    std::span<const std::uint8_t> body;
};

struct Report
{
    std::uint64_t bulk_count = 0;
    std::uint64_t bulk_bytes = 0;
    std::uint64_t pings = 0;
    std::uint64_t updates = 0;
    std::uint64_t update_bytes = 0;
    std::uint64_t echoes_rejected = 0;
    std::uint64_t bulk_span_us = 0;
};

std::optional<Message> decode(std::span<const std::uint8_t> bytes);
Bytes make_message(Kind kind, std::uint64_t phase, std::uint64_t sequence = 0, std::size_t size = header_size);
void set_sequence(Bytes &bytes, std::uint64_t sequence);
Bytes make_report(std::uint64_t phase, const Report &report);
Report read_report(const Message &message);
}
