#include "protocol.hpp"

#include <stdexcept>

namespace bench
{
namespace
{
constexpr auto integer_bytes = sizeof(std::uint64_t);
constexpr auto report_size = 7 * integer_bytes;
constexpr auto timing_size = 8 * integer_bytes;
constexpr auto sequence_offset = 1 + integer_bytes;

void write_integer(std::span<std::uint8_t> bytes, std::uint64_t value)
{
    for (auto &byte : bytes.first(integer_bytes))
    {
        byte = static_cast<std::uint8_t>(value);
        value >>= 8;
    }
}

std::uint64_t read_integer(std::span<const std::uint8_t> bytes)
{
    std::uint64_t value = 0;
    for (std::size_t i = integer_bytes; i > 0; --i)
        value = (value << 8) | bytes[i - 1];
    return value;
}
}

std::optional<Message> decode(std::span<const std::uint8_t> bytes)
{
    if (bytes.size() < header_size || bytes.size() > max_message_size ||
        bytes.front() < static_cast<std::uint8_t>(Kind::Begin) ||
        bytes.front() > static_cast<std::uint8_t>(Kind::Report))
        return std::nullopt;
    return Message{static_cast<Kind>(bytes.front()), read_integer(bytes.subspan(1)),
                   read_integer(bytes.subspan(sequence_offset)), bytes.subspan(header_size)};
}

Bytes make_message(Kind kind, std::uint64_t phase, std::uint64_t sequence, std::size_t size)
{
    if (size < header_size)
        throw std::invalid_argument("benchmark message is smaller than its header");
    Bytes result(size);
    result.front() = static_cast<std::uint8_t>(kind);
    write_integer(std::span(result).subspan(1), phase);
    set_sequence(result, sequence);
    // Generate once per phase. Vary the bytes so zero filling doesn't favor compression.
    std::uint32_t state = 0x8ac43577;
    for (auto &byte : std::span(result).subspan(header_size))
    {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        byte = static_cast<std::uint8_t>(state);
    }
    return result;
}

void set_sequence(Bytes &bytes, std::uint64_t sequence)
{
    write_integer(std::span(bytes).subspan(sequence_offset), sequence);
}

Bytes make_report(std::uint64_t phase, const Report &report)
{
    auto result = make_message(Kind::Report, phase, 0, header_size + report_size + (report.timing ? timing_size : 0));
    auto body = std::span(result).subspan(header_size);
    for (const auto value : {report.bulk_count, report.bulk_bytes, report.pings, report.updates,
                             report.update_bytes, report.echoes_rejected, report.bulk_span_us})
    {
        write_integer(body, value);
        body = body.subspan(integer_bytes);
    }
    if (report.timing)
    {
        const auto &t = *report.timing;
        for (auto stat : {t.send_call, t.queue_to_socket, t.receive_to_ready, t.ready_to_delivery})
        {
            write_integer(body, stat.samples);
            write_integer(body.subspan(integer_bytes), stat.p99_ns);
            body = body.subspan(2 * integer_bytes);
        }
    }
    return result;
}

Report read_report(const Message &message)
{
    auto body = message.body;
    if (body.size() != report_size && body.size() != report_size + timing_size)
        throw std::runtime_error("invalid benchmark report");
    const auto read = [&] {
        const auto value = read_integer(body);
        body = body.subspan(integer_bytes);
        return value;
    };
    Report report{read(), read(), read(), read(), read(), read(), read(), std::nullopt};
    if (!body.empty())
    {
        const auto stat = [&] { return TimingStat{read(), read()}; };
        report.timing = TimingSummary{stat(), stat(), stat(), stat()};
    }
    return report;
}
}
