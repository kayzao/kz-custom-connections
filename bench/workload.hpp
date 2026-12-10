#pragma once

#include "protocol.hpp"
#include <array>

namespace bench
{
enum class Workload { Baseline, Bulk, Mixed, Competing };

struct Settings
{
    Workload workload = Workload::Baseline;
    Milliseconds duration{3000};
    Milliseconds warmup{1000};
    Milliseconds timeout{15000};
    Milliseconds grace{500};
    std::size_t small_bytes = 64;
    std::size_t bulk_bytes = 16 * 1024;
    std::size_t flight_bytes = 256 * 1024;
    unsigned update_hz = 60;
    bool diagnostics = false;
};

struct Diagnostics
{
    PeerSendStatistics last;
    std::array<double, static_cast<unsigned>(SendBlocker::Socket) + 1> blocker_ms{};
    std::size_t retained_peak_bytes = 0;
    std::size_t retained_peak_messages = 0;
};

struct Result
{
    double setup_ms = 0;
    double drain_ms = 0;
    double cpu_ms = 0;
    std::uint64_t bulk_offered = 0;
    std::uint64_t bulk_queued = 0;
    std::uint64_t pings_queued = 0;
    std::uint64_t ping_timeouts = 0;
    std::uint64_t updates_offered = 0;
    std::uint64_t updates_missed = 0;
    std::uint64_t updates_rejected = 0;
    std::uint64_t updates_queued = 0;
    std::uint64_t reliable_refusals = 0;
    std::uint64_t bulk_outstanding_peak_bytes = 0;
    Report delivered;
    std::vector<double> rtt_ms;
    std::optional<Diagnostics> diagnostics;
};

std::string_view name(Workload workload);
Result run_client(Transport &transport, const Address &remote, const Settings &settings);
void run_server(Transport &transport);
}
