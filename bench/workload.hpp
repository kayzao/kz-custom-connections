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
    unsigned bulk_mbps = 0; // Per flow. Zero offers bulk as fast as possible.
    bool sequenced = false;
    bool timing = false;
    bool diagnostics = false;
    Milliseconds sample_interval{0}; // Zero disables measurement history.
};

struct Diagnostics
{
    PeerSendStatistics last;
    std::array<double, static_cast<unsigned>(SendBlocker::Socket) + 1> blocker_ms{};
    std::size_t retained_peak_bytes = 0;
    std::size_t retained_peak_messages = 0;
};

struct IntervalSample
{
    double elapsed_ms;
    double receipt_mbps; ///< Bulk receipt progress observed by the client over this interval.
    double outstanding_kib;
    std::optional<double> p99_rtt_ms; ///< Echoes observed in this interval, if any.
    std::optional<PeerSendStatistics> sender; ///< Custom diagnostics at the end of the interval.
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
    TimingSummary client_timing;
    TimingStat schedule_lag;
    TimingStat scheduled_rtt;
    std::uint64_t on_time_echoes = 0;
    std::vector<double> rtt_ms;
    std::vector<IntervalSample> samples;
    std::optional<Diagnostics> diagnostics;
};

std::string_view name(Workload workload);
Result run_client(Transport &transport, const Address &remote, const Settings &settings);
void run_server(Transport &transport);
}
