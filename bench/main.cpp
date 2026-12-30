#include "workload.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <stdexcept>
#include <sys/utsname.h>

namespace
{
using namespace bench;

struct Options
{
    bool server;
    std::string backend;
    Address local;
    Address remote;
    std::string path;
    std::string trial_id;
    unsigned flow = 1;
    Settings settings;
    TlsFiles tls;
};

class Arguments
{
public:
    Arguments(int argc, char **argv)
    {
        for (int i = 2; i < argc; i += 2)
            if (i + 1 == argc || !std::string_view(argv[i]).starts_with("--") ||
                !values_.emplace(argv[i], argv[i + 1]).second)
                throw std::invalid_argument("expected unique --option value pairs");
    }

    std::string take(std::string_view key, std::string fallback)
    {
        const auto found = values_.find(key);
        if (found == values_.end())
            return fallback;
        auto value = std::move(found->second);
        values_.erase(found);
        return value;
    }

    unsigned number(std::string_view key, unsigned fallback, unsigned min, unsigned max)
    {
        const auto value = take(key, std::to_string(fallback));
        unsigned number = 0;
        const auto *end = value.data() + value.size();
        const auto result = std::from_chars(value.data(), end, number);
        if (result.ec != std::errc{} || result.ptr != end || number < min || number > max)
            throw std::invalid_argument(std::string(key) + " must be between " +
                std::to_string(min) + " and " + std::to_string(max));
        return number;
    }

    void require_empty() const
    {
        if (!values_.empty())
            throw std::invalid_argument("unknown or inapplicable argument: " + values_.begin()->first);
    }

private:
    std::map<std::string, std::string, std::less<>> values_;
};

Workload parse_workload(std::string_view value)
{
    for (auto workload : {Workload::Baseline, Workload::Bulk, Workload::Mixed, Workload::Competing})
        if (name(workload) == value)
            return workload;
    throw std::invalid_argument("expected baseline, bulk, mixed, or competing");
}

Options parse(int argc, char **argv)
{
    const std::string_view mode = argv[1];
    if (mode != "server" && mode != "client")
        throw std::invalid_argument("expected server or client");
    Arguments args(argc, argv);
    Options options{};
    options.server = mode == "server";
    options.backend = args.take("--backend", "custom");
    const unsigned min_port = options.server && options.backend == "tcp" ? 0 : 1;
    const auto port = static_cast<std::uint16_t>(args.number("--port", 9500, min_port, 65535));
    options.local = {args.take("--bind", options.server ? "127.0.0.1" : "0.0.0.0"), 0};
    if (options.server)
    {
        options.local.port = port;
        if (options.backend == "quic")
        {
            options.tls.certificate = args.take("--cert", "");
            options.tls.key = args.take("--key", "");
        }
    }
    else
    {
        options.local.port = static_cast<std::uint16_t>(args.number("--local-port", 0, 0, 65535));
        options.remote = {args.take("--host", "127.0.0.1"), port};
        options.path = args.take("--path", "unspecified");
        auto &s = options.settings;
        s.workload = parse_workload(args.take("--workload", "baseline"));
        options.trial_id = args.take("--trial-id", "");
        options.flow = args.number("--flow", 1, 1, s.workload == Workload::Competing ? 2 : 1);
        if (options.backend == "quic")
            options.tls.trust = args.take("--trust", "");
        s.duration = Milliseconds{args.number("--duration-ms", s.duration.count(), 1, 3'600'000)};
        s.warmup = Milliseconds{args.number("--warmup-ms", s.warmup.count(), 0, 3'600'000)};
        s.timeout = Milliseconds{args.number("--timeout-ms", s.timeout.count(), 1, 120'000)};
        s.grace = Milliseconds{args.number("--grace-ms", s.grace.count(), 0, 10'000)};
        s.small_bytes = args.number("--small-bytes", s.small_bytes, header_size, max_update_size);
        s.bulk_bytes = args.number("--bulk-bytes", s.bulk_bytes, header_size, max_message_size);
        s.flight_bytes = args.number("--flight-bytes", s.flight_bytes, s.bulk_bytes, 64 * 1024 * 1024);
        s.update_hz = args.number("--update-hz", s.update_hz, 1, 1000);
        s.bulk_mbps = args.number("--bulk-mbps", 0, 0, 100000);
        const bool updates = s.workload == Workload::Mixed || s.workload == Workload::Competing;
        if (updates && options.backend == "custom")
        {
            const auto mode = args.take("--update-mode", "unordered");
            if (mode != "unordered" && mode != "sequenced")
                throw std::invalid_argument("expected unordered or sequenced");
            s.sequenced = mode == "sequenced";
        }
        if (updates)
            s.timing = args.number("--update-timing", 0, 0, 1) == 1;
        if (s.workload == Workload::Baseline && s.bulk_mbps)
            throw std::invalid_argument("baseline has no bulk traffic");
        s.sample_interval = Milliseconds{args.number("--sample-ms", 0, 0, 3'600'000)};
        if (s.sample_interval != 0ms && s.sample_interval < 50ms)
            throw std::invalid_argument("--sample-ms must be zero or at least 50");
        s.diagnostics = args.number("--diagnostics", 0, 0, 1) == 1;
        if ((s.workload == Workload::Mixed || s.workload == Workload::Competing) && s.grace >= s.timeout)
            throw std::invalid_argument("--grace-ms must be shorter than --timeout-ms");
    }
    args.require_empty();
    return options;
}

std::string quote(std::string_view str)
{
    constexpr std::string_view hex = "0123456789abcdef";
    std::string result = "\"";
    for (const unsigned char byte : str)
    {
        if (byte == '"' || byte == '\\')
            result.push_back('\\');
        if (byte < 0x20)
        {
            result += "\\u00";
            result.push_back(hex[byte >> 4]);
            result.push_back(hex[byte & 15]);
        }
        else
            result.push_back(static_cast<char>(byte));
    }
    return result + '"';
}

std::string timestamp()
{
    const auto now = std::time(nullptr);
    std::tm utc{};
    gmtime_r(&now, &utc);
    char text[32]{};
    std::strftime(text, sizeof(text), "%Y-%m-%dT%H:%M:%SZ", &utc);
    return text;
}

std::string percentile(const std::vector<double> &sorted, double quantile)
{
    if (sorted.empty())
        return "null";
    const auto rank = static_cast<std::size_t>(std::ceil(quantile * sorted.size()));
    return std::to_string(sorted[rank - 1]);
}

void print_result(const Options &o, TransportInfo info, Result &r, std::string_view started)
{
    utsname host{};
    uname(&host);
    std::sort(r.rtt_ms.begin(), r.rtt_ms.end());
    const auto &s = o.settings;
    const auto &delivered = r.delivered;
    std::cout << std::boolalpha << std::setprecision(10)
              << "{\"schema\":1,\"transport\":" << quote(info.name)
              << ",\"library_version\":" << quote(info.version)
              << ",\"build_revision\":" << quote(BENCH_BUILD_REVISION)
              << ",\"build_type\":" << quote(BENCH_BUILD_TYPE)
              << ",\"encrypted\":" << info.encrypted << ",\"relay\":false"
              << ",\"fragmentation\":" << quote(info.fragmentation)
              << ",\"batching\":" << quote(info.batching)
              << ",\"send_policy\":" << quote(info.send_policy)
              << ",\"update_delivery\":" << quote(info.update_delivery == Delivery::ReliableOrdered ?
                    "reliable_ordered" : s.sequenced ? "unreliable_sequenced" : "unreliable_unordered")
              << ",\"bulk_target_mbps\":" << s.bulk_mbps
              << ",\"started_utc\":" << quote(started)
              << ",\"client_host\":" << quote(host.nodename)
              << ",\"client_os\":" << quote(std::string(host.sysname) + " " + host.release)
              << ",\"client_arch\":" << quote(host.machine)
              << ",\"client_bind\":" << quote(o.local.ip)
              << ",\"client_port\":" << o.local.port
              << ",\"server_address\":" << quote(o.remote.ip)
              << ",\"server_port\":" << o.remote.port
              << ",\"path\":" << quote(o.path)
              << ",\"workload\":" << quote(name(s.workload))
              << ",\"trial_id\":" << quote(o.trial_id)
              << ",\"flow\":" << o.flow
              << ",\"flows\":" << (s.workload == Workload::Competing ? 2 : 1)
              << ",\"duration_ms\":" << s.duration.count()
              << ",\"warmup_ms\":" << s.warmup.count()
              << ",\"grace_ms\":" << s.grace.count()
              << ",\"timeout_ms\":" << s.timeout.count()
              << ",\"small_message_bytes\":" << s.small_bytes
              << ",\"bulk_message_bytes\":" << s.bulk_bytes
              << ",\"bulk_flight_limit_bytes\":" << s.flight_bytes
              << ",\"update_hz\":" << s.update_hz
              << ",\"setup_ms\":" << r.setup_ms
              << ",\"drain_ms\":" << r.drain_ms
              << ",\"client_cpu_ms\":" << r.cpu_ms
              << ",\"bulk_offered\":" << r.bulk_offered
              << ",\"bulk_queued\":" << r.bulk_queued
              << ",\"bulk_delivered\":" << delivered.bulk_count
              << ",\"bulk_offered_bytes\":" << r.bulk_offered * s.bulk_bytes
              << ",\"bulk_queued_bytes\":" << r.bulk_queued * s.bulk_bytes
              << ",\"bulk_delivered_bytes\":" << delivered.bulk_bytes
              << ",\"bulk_outstanding_peak_bytes\":" << r.bulk_outstanding_peak_bytes
              << ",\"bulk_receiver_span_us\":" << delivered.bulk_span_us
              << ",\"bulk_goodput_mbps\":";
    if (delivered.bulk_span_us > 0 && delivered.bulk_count > 1)
    {
        const double goodput = (delivered.bulk_bytes - s.bulk_bytes) * 8.0 / delivered.bulk_span_us;
        std::cout << goodput;
        if (s.bulk_mbps)
        {
            const double admitted = delivered.bulk_bytes * 8.0 / (1000 * s.duration.count());
            const auto matched = [&](double rate) { return std::abs(rate / s.bulk_mbps - 1) <= 0.05; };
            std::cout << ",\"bulk_target_met\":" << (matched(goodput) && matched(admitted));
        }
    }
    else
    {
        std::cout << "null";
        if (s.bulk_mbps)
            std::cout << ",\"bulk_target_met\":false";
    }
    std::cout << ",\"pings_queued\":" << r.pings_queued
              << ",\"pings_queued_bytes\":" << r.pings_queued * s.small_bytes
              << ",\"pings_delivered\":" << delivered.pings
              << ",\"pings_delivered_bytes\":" << delivered.pings * s.small_bytes
              << ",\"ping_timeouts\":" << r.ping_timeouts
              << ",\"updates_offered\":" << r.updates_offered
              << ",\"updates_offered_bytes\":" << r.updates_offered * s.small_bytes
              << ",\"updates_missed\":" << r.updates_missed
              << ",\"updates_rejected\":" << r.updates_rejected
              << ",\"updates_queued\":" << r.updates_queued
              << ",\"updates_queued_bytes\":" << r.updates_queued * s.small_bytes
              << ",\"updates_delivered\":" << delivered.updates
              << ",\"updates_delivered_bytes\":" << delivered.update_bytes
              << ",\"server_echoes_rejected\":" << delivered.echoes_rejected
              << ",\"reliable_queue_refusals\":" << r.reliable_refusals
              << ",\"rtt\":{\"samples\":" << r.rtt_ms.size()
              << ",\"p50_ms\":" << percentile(r.rtt_ms, 0.50)
              << ",\"p95_ms\":" << percentile(r.rtt_ms, 0.95)
              << ",\"p99_ms\":" << percentile(r.rtt_ms, 0.99) << "}";
    std::cout << ",\"on_time_echoes\":" << r.on_time_echoes;
    if (s.timing)
    {
        std::cout << ",\"update_timing\":{";
        bool first = true;
        auto emit = [&](const char *key, TimingStat stat)
        {
            if (!first)
                std::cout << ',';
            first = false;
            std::cout << quote(key) << ":{\"samples\":" << stat.samples << ",\"p99_ms\":";
            if (stat.samples)
                std::cout << stat.p99_ns / 1e6;
            else
                std::cout << "null";
            std::cout << '}';
        };
        emit("schedule_lag", r.schedule_lag);
        emit("scheduled_rtt", r.scheduled_rtt);
        const auto &client = r.client_timing;
        const auto &server = *delivered.timing;
        emit("client_send_call", client.send_call);
        emit("server_send_call", server.send_call);
        if (o.backend == "custom")
        {
            emit("client_queue_to_socket", client.queue_to_socket);
            emit("server_receive_to_ready", server.receive_to_ready);
            emit("server_ready_to_delivery", server.ready_to_delivery);
            emit("server_queue_to_socket", server.queue_to_socket);
            emit("client_receive_to_ready", client.receive_to_ready);
            emit("client_ready_to_delivery", client.ready_to_delivery);
        }
        std::cout << '}';
    }
    if (s.sample_interval > 0ms)
    {
        std::cout << ",\"sample_interval_ms\":" << s.sample_interval.count() << ",\"samples\":[";
        bool first = true;
        for (const auto &sample : r.samples)
        {
            if (!first)
                std::cout << ',';
            first = false;
            std::cout << "{\"elapsed_ms\":" << sample.elapsed_ms
                      << ",\"receipt_mbps\":" << sample.receipt_mbps
                      << ",\"outstanding_kib\":" << sample.outstanding_kib << ",\"p99_rtt_ms\":";
            if (sample.p99_rtt_ms)
                std::cout << *sample.p99_rtt_ms;
            else
                std::cout << "null";
            if (sample.sender)
                std::cout << ",\"retained_kib\":" << sample.sender->retained_payload_bytes / 1024.0
                          << ",\"datagrams_sent\":" << sample.sender->udp_datagrams_sent
                          << ",\"retransmitted_frames\":" << sample.sender->reliable_frames_retransmitted;
            std::cout << '}';
        }
        std::cout << ']';
    }
    if (const auto &d = r.diagnostics)
    {
        const auto blocked = [&](SendBlocker reason) { return d->blocker_ms[static_cast<unsigned>(reason)]; };
        std::cout << ",\"diagnostics\":{\"udp_payload_bytes_sent\":" << d->last.udp_payload_bytes_sent
                  << ",\"udp_datagrams_sent\":" << d->last.udp_datagrams_sent
                  << ",\"reliable_frames_retransmitted\":" << d->last.reliable_frames_retransmitted
                  << ",\"retained_peak_bytes\":" << d->retained_peak_bytes
                  << ",\"retained_peak_messages\":" << d->retained_peak_messages
                  << ",\"flow_credit_ms\":" << blocked(SendBlocker::FlowCredit)
                  << ",\"congestion_window_ms\":" << blocked(SendBlocker::CongestionWindow)
                  << ",\"pacing_ms\":" << blocked(SendBlocker::Pacing)
                  << ",\"socket_ms\":" << blocked(SendBlocker::Socket)
                  << ",\"other_ms\":" << blocked(SendBlocker::None) << "}";
    }
    std::cout << "}\n";
}
}

int main(int argc, char **argv)
{
    if (argc < 2 || std::string_view(argv[1]) == "--help")
    {
        std::cout << "transport_bench server [--backend custom|tcp|enet|gns|quic] [--bind IPv4] [--port 9500]\n"
                     "  TCP servers can use --port 0 to select an available port\n"
                     "transport_bench client [--backend NAME] [--host IPv4] [--port N]\n"
                     "  [--bind IPv4] [--local-port N] [--path LABEL] [--trial-id LABEL] [--flow N]\n"
                     "  [--workload baseline|bulk|mixed|competing] [--duration-ms N] [--warmup-ms N]\n"
                     "  [--timeout-ms N] [--grace-ms N] [--small-bytes N] [--bulk-bytes N]\n"
                     "  [--flight-bytes N] [--update-hz N] [--diagnostics 0|1] [--sample-ms N]\n"
                     "  [--bulk-mbps N] [--update-mode unordered|sequenced] [--update-timing 0|1]\n"
                     "  QUIC TLS options: server --cert PEM --key PEM, client --trust PEM\n";
        return argc < 2 ? 2 : 0;
    }
    try
    {
        const auto options = parse(argc, argv);
        auto io = bench::make_transport(options.backend, options.local, options.server, options.tls);
        if (options.server)
        {
            std::cout << "READY " << options.backend << ' ' << options.local.ip << ' '
                      << io->bound_port().value_or(options.local.port) << std::endl;
            bench::run_server(*io);
        }
        else
        {
            const auto started = timestamp();
            auto result = bench::run_client(*io, options.remote, options.settings);
            print_result(options, io->info(), result, started);
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << "transport_bench: " << error.what() << '\n';
        return 1;
    }
}
