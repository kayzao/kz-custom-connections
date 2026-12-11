#include "workload.hpp"

#include <algorithm>
#include <csignal>
#include <ctime>
#include <map>
#include <stdexcept>
#include <unordered_set>

namespace bench
{
namespace
{
constexpr auto reliable = Delivery::ReliableOrdered;
constexpr auto service_step = 1ms;
constexpr auto server_step = 2ms;
constexpr auto receipt_interval = 5ms;
constexpr auto max_report_grace = 10s;
constexpr unsigned send_batch = 16;
constexpr unsigned receipt_batch = 8;
constexpr unsigned receive_batch = 64;
constexpr std::size_t max_update_ids = 4'000'000;

volatile std::sig_atomic_t running = 1;
void stop(int) { running = 0; }

double millis(Clock::duration duration)
{
    return std::chrono::duration<double, std::milli>(duration).count();
}

struct Session
{
    std::uint64_t phase = 0;
    Report report;
    std::unordered_set<std::uint64_t> update_ids;
    std::optional<Clock::time_point> first_bulk;
    std::optional<Clock::time_point> receipt_at;
    std::optional<Clock::time_point> report_at;
    std::uint64_t last_receipt = 0;
    bool group_start = false;
    bool start_released = false;
    bool ready_pending = false;
    bool reported = false;
};

class Server
{
public:
    explicit Server(Transport &io) : io_(io), update_delivery_(io.info().update_delivery) {}

    void step()
    {
        if (auto event = io_.poll(server_step))
        {
            handle(*event);
            // Bound work per round so incoming traffic can't starve replies.
            for (unsigned i = 1; i < receive_batch; ++i)
            {
                event = io_.poll(0ms);
                if (!event)
                    break;
                handle(*event);
            }
        }

        const auto now = Clock::now();
        release_starts();
        for (auto &[peer, session] : sessions_)
            send_control(peer, session, now);
    }

private:
    void release_starts()
    {
        // Competing trials pair two peers at the same phase on this listener.
        for (auto &[peer, session] : sessions_)
        {
            if (!session.ready_pending || session.start_released)
                continue;
            if (!session.group_start)
            {
                session.start_released = true;
                continue;
            }
            for (auto partner = sessions_.upper_bound(peer); partner != sessions_.end(); ++partner)
            {
                auto &other = partner->second;
                if (other.ready_pending && !other.start_released && other.group_start && other.phase == session.phase)
                {
                    session.start_released = other.start_released = true;
                    break;
                }
            }
        }
    }

    void handle(Event &event)
    {
        if (event.type == EventType::Connected)
        {
            sessions_.try_emplace(event.peer);
            return;
        }
        if (event.type == EventType::Disconnected)
        {
            sessions_.erase(event.peer);
            return;
        }
        auto found = sessions_.find(event.peer);
        const auto message = decode(event.bytes);
        if (found == sessions_.end() || !message)
            return;

        auto &session = found->second;
        if (message->kind == Kind::Begin && message->body.empty() && message->sequence <= 1 &&
            message->phase > session.phase &&
            (session.phase == 0 || session.reported))
        {
            session = Session{};
            session.phase = message->phase;
            session.group_start = message->sequence == 1;
            session.ready_pending = true;
        }
        if (message->phase != session.phase || session.reported || session.ready_pending)
            return;

        const auto now = Clock::now();
        switch (message->kind)
        {
        case Kind::Bulk:
            accept_bulk(session, *message, event.bytes.size(), now);
            break;
        case Kind::Ping:
            event.bytes.front() = static_cast<std::uint8_t>(Kind::Pong);
            ++session.report.pings;
            if (!io_.send(event.peer, reliable, event.bytes))
                ++session.report.echoes_rejected;
            break;
        case Kind::Update:
            accept_update(session, *message, event);
            break;
        case Kind::End:
            if (!session.report_at && message->body.empty() &&
                message->sequence <= std::chrono::duration_cast<Milliseconds>(max_report_grace).count())
                session.report_at = now + Milliseconds{message->sequence};
            break;
        default:
            break;
        }
    }

    void accept_bulk(Session &session, const Message &message, std::size_t bytes, Clock::time_point now)
    {
        if (message.sequence != session.report.bulk_count || session.report_at)
            return;
        if (!session.first_bulk)
            session.first_bulk = now;
        session.report.bulk_span_us = std::chrono::duration_cast<std::chrono::microseconds>(now - *session.first_bulk).count();
        ++session.report.bulk_count;
        session.report.bulk_bytes += bytes;
        if (!session.receipt_at)
            session.receipt_at = now + receipt_interval;
        if (session.report.bulk_count - session.last_receipt >= receipt_batch)
            session.receipt_at = now;
    }

    void accept_update(Session &session, const Message &message, Event &event)
    {
        if (event.bytes.size() > max_update_size || session.update_ids.size() >= max_update_ids ||
            !session.update_ids.insert(message.sequence).second)
            return;
        ++session.report.updates;
        session.report.update_bytes += event.bytes.size();
        event.bytes.front() = static_cast<std::uint8_t>(Kind::Echo);
        if (!io_.send(event.peer, update_delivery_, event.bytes))
            ++session.report.echoes_rejected;
    }

    void send_control(PeerId peer, Session &session, Clock::time_point now)
    {
        if (session.ready_pending && session.start_released &&
            io_.send(peer, reliable, make_message(Kind::Ready, session.phase)))
            session.ready_pending = false;
        if (session.reported)
            return;
        if (!session.report_at && session.receipt_at && now >= *session.receipt_at &&
            io_.send(peer, reliable, make_message(Kind::Receipt, session.phase, session.report.bulk_count)))
        {
            session.last_receipt = session.report.bulk_count;
            session.receipt_at.reset();
        }
        if (session.report_at && now >= *session.report_at &&
            io_.send(peer, reliable, make_report(session.phase, session.report)))
            session.reported = true;
    }

    Transport &io_;
    Delivery update_delivery_;
    std::map<PeerId, Session> sessions_;
};

/// One phase uses a single monotonic clock. Warmup and measurement reuse the connection.
class ClientPhase
{
public:
    ClientPhase(Transport &io, PeerId peer, const Settings &settings, std::uint64_t phase)
        : io_(io), peer_(peer), settings_(settings), phase_(phase),
          update_delivery_(io.info().update_delivery),
          ping_(make_message(Kind::Ping, phase, 0, settings.small_bytes)),
          bulk_(make_message(Kind::Bulk, phase, 0, settings.bulk_bytes)),
          update_(make_message(Kind::Update, phase, 0, settings.small_bytes)) {}

    Result run(Milliseconds duration)
    {
        control(Kind::Begin, settings_.workload == Workload::Competing ? 1 : 0);
        wait_for([&] { return ready_; }, "benchmark ready");
        if (phase_ == 2 && settings_.diagnostics)
        {
            if (!io_.enable_diagnostics(peer_))
                throw std::invalid_argument("sender diagnostics are only available for the custom adapter");
            result_.diagnostics.emplace();
        }
        const auto cpu_start = std::clock();
        start_ = Clock::now();
        last_sample_ = start_;
        history_at_ = start_;
        const auto end = start_ + duration;
        const bool record_history = phase_ == 2 && settings_.sample_interval > 0ms;
        while (Clock::now() < end)
        {
            if (settings_.workload == Workload::Baseline)
                offer_ping();
            else
            {
                if (uses_updates())
                    offer_update(end);
                offer_bulk(end);
            }
            sample(std::min(Clock::now(), end));
            pump(service_step);
            if (record_history && Clock::now() >= history_at_ + settings_.sample_interval)
                record_interval(Clock::now());
        }
        if (record_history)
            record_interval(Clock::now());
        sample(end);
        if (uses_updates())
            count_missed_updates(end);
        const auto measurement_end = Clock::now();
        control(Kind::End, uses_updates() ? settings_.grace.count() : 0);
        wait_for([&] { return finished_; }, "benchmark delivery report");
        const auto done = Clock::now();
        result_.drain_ms = millis(done - measurement_end);
        result_.cpu_ms = 1000.0 * (std::clock() - cpu_start) / CLOCKS_PER_SEC;
        if (ping_deadline_)
            ++result_.ping_timeouts;
        if (result_.bulk_queued != result_.delivered.bulk_count ||
            result_.bulk_queued * bulk_.size() != result_.delivered.bulk_bytes)
            throw std::runtime_error("reliable bulk deliveries did not match admitted messages and bytes");
        if (update_delivery_ == reliable &&
            (result_.updates_queued != result_.delivered.updates ||
             result_.updates_queued * update_.size() != result_.delivered.update_bytes))
            throw std::runtime_error("reliable update deliveries did not match admitted messages and bytes");
        return std::move(result_);
    }

private:
    bool uses_updates() const
    {
        return settings_.workload == Workload::Mixed || settings_.workload == Workload::Competing;
    }

    void sample(Clock::time_point now)
    {
        if (auto &diag = result_.diagnostics)
        {
            diag->blocker_ms[static_cast<unsigned>(diag->last.blocker)] += millis(now - last_sample_);
            diag->last = io_.diagnostics(peer_);
            last_sample_ = now;
            diag->retained_peak_bytes = std::max(diag->retained_peak_bytes, diag->last.retained_payload_bytes);
            diag->retained_peak_messages = std::max(diag->retained_peak_messages, diag->last.retained_messages);
        }
    }

    void record_interval(Clock::time_point now)
    {
        const auto interval = millis(now - history_at_);
        // Skip a short partial interval at the end. The final summary includes it.
        if (interval < settings_.sample_interval.count())
            return;
        std::optional<double> p99;
        if (history_rtts_ < result_.rtt_ms.size())
        {
            std::vector<double> values(result_.rtt_ms.begin() + history_rtts_, result_.rtt_ms.end());
            const auto rank = values.size() - 1 - values.size() / 100;
            std::nth_element(values.begin(), values.begin() + rank, values.end());
            p99 = values[rank];
        }
        const auto receipt_bytes = (receipts_ - history_receipts_) * bulk_.size();
        const auto outstanding = (result_.bulk_queued - receipts_) * bulk_.size();
        result_.samples.push_back({millis(now - start_), receipt_bytes * 8.0 / (interval * 1000),
                                   outstanding / 1024.0, p99, result_.diagnostics
                                       ? std::optional{result_.diagnostics->last} : std::nullopt});
        history_at_ = now;
        history_receipts_ = receipts_;
        history_rtts_ = result_.rtt_ms.size();
    }

    template <class Done>
    void wait_for(Done done, std::string_view awaited)
    {
        const auto deadline = Clock::now() + settings_.timeout;
        while (!done())
        {
            if (Clock::now() >= deadline)
                throw std::runtime_error("timed out waiting for " + std::string(awaited));
            pump(service_step);
        }
    }

    void control(Kind kind, std::uint64_t sequence = 0)
    {
        const auto bytes = make_message(kind, phase_, sequence);
        wait_for([&] { return io_.send(peer_, reliable, bytes); }, "control send capacity");
    }

    void offer_ping()
    {
        const auto now = Clock::now();
        if (ping_deadline_ && now < *ping_deadline_)
            return;
        if (ping_deadline_)
        {
            ++result_.ping_timeouts;
            ping_deadline_.reset();
        }

        const auto id = result_.pings_queued;
        set_sequence(ping_, id);
        if (io_.send(peer_, reliable, ping_))
        {
            ++result_.pings_queued;
            ping_at_ = now;
            ping_deadline_ = now + std::min(1000ms, settings_.timeout);
        }
        else
            ++result_.reliable_refusals;
    }

    std::uint64_t updates_due(Clock::time_point now) const
    {
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(now - start_).count();
        return 1 + elapsed * settings_.update_hz / 1'000'000'000;
    }

    void count_missed_updates(Clock::time_point end)
    {
        const auto count = updates_due(end - std::chrono::nanoseconds{1});
        if (count > result_.updates_offered)
        {
            result_.updates_missed += count - result_.updates_offered;
            result_.updates_offered = count;
        }
    }

    void offer_update(Clock::time_point end)
    {
        const auto now = Clock::now();
        if (now >= end)
            return;
        const auto due = updates_due(now);
        if (due <= result_.updates_offered)
            return;
        // Offer the latest due update. Count scheduler misses without sending a catch-up burst.
        result_.updates_missed += due - result_.updates_offered - 1;
        result_.updates_offered = due;
        set_sequence(update_, due - 1);
        if (io_.send(peer_, update_delivery_, update_))
        {
            ++result_.updates_queued;
            updates_.emplace(due - 1, now);
        }
        else
            ++result_.updates_rejected;
    }

    void offer_bulk(Clock::time_point end)
    {
        for (unsigned i = 0; i < send_batch && Clock::now() < end; ++i)
        {
            const auto outstanding = (result_.bulk_queued - receipts_) * bulk_.size();
            if (outstanding + bulk_.size() > settings_.flight_bytes)
                return;

            if (result_.bulk_offered == result_.bulk_queued)
                ++result_.bulk_offered;
            set_sequence(bulk_, result_.bulk_queued);
            if (!io_.send(peer_, reliable, bulk_))
            {
                ++result_.reliable_refusals;
                return;
            }
            ++result_.bulk_queued;
            result_.bulk_outstanding_peak_bytes = std::max<std::uint64_t>(
                result_.bulk_outstanding_peak_bytes, outstanding + bulk_.size());
        }
    }

    void pump(Milliseconds wait)
    {
        for (unsigned i = 0; i < receive_batch; ++i)
        {
            auto event = io_.poll(i == 0 ? wait : 0ms);
            if (!event)
                break;
            if (event->peer != peer_)
                continue;
            if (event->type == EventType::Disconnected)
                throw std::runtime_error("connection ended: " + event->reason);
            if (event->type != EventType::Message)
                continue;
            const auto message = decode(event->bytes);
            if (message && message->phase == phase_)
                handle(*message);
        }
    }

    void handle(const Message &message)
    {
        const auto now = Clock::now();
        switch (message.kind)
        {
        case Kind::Ready:
            ready_ = true;
            break;
        case Kind::Receipt:
            if (message.sequence > result_.bulk_queued)
                throw std::runtime_error("invalid cumulative bulk receipt");
            receipts_ = std::max(receipts_, message.sequence);
            break;
        case Kind::Report:
            result_.delivered = read_report(message);
            finished_ = true;
            break;
        case Kind::Pong:
            if (ping_deadline_ && message.sequence + 1 == result_.pings_queued)
            {
                if (now <= *ping_deadline_)
                    result_.rtt_ms.push_back(millis(now - ping_at_));
                else
                    ++result_.ping_timeouts;
                ping_deadline_.reset();
            }
            break;
        case Kind::Echo:
            if (const auto sent = updates_.find(message.sequence); sent != updates_.end())
            {
                result_.rtt_ms.push_back(millis(now - sent->second));
                updates_.erase(sent);
            }
            break;
        default:
            break;
        }
    }

    Transport &io_;
    PeerId peer_;
    const Settings &settings_;
    std::uint64_t phase_;
    Delivery update_delivery_;
    Bytes ping_;
    Bytes bulk_;
    Bytes update_;
    Result result_;
    Clock::time_point start_;
    Clock::time_point ping_at_;
    Clock::time_point last_sample_;
    Clock::time_point history_at_;
    std::uint64_t history_receipts_ = 0;
    std::size_t history_rtts_ = 0;
    std::optional<Clock::time_point> ping_deadline_;
    std::map<std::uint64_t, Clock::time_point> updates_;
    std::uint64_t receipts_ = 0;
    bool ready_ = false;
    bool finished_ = false;
};

PeerId await_connection(Transport &io, Clock::time_point deadline)
{
    while (Clock::now() < deadline)
    {
        if (const auto event = io.poll(service_step))
        {
            if (event->type == EventType::Connected)
                return event->peer;
            if (event->type == EventType::Disconnected)
                throw std::runtime_error("connection failed: " + event->reason);
        }
    }
    throw std::runtime_error("timed out connecting");
}
}

std::string_view name(Workload workload)
{
    switch (workload)
    {
    case Workload::Baseline: return "baseline";
    case Workload::Bulk: return "bulk";
    case Workload::Mixed: return "mixed";
    case Workload::Competing: return "competing";
    }
    throw std::invalid_argument("unknown workload");
}

Result run_client(Transport &io, const Address &remote, const Settings &settings)
{
    const auto started = Clock::now();
    io.connect(remote);
    const auto peer = await_connection(io, started + settings.timeout);
    const auto setup_ms = millis(Clock::now() - started);
    if (settings.warmup > 0ms)
        ClientPhase(io, peer, settings, 1).run(settings.warmup);
    auto result = ClientPhase(io, peer, settings, 2).run(settings.duration);
    result.setup_ms = setup_ms;

    io.close(peer);
    const auto close_deadline = Clock::now() + 1s;
    while (Clock::now() < close_deadline)
        if (const auto event = io.poll(service_step);
            event && event->type == EventType::Disconnected && event->peer == peer)
            break;
    return result;
}

void run_server(Transport &io)
{
    std::signal(SIGTERM, stop);
    std::signal(SIGINT, stop);
    Server server(io);
    while (running)
        server.step();
}
}
