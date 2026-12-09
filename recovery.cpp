#include "recovery.hpp"

#include <algorithm>
#include <limits>
#include <utility>

namespace transport
{
    namespace
    {
        constexpr auto max_ack_delay = 5ms; // Cap intentional ACK delay and RTT compensation.
        constexpr std::size_t immediate_ack_packet_count = 2; // ACK every second regular ACK-eliciting packet.
        constexpr auto granularity = 1ms; // Minimum time-threshold delay and PTO variance term.
        constexpr Duration minimum_clock_interval{1}; // Keep measured RTT and pacing intervals positive.
        constexpr auto maximum_delay_field = std::numeric_limits<std::uint16_t>::max(); // A saturated delay cannot yield an RTT sample.
        constexpr auto rtt_weight_divisor = 8; // A new sample contributes 1/8 of smoothed RTT.
        constexpr auto variance_weight_divisor = 4; // A new deviation contributes 1/4 of RTT variance.
        constexpr auto time_threshold_numerator = 9; // Numerator of the 9/8 RTT multiplier for time-based loss.
        constexpr auto time_threshold_denominator = 8; // Denominator of the same loss threshold.
        constexpr Number packet_loss_threshold = 3; // Acknowledging a PN this far ahead can declare an older packet lost.
        constexpr auto pto_variance_factor = 4; // PTO includes four RTT variations.
        constexpr unsigned max_probe_backoff_exponent = 10; // Cap exponential PTO growth at 2^10.
        constexpr auto congestion_reduction_divisor = 2; // NewReno halves the window at the start of a recovery epoch.
        constexpr std::size_t minimum_congestion_window = 2 * datagram_limit; // Leave room for two full datagrams after loss.
        constexpr auto persistent_congestion_pto_count = 3; // Sustained loss over three base PTO periods collapses the window.
        constexpr auto retired_packet_lifetime = 30s; // Time to match late ACKs to retired transmissions.

        bool covered(std::span<const Ack> acks, Number pn)
        {
            return std::ranges::any_of(acks, [pn](const Ack &ack)
                                       { return ack.covers(pn); });
        }

        std::uint16_t delay_field(Time arrival, Time now)
        {
            const auto delay = std::chrono::duration_cast<std::chrono::microseconds>(now - arrival).count();
            return static_cast<std::uint16_t>(std::clamp<std::int64_t>(delay, 0, maximum_delay_field));
        }
    } // namespace

    /** Reports whether a packet number falls outside the retained receive-history window. */
    bool ReceiveHistory::too_old(Number pn) const { return largest_ && std::uint64_t{pn} + receive_history_size <= *largest_; }

    /** Reports whether this packet number is present in the retained receive history. */
    bool ReceiveHistory::contains(Number pn) const { return arrivals_.contains(pn); }

    /** Records a received packet and schedules its ACK according to elicitation, reordering, and ACK-delay rules. */
    void ReceiveHistory::record(Number pn, Time now, bool eliciting, bool immediate)
    {
        // Report reordered and gap-filling packets without waiting for the normal two-packet batch.
        const bool gap = largest_ ? std::uint64_t{pn} != std::uint64_t{*largest_} + 1 : pn != 0;
        largest_ = std::max(pn, largest_.value_or(0));
        while (!arrivals_.empty() && too_old(arrivals_.begin()->first))
        {
            pending_.erase(arrivals_.begin()->first);
            arrivals_.erase(arrivals_.begin());
        }
        if (pending_.empty())
            deadline_.reset();
        arrivals_.emplace(pn, now);
        if (!eliciting)
            return;
        pending_.insert(pn);
        if (immediate || gap || pending_.size() >= immediate_ack_packet_count)
            deadline_ = now;
        else if (!deadline_)
            deadline_ = now + max_ack_delay;
    }

    /** Schedules an ACK report for one retained packet, such as after receiving its duplicate. */
    void ReceiveHistory::report(Number pn, Time now)
    {
        if (contains(pn))
        {
            pending_.insert(pn);
            deadline_ = now;
        }
    }

    /** Marks all retained packet numbers pending for ACK reporting and makes the report due now. */
    void ReceiveHistory::report_all(Time now)
    {
        for (const auto &[pn, arrival] : arrivals_)
            pending_.insert(pn);
        if (pending())
            deadline_ = now;
    }

    /** Builds the next bounded ACK from pending history, avoiding ranges already staged in this packet. */
    std::optional<Ack> ReceiveHistory::make_ack(Time now, std::size_t max_ranges, const std::vector<Ack> &staged) const
    {
        if (max_ranges == 0)
            return std::nullopt;
        std::vector<Range> ranges;
        // Select the oldest pending blocks first, then serialize in descending wire order.
        for (auto entry = arrivals_.begin(); entry != arrivals_.end();)
        {
            Range range{entry->first, entry->first};
            bool needed = pending_.contains(range.first) && !covered(staged, range.first);
            for (++entry; entry != arrivals_.end() && std::uint64_t{range.last} + 1 == entry->first; ++entry)
            {
                range.last = entry->first;
                needed |= pending_.contains(range.last) && !covered(staged, range.last);
            }
            if (!needed)
                continue;
            ranges.push_back(range);
            if (ranges.size() >= max_ranges)
                break;
        }
        if (ranges.empty())
            return std::nullopt;
        const auto delay = delay_field(arrivals_.at(ranges.back().last), now);
        std::ranges::reverse(ranges);
        return Ack{delay, std::move(ranges)};
    }

    /**
     * Returns a single ACK for the given packet number and arrival time, with a delay field based on the current time. This is used for immediate acknowledgment of a specific packet.
     */
    Ack ReceiveHistory::single_ack(Number pn, Time arrival, Time now) const
    {
        return {delay_field(arrival, now), {{pn, pn}}};
    }

    /** Removes packet numbers covered by a successfully transmitted ACK from the pending set. */
    void ReceiveHistory::sent(const Ack &ack)
    {
        for (const auto range : ack.ranges)
            pending_.erase(pending_.lower_bound(range.first), pending_.upper_bound(range.last));
        if (pending_.empty())
            deadline_.reset();
    }

    /** Returns remaining congestion-window bytes available for a new transmission. */
    std::size_t Recovery::available() const { return cwnd_ > in_flight_ ? cwnd_ - in_flight_ : 0; }

    /** Adds a successfully sent ACK-eliciting packet to the flight ledger and advances pacing/PTO state. */
    void Recovery::on_sent(Transmission packet, bool probe)
    {
        const auto now = packet.time;
        const auto pn = packet.number;
        const auto spacing = std::max(minimum_clock_interval, srtt_ * static_cast<Duration::rep>(packet.bytes) /
                                                                  static_cast<Duration::rep>(cwnd_));
        /**
         * Start a fresh pacing interval after idle instead of accumulating an idle-time burst.
         */
        next_send_ = std::max(next_send_, now) + spacing;
        last_ack_eliciting_send_ = now;
        last_sent_ = pn;
        in_flight_ += packet.bytes;
        ++active_;
        sent_.emplace(pn, Entry{std::move(packet)});
        if (probe)
            probe_count_ = std::min(probe_count_ + 1, max_probe_backoff_exponent);
        expire_retired(now);
    }

    /**
     * Samples the RTT for the given packet and updates the RTT estimates.
     */
    void Recovery::sample_rtt(Time now, const Transmission &packet, std::uint16_t delay_us)
    {
        latest_rtt_ = std::max(minimum_clock_interval, now - packet.time);
        min_rtt_ = std::min(min_rtt_, latest_rtt_);
        if (!first_sample_)
        {
            first_sample_ = now;
            srtt_ = latest_rtt_;
            rttvar_ = latest_rtt_ / initial_rtt_variance_divisor;
            return;
        }
        const auto delay = std::min(Duration{std::chrono::microseconds{delay_us}}, Duration{max_ack_delay});
        const auto adjusted = latest_rtt_ - min_rtt_ >= delay ? latest_rtt_ - delay : latest_rtt_;
        const auto variation = adjusted > srtt_ ? adjusted - srtt_ : srtt_ - adjusted;
        rttvar_ = ((variance_weight_divisor - 1) * rttvar_ + variation) / variance_weight_divisor;
        srtt_ = ((rtt_weight_divisor - 1) * srtt_ + adjusted) / rtt_weight_divisor;
    }

    /**
     * Expands congestion window based on the bytes of the acknowledged packet, following NewReno congestion control rules. It handles both slow-start and congestion avoidance phases.
     */
    void Recovery::grow_window(const Transmission &packet)
    {
        // Old-flight ACKs release bytes during recovery but cannot increase either growth mode.
        if (recovery_boundary_ && packet.number <= *recovery_boundary_)
            return;
        if (cwnd_ < ssthresh_)
        {
            cwnd_ += packet.bytes;
            return;
        }
        fractional_growth_ += datagram_limit * packet.bytes;
        const auto increase = fractional_growth_ / cwnd_;
        fractional_growth_ %= cwnd_;
        cwnd_ += increase;
    }

    /**
     * Processes received ACK ranges against the sent-packet ledger.
     *
     * Marks newly acknowledged transmissions, releases their in-flight bytes,
     * updates the congestion window and RTT estimate, and resets probe backoff
     * when progress is acknowledged. Returns the transmissions acknowledged for
     * the first time. Uses `now` for RTT sampling and ledger cleanup.
     */
    std::vector<Transmission> Recovery::on_ack(std::span<const Ack> acks, Time now)
    {
        if (acks.empty())
            return {};
        for (const auto &ack : acks)
            largest_acked_ = std::max(ack.ranges.front().last, largest_acked_.value_or(0));

        // Intersect received ranges with our bounded ledger, including records declared lost.
        std::vector<Transmission> newly_acked;
        for (auto &[pn, entry] : sent_)
        {
            if (entry.state == State::Acked || !covered(acks, pn))
                continue;
            if (entry.state == State::InFlight)
            {
                in_flight_ -= entry.transmission.bytes;
                --active_;
                grow_window(entry.transmission);
                retired_.emplace_back(now, pn);
            }
            entry.state = State::Acked;
            newly_acked.push_back(entry.transmission);
        }
        if (!newly_acked.empty())
        {
            probe_count_ = 0;
            const auto &latest = newly_acked.back();
            for (const auto &ack : acks)
            {
                if (ack.ranges.front().last == latest.number && ack.delay_us != maximum_delay_field)
                {
                    sample_rtt(now, latest, ack.delay_us);
                    break;
                }
            }
        }
        expire_retired(now);
        return newly_acked;
    }

    /**
     * Calculates the loss delay based on the latest RTT and smoothed RTT, applying a time threshold to determine when a packet is considered lost.
     */
    /** Computes the RTT-based time threshold used alongside packet-threshold loss detection. */
    Duration Recovery::loss_delay() const
    {
        const auto threshold = time_threshold_numerator * std::max(latest_rtt_, srtt_) / time_threshold_denominator;
        return std::max(Duration{granularity}, threshold);
    }

    /**
     * Calculates the base probe timeout (PTO) based on the smoothed RTT, RTT variance, and maximum ACK delay.
     */
    /** Computes the base probe timeout from smoothed RTT, RTT variance, clock granularity, and ACK delay. */
    Duration Recovery::base_pto() const { return srtt_ + std::max(pto_variance_factor * rttvar_, Duration{granularity}) + max_ack_delay; }

    /**
     * Detects lost packets based on the loss delay and updates the recovery state.
     */
    std::vector<Transmission> Recovery::detect_loss(Time now)
    {
        std::vector<Transmission> lost;
        if (!largest_acked_)
            return lost;
        const auto delay = loss_delay();
        // Iterate through sent packets in order, marking those that are considered lost based on the loss delay and packet loss threshold. 
        // Update the in-flight bytes and active count accordingly, and add lost transmissions to the result vector.
        for (auto &[pn, entry] : sent_)
        {
            if (pn >= *largest_acked_)
                break;
            if (entry.state != State::InFlight)
                continue;
            if (*largest_acked_ - pn < packet_loss_threshold && entry.transmission.time + delay > now)
                continue;
            entry.state = State::Lost;
            in_flight_ -= entry.transmission.bytes;
            --active_;
            retired_.emplace_back(now, pn);
            lost.push_back(entry.transmission);
        }
        if (!lost.empty())
        {
            if (!recovery_boundary_ || lost.back().number > *recovery_boundary_)
            {
                recovery_boundary_ = last_sent_;
                cwnd_ = std::max(cwnd_ / congestion_reduction_divisor, minimum_congestion_window);
                ssthresh_ = cwnd_;
                fractional_growth_ = 0;
            }
            check_persistent_congestion();
        }
        expire_retired(now);
        return lost;
    }

    /**
     * Checks sent packets for sustained period of lost packets. If persistent congestion is detected, it collapses the congestion window and sets a boundary to prevent further reductions in the same recovery epoch.
     */
    void Recovery::check_persistent_congestion()
    {
        if (!first_sample_)
            return;
        std::optional<Time> start;
        std::optional<Number> previous;
        // Loops over packets in order, looking for contiguous lost packets that exceed the persistent congestion threshold
        for (const auto &[pn, entry] : sent_)
        {
            // Disregard PNs before boundary, preventing old losses from collapsing the window again.
            if (persistent_boundary_ && pn <= *persistent_boundary_)
                continue;
            // A gap in retained evidence cannot prove persistent congestion.
            if (previous && std::uint64_t{*previous} + 1 != pn)
                start.reset();
            previous = pn;
            if (entry.state != State::Lost || entry.transmission.time < *first_sample_)
            {
                start.reset();
                continue;
            }
            if (!start)
                start = entry.transmission.time;
            if (entry.transmission.time - *start >= persistent_congestion_pto_count * base_pto())
            {
                cwnd_ = minimum_congestion_window;
                fractional_growth_ = 0;
                // Retained evidence for one collapse must not collapse a later recovery epoch again.
                persistent_boundary_ = last_sent_;
                return;
            }
        }
    }

    /** Returns the next time-threshold loss deadline, if an acknowledged later packet enables loss detection. */
    std::optional<Time> Recovery::loss_deadline() const
    {
        if (!largest_acked_)
            return std::nullopt;
        for (const auto &[pn, entry] : sent_)
        {
            if (pn >= *largest_acked_)
                break;
            if (entry.state == State::InFlight)
                return entry.transmission.time + loss_delay();
        }
        return std::nullopt;
    }

    /** Returns the exponentially backed-off PTO deadline while ACK-eliciting packets remain in flight. */
    std::optional<Time> Recovery::probe_deadline() const
    {
        if (active_ == 0 || loss_deadline())
            return std::nullopt;
        return last_ack_eliciting_send_ + base_pto() * (1u << probe_count_);
    }

    /** Drops old retired packet records after their late-ACK matching lifetime or ledger bound expires. */
    void Recovery::expire_retired(Time now)
    {
        while (!retired_.empty() && (retired_.front().first + retired_packet_lifetime <= now ||
                                    retired_.size() > retired_packet_limit))
        {
            sent_.erase(retired_.front().second);
            retired_.pop_front();
        }
    }
} // namespace transport
