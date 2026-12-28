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

        std::uint16_t delay_field(Time arrival, Time now)
        {
            const auto delay = std::chrono::duration_cast<std::chrono::microseconds>(now - arrival).count();
            return static_cast<std::uint16_t>(std::clamp<std::int64_t>(delay, 0, Ack::saturated_delay_us));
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

        // Determine the first retained packet number.
        const auto first_retained = largest_.value() >= receive_history_size
            ? static_cast<Number>(*largest_ - receive_history_size + 1) : Number{0};

        // Remove any receive intervals that are completely below the first retained packet number, and adjust any interval that partially overlaps it.
        while (!ranges_.empty() && ranges_.begin()->second < first_retained)
            ranges_.erase(ranges_.begin());
        // If the lowest retained range starts before the first retained packet number, adjust its start to the first retained packet number.
        if (!ranges_.empty() && ranges_.begin()->first < first_retained)
        {
            auto first = ranges_.extract(ranges_.begin());
            first.key() = first_retained;
            ranges_.insert(std::move(first));
        }

        if (too_old(pn) || !arrivals_.emplace(pn, now).second)
            return;
        auto right = ranges_.upper_bound(pn);
        auto left = right == ranges_.begin() ? ranges_.end() : std::prev(right);
        const bool joins_left = left != ranges_.end() && std::uint64_t{left->second} + 1 == pn;
        const bool joins_right = right != ranges_.end() && std::uint64_t{pn} + 1 == right->first;
        if (joins_left)
        {
            left->second = joins_right ? right->second : pn;
            if (joins_right)
                ranges_.erase(right);
        }
        else if (joins_right)
        {
            auto range = ranges_.extract(right);
            range.key() = pn;
            ranges_.insert(std::move(range));
        }
        else
            ranges_.emplace(pn, pn);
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

    /** Selects retained intervals that have pending numbers outside the staged ACKs. */
    std::optional<Ack> ReceiveHistory::make_ack(Time now, std::size_t max_ranges, const std::vector<Ack> &staged) const
    {
        std::vector<Range> ranges;
        for (auto pending = pending_.begin(); pending != pending_.end() && ranges.size() < max_ranges;)
        {
            const auto pn = *pending;
            const auto range = std::prev(ranges_.upper_bound(pn));
            // Jump over an already staged portion instead of revisiting each packet number.
            std::optional<Number> staged_end;
            for (const auto &ack : staged)
                for (const auto &part : ack.ranges)
                    if (part.first <= pn && pn <= part.last)
                        staged_end = std::max(staged_end.value_or(pn), part.last);
            if (staged_end)
                pending = pending_.upper_bound(*staged_end);
            else
            {
                ranges.push_back({range->first, range->second});
                pending = pending_.upper_bound(range->second);
            }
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

    void Recovery::seed_initial_rtt(Duration elapsed)
    {
        if (first_sample_ || elapsed <= Duration::zero())
            return;
        // The first regular sample still initializes minimum RTT and the smoothed estimator.
        latest_rtt_ = srtt_ = elapsed;
        rttvar_ = srtt_ / initial_rtt_variance_divisor;
    }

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
        active_packets_.insert(pn);
        unacknowledged_.insert(pn);
        sent_.emplace(pn, Entry{std::move(packet)});
        if (probe)
            probe_count_ = std::min(probe_count_ + 1, max_probe_backoff_exponent);
        expire_retired(now);
    }

    /**
     * Updates the RTT estimates and returns the sample used after ACK-delay adjustment.
     */
    Duration Recovery::sample_rtt(Time now, const Transmission &packet, std::uint16_t delay_us)
    {
        latest_rtt_ = std::max(minimum_clock_interval, now - packet.time);
        min_rtt_ = std::min(min_rtt_, latest_rtt_);
        if (!first_sample_)
        {
            first_sample_ = now;
            srtt_ = latest_rtt_;
            rttvar_ = latest_rtt_ / initial_rtt_variance_divisor;
            return latest_rtt_;
        }
        const auto delay = std::min(Duration{std::chrono::microseconds{delay_us}}, Duration{max_ack_delay});
        const auto adjusted = latest_rtt_ - min_rtt_ >= delay ? latest_rtt_ - delay : latest_rtt_;
        const auto variation = adjusted > srtt_ ? adjusted - srtt_ : srtt_ - adjusted;
        rttvar_ = ((variance_weight_divisor - 1) * rttvar_ + variation) / variance_weight_divisor;
        srtt_ = ((rtt_weight_divisor - 1) * srtt_ + adjusted) / rtt_weight_divisor;
        return adjusted;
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

    void Recovery::on_ack_only_sent(Number pn)
    {
        unacked_ack_only_.insert(pn);
        if (unacked_ack_only_.size() > retired_packet_limit)
            unacked_ack_only_.erase(unacked_ack_only_.begin());
    }

    /**
     * Processes received ACK ranges against the sent-packet ledger.
     *
     * Marks newly acknowledged transmissions, releases their in-flight bytes,
     * updates the congestion window and RTT estimate, and resets probe backoff
     * when progress is acknowledged. Returns the transmissions acknowledged for
     * the first time. Uses `now` for RTT sampling and ledger cleanup.
     */
    std::vector<Transmission> Recovery::on_ack(std::span<const Ack> acks, Time now,
                                               std::optional<RttSample> *sample)
    {
        if (sample)
            sample->reset();
        if (acks.empty())
            return {};
        std::vector<Range> ranges;
        for (const auto &ack : acks)
            ranges.insert(ranges.end(), ack.ranges.begin(), ack.ranges.end());
        if (ranges.empty())
            return {};
        std::ranges::sort(ranges, {}, &Range::first);

        // Visit each acknowledged span once, in send order, even if ACK frames overlap.
        std::vector<Transmission> newly_acked;
        for (std::size_t i = 0; i < ranges.size();)
        {
            auto range = ranges[i++];
            while (i < ranges.size() && ranges[i].first <= range.last)
                range.last = std::max(range.last, ranges[i++].last);
            largest_acked_ = std::max(range.last, largest_acked_.value_or(0));
            unacked_ack_only_.erase(unacked_ack_only_.lower_bound(range.first),
                                     unacked_ack_only_.upper_bound(range.last));

            auto item = unacknowledged_.lower_bound(range.first);
            while (item != unacknowledged_.end() && *item <= range.last)
            {
                const auto pn = *item;
                auto &entry = sent_.at(pn);
                item = unacknowledged_.erase(item);
                if (entry.state == State::InFlight)
                {
                    in_flight_ -= entry.transmission.bytes;
                    active_packets_.erase(pn);
                    grow_window(entry.transmission);
                    retired_.emplace_back(now, pn);
                }
                entry.state = State::Acked;
                newly_acked.push_back(entry.transmission);
            }
        }
        if (!newly_acked.empty())
        {
            probe_count_ = 0;
            const auto &latest = newly_acked.back();
            for (const auto &ack : acks)
            {
                if (ack.ranges.front().last == latest.number && ack.delay_us != Ack::saturated_delay_us)
                {
                    const auto adjusted = sample_rtt(now, latest, ack.delay_us);
                    if (sample)
                        *sample = RttSample{latest_rtt_, adjusted, srtt_, rttvar_, base_pto()};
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
    Duration Recovery::loss_delay() const
    {
        const auto threshold = time_threshold_numerator * std::max(latest_rtt_, srtt_) / time_threshold_denominator;
        return std::max(Duration{granularity}, threshold);
    }

    /**
     * Calculates the base probe timeout (PTO) based on the smoothed RTT, RTT variance, and maximum ACK delay.
     *
     * Formula: base_pto = srtt + max(4 * rttvar, granularity) + max_ack_delay
     */
    Duration Recovery::base_pto() const { return srtt_ + std::max(pto_variance_factor * rttvar_, Duration{granularity}) + max_ack_delay; }

    /**
     * Detects lost packets based on the loss delay and updates the recovery state.
     */
    std::vector<Transmission> Recovery::detect_loss(Time now)
    {
        std::vector<Transmission> lost;
        // If no packets have been acknowledged yet, we cannot determine loss, so return an empty vector.
        if (!largest_acked_)
            return lost;
        const auto delay = loss_delay();
        // Send times increase with packet number. Once the oldest surviving packet
        // meets neither threshold, every later in-flight packet is also too young.
        while (!active_packets_.empty())
        {
            const auto active = active_packets_.begin();
            const auto pn = *active;
            if (pn >= *largest_acked_)
                break;
            auto &entry = sent_.at(pn);
            if (*largest_acked_ - pn < packet_loss_threshold && entry.transmission.time + delay > now)
                break;
            entry.state = State::Lost;
            in_flight_ -= entry.transmission.bytes;
            active_packets_.erase(active);
            retired_.emplace_back(now, pn);
            lost.push_back(entry.transmission);
        }
        if (!lost.empty())
        {

            // If the largest lost packet is beyond the current recovery boundary, update the recovery boundary to the last sent packet, reduce the congestion window, and set the slow-start threshold.
            if (!recovery_boundary_ || lost.back().number > *recovery_boundary_)
            {
                recovery_boundary_ = last_sent_;
                cwnd_ = std::max(cwnd_ / congestion_reduction_divisor, minimum_congestion_window);
                ssthresh_ = cwnd_;
                fractional_growth_ = 0;
            }
            // Check for persistent congestion after detecting losses, which may further reduce the congestion window if sustained loss is observed.
            check_persistent_congestion();
        }
        expire_retired(now);
        return lost;
    }

    /**
     * Checks sent packets for sustained period of lost packets. If persistent congestion is detected, it collapses the congestion window and sets a boundary to prevent further reductions in the same recovery epoch.
     *
     * Requires a span of lost ACK-eliciting packets covering at least three base PTO intervals.
     */
    void Recovery::check_persistent_congestion()
    {
        if (!first_sample_)
            return;
        std::optional<Time> start;
        std::optional<Number> previous;
        // Loops over packets in order, looking for contiguous lost packets that exceed the persistent congestion threshold
        // Exclude earlier recovery epochs that already collapsed the window.
        const auto first = persistent_boundary_ ? sent_.upper_bound(*persistent_boundary_) : sent_.begin();
        for (auto item = first; item != sent_.end(); ++item)
        {
            const auto &[pn, entry] = *item;
            // A known unacknowledged ACK-only send does not interrupt the loss span.
            if (start && previous && std::uint64_t{*previous} + 1 < pn)
            {
                auto expected = std::uint64_t{*previous} + 1;
                auto ack_only = unacked_ack_only_.lower_bound(static_cast<Number>(expected));
                while (expected < pn && ack_only != unacked_ack_only_.end() && *ack_only == expected)
                {
                    ++expected;
                    ++ack_only;
                }
                if (expected != pn)
                    start.reset();
            }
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
        if (!largest_acked_ || active_packets_.empty() || *active_packets_.begin() >= *largest_acked_)
            return std::nullopt;
        return sent_.at(*active_packets_.begin()).transmission.time + loss_delay();
    }

    /**
     * Returns the exponentially backed-off PTO deadline while ACK-eliciting packets remain in flight.
     *
     * Calculation formula: last_ack_eliciting_send + base_pto * 2^probe_count
     */
    std::optional<Time> Recovery::probe_deadline() const
    {
        if (active_packets_.empty() || loss_deadline())
            return std::nullopt;
        return last_ack_eliciting_send_ + base_pto() * (1u << probe_count_);
    }

    /** Drops old retired packet records after their late-ACK matching lifetime or ledger bound expires. */
    void Recovery::expire_retired(Time now)
    {
        while (!retired_.empty() && (retired_.front().first + retired_packet_lifetime <= now ||
                                    retired_.size() > retired_packet_limit))
        {
            unacknowledged_.erase(retired_.front().second);
            sent_.erase(retired_.front().second);
            retired_.pop_front();
        }
    }
} // namespace transport
