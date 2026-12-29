#pragma once

#include "packet.hpp"

#include <chrono>
#include <compare>
#include <deque>
#include <limits>
#include <map>
#include <set>

namespace transport
{
    /** Monotonic clock used by protocol timers and recovery calculations. */
    using Clock = std::chrono::steady_clock;
    /** Point on the monotonic protocol clock. */
    using Time = Clock::time_point;
    /** Interval type associated with the monotonic protocol clock. */
    using Duration = Clock::duration;
    using namespace std::chrono_literals;

    /** Bounded receive packet history used for duplicate detection and ACK-range generation. */
    class ReceiveHistory
    {
    public:
        bool too_old(Number pn) const;
        bool contains(Number pn) const;
        void record(Number pn, Time now, bool eliciting, bool immediate);
        void report(Number pn, Time now);
        void report_all(Time now);
        bool pending() const { return !pending_.empty(); }
        std::optional<Time> deadline() const { return deadline_; }
        std::optional<Ack> make_ack(Time now, std::size_t max_ranges, const std::vector<Ack> &staged) const;
        Ack single_ack(Number pn, Time arrival, Time now) const;
        void sent(const Ack &ack);

    private:
        static constexpr std::size_t receive_history_size = 4096; // PN replay window and source of ACK ranges.
        std::map<Number, Time> arrivals_; // Retained packet numbers and their arrival times, ordered by packet number.
        std::map<Number, Number> ranges_; // Inclusive receive intervals keyed by first packet.
        std::set<Number> pending_;
        std::optional<Number> largest_;
        std::optional<Time> deadline_;
    };

    /** Identifies an application message by its channel and channel-local sequence number. */
    struct MessageId
    {
        Channel channel; ///< Channel whose sequence space contains the message.
        Number sequence; ///< Message sequence number.
        auto operator<=>(const MessageId &) const = default;
    };

    struct FragmentId
    {
        MessageId message;
        Number offset;
    };

    /** Sent packet record used for ACK processing, loss detection, and congestion accounting. */
    struct Transmission
    {
        Number number; ///< Packet number assigned to the transmission.
        Time time; ///< Successful socket submission time.
        std::size_t bytes; ///< Full protocol packet size charged to bytes in flight.
        std::vector<MessageId> messages; ///< Reliable messages carried by this packet.
        std::optional<Credit> credit; ///< Credit snapshot carried by this packet, if any.
        std::vector<FragmentId> fragments{}; ///< Individual reliable chunks carried by this packet.
    };

    /** Per-peer sent-packet ledger, RTT estimator, loss detector, pacer, and NewReno state. */
    class Recovery
    {
    public:
        struct RttSample
        {
            Duration raw;
            Duration adjusted;
            Duration smoothed;
            Duration variation;
            Duration base_probe_timeout;
        };

        /** Sets a provisional RTT until the first regular packet sample. */
        void seed_initial_rtt(Duration elapsed);
        void on_sent(Transmission transmission, bool probe);
        void on_ack_only_sent(Number pn);
        /** Optionally reports the new RTT sample accepted while processing these ACKs. */
        std::vector<Transmission> on_ack(std::span<const Ack> acks, Time now,
                                         std::optional<RttSample> *sample = nullptr);
        std::vector<Transmission> detect_loss(Time now);
        std::optional<Time> loss_deadline() const;
        std::optional<Time> probe_deadline() const;
        Time next_send() const { return next_send_; }
        std::size_t available() const;
        // The minimum cwnd is two datagrams. Even at the maximum reserve
        // one intact retry can progress once the outstanding flight drains.
#ifdef TRANSPORT_UPDATE_RESERVE_BYTES
        static constexpr std::size_t update_reserve = TRANSPORT_UPDATE_RESERVE_BYTES;
#else
        static constexpr std::size_t update_reserve = 256;
#endif
        static_assert(update_reserve <= datagram_limit);
        std::size_t bulk_available() const
        {
            const auto room = available();
            return room > update_reserve ? room - update_reserve : 0;
        }
        std::size_t in_flight() const { return in_flight_; }
        std::size_t cwnd() const { return cwnd_; }
        bool has_room() const { return active_packets_.size() < outstanding_packet_limit; }

    private:
        static constexpr std::size_t outstanding_packet_limit = 4096; // Bound the sent ledger before ACK or loss.
        static constexpr std::size_t retired_packet_limit = 4096; // Limit how many late-ACK records are retained.
        static constexpr auto initial_rtt = 333ms; // RTT estimate before the first sample.
        static constexpr auto initial_rtt_variance_divisor = 2; // Start RTT variance at half the RTT estimate.
        static constexpr std::size_t initial_window_packets = 10; // NewReno initial window at the fixed datagram size.

        /** Current acknowledgment/loss state of a sent-packet ledger entry. */
        enum class State
        {
            InFlight,
            Lost,
            Acked
        };
        /** Transmission plus its current state in the sent-packet ledger. */
        struct Entry
        {
            Transmission transmission; ///< Packet record used for recovery accounting.
            State state = State::InFlight; ///< Current lifecycle state of the packet.
        };

        Duration loss_delay() const;
        Duration base_pto() const;
        Duration sample_rtt(Time now, const Transmission &packet, std::uint16_t delay_us);
        void grow_window(const Transmission &packet);
        void expire_retired(Time now);
        void check_persistent_congestion();

        std::map<Number, Entry> sent_; // Sent-packet ledger, ordered by packet number, bounded by outstanding_packet_limit.
        std::deque<std::pair<Time, Number>> retired_; // Retired packet numbers and their send times, used to match late ACKs and bound the ledger.
        std::set<Number> unacked_ack_only_; // Known gaps that can be crossed when checking sustained loss.
        std::optional<Number> largest_acked_;
        std::optional<Number> last_sent_;
        std::optional<Number> recovery_boundary_;
        std::optional<Number> persistent_boundary_;
        std::optional<Time> first_sample_;
        Time last_ack_eliciting_send_{};
        Time next_send_ = Time::min();
        Duration latest_rtt_ = initial_rtt;
        Duration srtt_ = initial_rtt; // Smoothed RTT estimate, updated with each new RTT sample.
        Duration rttvar_ = srtt_ / initial_rtt_variance_divisor;
        Duration min_rtt_ = Duration::max();
        std::size_t in_flight_ = 0;
        std::set<Number> unacknowledged_; // In-flight and retained lost records that can still match an ACK.
        std::set<Number> active_packets_; // In-flight packet numbers only, ordered by send sequence.
        std::size_t cwnd_ = initial_window_packets * datagram_limit;
        std::size_t ssthresh_ = std::numeric_limits<std::size_t>::max(); // No slow-start cap until the first loss.
        std::uint64_t fractional_growth_ = 0;
        unsigned probe_count_ = 0;
    };
} // namespace transport
