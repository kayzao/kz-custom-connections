#include "peer.hpp"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace transport
{
    namespace
    {
        constexpr auto handshake_timeout = 10s;             // Overall handshake deadline, including retries.
        constexpr auto delivery_timeout = 30s;              // Time allowed to acknowledge a committed reliable message.
        constexpr auto send_queue_timeout = 30s;            // Bound how long an unsent message can occupy the queue.
        constexpr auto flush_timeout = 30s;                 // Time allowed to finish queued reliable work before sending CLOSE.
        constexpr auto close_timeout = 10s;                 // Time allowed for a local CLOSE to be acknowledged.
        constexpr auto drain_timeout = 10s;                 // Keep a closed peer available to ACK the other side's CLOSE retries.
        constexpr std::size_t reliable_pending_byte_limit = 512 * 1024; // Admission limit for fresh reliable work.
        constexpr std::size_t reliable_retained_byte_limit = 1024 * 1024; // Includes full buffers held for retransmission.
        constexpr std::size_t unreliable_send_byte_limit = 512 * 1024;
        constexpr std::size_t send_message_limit = 8192;    // Bound per-message metadata even for tiny payloads.
        constexpr std::size_t unreliable_byte_reserve = 4 * 1024;
        constexpr std::size_t unreliable_message_reserve = 64;
        constexpr std::uint64_t closing_reserve = 1024;     // Stop normal work before these final PNs are needed for closing.

        Credit initial_credit(const Parameters &p) { return {p.byte_credit, p.message_credit}; }

        void earlier(std::optional<Time> &deadline, Time candidate)
        {
            if (!deadline || candidate < *deadline)
                deadline = candidate;
        }
    } // namespace

    /** Returns the component-wise maximum of two cumulative credit limits. */
    Credit Peer::maximum(Credit a, Credit b) { return {std::max(a.bytes, b.bytes), std::max(a.messages, b.messages)}; }

    /**
     * Returns true if the peer's advertised credit covers the local credit usage, meaning the peer can accept all queued and in-flight reliable messages. This is used to determine if the peer can send more reliable data without exceeding the remote's capacity.
     */
    bool Peer::covers(Credit limit, Credit used) { return limit.bytes >= used.bytes && limit.messages >= used.messages; }

    /**
     * Returns true if the given ACK covers the local credit usage, meaning the peer has acknowledged all reliable messages sent so far. This is used to determine if the peer can send more reliable data without exceeding the remote's capacity.
     */
    bool Peer::eliciting(const Packet &packet)
    {
        return std::ranges::any_of(packet.frames, [](const Frame &frame)
                                   { return !std::holds_alternative<Ack>(frame); });
    }

    /** Creates a client-side peer in the Connecting phase with local receive capacity and handshake timers initialized. */
    Peer::Peer(Number local, Time now, Parameters parameters)
        : local_id_(local), phase_(Phase::Connecting), server_(false), local_(parameters),
          handshake_deadline_(now + handshake_timeout), handshake_send_at_(now),
          inbox_(local_.byte_credit, local_.message_credit), local_credit_(initial_credit(local_)), advertised_credit_(local_credit_), acknowledged_credit_(local_credit_)
    {
    }

    /** Creates a server-side peer from a validated CONNECT packet and records that request for acknowledgment. */
    Peer::Peer(Number local, const Packet &connect, Time now, Parameters parameters)
        : Peer(local, now, parameters)
    {
        server_ = true;
        phase_ = Phase::Accepting;
        remote_id_ = connect.source;
        remote_ = connect.parameters;
        receive_long(connect, now);
    }

    /** Returns whether the peer currently accepts new application messages, based on its current phase and state. */
    bool Peer::can_send() const
    {
        return (phase_ == Phase::Established || phase_ == Phase::Unconfirmed) &&
               !finished_ && !remote_closed_ && !flush_deadline_ && !close_deadline_ && !fin_send_;
    }

    /** Validates and queues an application message; returns false when bounded local queue capacity is full. */
    bool Peer::queue(Channel channel, std::span<const std::uint8_t> payload, Time now)
    {
        if (index(channel) >= channels || payload.empty() ||
            payload.size() > (reliable(channel) ? reliable_message_limit : message_limit(channel)) ||
            (reliable(channel) && payload.size() > remote_.byte_credit))
            throw std::length_error("invalid channel or application message size");
        if (!can_send())
            throw std::logic_error("peer cannot accept application sends");

        const bool is_reliable = reliable(channel);
        const bool reliable_pending_has_room =
            !is_reliable ||
            (reliable_pending_bytes_ < reliable_pending_byte_limit &&
             payload.size() <= reliable_pending_byte_limit - reliable_pending_bytes_);
        if (!reliable_pending_has_room)
            return false;

        auto &usage = is_reliable ? reliable_send_usage_ : unreliable_send_usage_;
        const auto byte_limit = is_reliable ? reliable_retained_byte_limit : unreliable_send_byte_limit;
        const bool class_queue_has_room =
            usage.has_room(payload.size(), byte_limit, send_message_limit);
        const bool shared_queue_has_room =
            total_send_usage().has_room(payload.size(),
                                        reliable_retained_byte_limit + unreliable_byte_reserve,
                                        send_message_limit + unreliable_message_reserve);
        if (!class_queue_has_room || !shared_queue_has_room)
            return false;

        outgoing_[index(channel)].push_back({Bytes(payload.begin(), payload.end()), now});
        usage.add(payload.size());
        if (is_reliable)
            reliable_pending_bytes_ += payload.size();
        return true;
    }

    /** Restarts the negotiated idle timeout from the latest valid peer activity. */
    void Peer::refresh_idle(Time now)
    {
        idle_deadline_ = now + std::chrono::milliseconds{std::min(local_.idle_ms, remote_.idle_ms)};
    }

    /** Applies remote parameters, initializes peer credit, refreshes idle time, and schedules PeerConnected. */
    void Peer::establish(const Parameters &parameters, Time now)
    {
        remote_ = parameters;
        peer_credit_ = initial_credit(remote_);
        refresh_idle(now);
        connected_event_ = true;
    }

    /** Makes an updated local receive-credit advertisement eligible for sending. */
    void Peer::schedule_credit(Time now)
    {
        if (!covers(acknowledged_credit_, local_credit_))
            earlier(credit_deadline_, now);
    }

    /** Runs loss detection and marks outstanding reliable messages or credit for retransmission. */
    void Peer::schedule_loss(Time now)
    {
        for (const auto &packet : recovery_.detect_loss(now))
        {
            for (const auto id : packet.messages)
            {
                const auto pending = reliable_.find(id);
                if (pending != reliable_.end() && !pending->second.retry)
                {
                    pending->second.retry = true;
                    update_send_work(id, pending->second);
                    reliable_pending_bytes_ += pending->second.bytes.size();
                }
            }
            for (const auto &id : packet.fragments)
            {
                const auto entry = reliable_.find(id.message);
                if (entry == reliable_.end())
                    continue;
                auto &send = entry->second;
                const auto slice = send.fragments.find(id.offset);
                if (slice != send.fragments.end() && send.retry_fragments.insert(id.offset).second)
                {
                    update_send_work(id.message, send);
                    reliable_pending_bytes_ += slice->second;
                }
            }
            if (packet.credit && !covers(acknowledged_credit_, *packet.credit))
                schedule_credit(now);
        }
    }

    void Peer::finish_sending(Time now)
    {
        if (!can_send())
            return;
        fin_send_.emplace();
        flush_deadline_ = now + flush_timeout;
    }

    void Peer::complete_fin(Time now)
    {
        if (fin_send_ && fin_send_->acknowledged && fin_ack_submitted_ && !close_deadline_)
            finish(Failure::None, now);
    }

    /** Starts a bounded reliable flush before closing the entire connection. */
    void Peer::disconnect(Time now)
    {
        if (!can_send() && (!fin_send_ || finished_ || remote_closed_ || close_deadline_))
            return;
        fin_send_.reset();
        flush_deadline_ = now + flush_timeout;
        // Unreliable messages that were never submitted do not delay graceful shutdown.
        for (unsigned ch = reliable_channels; ch < channels; ++ch)
            outgoing_[ch].clear();
        unreliable_send_usage_ = {};
    }

    void Peer::start_close(Time now)
    {
        flush_deadline_.reset();
        close_deadline_ = now + close_timeout;
        close_send_at_ = now;
    }

    void Peer::receive_close(Close close, Number pn, Time now)
    {
        if (drain_deadline_ && now >= *drain_deadline_)
            return;
        close_ack_ = Proof{pn, now};
        if (remote_closed_)
            return;
        remote_closed_ = true;
        /**
         * The first peer CLOSE and the first local CLOSE ACK each start a drain interval.
         */
        drain_deadline_ = std::max(drain_deadline_.value_or(now), now + drain_timeout);
        if (close_deadline_ && !local_close_acked_ && close.reason == 0)
            return;
        const auto reason = close.reason != 0 ? Failure::RemoteError : (flush_deadline_ || !reliable_.empty() || !outgoing_[0].empty() || !outgoing_[1].empty()) ? Failure::PeerClosedDuringFlush
                                                                                                                                                                 : Failure::None;
        finish(reason, now);
    }

    void Peer::finish(Failure failure, Time now)
    {
        if (finished_)
            return;
        finished_ = true;
        if (local_close_acked_)
            drain_deadline_ = std::max(drain_deadline_.value_or(now), now + drain_timeout);
        else if (!drain_deadline_)
            drain_deadline_ = phase_ == Phase::Connecting || phase_ == Phase::Accepting ? now : now + drain_timeout;
        bool incomplete = false;
        // Already-ready messages stay owned by this peer until the application receives them.
        for (auto &slot : ordered_)
        {
            if (!slot)
                continue;
            incomplete = true;
            inbox_.release(*slot);
            slot.reset();
        }
        incomplete = incomplete || !assemblies_.empty();
        for (const auto &[id, assembly] : assemblies_)
            inbox_.release(assembly.slot);
        assemblies_.clear();
        unordered_.reset();
        disconnected_event_ = Disconnection{failure, incomplete};
        for (auto &queue : outgoing_)
            queue.clear();
        reliable_.clear();
        for (auto &work : send_work_)
            work.clear();
        reliable_send_usage_ = {};
        reliable_pending_bytes_ = 0;
        unreliable_send_usage_ = {};
        recovery_ = Recovery{};
        received_ = ReceiveHistory{};
        handshake_sent_.clear();
        handshake_proof_.reset();
        inbox_.release_storage();
        if (!local_close_acked_)
            close_deadline_.reset();
    }

    /**
     * Fails the peer with the specified failure reason and updates its state accordingly.
     */
    void Peer::fail(Failure failure, Time now)
    {
        const bool path_error = failure == Failure::SocketError || failure == Failure::PathMtuTooSmall;
        if (finished_)
        {
            if (path_error)
                close_deadline_.reset();
            return;
        }
        const bool can_signal = phase_ == Phase::Established && !remote_closed_ && !close_deadline_ &&
                                !path_error && next_pn_ <= last_number;
        finish(failure, now);
        if (can_signal)
        {
            close_reason_ = failure;
            start_close(now);
        }
    }

    bool Peer::can_retire(Time now) const
    {
        return finished_ && drain_deadline_ && now >= *drain_deadline_ && inbox_.empty() && !disconnected_event_;
    }

    std::optional<Time> Peer::delivery_deadline() const
    {
        std::optional<Time> deadline;
        // First submissions follow sequence order. Retries keep the original timestamp.
        for (unsigned ch = 0; ch < reliable_channels; ++ch)
        {
            const auto channel = static_cast<Channel>(ch);
            const auto first = reliable_.lower_bound({channel, 0});
            if (first != reliable_.end() && first->first.channel == channel)
                earlier(deadline, first->second.committed_at + delivery_timeout);
        }
        return deadline;
    }

    /** Advances timeout, loss, retry, queue, and close state using the supplied time. */
    void Peer::tick(Time now)
    {
        while (!ack_only_sent_.empty() && ack_only_sent_.front() + ack_only_period <= now)
            ack_only_sent_.pop_front();
        if (finished_)
            return;
        if (phase_ != Phase::Established && now >= handshake_deadline_)
        {
            fail(Failure::HandshakeTimeout, now);
            return;
        }
        if (!remote_closed_ && now >= idle_deadline_)
        {
            fail(Failure::IdleTimeout, now);
            return;
        }
        if ((close_deadline_ && now >= *close_deadline_) ||
            (fin_send_ && fin_send_->deadline && now >= *fin_send_->deadline))
        {
            fail(Failure::CloseTimeout, now);
            return;
        }
        if (flush_deadline_ && now >= *flush_deadline_)
        {
            fail(Failure::FlushTimeout, now);
            return;
        }
        if (next_pn_ >= std::uint64_t{last_number} - closing_reserve)
        {
            if (!close_deadline_ && phase_ == Phase::Established && reliable_.empty() &&
                outgoing_[0].empty() && outgoing_[1].empty())
                start_close(now);
            else if (!close_deadline_ || next_pn_ > last_number)
                fail(Failure::NumberExhausted, now);
            if (finished_)
                return;
        }
        for (unsigned ch = 0; ch < channels; ++ch)
        {
            auto &queue = outgoing_[ch];
            if (!queue.empty() && static_cast<Channel>(ch) != Channel::UnreliableUnordered && sequence_[ch] == last_number)
            {
                fail(Failure::NumberExhausted, now);
                return;
            }
            while (!queue.empty() && queue.front().queued_at + send_queue_timeout <= now)
            {
                if (reliable(static_cast<Channel>(ch)))
                {
                    fail(Failure::QueueTimeout, now);
                    return;
                }
                unreliable_send_usage_.release(queue.front().bytes.size());
                queue.pop_front();
            }
        }
        const auto delivery = delivery_deadline();
        if (delivery && now >= *delivery)
        {
            fail(Failure::DeliveryTimeout, now);
            return;
        }
        const bool reliable_flushed = reliable_.empty() && outgoing_[0].empty() && outgoing_[1].empty();
        if (flush_deadline_ && reliable_flushed)
        {
            if (!fin_send_)
                start_close(now);
            else if (unreliable_send_usage_.messages == 0)
            {
                // Queued unreliable messages get a send opportunity but require no ACK.
                flush_deadline_.reset();
                fin_send_->deadline = now + close_timeout;
                fin_send_->send_at = now;
            }
        }
        schedule_loss(now);
        const auto probe = recovery_.probe_deadline();
        if (probe && now >= *probe && !recovery_.has_room())
            fail(Failure::ResourceLimit, now);
    }

    /** Returns the earliest timer or send-readiness deadline that should wake the endpoint loop. */
    std::optional<Time> Peer::wakeup(Time now, bool send_blocked) const
    {
        std::optional<Time> deadline;
        if (drain_deadline_ && *drain_deadline_ > now)
            earlier(deadline, *drain_deadline_);
        if (!finished_)
        {
            if (phase_ != Phase::Established)
                earlier(deadline, handshake_deadline_);
            if (idle_deadline_ != Time::max() && !remote_closed_)
                earlier(deadline, idle_deadline_);
            if (flush_deadline_)
                earlier(deadline, *flush_deadline_);
            if (close_deadline_)
                earlier(deadline, *close_deadline_);
            if (fin_send_ && fin_send_->deadline)
                earlier(deadline, *fin_send_->deadline);
            if (const auto loss = recovery_.loss_deadline())
                earlier(deadline, *loss);
            if (const auto delivery = delivery_deadline())
                earlier(deadline, *delivery);
            for (const auto &queue : outgoing_)
                if (!queue.empty())
                    earlier(deadline, queue.front().queued_at + send_queue_timeout);
        }
        if (send_blocked || (drain_deadline_ && now >= *drain_deadline_))
            return deadline;
        if (phase_ == Phase::Connecting || phase_ == Phase::Accepting)
        {
            if (!finished_)
                earlier(deadline, handshake_send_at_);
            return deadline;
        }
        if (accept_due_ && !finished_ && !remote_closed_ && !close_deadline_)
            earlier(deadline, std::max(now, last_accept_ + accept_response_interval));

        const auto pacing = std::max(now, recovery_.next_send());
        auto consider = [&](Time time)
        {
            if ((!deadline || time < *deadline) && plan_short(time))
                deadline = time;
        };
        consider(pacing);
        if (credit_deadline_)
            consider(std::max(pacing, *credit_deadline_));
        if (close_deadline_)
            consider(std::max(pacing, close_send_at_));
        if (fin_send_ && fin_send_->deadline)
            consider(std::max(pacing, fin_send_->send_at));
        if (const auto ack = received_.deadline())
            consider(std::max(now, *ack));
        if (!finished_ && !remote_closed_ && !close_deadline_)
            if (const auto probe = recovery_.probe_deadline())
                consider(std::max(now, *probe));
        if (ack_only_sent_.size() >= ack_budget)
            earlier(deadline, ack_only_sent_.front() + ack_only_period);
        return deadline;
    }
} // namespace transport
