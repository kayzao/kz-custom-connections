#include "peer.hpp"

#include <algorithm>
#include <utility>

namespace transport
{
    /**
     * Returns true if the peer can commit a message of the given size on the specified channel, considering the current credit usage and reliable message window. This is used to determine if the peer can send more reliable data without exceeding the remote's capacity.
     */
    bool Peer::can_commit(Channel channel, std::size_t bytes, Credit staged) const
    {
        const auto ch = index(channel);
        if (numbered(channel) && sequence_[ch] == last_number)
            return false;
        if (!reliable(channel))
            return true;
        if (peer_credit_.bytes - sent_total_.bytes < staged.bytes + bytes ||
            peer_credit_.messages - sent_total_.messages <= staged.messages)
            return false;
        const auto oldest = reliable_.lower_bound({channel, 0});
        return oldest == reliable_.end() || oldest->first.channel != channel ||
               sequence_[ch] < std::uint64_t{oldest->first.sequence} + reliable_sequence_window;
    }

    /**
     * Returns the next DATA frame to send on the specified channel, considering the current credit usage and budget. This is used to prepare outbound packets with reliable or unreliable data frames.
     */
    std::optional<Data> Peer::next_data(Channel channel, Credit staged, std::size_t budget) const
    {
        const auto overhead = data_header_size(channel);
        if (budget <= overhead)
            return std::nullopt;
        if (reliable(channel))
        {
            for (auto item = reliable_.lower_bound({channel, 0}); item != reliable_.end() && item->first.channel == channel; ++item)
            {
                if (item->second.retry && item->second.bytes.size() <= budget - overhead)
                    return Data{channel, item->first.sequence, item->second.bytes};
            }
        }
        const auto &queue = outgoing_[index(channel)];
        if (queue.empty() || queue.front().bytes.size() > budget - overhead ||
            !can_commit(channel, queue.front().bytes.size(), staged))
            return std::nullopt;
        return Data{channel, static_cast<Number>(sequence_[index(channel)]), queue.front().bytes};
    }

    /**
     * Commits a DATA frame for the specified channel, updating the peer's state and credit usage. Called after a successful socket send to mark the message as sent and manage reliable message tracking.
     */
    void Peer::commit_data(const Data &data, Time now)
    {
        const MessageId id{data.channel, data.sequence};
        if (reliable(data.channel))
        {
            const auto existing = reliable_.find(id);
            if (existing != reliable_.end())
            {
                existing->second.retry = false;
                return;
            }
        }
        auto &queue = outgoing_[index(data.channel)];
        // Packet construction stages IDs and credit. Only a successful socket send commits them.
        if (numbered(data.channel))
            ++sequence_[index(data.channel)];
        if (reliable(data.channel))
        {
            sent_total_.bytes += data.payload.size();
            ++sent_total_.messages;
            reliable_.emplace(id, ReliableSend{std::move(queue.front().bytes), now});
        }
        else
        {
            queued_bytes_ -= data.payload.size();
            --queued_messages_;
        }
        queue.pop_front();
    }

    /**
     * Adds ACK frame for handshake proof to the outbound packet if the peer is a client and has a handshake proof to send. It sets the carries_proof flag to true if a proof is included.
     */
    void Peer::append_proof(Outbound &out, Time now) const
    {
        if (!server_ && handshake_proof_ && (phase_ == Phase::Unconfirmed || proof_due_))
        {
            out.packet.frames.emplace_back(received_.single_ack(handshake_proof_->pn, handshake_proof_->arrival, now));
            out.carries_proof = true;
        }
    }

    /**
     * Appends ACK frames to the outbound packet based on the peer's received history and available budget. It constructs ACK frames for any pending acknowledgments and adds them to the packet until the budget is exhausted.
     */
    void Peer::append_acks(Packet &packet, Time now, std::size_t budget) const
    {
        std::vector<Ack> staged;
        for (const auto &frame : packet.frames)
            if (const auto *ack = std::get_if<Ack>(&frame))
                staged.push_back(*ack);
        while (budget >= proof_size)
        {
            const auto max_ranges = std::min(max_ack_ranges, (budget - ack_base_size) / ack_range_size);
            auto ack = received_.make_ack(now, max_ranges, staged);
            if (!ack)
                break;
            budget -= frame_size(*ack);
            staged.push_back(*ack);
            packet.frames.emplace_back(std::move(*ack));
        }
    }

    /**
     * Builds handshake packets for client or server.
     */
    std::optional<Outbound> Peer::prepare_long(Time now) const
    {
        // The client sends a CONNECT packet to initiate the handshake if send timer is due.
        if (phase_ == Phase::Connecting && now >= handshake_send_at_)
            return Outbound{Packet{Kind::Connect, no_connection_id, static_cast<Number>(next_pn_), local_id_, local_}};
        // Only proceed if the peer is a server and has a handshake proof to send.
        if (!server_ || !handshake_proof_)
            return std::nullopt;

        // Only resend CONNECT_ACCEPT if retry timer is due or if the client has requested a response.
        const bool retry_due = phase_ == Phase::Accepting && now >= handshake_send_at_;
        const bool requested = accept_due_ && (last_accept_ == Time::min() || now >= last_accept_ + accept_response_interval);
        if (!retry_due && !requested)
            return std::nullopt;
        /**
         * Construct CONNECT_ACCEPT for client's CONNECT packet, using saved PN and arrival time from handshake_proof_.
         */
        auto ack = received_.single_ack(handshake_proof_->pn, handshake_proof_->arrival, now);
        return Outbound{Packet{Kind::Accept, remote_id_, static_cast<Number>(next_pn_), local_id_, local_, {std::move(ack)}}};
    }

    /**
     * Builds a probe packet for the peer, used to test connectivity and trigger acknowledgments.
     */
    std::optional<Outbound> Peer::prepare_probe(Time now) const
    {
        const auto deadline = recovery_.probe_deadline();
        if (!deadline || now < *deadline || !recovery_.has_room())
            return std::nullopt;
        Outbound out{Packet{Kind::Short, remote_id_, static_cast<Number>(next_pn_)}, true};
        append_proof(out, now);
        /**
         * PING is the wire signal for prompt ACK and retained-range reporting, including DATA probes.
         */
        out.packet.frames.emplace_back(Ping{});
        /**
         * Tries to add a DATA frame from the oldest reliable message
         */
        const auto oldest = std::ranges::min_element(reliable_, {}, [](const auto &item)
                                                     { return item.second.committed_at; });
        if (oldest != reliable_.end() && packet_size(out.packet) + numbered_data_header_size +
            oldest->second.bytes.size() <= datagram_limit)
            out.packet.frames.emplace_back(Data{oldest->first.channel, oldest->first.sequence, oldest->second.bytes});
        else if (!close_deadline_ && !covers(acknowledged_credit_, local_credit_))
            out.packet.frames.emplace_back(local_credit_);
        append_acks(out.packet, now, datagram_limit - packet_size(out.packet));
        return out;
    }

    /**
     * Builds the next SHORT packet for this peer, prioritizing close/FIN work,
     * PTO probes, credit updates, queued or retried DATA, and pending ACKs.
     * Returns no packet when nothing is currently eligible to send.
     */
    std::optional<Outbound> Peer::prepare_short(Time now) const
    {
        Outbound out{Packet{Kind::Short, remote_id_, static_cast<Number>(next_pn_)}};
        if (close_ack_)
        {
            if (ack_only_sent_.size() >= ack_budget)
                return std::nullopt;
            out.packet.frames.emplace_back(received_.single_ack(close_ack_->pn, close_ack_->arrival, now));
            return out;
        }
        if (drain_deadline_ && now >= *drain_deadline_)
            return std::nullopt;
        if (finished_ || remote_closed_)
        {
            // A simultaneous close still permits retries of our own outstanding CLOSE.
            if (!close_deadline_ || local_close_acked_ || now < close_send_at_ || now >= *close_deadline_)
                return std::nullopt;
        }
        const bool paced = now >= recovery_.next_send() && recovery_.has_room();
        const auto limit = paced ? std::min(datagram_limit, recovery_.available()) : 0;
        const auto used_with_proof = short_header_size + ((!server_ && handshake_proof_ &&
                                                           (phase_ == Phase::Unconfirmed || proof_due_))
                                                              ? proof_size
                                                              : 0);
        if (close_deadline_ && now >= close_send_at_ && limit >= used_with_proof + close_frame_size)
        {
            append_proof(out, now);
            out.packet.frames.emplace_back(Close{static_cast<std::uint16_t>(close_reason_)});
            return out;
        }
        if (!finished_ && !remote_closed_)
            if (auto probe = prepare_probe(now))
                return probe;
        if (!close_deadline_ && !finished_ && !remote_closed_ && limit > used_with_proof)
        {
            append_proof(out, now);
            auto budget = limit - packet_size(out.packet);
            if (credit_deadline_ && (now >= *credit_deadline_ || queued_messages_ != 0) && budget >= credit_frame_size)
            {
                out.packet.frames.emplace_back(local_credit_);
                budget -= credit_frame_size;
            }
            Credit staged{};
            for (unsigned offset = 0; offset < channels; ++offset)
            {
                const auto channel = static_cast<Channel>((next_channel_ + offset) % channels);
                auto data = next_data(channel, staged, budget);
                if (!data)
                    continue;
                budget -= frame_size(*data);
                if (reliable(channel) && !reliable_.contains({channel, data->sequence}))
                {
                    staged.bytes += data->payload.size();
                    ++staged.messages;
                }
                out.packet.frames.emplace_back(std::move(*data));
            }
            if (!eliciting(out.packet) && establishment_ping_ && budget >= ping_frame_size)
            {
                out.packet.frames.emplace_back(Ping{});
                budget -= ping_frame_size;
            }
            if (eliciting(out.packet))
            {
                append_acks(out.packet, now, budget);
                return out;
            }
        }

        /**
         * ACKs and an initial/repeated handshake proof must progress even at a full congestion window.
         */
        out.packet.frames.clear();
        out.carries_proof = false;
        const bool ack_due = received_.deadline() && now >= *received_.deadline();
        if ((!ack_due && !proof_due_) || ack_only_sent_.size() >= ack_budget)
            return std::nullopt;
        append_proof(out, now);
        append_acks(out.packet, now, datagram_limit - packet_size(out.packet));
        if (out.packet.frames.empty())
            return std::nullopt;
        return out;
    }

    /**
     * Prepares an outbound packet for the peer, selecting between long and short packet types based on the current phase, handshake status, and congestion control. It returns an optional Outbound object containing the packet to be sent, or std::nullopt if no packet can be prepared at this time.
     */
    std::optional<Outbound> Peer::prepare(Time now) const
    {
        if (next_pn_ > last_number || (drain_deadline_ && now >= *drain_deadline_))
            return std::nullopt;
        if (!finished_ && !remote_closed_)
            if (auto packet = prepare_long(now))
                return packet;
        if (phase_ == Phase::Connecting || phase_ == Phase::Accepting)
            return std::nullopt;
        return prepare_short(now);
    }

    /**
     * Records the submission of an outbound packet, updating the peer's state and tracking any sent data, acknowledgments, or credit. It handles retransmissions, updates sequence numbers, and manages congestion control based on the packet's contents and the current state of the peer.
     */
    void Peer::submitted(const Outbound &out, Time now)
    {
        const auto &packet = out.packet;
        ++next_pn_;
        if (packet.kind != Kind::Short)
        {
            // If the packet is a handshake packet, record it for future ACK validation and retransmission handling.
            if (phase_ == Phase::Connecting || phase_ == Phase::Unconfirmed || phase_ == Phase::Accepting)
                handshake_sent_.insert(packet.number);
            handshake_send_at_ = now + handshake_backoff_;
            handshake_backoff_ = std::min(handshake_backoff_ * retry_backoff_factor, Duration{maximum_retry_interval});
            if (packet.kind == Kind::Accept)
            {
                last_accept_ = now;
                accept_due_ = false;
            }
            return;
        }
        if (out.carries_proof)
            proof_due_ = false;
        if (close_ack_ && !eliciting(packet))
            close_ack_.reset();

        Transmission transmission{packet.number, now, packet_size(packet), {}, std::nullopt};
        bool sent_data = false;
        for (const auto &frame : packet.frames)
        {
            if (const auto *data = std::get_if<Data>(&frame))
            {
                sent_data = true;
                commit_data(*data, now);
                if (reliable(data->channel))
                    transmission.messages.push_back({data->channel, data->sequence});
            }
            else if (const auto *ack = std::get_if<Ack>(&frame))
                received_.sent(*ack);
            else if (const auto *credit = std::get_if<Credit>(&frame))
            {
                transmission.credit = *credit;
                advertised_credit_ = maximum(advertised_credit_, *credit);
                if (covers(*credit, local_credit_))
                    credit_deadline_.reset();
            }
            else if (std::holds_alternative<Close>(frame))
            {
                close_sent_.insert(packet.number);
                close_send_at_ = now + close_backoff_;
                close_backoff_ = std::min(close_backoff_ * retry_backoff_factor, Duration{maximum_retry_interval});
            }
        }
        if (sent_data)
            next_channel_ = (next_channel_ + 1) % channels;
        if (eliciting(packet))
        {
            establishment_ping_ = false;
            recovery_.on_sent(std::move(transmission), out.probe);
        }
        else
            ack_only_sent_.push_back(now);
    }

} // namespace transport
