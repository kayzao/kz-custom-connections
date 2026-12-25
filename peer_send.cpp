#include "peer.hpp"

#include <algorithm>
#include <utility>

namespace transport
{
    /**
     * Returns true if the peer can commit a message of the given size on the specified channel, considering the current credit usage and reliable message window. This is used to determine if the peer can send more reliable data without exceeding the remote's capacity.
     */
    bool Peer::can_commit(Channel channel, std::size_t bytes, Credit staged, std::uint64_t sequence) const
    {
        if (numbered(channel) && sequence >= last_number)
            return false;
        if (!reliable(channel))
            return true;
        if (peer_credit_.bytes - sent_total_.bytes < staged.bytes + bytes ||
            peer_credit_.messages - sent_total_.messages <= staged.messages)
            return false;
        const auto oldest = reliable_.lower_bound({channel, 0});
        return oldest == reliable_.end() || oldest->first.channel != channel ||
               sequence < std::uint64_t{oldest->first.sequence} + reliable_sequence_window;
    }

    /**
     * Selects one eligible DATA or FRAGMENT frame for a channel without
     * changing peer state. It prefers required reliable retries, otherwise
     * packetizes the channel's queued message if sequence, credit, and byte
     * budget allow it. Large reliable messages are split into FRAGMENT frames.
     *
     * @param channel Channel whose work is considered.
     * @param staged Frames already selected for this candidate packet; used to
     *               avoid selecting the same bytes twice and to stage credit.
     * @param budget Remaining bytes available for the frame.
     * @param probe_retry If true, also permits retransmitting in-flight reliable
     *                    data for a PTO probe and does not start fresh queued work.
     * @return The next eligible frame, or no value when nothing fits or is sendable.
     */
    std::optional<Frame> Peer::next_data(Channel channel, const StagedData &staged, std::size_t budget,
                                         bool probe_retry) const
    {
        const auto overhead = data_header_size(channel);
        if (budget <= overhead)
            return std::nullopt;

        // Keep initial slices small enough to resend intact with a proof and a PTO PING.
        constexpr auto max_slice = datagram_limit - short_header_size - proof_size
                                   - ping_frame_size - fragment_header_size;
        const auto fresh_fragment = [&](MessageId id, const Bytes &bytes, Number offset)
        {
            const auto room = budget > fragment_header_size ? budget - fragment_header_size : 0;
            return make_fragment(id, bytes, offset, std::min({max_slice, room, bytes.size() - offset}), budget);
        };

        if (reliable(channel))
        {
            for (auto item = reliable_.lower_bound({channel, 0});
                 item != reliable_.end() && item->first.channel == channel; ++item)
            {
                const auto &[id, send] = *item;
                if (send.next_offset == 0)
                {
                    if ((send.retry || probe_retry) && !staged.selected.contains({id, 0}) &&
                        send.bytes.size() <= budget - overhead)
                        return Data{channel, id.sequence, send.bytes};
                    continue;
                }
                if (probe_retry)
                {
                    for (const auto &[offset, size] : send.fragments)
                        if (!staged.selected.contains({id, offset}))
                            if (auto frame = make_fragment(id, send.bytes, offset, size, budget))
                                return std::move(*frame);
                    continue;
                }
                for (const auto offset : send.retry_fragments)
                    if (!staged.selected.contains({id, offset}))
                        if (auto frame = make_fragment(id, send.bytes, offset, send.fragments.at(offset), budget))
                            return std::move(*frame);

                if (send.next_offset == send.bytes.size())
                    continue;
                const auto selected = staged.selected.find({id, send.next_offset});
                if (selected == staged.selected.end())
                {
                    if (auto frame = fresh_fragment(id, send.bytes, send.next_offset))
                        return std::move(*frame);
                    return std::nullopt;
                }
                // A staged tail can leave room to start another message on this channel.
                if (send.next_offset + selected->second != send.bytes.size())
                    return std::nullopt;
            }
        }
        if (probe_retry)
            return std::nullopt;

        const auto ch = index(channel);
        const auto &queue = outgoing_[ch];
        if (staged.partial[ch] || staged.queued[ch] >= queue.size())
            return std::nullopt;
        const auto &bytes = queue[staged.queued[ch]].bytes;
        const auto sequence = sequence_[ch] + (numbered(channel) ? staged.queued[ch] : 0);
        if (!can_commit(channel, bytes.size(), staged.credit, sequence))
            return std::nullopt;
        const MessageId id{channel, static_cast<Number>(sequence)};
        if (bytes.size() <= message_limit(channel) && bytes.size() <= budget - overhead)
            return Data{channel, id.sequence, bytes};
        if (reliable(channel))
            if (auto frame = fresh_fragment(id, bytes, 0))
                return std::move(*frame);
        return std::nullopt;
    }

    std::optional<Fragment> Peer::make_fragment(MessageId id, const Bytes &bytes, Number offset,
                                                 std::size_t size, std::size_t budget)
    {
        if (size == 0 || size + fragment_header_size > budget ||
            (size < minimum_fragment_payload && size != bytes.size() - offset))
            return std::nullopt;
        const auto start = bytes.begin() + offset;
        return Fragment{id.channel, id.sequence, static_cast<Number>(bytes.size()),
                        offset, Bytes(start, start + size)};
    }

    /**
     * Adds eligible data frames to a candidate packet in round-robin channel
     * order. It reduces `budget` for each frame and stages selected messages,
     * fragments, and new reliable credit in a local StagedData object; actual
     * peer queues and sequence/credit counters are committed only after send.
     * When `probe_retry` is true, adds a further pass that may retransmit
     * outstanding reliable data so a PTO probe can carry useful recovery work.
     *
     * @param packet Candidate packet that receives the selected frames.
     * @param budget Remaining encoded packet space; updated as frames are added.
     * @param probe_retry Whether the extra PTO retransmission pass is enabled.
     */
    void Peer::append_data(Packet &packet, std::size_t &budget, bool probe_retry) const
    {
        StagedData staged;
        auto pass = [&](bool repeat_in_flight)
        {
            bool added = false;
            for (unsigned offset = 0; offset < channels; ++offset)
            {
                const auto channel = static_cast<Channel>((next_channel_ + offset) % channels);
                auto frame = next_data(channel, staged, budget, repeat_in_flight);
                if (!frame)
                    continue;
                budget -= frame_size(*frame);
                if (reliable(channel))
                {
                    const auto *fragment = std::get_if<Fragment>(&*frame);
                    const auto size = fragment ? fragment->payload.size() : std::get<Data>(*frame).payload.size();
                    const MessageId id{channel, fragment ? fragment->sequence : std::get<Data>(*frame).sequence};
                    staged.selected.emplace(std::pair{id, fragment ? fragment->offset : Number{0}}, size);
                    if (!reliable_.contains(id))
                    {
                        ++staged.queued[index(channel)];
                        staged.partial[index(channel)] = fragment && size < fragment->total;
                        staged.credit.bytes += fragment ? fragment->total : size;
                        ++staged.credit.messages;
                    }
                }
                else
                    ++staged.queued[index(channel)];
                packet.frames.emplace_back(std::move(*frame));
                added = true;
            }
            return added;
        };

        while (pass(false))
        {
        }
        if (probe_retry)
            while (pass(true))
            {
            }
    }

    Peer::ReliableSend &Peer::begin_reliable(MessageId id, Time now)
    {
        auto &queue = outgoing_[index(id.channel)];
        sent_total_.bytes += queue.front().bytes.size();
        ++sent_total_.messages;
        ++sequence_[index(id.channel)];
        auto &send = reliable_.try_emplace(id, ReliableSend{std::move(queue.front().bytes), now}).first->second;
        queue.pop_front();
        return send;
    }

    void Peer::commit_fragment(const Fragment &fragment, Time now)
    {
        const MessageId id{fragment.channel, fragment.sequence};
        const auto entry = reliable_.find(id);
        auto &send = entry == reliable_.end() ? begin_reliable(id, now) : entry->second;
        if (send.next_offset == fragment.offset)
        {
            send.fragments.emplace(fragment.offset, fragment.payload.size());
            send.next_offset += static_cast<Number>(fragment.payload.size());
            reliable_pending_bytes_ -= fragment.payload.size();
        }
        else if (send.retry_fragments.erase(fragment.offset))
        {
            reliable_pending_bytes_ -= fragment.payload.size();
        }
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
            if (existing == reliable_.end())
            {
                begin_reliable(id, now);
                reliable_pending_bytes_ -= data.payload.size();
            }
            else if (existing->second.retry)
            {
                existing->second.retry = false;
                reliable_pending_bytes_ -= data.payload.size();
            }
            return;
        }
        if (numbered(data.channel))
            ++sequence_[index(data.channel)];
        unreliable_send_usage_.release(data.payload.size());
        outgoing_[index(data.channel)].pop_front();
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
     * Builds handshake packets for client or server, returning nullopt if handshake isn't valid right now.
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

        // Only build probe if the probe timer is due and the peer has room in its congestion window. If not, return no packet.
        if (!deadline || now < *deadline || !recovery_.has_room())
            return std::nullopt;
        Outbound out{Packet{Kind::Short, remote_id_, static_cast<Number>(next_pn_)}, true};
        append_proof(out, now);
        /**
         * PING is the wire signal for prompt ACK and retained-range reporting, including DATA probes.
         */
        out.packet.frames.emplace_back(Ping{});
        auto budget = datagram_limit - packet_size(out.packet);

        // If remaining budget, no pending CLOSE, and peer hasn't acked our credit, include a CREDIT frame to update the peer's view of our available capacity.
        // Add credit frame, and decrease budget accordingly. Then append DATA frames and ACKs as possible within the remaining budget.
        if (budget >= credit_frame_size && !close_deadline_ && !covers(acknowledged_credit_, local_credit_))
        {
            out.packet.frames.emplace_back(local_credit_);
            budget -= credit_frame_size;
        }
        if (!close_deadline_)
            append_data(out.packet, budget, true);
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
        if (close_ack_ || fin_ack_)
        {
            const auto &proof = close_ack_ ? *close_ack_ : *fin_ack_;
            if (ack_only_sent_.size() >= ack_budget)
                return std::nullopt;
            out.packet.frames.emplace_back(received_.single_ack(proof.pn, proof.arrival, now));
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
        if (!finished_ && !remote_closed_ && fin_send_ && fin_send_->deadline &&
            now >= fin_send_->send_at && limit >= used_with_proof + fin_frame_size)
        {
            append_proof(out, now);
            out.packet.frames.emplace_back(Fin{{static_cast<Number>(sequence_[0]),
                                               static_cast<Number>(sequence_[1])}});
            append_acks(out.packet, now, limit - packet_size(out.packet));
            return out;
        }

        // If the peer is not finished or closed, attempt to send DATA frames for each channel, respecting pacing, congestion window, and credit limits. If no eligible DATA frames are found, consider sending a PING or ACK-only packet if necessary.
        if (!finished_ && !remote_closed_)
            if (auto probe = prepare_probe(now))
                return probe;
        if (!close_deadline_ && !finished_ && !remote_closed_ && limit > used_with_proof)
        {
            append_proof(out, now);
            auto budget = limit - packet_size(out.packet);
            if (credit_deadline_ && (now >= *credit_deadline_ || total_send_usage().messages != 0) && budget >= credit_frame_size)
            {
                out.packet.frames.emplace_back(local_credit_);
                budget -= credit_frame_size;
            }
            append_data(out.packet, budget, false);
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

    PeerSendStatistics Peer::send_statistics(Time now, bool socket_blocked) const
    {
        auto stats = send_statistics_.value_or(PeerSendStatistics{});
        const auto usage = total_send_usage();
        stats.retained_payload_bytes = usage.bytes;
        stats.retained_messages = usage.messages;
        if (!can_send())
            return stats;

        const auto proof = (!server_ && handshake_proof_ && (phase_ == Phase::Unconfirmed || proof_due_))
            ? proof_size : 0;
        const auto header = short_header_size + proof;
        const auto window = std::min(datagram_limit, recovery_.available());
        bool eligible = false;
        bool fits_window = false;
        bool credit_blocked = false;
        for (unsigned ch = 0; ch < channels; ++ch)
        {
            const auto channel = static_cast<Channel>(ch);
            if (const auto frame = next_data(channel, {}, datagram_limit - header))
            {
                eligible = true;
                // A smaller frame on the same channel can still fit an almost full window.
                if (!fits_window && window > header)
                    fits_window = header + frame_size(*frame) <= window ||
                                  next_data(channel, {}, window - header).has_value();
            }
            const auto &queue = outgoing_[ch];
            if (!reliable(channel) || queue.empty())
                continue;
            credit_blocked |= peer_credit_.bytes - sent_total_.bytes < queue.front().bytes.size()
                              || peer_credit_.messages == sent_total_.messages;
        }

        // Attribute each observation to one condition. Ignore control frames and packet packing.
        if (eligible && socket_blocked)
            stats.blocker = SendBlocker::Socket;
        else if (eligible && (!fits_window || !recovery_.has_room()))
            stats.blocker = SendBlocker::CongestionWindow;
        else if (eligible && now < recovery_.next_send())
            stats.blocker = SendBlocker::Pacing;
        else if (!eligible && credit_blocked)
            stats.blocker = SendBlocker::FlowCredit;
        return stats;
    }

    /**
     * Records the submission of an outbound packet, updating the peer's state and tracking any sent data, acknowledgments, or credit. It handles retransmissions, updates sequence numbers, and manages congestion control based on the packet's contents and the current state of the peer.
     */
    void Peer::submitted(const Outbound &out, Time now)
    {
        const auto &packet = out.packet;
        if (send_statistics_)
        {
            ++send_statistics_->udp_datagrams_sent;
            send_statistics_->udp_payload_bytes_sent += packet_size(packet);
        }
        ++next_pn_;
        if (packet.kind != Kind::Short)
        {
            // If the packet is a handshake packet, record it for future ACK validation and retransmission handling.
            if (phase_ == Phase::Connecting || phase_ == Phase::Unconfirmed || phase_ == Phase::Accepting)
                handshake_sent_.emplace(packet.number, now);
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
        if (!eliciting(packet))
        {
            if (close_ack_)
                close_ack_.reset();
            else if (fin_ack_)
            {
                fin_ack_.reset();
                fin_ack_submitted_ = true;
            }
        }

        Transmission transmission{packet.number, now, packet_size(packet), {}, std::nullopt};
        bool sent_data = false;
        for (const auto &frame : packet.frames)
        {
            if (const auto *data = std::get_if<Data>(&frame))
            {
                sent_data = true;
                if (send_statistics_ && reliable(data->channel) && reliable_.contains({data->channel, data->sequence}))
                    ++send_statistics_->reliable_frames_retransmitted;
                commit_data(*data, now);
                if (reliable(data->channel))
                    transmission.messages.push_back({data->channel, data->sequence});
            }
            else if (const auto *fragment = std::get_if<Fragment>(&frame))
            {
                sent_data = true;
                if (send_statistics_)
                {
                    const auto entry = reliable_.find({fragment->channel, fragment->sequence});
                    if (entry != reliable_.end() && fragment->offset < entry->second.next_offset)
                        ++send_statistics_->reliable_frames_retransmitted;
                }
                commit_fragment(*fragment, now);
                transmission.fragments.push_back({{fragment->channel, fragment->sequence}, fragment->offset});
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
            else if (std::holds_alternative<Fin>(frame))
            {
                fin_send_->sent.insert(packet.number);
                fin_send_->send_at = now + fin_send_->backoff;
                fin_send_->backoff = std::min(fin_send_->backoff * retry_backoff_factor, Duration{maximum_retry_interval});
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
        {
            recovery_.on_ack_only_sent(packet.number);
            ack_only_sent_.push_back(now);
        }
        complete_fin(now);
    }

} // namespace transport
