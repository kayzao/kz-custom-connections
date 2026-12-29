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

    std::size_t Peer::DataSelection::encoded_size() const
    {
        const auto header = total ? fragment_header_size : data_header_size(id.channel);
        return header + payload.size();
    }

    Frame Peer::DataSelection::materialize() const
    {
        Bytes bytes(payload.begin(), payload.end());
        if (total)
            return Fragment{id.channel, id.sequence, total, offset, std::move(bytes)};
        return Data{id.channel, id.sequence, std::move(bytes)};
    }

    void Peer::update_send_work(MessageId id, const ReliableSend &send)
    {
        auto &work = send_work_[index(id.channel)];
        const bool partial = send.next_offset > 0 && send.next_offset < send.bytes.size();
        if (partial || send.retry || !send.retry_fragments.empty())
            work.insert(id.sequence);
        else
            work.erase(id.sequence);
    }

    // Only an actual PTO packet may repeat data that is still in flight.
    std::optional<Peer::DataSelection> Peer::probe_data(Channel channel, const StagedData &staged,
                                                        std::size_t budget) const
    {
        if (!reliable(channel) || budget <= data_header_size(channel))
            return std::nullopt;
        for (auto item = reliable_.lower_bound({channel, 0});
             item != reliable_.end() && item->first.channel == channel; ++item)
        {
            const auto &[id, send] = *item;
            if (send.next_offset == 0)
            {
                if (!staged.selected.contains({id, 0}) && send.bytes.size() + data_header_size(channel) <= budget)
                    return DataSelection{id, send.bytes};
                continue;
            }
            for (const auto &[offset, size] : send.fragments)
            {
                if (staged.selected.contains({id, offset}))
                    continue;
                if (auto slice = select_fragment(id, send.bytes, offset, size, budget))
                    return slice;
            }
        }
        return std::nullopt;
    }

    std::optional<Peer::DataSelection> Peer::next_data(Channel channel, const StagedData &staged,
                                                       std::size_t budget, bool retries_only) const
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
            return select_fragment(id, bytes, offset, std::min({max_slice, room, bytes.size() - offset}), budget);
        };

        if (reliable(channel))
        {
            for (const auto sequence : send_work_[index(channel)])
            {
                const MessageId id{channel, sequence};
                const auto &send = reliable_.at(id);
                if (send.retry)
                {
                    if (!staged.selected.contains({id, 0}) && send.bytes.size() <= budget - overhead)
                        return DataSelection{id, send.bytes};
                    continue;
                }
                for (const auto offset : send.retry_fragments)
                {
                    if (staged.selected.contains({id, offset}))
                        continue;
                    const auto size = send.fragments.at(offset);
                    if (auto slice = select_fragment(id, send.bytes, offset, size, budget))
                        return slice;
                }

                if (retries_only || send.next_offset == send.bytes.size())
                    continue;
                const auto selected = staged.selected.find({id, send.next_offset});
                if (selected == staged.selected.end())
                    return fresh_fragment(id, send.bytes, send.next_offset);
                // A staged tail can leave room to start another message on this channel.
                if (send.next_offset + selected->second != send.bytes.size())
                    return std::nullopt;
            }
        }

        if (retries_only)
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
            return DataSelection{id, bytes};
        if (reliable(channel))
            return fresh_fragment(id, bytes, 0);
        return std::nullopt;
    }

    std::optional<Peer::DataSelection> Peer::select_fragment(MessageId id, const Bytes &bytes,
                                                            Number offset, std::size_t size, std::size_t budget)
    {
        if (size == 0 || size + fragment_header_size > budget ||
            (size < minimum_fragment_payload && size != bytes.size() - offset))
            return std::nullopt;
        const std::span<const std::uint8_t> payload = bytes;
        return DataSelection{id, payload.subspan(offset, size), offset, static_cast<Number>(bytes.size())};
    }

    std::size_t Peer::bulk_budget(std::size_t used) const
    {
        const auto limit = std::min(datagram_limit, recovery_.bulk_available());
        return limit > used ? limit - used : 0;
    }

    bool Peer::has_data(std::size_t budget, std::size_t bulk) const
    {
        const StagedData empty;
        for (unsigned ch = 0; ch < channels; ++ch)
            if (next_data(static_cast<Channel>(ch), empty, ch < reliable_channels ? bulk : budget))
                return true;
        return false;
    }

    // Selection is speculative. Only submitted() advances either class cursor.
    void Peer::append_data(Packet &packet, std::size_t &budget, bool probe_retry) const
    {
        StagedData staged;
        // Charge the header, proof and mandatory controls to the bulk allowance.
        // An update consumes packet room but may use the reserved bytes.
        auto bulk = bulk_budget(packet_size(packet));
        enum class Pass { Update, Retry, Reliable, Probe };
        auto pass = [&](Pass kind, bool one = false)
        {
            const bool update = kind == Pass::Update;
            const unsigned base = update ? reliable_channels : 0;
            const unsigned count = update ? channels - reliable_channels : reliable_channels;
            const unsigned first = update ? next_update_ : next_reliable_;
            bool added = false;
            for (unsigned offset = 0; offset < count; ++offset)
            {
                const auto ch = base + (first + offset) % count;
                const auto channel = static_cast<Channel>(ch);
                const auto room = update ? budget : std::min(bulk, budget);
                const auto data = kind == Pass::Probe ? probe_data(channel, staged, budget)
                                                      : next_data(channel, staged, room, kind == Pass::Retry);
                if (!data)
                    continue;
                const auto encoded = data->encoded_size();
                budget -= encoded;
                if (!update && kind != Pass::Probe)
                    bulk -= encoded;
                if (reliable(channel))
                {
                    const auto size = data->payload.size();
                    staged.selected.emplace(std::pair{data->id, data->offset}, size);
                    if (!reliable_.contains(data->id))
                    {
                        ++staged.queued[ch];
                        staged.partial[ch] = size < data->total;
                        staged.credit.bytes += data->total ? data->total : size;
                        ++staged.credit.messages;
                    }
                }
                else
                    ++staged.queued[ch];
                packet.frames.emplace_back(data->materialize());
                added = true;
                if (one)
                    break;
            }
            return added;
        };

        // Bound priority under sustained traffic, including full-sized retries
        // that cannot be shortened to share a packet with an update.
        if (reliable_turn_ && !pass(Pass::Retry, true))
            pass(Pass::Reliable, true);
        pass(Pass::Update, true);
        while (pass(Pass::Retry))
        {
        }
        while (pass(Pass::Reliable))
        {
        }
        while (pass(Pass::Update))
        {
        }
        if (probe_retry)
        {
            // Only PTO copies retain the recovery exception to the data limit.
            while (pass(Pass::Probe))
            {
            }
        }
        else if (eliciting(packet))
        {
            // Optional piggybacked ACKs cannot silently fill the reserve.
            budget = std::min(budget, bulk);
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
        update_send_work(id, send);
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
                update_send_work(id, existing->second);
                reliable_pending_bytes_ -= data.payload.size();
            }
            return;
        }
        if (numbered(data.channel))
            ++sequence_[index(data.channel)];
#ifdef BENCH_UPDATE_TRACE
        if (update_trace::observer)
            update_trace::observer->submitted(local_id_, data.payload, outgoing_[index(data.channel)].front().queued_at, now);
#endif
        unreliable_send_usage_.release(data.payload.size());
        outgoing_[index(data.channel)].pop_front();
    }

    /**
     * Adds ACK frame for handshake proof to the outbound packet if the peer is a client and has a handshake proof to send. It sets the carries_proof flag to true if a proof is included.
     */
    void Peer::append_proof(Outbound &out, Time now) const
    {
        if (needs_proof())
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

    bool Peer::needs_proof() const
    {
        return !server_ && handshake_proof_ && (phase_ == Phase::Unconfirmed || proof_due_);
    }

    // Both wakeup and prepare use this priority order. Only prepare builds frames.
    std::optional<Peer::ShortPlan> Peer::plan_short(Time now) const
    {
        const bool ack_allowed = ack_only_sent_.size() < ack_budget;
        if (close_ack_ || fin_ack_)
        {
            if (ack_allowed)
                return ShortPlan{ShortKind::TerminalAck};
            return std::nullopt;
        }
        if (drain_deadline_ && now >= *drain_deadline_)
            return std::nullopt;
        const bool active = !finished_ && !remote_closed_;
        const bool close_due = close_deadline_ && now >= close_send_at_;
        // Simultaneous close can leave our own CLOSE awaiting an ACK.
        if (!active)
        {
            if (!close_deadline_ || local_close_acked_ || !close_due || now >= *close_deadline_)
                return std::nullopt;
        }

        const auto header = short_header_size + (needs_proof() ? proof_size : 0);
        const auto full_budget = datagram_limit - header;
        const bool paced = now >= recovery_.next_send() && recovery_.has_room();
        const auto limit = paced ? std::min(datagram_limit, recovery_.available()) : 0;
        const auto budget = limit > header ? limit - header : 0;
        if (close_due && budget >= close_frame_size)
            return ShortPlan{ShortKind::Close};
        if (active && fin_send_ && fin_send_->deadline && now >= fin_send_->send_at && budget >= fin_frame_size)
            return ShortPlan{ShortKind::Fin, budget};

        // A PING alone is a valid probe. No need to select in-flight copies to schedule one.
        const auto probe = recovery_.probe_deadline();
        if (active && probe && now >= *probe && recovery_.has_room())
        {
            const bool credit = !close_deadline_ && !covers(acknowledged_credit_, local_credit_);
            return ShortPlan{ShortKind::Probe, full_budget, credit};
        }
        if (active && !close_deadline_ && budget > 0)
        {
            const bool credit = credit_deadline_ && budget >= credit_frame_size &&
                                (now >= *credit_deadline_ || total_send_usage().messages != 0);
            const bool ping = establishment_ping_ && budget >= ping_frame_size;
            if (credit || ping || has_data(budget, bulk_budget(header)))
                return ShortPlan{ShortKind::Regular, budget, credit};
        }

        // ACKs and handshake proof can progress even with a full congestion window.
        const auto ack = received_.deadline();
        if (ack_allowed && ((ack && now >= *ack) || (proof_due_ && needs_proof())))
            return ShortPlan{ShortKind::AckOnly, full_budget};
        return std::nullopt;
    }

    Outbound Peer::prepare_short(Time now, const ShortPlan &plan) const
    {
        Outbound out{Packet{Kind::Short, remote_id_, static_cast<Number>(next_pn_)}};
        auto &frames = out.packet.frames;
        if (plan.kind == ShortKind::TerminalAck)
        {
            const auto &proof = close_ack_ ? *close_ack_ : *fin_ack_;
            frames.emplace_back(received_.single_ack(proof.pn, proof.arrival, now));
            return out;
        }

        append_proof(out, now);
        auto budget = plan.budget;
        if (plan.kind == ShortKind::Close)
        {
            frames.emplace_back(Close{static_cast<std::uint16_t>(close_reason_)});
            return out;
        }
        if (plan.kind == ShortKind::Fin)
        {
            frames.emplace_back(Fin{{static_cast<Number>(sequence_[0]), static_cast<Number>(sequence_[1])}});
            budget -= fin_frame_size;
        }
        if (plan.kind == ShortKind::Probe)
        {
            out.probe = true;
            frames.emplace_back(Ping{});
            budget -= ping_frame_size;
        }
        if (plan.include_credit)
        {
            frames.emplace_back(local_credit_);
            budget -= credit_frame_size;
        }
        if (plan.kind == ShortKind::Regular || (out.probe && !close_deadline_))
        {
            // A due ACK gets one range before data. If it displaces all
            // application work, the standalone ACK limit must still hold.
            const auto ack = received_.deadline();
            if (ack && *ack <= now && budget >= proof_size && ack_only_sent_.size() < ack_budget)
            {
                const auto before = frames.size();
                append_acks(out.packet, now, proof_size);
                if (frames.size() != before)
                    budget -= proof_size;
            }
            append_data(out.packet, budget, out.probe);
            if (establishment_ping_ && budget >= ping_frame_size && !eliciting(out.packet))
            {
                frames.emplace_back(Ping{});
                budget -= ping_frame_size;
            }
        }
        append_acks(out.packet, now, budget);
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
        const auto plan = plan_short(now);
        if (!plan)
            return std::nullopt;
        return prepare_short(now, *plan);
    }

    PeerSendStatistics Peer::send_statistics(Time now, bool socket_blocked) const
    {
        auto stats = send_statistics_.value_or(PeerSendStatistics{});
        const auto usage = total_send_usage();
        stats.retained_payload_bytes = usage.bytes;
        stats.retained_messages = usage.messages;
        if (!can_send())
            return stats;

        const auto proof = needs_proof() ? proof_size : 0;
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
                const auto room = reliable(channel) ? bulk_budget(header) : (window > header ? window - header : 0);
                if (!fits_window && room)
                    fits_window = frame->encoded_size() <= room || next_data(channel, {}, room).has_value();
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
        bool sent_update = false;
        bool sent_reliable = false;
        auto record_channel = [&](Channel channel)
        {
            if (reliable(channel))
            {
                if (!sent_reliable)
                    next_reliable_ = (index(channel) + 1) % reliable_channels;
                sent_reliable = true;
            }
            else
            {
                if (!sent_update)
                    next_update_ = (index(channel) - reliable_channels + 1) % (channels - reliable_channels);
                sent_update = true;
            }
        };
        for (const auto &frame : packet.frames)
        {
            if (const auto *data = std::get_if<Data>(&frame))
            {
                record_channel(data->channel);
                if (send_statistics_ && reliable(data->channel) && reliable_.contains({data->channel, data->sequence}))
                    ++send_statistics_->reliable_frames_retransmitted;
                commit_data(*data, now);
                if (reliable(data->channel))
                    transmission.messages.push_back({data->channel, data->sequence});
            }
            else if (const auto *fragment = std::get_if<Fragment>(&frame))
            {
                record_channel(fragment->channel);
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
        if (sent_update || sent_reliable)
        {
            reliable_turn_ = sent_update && !sent_reliable && reliable_pending_bytes_ != 0;
            // Smaller fresh frames can fit even when a required retry cannot.
            if (sent_update && sent_reliable)
                for (unsigned ch = 0; ch < reliable_channels; ++ch)
                    if (next_data(static_cast<Channel>(ch), {}, datagram_limit - short_header_size, true))
                        reliable_turn_ = true;
        }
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
