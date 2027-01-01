#include "peer.hpp"

#include <algorithm>
#include <functional>
#include <utility>

namespace transport
{
    namespace
    {
        /**
         * Returns true if any of the given ACKs cover any of the given packet numbers, meaning that the peer has acknowledged at least one of the specified packets. 
         * Template so that it can be used with just Number or with additioanl data types
         */
        template<class Packets, class PacketNumber = std::identity>
        bool intersects(std::span<const Ack> acks, const Packets &numbers, PacketNumber packet_number = {})
        {
            for (const auto &ack : acks)
                for (const auto range : ack.ranges)
                {
                    const auto first = numbers.lower_bound(range.first);
                    if (first != numbers.end() && packet_number(*first) <= range.last)
                        return true;
                }
            return false;
        }

    } // namespace

    /**
     * Checks if peer's handshake packet is ACK'd, determining a successful handshake completion.
     */
    bool Peer::handshake_ack(std::span<const Ack> acks) const
    {
        return intersects(acks, handshake_sent_, [](const auto &entry) { return entry.first; });
    }

    /**
     * Processes a received packet for the peer, updating its state and handling any necessary acknowledgments or failures. It checks for handshake timeouts, idle timeouts, and processes both short and long packets based on their kind.
     */
    void Peer::receive(Packet packet, Time now)
    {
        // if Peer is not finished, and either the handshake has timed out or the idle timeout has been exceeded, fail the connection with the appropriate reason
        if (!finished_ && ((phase_ != Phase::Established && now >= handshake_deadline_) ||
                           (!remote_closed_ && now >= idle_deadline_)))
        {
            fail(phase_ == Phase::Established ? Failure::IdleTimeout : Failure::HandshakeTimeout, now);
            return;
        }
        if (packet.kind == Kind::Short)
            receive_short(std::move(packet), now);
        else if (!finished_ && !remote_closed_)
            receive_long(packet, now);
    }

    /**
     * Processes a CONNECT or CONNECT_ACCEPT packet during the handshake.
     * Validates the peer role, connection IDs, parameters, and acknowledgment
     * of a packet sent by this peer. Records valid handshake packets and moves
     * the client into the unconfirmed phase when CONNECT_ACCEPT is accepted.
     *
     * @param packet The decoded long-header packet.
     * @param now The processing time used for packet history and timers.
     */
    void Peer::receive_long(const Packet &packet, Time now)
    {
        if (packet.kind == Kind::Connect)
        {
            if (!server_ || packet.source != remote_id_ || packet.parameters != remote_)
                return;
            // Remember one valid CONNECT to acknowledge in the next ACCEPT, even after history rolls.
            if (!handshake_proof_ || packet.number > handshake_proof_->pn)
                handshake_proof_ = Proof{packet.number, now};
            if (!received_.contains(packet.number) && !received_.too_old(packet.number))
                received_.record(packet.number, now, false, false);
            accept_due_ = true;
            return;
        }
        if (server_ || packet.destination != local_id_ || next_pn_ == 0)
            return;
        const auto &ack = std::get<Ack>(packet.frames.front());
        if (ack.ranges.front().last >= next_pn_)
            return;
        if (phase_ == Phase::Connecting)
        {
            if (!handshake_ack(std::span{&ack, 1}))
                return;
            // A saturated delay can indicate a retransmitted ACCEPT after a long server wait.
            if (ack.delay_us != Ack::saturated_delay_us)
            {
                // The delay applies to the largest ACKed PN, which must be a submitted CONNECT.
                const auto sent = handshake_sent_.find(ack.ranges.front().last);
                if (sent != handshake_sent_.end())
                    recovery_.seed_initial_rtt(now - sent->second);
            }
            remote_id_ = packet.source;
            establish(packet.parameters, now);
            phase_ = Phase::Unconfirmed;
        }
        else if (remote_id_ != packet.source || remote_ != packet.parameters ||
                 !handshake_ack(std::span{&ack, 1}))
            return;

        if (!received_.contains(packet.number) && !received_.too_old(packet.number))
            received_.record(packet.number, now, false, false);
        if (!handshake_proof_ || packet.number > handshake_proof_->pn)
            handshake_proof_ = Proof{packet.number, now};
        proof_due_ = true;
        refresh_idle(now);
    }

    /**
     * Validates a packet's frames and reserves capacity for all reliable DATA
     * before any frame is delivered. Returns the staged admission on success.
     * Returns no value if the packet is invalid or reliable credit is exceeded.
     * 
     * Validates seqnum for each frame is within its channel's allowed window, and doesn't violate a FIN,
     * that the message hasn't already been received or being assembled, and that the total reliable credit is not exceeded.
     */
    std::optional<Peer::Admission> Peer::admit(const Packet &packet, Time now)
    {
        // Represents # bytes and {messages_id, size} for packet's reliable frames for credit check and reservation
        Admission admission{received_total_, {}};

        for (const auto &frame : packet.frames)
        {
            const auto *fragment = std::get_if<Fragment>(&frame);
            const auto *data = std::get_if<Data>(&frame);
            // skips frames that are not reliable, admit() only reserves capacity for reliable data
            if (!fragment && (!data || !reliable(data->channel)))
                continue;
            const MessageId id = fragment ? MessageId{fragment->channel, fragment->sequence}
                                          : MessageId{data->channel, data->sequence};
            const auto ch = index(id.channel);

            // If FIN was received, seqnum must be below end of channel
            // seqnum in general must be in receiver's allowed window for next seqnum
            if ((remote_fin_ && id.sequence >= remote_fin_->end[ch]) ||
                std::uint64_t{id.sequence} >= next_expected_[ch] + reliable_sequence_window)
            {
                fail(Failure::Protocol, now);
                return std::nullopt;
            }
            // Message ID was already received (duplicate detected)
            if (received_message(id))
                continue;

            // Reserve the total and one slot once, even when a later chunk arrives first.
            const auto size = fragment ? fragment->total : data->payload.size();
            // If message assembly is in progress, ensure fragment total size remains the same. Don't reserve again.
            if (const auto existing = assemblies_.find(id); existing != assemblies_.end())
            {
                if (!fragment || existing->second.total != size)
                {
                    fail(Failure::Protocol, now);
                    return std::nullopt;
                }
                continue;
            }
            // Track message ID and size
            const auto [entry, fresh] = admission.unique.try_emplace(id, size);

            // If message ID is duplicated from earlier in packet, ensure size is the same. Don't reserve again.
            if (!fresh)
            {
                if (entry->second != size)
                {
                    fail(Failure::Protocol, now);
                    return std::nullopt;
                }
                continue;
            }
            // If message credit or byte credit is exceeded, fail the connection and return no value.
            if (admission.total.messages >= advertised_credit_.messages ||
                size > advertised_credit_.bytes - admission.total.bytes)
            {
                fail(Failure::FlowControl, now);
                return std::nullopt;
            }
            // Denote updated credit for messsages and bytes
            ++admission.total.messages;
            admission.total.bytes += size;
        }
        return admission;
    }

    void Peer::retire_send(MessageId id)
    {
        const auto entry = reliable_.find(id);
        if (entry == reliable_.end())
            return;
        if (entry->second.retry)
            reliable_pending_bytes_ -= entry->second.bytes.size();
        reliable_send_usage_.release(entry->second.bytes.size());
        send_work_[index(id.channel)].erase(id.sequence);
        reliable_.erase(entry);
    }

    void Peer::acknowledge_fragment(FragmentId id)
    {
        const auto entry = reliable_.find(id.message);
        if (entry == reliable_.end())
            return;
        auto &send = entry->second;

        // If the fragment offset is found in the send's fragments, update acknowledged bytes and remove it from fragments and retry_fragments. If all bytes are acknowledged, retire the send.
        if (const auto slice = send.fragments.find(id.offset); slice != send.fragments.end())
        {
            send.acknowledged_bytes += slice->second;
            if (send.retry_fragments.erase(id.offset))
            {
                reliable_pending_bytes_ -= slice->second;
                update_send_work(id.message, send);
            }
            send.fragments.erase(slice);
        }
        if (send.acknowledged_bytes == send.bytes.size())
            retire_send(id.message);
    }

    /**
     * Applies ACK ranges to handshake, close, credit, and recovery state.
     * Marks reliable messages for completion or retry and schedules loss
     * detection using the supplied processing time.
     */
    void Peer::acknowledge(std::span<const Ack> acks, Time now)
    {
        if (close_deadline_ && !local_close_acked_ && intersects(acks, close_sent_))
        {
            local_close_acked_ = true;
            finish(Failure::None, now);
            return;
        }
        if (fin_send_ && fin_send_->deadline && intersects(acks, fin_send_->sent))
        {
            fin_send_->acknowledged = true;
            fin_send_->deadline.reset();
            fin_send_->sent.clear();
        }
        for (const auto &packet : recovery_.on_ack(acks, now))
        {
            for (const auto &id : packet.messages)
                retire_send(id);
            for (const auto &id : packet.fragments)
                acknowledge_fragment(id);
            if (packet.credit)
                acknowledged_credit_ = maximum(acknowledged_credit_, *packet.credit);
        }
        if (covers(acknowledged_credit_, local_credit_))
            credit_deadline_.reset();
        schedule_loss(now);
    }

    /**
     * Processes a SHORT packet after validating its destination, ACKs, duplicate
     * status, frame contents, and reliable credit. Commits admitted frames,
     * updates handshake and close state, and records ACK-eliciting packets.
     *
     * @param packet The decoded packet, moved in so its frame payloads can be consumed.
     * @param now The processing time used for timers, history, and ACK delay.
     */
    void Peer::receive_short(Packet packet, Time now)
    {
        // To receive a short packet, peer must not already be in Connecting phase, and the packet's destination must match the peer's local ID
        if (phase_ == Phase::Connecting || packet.destination != local_id_)
            return;
        std::vector<Ack> acks;
        const Close *closing = nullptr;
        const Fin *fin = nullptr;
        bool ping = false;

        // Process control frames (ACKs, FIN, CLOSE, PING) and validate that the packet only contains ACKs with a single control frame if it's a shutdown packet.
        for (const auto &frame : packet.frames)
        {
            if (const auto *ack = std::get_if<Ack>(&frame))
            {
                // If the largest PN ACK'd >= next expected PN, reject the incoming packet
                if (ack->ranges.front().last >= next_pn_)
                    return;
                acks.push_back(*ack);
            }
            else if (const auto *end = std::get_if<Fin>(&frame))
                fin = end;
            else if (const auto *close = std::get_if<Close>(&frame))
                closing = close;
            else if (std::holds_alternative<Ping>(frame))
                ping = true;
        }
        // A shutdown frame shares a packet only with ACKs.
        if ((closing || fin) && acks.size() + 1 != packet.frames.size())
            return;
        if (phase_ == Phase::Accepting && !handshake_ack(acks))
            return;

        // After shutdown, handle duplicate FIN/CLOSE packets and ACKs for our own outstanding close, then skip normal packet processing.
        if (remote_closed_ || finished_)
        {
            // If packet has same FIN from earlier and still in drain period, prepare for sending an ACK for it. Otherwise ignore FIN.
            if (fin && remote_fin_ == *fin && drain_deadline_ && now < *drain_deadline_)
                fin_ack_ = Proof{packet.number, now};
            // If packet has CLOSE, pass to receive_close() to handle ACK and idle refresh. Otherwise ignore CLOSE.
            if (closing)
                receive_close(*closing, packet.number, now);
            // If peer's CLOSE is outstanding, process ACKs.
            if (close_deadline_)
                acknowledge(acks, now);
            return;
        }

        // If FIN is present, ensure it matches the expected end of the channel and that no stale sequences are buffered.
        if (fin && remote_fin_ == *fin)
        {
            // A repeated FIN gets an ACK even when its PN has aged out of history.
            fin_ack_ = Proof{packet.number, now};
            refresh_idle(now);
            // Handles received ACKs with the FIN then returns without processing packet number of the potential retransmission.
            acknowledge(acks, now);
            complete_fin(now);
            return;
        }
        // Packet number is too old or already received, but still process ACKs and refresh idle timer.
        if (received_.too_old(packet.number))
            return;
        if (received_.contains(packet.number))
        {
            // send another ACK for the packet if it was ACK-eliciting, even if it's a duplicate
            if (eliciting(packet))
                received_.report(packet.number, now);
            return;
        }

        // If FIN is present, ensure it matches the expected end of the channel and that no stale sequences are buffered.
        if (fin && !matches_fin(*fin))
        {
            fail(Failure::Protocol, now);
            return;
        }

        // Checks if frames are valid and credit limit is not reached
        auto admission = admit(packet, now);
        if (!admission)
            return;
        const bool completed_handshake = phase_ == Phase::Accepting;
        if (completed_handshake)
        {
            establish(remote_, now);
            phase_ = Phase::Established;
            accept_due_ = false;
            establishment_ping_ = true;
        }
        else if (phase_ == Phase::Unconfirmed)
        {
            phase_ = Phase::Established;
            proof_due_ = false;
        }
        refresh_idle(now);
        received_.record(packet.number, now, eliciting(packet), closing || fin || ping || completed_handshake);
        if (ping)
            received_.report_all(now);
        acknowledge(acks, now);
        if (closing)
        {
            receive_close(*closing, packet.number, now);
            return;
        }
        if (finished_)
            return;
        if (fin)
        {
            remote_fin_ = *fin;
            input_closed_event_ = true;
            fin_ack_ = Proof{packet.number, now};
        }
        received_total_ = admission->total;
        deliver_data(packet, *admission);
        complete_fin(now);
    }

    /**
     * Delivers each DATA frame in an admitted packet according to its channel
     * semantics, using the staged receive-capacity reservation.
     */
    void Peer::deliver_data(Packet &packet, Admission &admission)
    {
        for (auto &frame : packet.frames)
        {
            if (const auto *credit = std::get_if<Credit>(&frame))
                peer_credit_ = maximum(peer_credit_, *credit);
            if (const auto *fragment = std::get_if<Fragment>(&frame))
            {
                deliver_fragment(*fragment, packet.number, admission);
                continue;
            }
            auto *data = std::get_if<Data>(&frame);
            if (!data)
                continue;
            if (!reliable(data->channel))
            {
                if (!remote_fin_)
                    deliver_unreliable(*data, packet.number);
            }
            else if (const MessageId id{data->channel, data->sequence}; admission.unique.erase(id))
                complete_reliable(id, inbox_.store_reliable(id.channel, packet.number, data->payload));
        }
    }

    bool Peer::matches_fin(const Fin &fin) const
    {
        // The sender waits for ACKs before FIN. Any gap or buffered sequence above
        // its declared end therefore signals a protocol violation.
        return !remote_fin_ && fin.end[0] == next_expected_[0] && fin.end[1] == next_expected_[1] &&
               assemblies_.empty() && unordered_.none() &&
               std::ranges::none_of(ordered_, [](const auto &slot) { return slot.has_value(); });
    }

    bool Peer::received_message(MessageId id) const
    {
        const auto slot = id.sequence % reliable_sequence_window;
        return id.sequence < next_expected_[index(id.channel)] ||
               (id.channel == Channel::ReliableOrdered ? ordered_[slot].has_value() : unordered_.test(slot));
    }

    // Complete a received fragment by writing its payload to the inbox and updating the assembly state. If all fragments for a message have been received, mark the message as complete and ready for delivery.
    void Peer::deliver_fragment(const Fragment &fragment, Number pn, Admission &admission)
    {
        const MessageId id{fragment.channel, fragment.sequence};
        if (received_message(id))
            return;
        auto entry = assemblies_.find(id);
        if (entry == assemblies_.end())
        {
            // Allocate metadata before reserving a slot so allocation failure leaves no orphan slot.
            entry = assemblies_.try_emplace(id).first;
            entry->second.slot = inbox_.reserve_reliable(id.channel, pn, fragment.total);
            entry->second.total = fragment.total;
            admission.unique.erase(id);
        }
        auto &assembly = entry->second;
        auto begin = fragment.offset;
        auto end = begin + static_cast<Number>(fragment.payload.size());
        auto item = assembly.received.lower_bound(begin);
        if (item != assembly.received.begin() && std::prev(item)->second >= begin)
            --item;

        // Copy only new bytes so retransmissions cannot overwrite previously accepted data.
        auto cursor = begin;
        const auto write = [&](Number first, Number last)
        {
            if (first < last)
                inbox_.write_reliable(assembly.slot, first,
                    std::span{fragment.payload}.subspan(first - fragment.offset, last - first));
        };
        while (item != assembly.received.end() && item->first <= end)
        {
            write(cursor, item->first);
            cursor = std::max(cursor, item->second);
            begin = std::min(begin, item->first);
            end = std::max(end, item->second);
            item = assembly.received.erase(item);
        }
        write(cursor, end);
        assembly.received.emplace_hint(item, begin, end);
        if (begin == 0 && end == assembly.total)
        {
            const auto slot = assembly.slot;
            assemblies_.erase(entry);
            complete_reliable(id, slot);
        }
    }

    // Complete messages enter the same channel ordering path regardless of their wire representation.
    void Peer::complete_reliable(MessageId id, Inbox::SlotId slot)
    {
        auto &next = next_expected_[index(id.channel)];
        if (id.channel == Channel::ReliableUnordered)
        {
            inbox_.make_ready(slot);
            unordered_.set(id.sequence % reliable_sequence_window);
            while (next <= last_number && unordered_.test(next % reliable_sequence_window))
                unordered_.reset(next++ % reliable_sequence_window);
            return;
        }
        ordered_[id.sequence % reliable_sequence_window] = slot;
        while (next <= last_number && ordered_[next % reliable_sequence_window])
        {
            auto &queued = ordered_[next++ % reliable_sequence_window];
            inbox_.make_ready(*queued);
            queued.reset();
        }
    }

    /**
     * Queues unordered messages as they arrive. Sequenced messages must be
     * newer than the last admitted sequence. A full ring leaves that sequence unchanged.
     */
    void Peer::deliver_unreliable(Data &data, Number pn)
    {
        const bool sequenced = data.channel == Channel::UnreliableSequenced;
        if (sequenced && latest_sequenced_ && data.sequence <= *latest_sequenced_)
            return;
        if (inbox_.push_unreliable({data.channel, pn, std::move(data.payload)}) && sequenced)
            latest_sequenced_ = data.sequence;
    }

    /**
     * Removes the next ready application delivery, returning reliable receive
     * capacity to the peer and scheduling an updated credit advertisement.
     */
    std::optional<Delivery> Peer::take_delivery(Time now, ReceiveMode mode)
    {
        std::optional<Delivery> delivery;
        switch (mode)
        {
        case ReceiveMode::Scheduled:  delivery = inbox_.take(); break;
        case ReceiveMode::Reliable:   delivery = inbox_.take_reliable(); break;
        case ReceiveMode::Unreliable: delivery = inbox_.take_unreliable(); break;
        }
        if (delivery && reliable(delivery->channel))
        {
            /**
             * Only application ownership transfer returns receive capacity to the peer.
             */
            local_credit_.bytes += delivery->payload.size();
            ++local_credit_.messages;
            if (!finished_ && !remote_closed_)
                schedule_credit(now + credit_update_delay);
        }
        if (finished_)
            inbox_.release_storage();
        return delivery;
    }

    bool Peer::take_input_closed() { return std::exchange(input_closed_event_, false); }

    bool Peer::take_connected() { return std::exchange(connected_event_, false); }

    std::optional<Disconnection> Peer::take_disconnected() { return std::exchange(disconnected_event_, std::nullopt); }

} // namespace transport
