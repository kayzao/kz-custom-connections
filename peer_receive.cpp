#include "peer.hpp"

#include <algorithm>
#include <utility>

namespace transport
{
    namespace
    {
        /**
         * Returns true if any of the given ACKs cover any of the given packet numbers, meaning that the peer has acknowledged at least one of the specified packets. Determines if a handshake or close acknowledgment has been received.
         */
        bool intersects(std::span<const Ack> acks, const std::set<Number> &numbers)
        {
            for (const auto &ack : acks)
                for (const auto range : ack.ranges)
                {
                    const auto first = numbers.lower_bound(range.first);
                    if (first != numbers.end() && *first <= range.last)
                        return true;
                }
            return false;
        }

    } // namespace

    /**
     * Checks if peer's handshake packet is ACK'd, determining a successful handshake completion.
     */
    bool Peer::handshake_ack(std::span<const Ack> acks) const { return intersects(acks, handshake_sent_); }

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
     * before any frame is delivered. Returns the staged admission on success;
     * returns no value if the packet is invalid or reliable credit is exceeded.
     */
    std::optional<Peer::Admission> Peer::admit(const Packet &packet, Time now)
    {
        Admission admission{received_total_, {}};
        for (const auto &frame : packet.frames)
        {
            const auto *data = std::get_if<Data>(&frame);
            if (!data || !reliable(data->channel))
                continue;
            const auto ch = index(data->channel);
            const auto seq = data->sequence;
            const auto next = next_expected_[ch];
            if (seq < next)
                continue;
            if (std::uint64_t{seq} >= next + reliable_sequence_window)
            {
                fail(Failure::Protocol, now);
                return std::nullopt;
            }
            const auto slot = seq % reliable_sequence_window;
            const bool already_seen = data->channel == Channel::ReliableOrdered ? ordered_[slot].has_value() : unordered_[slot];
            if (already_seen || !admission.unique[ch].insert(seq).second)
                continue;
            if (admission.total.messages >= advertised_credit_.messages ||
                data->payload.size() > advertised_credit_.bytes - admission.total.bytes)
            {
                fail(Failure::FlowControl, now);
                return std::nullopt;
            }
            ++admission.total.messages;
            admission.total.bytes += data->payload.size();
        }
        return admission;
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
        for (const auto &packet : recovery_.on_ack(acks, now))
        {
            for (const auto id : packet.messages)
            {
                const auto entry = reliable_.find(id);
                if (entry == reliable_.end())
                    continue;
                queued_bytes_ -= entry->second.bytes.size();
                --queued_messages_;
                reliable_.erase(entry);
            }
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
        bool ping = false;
        for (const auto &frame : packet.frames)
        {
            if (const auto *ack = std::get_if<Ack>(&frame))
            {
                // If the largest PN ACK'd >= next expected PN, reject the incoming packet
                if (ack->ranges.front().last >= next_pn_)
                    return;
                acks.push_back(*ack);
            }
            else if (const auto *close = std::get_if<Close>(&frame))
                closing = close;
            else if (std::holds_alternative<Ping>(frame))
                ping = true;
        }
        // CLOSE can share its packet only with acknowledgments.
        if (closing && acks.size() + 1 != packet.frames.size())
            return;
        if (phase_ == Phase::Accepting && !handshake_ack(acks))
            return;
        if (remote_closed_ || finished_)
        {
            if (closing)
                receive_close(*closing, packet.number, now);
            if (close_deadline_)
                acknowledge(acks, now);
            return;
        }
        if (received_.too_old(packet.number))
            return;
        if (received_.contains(packet.number))
        {
            if (eliciting(packet))
                received_.report(packet.number, now);
            return;
        }

        /**
         * Check all frames and reliable credit before acknowledging or committing any of them.
         */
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
        received_.record(packet.number, now, eliciting(packet), closing || ping || completed_handshake);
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
        received_total_ = admission->total;
        deliver_data(packet, *admission);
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
            auto *data = std::get_if<Data>(&frame);
            if (!data)
                continue;
            if (!reliable(data->channel))
                deliver_unreliable(*data, packet.number);
            else if (admission.unique[index(data->channel)].erase(data->sequence))
                deliver_reliable(*data, packet.number);
        }
    }

    /**
     * Deduplicates and stores a reliable message, then makes it available to
     * the application immediately or in reliable-ordered sequence as required.
     */
    void Peer::deliver_reliable(Data &data, Number pn)
    {
        const auto slot = inbox_.store_reliable(data.channel, pn, data.payload);
        auto &next = next_expected_[index(data.channel)];
        if (data.channel == Channel::ReliableUnordered)
        {
            inbox_.make_ready(slot);
            unordered_.set(data.sequence % reliable_sequence_window);
            while (next <= last_number && unordered_.test(next % reliable_sequence_window))
                unordered_.reset(next++ % reliable_sequence_window);
            return;
        }
        ordered_[data.sequence % reliable_sequence_window] = slot;
        while (next <= last_number && ordered_[next % reliable_sequence_window])
        {
            auto &queued = ordered_[next++ % reliable_sequence_window];
            inbox_.make_ready(*queued);
            queued.reset();
        }
    }

    /**
     * Applies unreliable channel rules: unordered messages are delivered on
     * arrival, while sequenced messages are delivered only when newer than the
     * last delivered message on that channel.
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
    std::optional<Delivery> Peer::take_delivery(Time now)
    {
        auto delivery = inbox_.take();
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

    bool Peer::take_connected() { return std::exchange(connected_event_, false); }

    std::optional<Disconnection> Peer::take_disconnected() { return std::exchange(disconnected_event_, std::nullopt); }

} // namespace transport
