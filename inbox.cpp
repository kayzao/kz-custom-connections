#include "inbox.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <utility>

namespace transport
{
    namespace
    {
        constexpr std::size_t unreliable_channel_capacity = 128;
    }

    Inbox::Inbox(std::size_t byte_capacity, std::size_t message_capacity)
        : storage_(byte_capacity), slots_(message_capacity),
          reliable_ready_(message_capacity), sequenced_ready_(unreliable_channel_capacity),
          unordered_ready_(unreliable_channel_capacity)
    {
        // Reserve bytes, slots, and delivery positions before the handshake advertises credit.
        free_slots_.reserve(message_capacity);
        // adds Ids in reverse order so that the first slot is allocated first
        for (std::size_t id = message_capacity; id > 0; --id)
            free_slots_.push_back(static_cast<SlotId>(id - 1));
    }

    void Inbox::compact()
    {
        // Slot IDs remain stable while live bytes move to fill gaps left by consumed messages.
        std::size_t next = 0;
        for (auto id = first_; id != none; id = slots_[id].following)
        {
            auto &slot = slots_[id];
            if (slot.offset != next)
                std::memmove(storage_.data() + next, storage_.data() + slot.offset, slot.size);
            slot.offset = next;
            next += slot.size;
        }
        end_ = next;
    }

    Inbox::SlotId Inbox::store_reliable(Channel channel, Number pn, std::span<const std::uint8_t> payload)
    {
        const auto id = reserve_reliable(channel, pn, payload.size());
        write_reliable(id, 0, payload);
        return id;
    }

    Inbox::SlotId Inbox::reserve_reliable(Channel channel, Number pn, std::size_t size)
    {
        if (size > storage_.size() - end_)
            compact();
        if (free_slots_.empty() || size > storage_.size() - end_)
            throw std::logic_error("admitted reliable data exceeded reserved capacity");

        const auto id = free_slots_.back();
        free_slots_.pop_back();
        slots_[id] = {end_, size, channel, pn, last_, none};
        if (last_ == none)
            first_ = id;
        else
            slots_[last_].following = id;
        last_ = id;
        end_ += size;
        return id;
    }

    void Inbox::write_reliable(SlotId id, std::size_t offset, std::span<const std::uint8_t> payload)
    {
        const auto &slot = slots_[id];
        if (offset > slot.size || payload.size() > slot.size - offset)
            throw std::logic_error("reliable write exceeds its reserved slot");
        std::ranges::copy(payload, storage_.data() + slot.offset + offset);
    }

    // Each live slot enters the ready ring at most once, so its reservation guarantees room.
    void Inbox::make_ready(SlotId id) { reliable_ready_.push(id); }

    bool Inbox::push_unreliable(Delivery delivery)
    {
#ifdef BENCH_UPDATE_TRACE
        if (update_trace::observer)
        {
            delivery.received = update_trace::received;
            delivery.ready = std::chrono::steady_clock::now();
        }
#endif
        const bool sequenced = delivery.channel == Channel::UnreliableSequenced;
        auto &queue = sequenced ? sequenced_ready_ : unordered_ready_;
        if (queue.full())
        {
            if (queue.empty()) // Zero capacity after teardown.
                return false;
            queue.pop(); // Evict only the oldest arrival on this channel.
        }
        queue.push(std::move(delivery));
        return true;
    }

    void Inbox::release(SlotId id)
    {
        const auto &slot = slots_[id];
        if (slot.previous == none)
            first_ = slot.following;
        else
            slots_[slot.previous].following = slot.following;
        if (slot.following == none)
        {
            last_ = slot.previous;
            end_ = last_ == none ? 0 : slots_[last_].offset + slots_[last_].size;
        }
        else
            slots_[slot.following].previous = slot.previous;
        free_slots_.push_back(id);
    }

    std::optional<Delivery> Inbox::take()
    {
        // Never idle if either class has work. The burst bound counts messages, not bytes.
        if (has_unreliable() &&
            (reliable_ready_.empty() || unreliable_streak_ < max_unreliable_burst))
            return take_unreliable();
        return take_reliable();
    }

    std::optional<Delivery> Inbox::take_reliable()
    {
        if (reliable_ready_.empty())
            return std::nullopt;

        const auto id = reliable_ready_.entries[reliable_ready_.head];
        const auto &slot = slots_[id];
        const auto *data = storage_.data() + slot.offset;
        // Copy before popping so allocation failure leaves the reservation and queue intact.
        Delivery result{slot.channel, slot.packet_number, Bytes(data, data + slot.size)};
        reliable_ready_.pop();
        release(id);
        unreliable_streak_ = 0;
        return result;
    }

    std::optional<Delivery> Inbox::take_unreliable()
    {
        if (!has_unreliable())
            return std::nullopt;

        // Give the other channel the next contested turn, even after a single-channel burst.
        const bool sequenced = unordered_ready_.empty() || (prefer_sequenced_ && !sequenced_ready_.empty());
        auto &queue = sequenced ? sequenced_ready_ : unordered_ready_;
        auto result = std::move(queue.entries[queue.head]);
        queue.pop();
        prefer_sequenced_ = !sequenced;
        // Explicit takes also count toward the next automatically scheduled turn.
        if (unreliable_streak_ < max_unreliable_burst)
            ++unreliable_streak_;
        return result;
    }

    void Inbox::release_storage()
    {
        if (!empty())
            return;
        // A draining peer with no application data needs only its close bookkeeping.
        Bytes{}.swap(storage_);
        std::vector<Slot>{}.swap(slots_);
        std::vector<SlotId>{}.swap(free_slots_);
        reliable_ready_ = ReadyRing<SlotId>(0);
        sequenced_ready_ = ReadyRing<Delivery>(0);
        unordered_ready_ = ReadyRing<Delivery>(0);
    }
} // namespace transport
