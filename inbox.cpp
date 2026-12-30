#include "inbox.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <utility>

namespace transport
{
    namespace
    {
        constexpr std::size_t unreliable_capacity = 256; // Unreliable traffic cannot consume reserved reliable slots.
    }

    Inbox::Inbox(std::size_t byte_capacity, std::size_t message_capacity)
        : storage_(byte_capacity), slots_(message_capacity), ready_(message_capacity + unreliable_capacity)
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

    void Inbox::push_ready(Ready value)
    {
        ready_[(ready_head_ + ready_count_) % ready_.size()] = std::move(value);
        ++ready_count_;
    }

    void Inbox::make_ready(SlotId id) { push_ready(id); }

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
        if (sequenced && pending_sequenced_)
        {
            // The peer has already checked the sequence. Replace the unread
            // snapshot without changing its position or consuming another entry.
            std::get<Delivery>(ready_[*pending_sequenced_]) = std::move(delivery);
            return true;
        }
        if (unreliable_count_ == unreliable_capacity)
            return false;
        if (sequenced)
            pending_sequenced_ = (ready_head_ + ready_count_) % ready_.size();
        push_ready(std::move(delivery));
        ++unreliable_count_;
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
        if (empty())
            return std::nullopt;
        auto &front = ready_[ready_head_];
        std::optional<Delivery> result;
        if (const auto *id = std::get_if<SlotId>(&front))
        {
            const auto &slot = slots_[*id];
            const auto *data = storage_.data() + slot.offset;
            result = Delivery{slot.channel, slot.packet_number, Bytes(data, data + slot.size)};
            release(*id);
        }
        else
        {
            result = std::move(std::get<Delivery>(front));
            --unreliable_count_;
        }
        if (pending_sequenced_ == ready_head_)
            pending_sequenced_.reset();
        front = SlotId{};
        ready_head_ = (ready_head_ + 1) % ready_.size();
        --ready_count_;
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
        std::vector<Ready>{}.swap(ready_);
    }
} // namespace transport
