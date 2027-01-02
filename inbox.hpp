#pragma once

#include "packet.hpp"

#include <limits>
#include <utility>
#ifdef BENCH_UPDATE_TRACE
#include "bench/update_trace.hpp"
#endif

namespace transport
{
    /** Message ready for application delivery, with its receive-channel and packet metadata. */
    struct Delivery
    {
        Channel channel; ///< Channel that determined delivery and reliability behavior.
        Number packet_number; ///< Packet supplying the first accepted bytes.
        Bytes payload; ///< Owned message bytes transferred to the application.
#ifdef BENCH_UPDATE_TRACE
        update_trace::Time received{}, ready{};
#endif
    };

    // Owns the storage promised by reliable credit, plus one bounded queue per unreliable channel.
    class Inbox
    {
    public:
        using SlotId = std::uint32_t;

        /**
         * Preallocates reliable payload storage, message slots, and ready queue entries.
         * @param byte_capacity Total bytes reserved for reliable payloads.
         * @param message_capacity Number of reliable messages that can occupy the inbox at once.
         */
        Inbox(std::size_t byte_capacity, std::size_t message_capacity);

        /**
         * Reserves a slot and copies a complete reliable payload into it.
         * @return A live slot ID. Call make_ready() when the channel allows delivery.
         * @throws std::logic_error If the reserved reliable capacity is exhausted.
         */
        SlotId store_reliable(Channel channel, Number pn, std::span<const std::uint8_t> payload);

        /**
         * Reserves the full byte range and one slot for a reliable message under reassembly.
         * @param pn Packet number of the first accepted fragment.
         * @param size Total message size in bytes.
         * @return A live slot ID that stays valid if the byte pool is compacted.
         * @throws std::logic_error If the reserved reliable capacity is exhausted.
         */
        SlotId reserve_reliable(Channel channel, Number pn, std::size_t size);

        /**
         * Copies bytes into a live reliable slot at an offset relative to the message.
         * @throws std::logic_error If the write would extend beyond the reserved message size.
         */
        void write_reliable(SlotId slot, std::size_t offset, std::span<const std::uint8_t> payload);

        /** Appends a completed reliable slot to the delivery queue. Call once per slot. */
        void make_ready(SlotId slot);

        /** Each full ring evicts its oldest message. Returns false after storage release. */
        bool push_unreliable(Delivery delivery);

        /**
         * Returns a reliable slot and its byte range to the pool.
         * The slot must have no remaining references in the ready queue after the current operation.
         */
        void release(SlotId slot);

        // Prefer updates, but serve a waiting reliable message after four consecutive updates.
        std::optional<Delivery> take();

        // Explicit selection bypasses priority. An empty class returns nullopt without consuming the other.
        std::optional<Delivery> take_reliable();
        std::optional<Delivery> take_unreliable();

        // Incomplete and order-blocked messages occupy slots but are not ready for delivery.
        bool empty() const { return reliable_ready_.empty() && !has_unreliable(); }

        /**
         * Frees backing storage during peer teardown once the ready queue is empty.
         * Release incomplete assemblies and messages blocked by ordering before calling this.
         */
        void release_storage();

    private:
        static constexpr SlotId none = std::numeric_limits<SlotId>::max(); // Sentinel for an unlinked storage slot.
        /** Metadata for one reliable payload stored in the preallocated receive byte pool. */
        struct Slot
        {
            std::size_t offset = 0; ///< Start of the payload in the preallocated byte buffer.
            std::size_t size = 0; ///< Payload length in bytes.
            Channel channel{}; ///< Delivery channel for the stored message.
            Number packet_number = 0; ///< Packet number that carried the message.
            SlotId previous = none; ///< Previous live reliable slot, or the sentinel.
            SlotId following = none; ///< Next live reliable slot, or the sentinel.
        };
        // Fixed-size FIFO backed by preallocated entries.
        template <typename T>
        struct ReadyRing
        {
            explicit ReadyRing(std::size_t capacity) : entries(capacity) {}
            std::vector<T> entries;
            std::size_t head = 0;
            std::size_t count = 0;

            bool empty() const { return count == 0; }
            bool full() const { return count == entries.size(); }
            std::size_t tail() const { return (head + count) % entries.size(); }

            // Callers guarantee space on push and a live front entry on pop.
            void push(T value)
            {
                entries[tail()] = std::move(value);
                ++count;
            }
            void pop()
            {
                head = (head + 1) % entries.size();
                --count;
            }
        };

        /** Packs live reliable payloads together to reclaim gaps while preserving their slot IDs. */
        void compact();

        Bytes storage_;
        // A linked list of live reliable slots, each with its offset and size in the storage_ pool.
        std::vector<Slot> slots_;
        // A stack of free slot IDs that can be reused for new reliable messages. The caller must ensure a slot is available before popping.
        std::vector<SlotId> free_slots_;
        SlotId first_ = none;
        SlotId last_ = none;
        std::size_t end_ = 0;

        // Reliable bytes stay in storage_ until delivery. Updates own their decoded payloads.
        ReadyRing<SlotId> reliable_ready_;
        // Independent FIFOs prevent either unreliable channel from filling the other's slots.
        ReadyRing<Delivery> sequenced_ready_;
        ReadyRing<Delivery> unordered_ready_;
        bool prefer_sequenced_ = false; // Alternate when both have work, starting with UU.
        bool has_unreliable() const { return !sequenced_ready_.empty() || !unordered_ready_.empty(); }

        static constexpr unsigned max_unreliable_burst = 4;
        unsigned unreliable_streak_ = 0; // Saturates even if the application drains only updates.
    };
} // namespace transport
