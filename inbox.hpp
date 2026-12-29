#pragma once

#include "packet.hpp"

#include <limits>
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

    // Owns the storage promised by reliable credit, plus a separately bounded unreliable queue.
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

        /** Replaces an unread sequenced snapshot in place. Other arrivals require a free unreliable entry. */
        bool push_unreliable(Delivery delivery);

        /**
         * Returns a reliable slot and its byte range to the pool.
         * The slot must have no remaining references in the ready queue after the current operation.
         */
        void release(SlotId slot);

        /**
         * Removes the oldest ready message and returns its owned payload, or returns no value if empty.
         * Copies reliable bytes out of the pool before releasing the slot. Moves unreliable bytes directly.
         */
        std::optional<Delivery> take();

        /** Returns whether the delivery queue is empty. Incomplete or blocked reliable messages can still occupy slots. */
        bool empty() const { return ready_count_ == 0; }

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
            SlotId previous = none; ///< Previous ready reliable slot, or the sentinel.
            SlotId following = none; ///< Next ready reliable slot, or the sentinel.
        };
        /** Ready queue item: a reliable-pool slot ID or an owned unreliable delivery. */
        using Ready = std::variant<SlotId, Delivery>;

        /** Packs live reliable payloads together to reclaim gaps while preserving their slot IDs. */
        void compact();

        /** Appends at the tail of the ready ring. The caller must ensure a queue entry is available. */
        void push_ready(Ready ready);

        Bytes storage_;
        // A linked list of live reliable slots, each with its offset and size in the storage_ pool.
        std::vector<Slot> slots_;
        // A stack of free slot IDs that can be reused for new reliable messages. The caller must ensure a slot is available before popping.
        std::vector<SlotId> free_slots_;
        // A ring buffer of ready messages, each either a reliable slot ID or an owned unreliable delivery.
        std::vector<Ready> ready_;
        SlotId first_ = none;
        SlotId last_ = none;
        std::size_t end_ = 0;
        std::size_t ready_head_ = 0;
        std::size_t ready_count_ = 0;
        std::size_t unreliable_count_ = 0;
        std::optional<std::size_t> pending_sequenced_; // Ring index of the unread sequenced delivery.
    };
} // namespace transport
