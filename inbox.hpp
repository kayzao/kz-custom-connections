#pragma once

#include "packet.hpp"

#include <limits>

namespace transport
{
    /** Message ready for application delivery, with its receive-channel and packet metadata. */
    struct Delivery
    {
        Channel channel; ///< Channel that determined delivery and reliability behavior.
        Number packet_number; ///< Packet carrying this message.
        Bytes payload; ///< Owned message bytes transferred to the application.
    };

    // Owns the storage promised by reliable credit, plus a separately bounded unreliable queue.
    class Inbox
    {
    public:
        using SlotId = std::uint32_t;
        Inbox(std::size_t byte_capacity, std::size_t message_capacity);

        SlotId store_reliable(Channel channel, Number pn, std::span<const std::uint8_t> payload);
        void make_ready(SlotId slot);
        bool push_unreliable(Delivery delivery);
        void release(SlotId slot);
        std::optional<Delivery> take();
        bool empty() const { return ready_count_ == 0; }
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

        void compact();
        void push_ready(Ready ready);

        Bytes storage_;
        std::vector<Slot> slots_;
        std::vector<SlotId> free_slots_;
        std::vector<Ready> ready_;
        SlotId first_ = none;
        SlotId last_ = none;
        std::size_t end_ = 0;
        std::size_t ready_head_ = 0;
        std::size_t ready_count_ = 0;
        std::size_t unreliable_count_ = 0;
    };
} // namespace transport
