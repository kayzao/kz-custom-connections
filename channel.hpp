#pragma once

#include <cstdint>

/** Message-delivery mode encoded in the two channel bits of each DATA frame. */
enum class Channel : std::uint8_t
{
    ReliableOrdered = 0,       // Deliver reliable messages in sequence order.
    ReliableUnordered = 1,     // Deliver each reliable message once without waiting for gaps.
    UnreliableUnordered = 2,   // Deliver as received without retries or a message sequence.
    UnreliableSequenced = 3    // Deliver new messages and discard stale sequences.
};
