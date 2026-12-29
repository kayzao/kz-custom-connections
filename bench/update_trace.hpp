#pragma once

#include <chrono>
#include <cstdint>
#include <span>

// Benchmark-only observation points. Endpoint service and workload callbacks
// run on the same thread. No global registration in production builds.
namespace update_trace
{
using Time = std::chrono::steady_clock::time_point;
using Payload = std::span<const std::uint8_t>;
struct Observer
{
    virtual void submitted(std::uint32_t peer, Payload bytes, Time queued, Time sent) = 0;
    virtual void delivered(std::uint32_t peer, Payload bytes, Time received, Time ready, Time taken) = 0;
};
inline thread_local Observer *observer = nullptr;
inline thread_local Time received;
}
