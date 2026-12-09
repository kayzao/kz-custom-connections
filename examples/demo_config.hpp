#pragma once

#include <chrono>
#include <cstdint>
#include <string_view>

namespace demo
{
    inline constexpr std::string_view loopback_ip = "127.0.0.1"; // Default to traffic within this machine.
    inline constexpr std::string_view any_local_ip = "0.0.0.0"; // Let the client route through any local interface.
    inline constexpr std::uint16_t server_port = 9000; // Both examples use the same UDP port.
    inline constexpr std::uint16_t ephemeral_port = 0; // Let the OS choose the client's source port.
    inline constexpr auto service_interval = std::chrono::seconds{1}; // Return periodically when no event arrives.
} // namespace demo
