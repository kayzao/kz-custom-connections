#include <cstdint> // provides fixed-width ints, for packet fields, platform agnostic
#include <iostream>
#include <iomanip>

int main() {
    std::uint32_t sequence = 0x01020304;

    // store in 4-byte array
    std::array<std::uint8_t, 4> arr{
        static_cast<std::uint8_t>((sequence >> 24) & 0xFF),  // only keeps last byte, FF
        static_cast<std::uint8_t>((sequence >> 16) & 0xFF),
        static_cast<std::uint8_t>((sequence >> 8) & 0xFF),
        static_cast<std::uint8_t>(sequence & 0xFF)
    };

    // hex tells cout to print in hex instead of base 10
    for (auto byte : arr) {
        std::cout << std::hex << std::setw(2) << std::setfill('0') << static_cast<unsigned int>(byte) << ' ';
    }
    std::cout << std::endl;

    std::uint32_t decoded = 
        (static_cast<std::uint32_t>(arr[0]) << 24) |
        (static_cast<std::uint32_t>(arr[1]) << 16) |
        (static_cast<std::uint32_t>(arr[2]) << 8) |
        static_cast<std::uint32_t>(arr[3]);

    std::cout << "decoded: 0x" << std::hex << decoded << '\n';

    // std::array<std::uint8_t, 4>
    // std::cout << sequence << "\n";
}