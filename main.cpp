#include <cstdint> // provides fixed-width ints, for packet fields, platform agnostic
#include <iostream>
#include <iomanip>
#include <array>

#include "packet.hpp"

int main() {
    std::uint32_t sequence = 0x01020304;

    // store in 4-byte array

    auto converted_arr = encode_quad_in_arr(sequence);
    for (auto byte : converted_arr) {
        std::cout << std::hex << std::setw(2) << std::setfill('0') << static_cast<unsigned int>(byte) << ' ';
    }

    auto decoded = decode_quad_in_arr(converted_arr);
    std::cout << "decoded: 0x" << std::hex << decoded << '\n';

    

    // hex tells cout to print in hex instead of base 10
    // for (auto byte : arr) {
    //     std::cout << std::hex << std::setw(2) << std::setfill('0') << static_cast<unsigned int>(byte) << ' ';
    // }
    // std::cout << std::endl;

}