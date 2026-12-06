#include <array>
#include <cstdint>
#include <exception>
#include <iostream>

#include "connection.hpp"

int main() {
    try {
        Endpoint endpoint{0};
        const std::array<std::uint8_t, 2> payload{'h', 'i'};
        endpoint.send_to(9000, payload);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
