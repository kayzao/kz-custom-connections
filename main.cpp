#include <cstdint> // provides fixed-width ints, for packet fields, platform agnostic
#include <iostream>
#include <iomanip>
#include <array>
#include <cstring>

#include "packet.hpp"
#include "connection.hpp"

int main() {
    std::uint32_t sequence = 0x01020304;

    // store in 4-byte array
    auto payload = encode_quad_in_arr(sequence);

    char const * hi = "hi";

    payload.push_back(hi[0]);
    payload.push_back(hi[1]);

    std::cout << "sending payload: ";

    for (auto byte : payload) {
        std::cout << std::hex << std::setw(2) << std::setfill('0') << static_cast<unsigned int>(byte) << ' ';
    }
    std::cout << std::endl;

    Endpoint endpoint(9001);


    // receive side
    if (payload.size() <= 4) {
        std::cerr << "No payload" << std::endl;
        return 1;
    }

    auto decoded_quad = decode_quad_in_arr(payload);
    std::cout << "decoded_quad: 0x" << std::hex << decoded_quad << '\n';
    
    char buf[1000];
    const auto body_size = payload.size() - 4;

    if (body_size >= sizeof(buf)) {
        std::cerr << "Payload too large for buf\n";
        return 1;
    }

    std::memcpy(buf, payload.data() + 4, body_size);
    buf[body_size] = '\0';
    std::cout << "payload: " << buf << std::endl;

}