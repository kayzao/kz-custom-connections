#include <cstdint> // provides fixed-width ints, for packet fields, platform agnostic
#include <iostream>

int main() {
    std::uint32_t sequence = 42;
    std::cout << sequence << "\n";
}