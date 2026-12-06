/* Tells compiler what args each function takes and returns */

#pragma once

#include <array>
#include <cstdint>

std::array<std::uint8_t, 4> encode_quad_in_arr(std::uint32_t sequence);
std::uint32_t decode_quad_in_arr(const std::array<std::uint8_t, 4>& bytes);