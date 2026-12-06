/* Tells compiler what args each function takes and returns */

#pragma once

#include <array>
#include <cstdint>
#include <vector>

std::vector<std::uint8_t> encode_quad_in_arr(std::uint32_t sequence);
std::uint32_t decode_quad_in_arr(const std::vector<std::uint8_t>& bytes);