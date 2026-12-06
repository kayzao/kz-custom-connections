cmake_minimum_required(VERSION 3.16)
project(custom_connections LANGUAGES CXX)

add_executable(packet_demo main.cpp)
target_compile_features(packet_demo PRIVATE cxx_std_20)