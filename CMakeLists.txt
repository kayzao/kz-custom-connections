cmake_minimum_required(VERSION 3.16) # minimum CMake version
project(custom_connections LANGUAGES CXX) # declares C++ project

add_executable(packet_demo main.cpp) # defines exec "packet_demo" with source file "main.cpp"
target_compile_features(packet_demo PRIVATE cxx_std_20) # requests C++ 20