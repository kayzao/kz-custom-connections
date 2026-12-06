cmake_minimum_required(VERSION 3.16) # minimum CMake version
project(custom_connections LANGUAGES CXX) # declares C++ project

# add_executable(packet_demo main.cpp packet.cpp) # defines exec "packet_demo" with source file "main.cpp"
# target_compile_features(packet_demo PRIVATE cxx_std_20) # requests C++ 20

# package into STATIC library (ie, SHARED/STATIC/MODULE/OBJECT)
add_library(packet_codec STATIC packet.cpp connection.cpp)
target_compile_features(packet_codec PUBLIC cxx_std_20)

add_executable(packet_demo main.cpp)
# PRIVATE: linking only for this target, PUBLIC: linking for this target and all targets that link to it, INTERFACE: linking only for targets that link to this target
target_link_libraries(packet_demo PRIVATE packet_codec) 

add_executable(receiver receiver.cpp)
target_link_libraries(receiver PRIVATE packet_codec)

add_executable(sender sender.cpp)
target_link_libraries(sender PRIVATE packet_codec)