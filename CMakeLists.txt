cmake_minimum_required(VERSION 3.16)
project(custom_connections LANGUAGES CXX)

add_library(packet_codec STATIC packet.cpp connection.cpp)
target_compile_features(packet_codec PUBLIC cxx_std_20)
target_include_directories(packet_codec PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

add_executable(custom_server examples/server.cpp)
target_link_libraries(custom_server PRIVATE packet_codec)

add_executable(custom_client examples/client.cpp)
target_link_libraries(custom_client PRIVATE packet_codec)

include(CTest)
if(BUILD_TESTING)
    add_executable(handshake_restart_test tests/handshake_restart_test.cpp)
    target_link_libraries(handshake_restart_test PRIVATE packet_codec)
    add_test(NAME handshake_restart COMMAND handshake_restart_test)
endif()
