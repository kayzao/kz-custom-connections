cmake_minimum_required(VERSION 3.16)
project(custom_connections LANGUAGES CXX)

set(UPDATE_RESERVE_BYTES 256 CACHE STRING "Congestion window bytes held back from reliable traffic")
if(NOT UPDATE_RESERVE_BYTES MATCHES "^(0|[1-9][0-9]*)$" OR UPDATE_RESERVE_BYTES GREATER 1200)
    message(FATAL_ERROR "UPDATE_RESERVE_BYTES must be an integer from 0 through 1200")
endif()

add_library(udp_transport STATIC
    packet.cpp
    inbox.cpp
    recovery.cpp
    peer.cpp
    peer_receive.cpp
    peer_send.cpp
    connection.cpp
)
target_compile_definitions(udp_transport PUBLIC TRANSPORT_UPDATE_RESERVE_BYTES=${UPDATE_RESERVE_BYTES})
target_compile_features(udp_transport PUBLIC cxx_std_20)
target_include_directories(udp_transport PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

add_executable(custom_server examples/server.cpp)
target_link_libraries(custom_server PRIVATE udp_transport)

add_executable(custom_client examples/client.cpp)
target_link_libraries(custom_client PRIVATE udp_transport)

add_executable(simple_server examples/simple_server.cpp)
target_link_libraries(simple_server PRIVATE udp_transport)

add_executable(simple_client examples/simple_client.cpp)
target_link_libraries(simple_client PRIVATE udp_transport)

include(CTest)
if(BUILD_TESTING)
    add_executable(transport_test tests/transport_test.cpp)
    target_link_libraries(transport_test PRIVATE udp_transport)
    add_test(NAME transport_simulation COMMAND transport_test)

    add_executable(socket_test tests/socket_test.cpp)
    target_link_libraries(socket_test PRIVATE udp_transport)
    add_test(NAME transport_loopback COMMAND socket_test)
endif()

option(BUILD_BENCHMARKS "Build the transport benchmark harness" OFF)
if(BUILD_BENCHMARKS)
    add_subdirectory(bench)
endif()

set(CUBE2_SOURCE_DIR "" CACHE PATH "Cube 2: Sauerbraten checkout for the optional transport comparison")
if(CUBE2_SOURCE_DIR)
    add_subdirectory(cube2)
endif()
