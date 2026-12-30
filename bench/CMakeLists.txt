option(BENCH_ENET "Build the pinned ENet comparison adapter" OFF)
option(BENCH_GNS "Build the pinned GameNetworkingSockets comparison adapter" OFF)
option(BENCH_QUIC "Build the Picoquic stream and DATAGRAM comparison adapter" OFF)

if(BENCH_ENET OR BENCH_GNS OR BENCH_QUIC)
    enable_language(C)
endif()

# Compile timing hooks only into the benchmark's copy of the transport.
get_target_property(transport_sources udp_transport SOURCES)
list(TRANSFORM transport_sources PREPEND "${PROJECT_SOURCE_DIR}/")
add_library(bench_udp_transport STATIC ${transport_sources})
target_compile_features(bench_udp_transport PUBLIC cxx_std_20)
target_include_directories(bench_udp_transport PUBLIC "${PROJECT_SOURCE_DIR}")
target_compile_definitions(bench_udp_transport PUBLIC BENCH_UPDATE_TRACE TRANSPORT_UPDATE_RESERVE_BYTES=${UPDATE_RESERVE_BYTES})

add_executable(transport_bench main.cpp transport.cpp protocol.cpp workload.cpp adapters/custom.cpp adapters/tcp.cpp)
target_link_libraries(transport_bench PRIVATE bench_udp_transport)
target_include_directories(transport_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(transport_bench PRIVATE BENCH_BUILD_TYPE="$<CONFIG>")

add_executable(transport_rtt_step rtt_step.cpp)
target_link_libraries(transport_rtt_step PRIVATE udp_transport)

include(FetchContent)
if(BENCH_ENET)
    FetchContent_Declare(bench_enet
        GIT_REPOSITORY https://github.com/lsalzman/enet.git
        GIT_TAG v1.3.18
        GIT_SHALLOW TRUE)
    FetchContent_MakeAvailable(bench_enet)
    target_sources(transport_bench PRIVATE adapters/enet.cpp)
    target_include_directories(transport_bench PRIVATE "${bench_enet_SOURCE_DIR}/include")
    target_compile_definitions(transport_bench PRIVATE BENCH_HAVE_ENET)
    target_link_libraries(transport_bench PRIVATE enet)
endif()

if(BENCH_QUIC)
    set(PICOQUIC_FETCH_PTLS ON)
    set(BUILD_DEMO OFF)
    set(BUILD_HTTP OFF)
    set(BUILD_PQBENCH OFF)
    set(BUILD_LOGLIB OFF)
    set(BUILD_LOGREADER OFF)
    set(bench_picoquic_revision 1b3e5f584c43730151eddfc744121970e3ebdf85)
    FetchContent_Declare(bench_picoquic
        GIT_REPOSITORY https://github.com/private-octopus/picoquic.git
        GIT_TAG ${bench_picoquic_revision})
    FetchContent_MakeAvailable(bench_picoquic)
    target_sources(transport_bench PRIVATE adapters/quic.cpp)
    target_compile_definitions(transport_bench PRIVATE BENCH_HAVE_QUIC
        BENCH_PICOQUIC_REVISION="${bench_picoquic_revision}")
    target_link_libraries(transport_bench PRIVATE picoquic::picoquic-core)
endif()

if(BENCH_GNS)
    # Direct IP only. Keep relay and ICE setup outside the benchmark.
    set(ENABLE_ICE OFF CACHE BOOL "" FORCE)
    set(USE_STEAMWEBRTC OFF CACHE BOOL "" FORCE)
    set(BUILD_SHARED_LIB OFF CACHE BOOL "" FORCE)
    set(BUILD_STATIC_LIB ON CACHE BOOL "" FORCE)
    FetchContent_Declare(bench_gns
        GIT_REPOSITORY https://github.com/ValveSoftware/GameNetworkingSockets.git
        GIT_TAG v1.5.1
        GIT_SUBMODULES src/external/picojson
        GIT_SHALLOW TRUE)
    FetchContent_MakeAvailable(bench_gns)
    target_sources(transport_bench PRIVATE adapters/gns.cpp)
    target_compile_definitions(transport_bench PRIVATE BENCH_HAVE_GNS)
    target_link_libraries(transport_bench PRIVATE GameNetworkingSockets::static)
endif()

# Capture the source revision at configure time. The runner also records its checkout.
find_package(Git QUIET)
set(bench_revision unknown)
if(Git_FOUND)
    execute_process(COMMAND "${GIT_EXECUTABLE}" rev-parse HEAD
        WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
        RESULT_VARIABLE bench_git_result OUTPUT_VARIABLE bench_git_revision
        OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    if(bench_git_result EQUAL 0)
        set(bench_revision "${bench_git_revision}")
        execute_process(COMMAND "${GIT_EXECUTABLE}" status --porcelain --untracked-files=normal
            WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
            OUTPUT_VARIABLE bench_git_status ERROR_QUIET)
        if(bench_git_status)
            string(APPEND bench_revision "-dirty")
        endif()
    endif()
endif()
target_compile_definitions(transport_bench PRIVATE BENCH_BUILD_REVISION="${bench_revision}")

if(BUILD_TESTING)
    find_package(Python3 QUIET COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND)
        add_test(NAME benchmark_tcp_loopback COMMAND "${Python3_EXECUTABLE}"
            "${CMAKE_CURRENT_SOURCE_DIR}/tcp_test.py" "$<TARGET_FILE:transport_bench>")
        add_test(NAME benchmark_update_loopback COMMAND "${Python3_EXECUTABLE}"
            "${CMAKE_CURRENT_SOURCE_DIR}/update_test.py" "$<TARGET_FILE:transport_bench>")
        set_tests_properties(benchmark_tcp_loopback benchmark_update_loopback PROPERTIES TIMEOUT 45)
    endif()
endif()
