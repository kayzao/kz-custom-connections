enable_language(C)
find_package(ZLIB REQUIRED)

set(cube_source "${CUBE2_SOURCE_DIR}/src")
if(NOT EXISTS "${cube_source}/fpsgame/game.h" OR NOT EXISTS "${cube_source}/enet/include/enet/enet.h")
    message(FATAL_ERROR "CUBE2_SOURCE_DIR must point to a Cube 2: Sauerbraten checkout")
endif()

set(enet_source "${cube_source}/enet")
add_library(cube2_enet STATIC
    "${enet_source}/callbacks.c" "${enet_source}/compress.c" "${enet_source}/host.c"
    "${enet_source}/list.c" "${enet_source}/packet.c" "${enet_source}/peer.c"
    "${enet_source}/protocol.c" "${enet_source}/unix.c")
target_include_directories(cube2_enet PUBLIC "${enet_source}/include")
target_compile_definitions(cube2_enet PRIVATE HAS_FCNTL HAS_POLL HAS_GETADDRINFO HAS_GETNAMEINFO
    HAS_INET_PTON HAS_INET_NTOP HAS_MSGHDR_FLAGS HAS_SOCKLEN_T)

add_library(cube2_transport STATIC transport.cpp "${PROJECT_SOURCE_DIR}/bench/adapters/tcp.cpp")
target_include_directories(cube2_transport PRIVATE "${PROJECT_SOURCE_DIR}/bench")
target_link_libraries(cube2_transport PUBLIC cube2_enet PRIVATE udp_transport)
target_compile_features(cube2_transport PRIVATE cxx_std_20)

function(cube_engine_target target)
    target_include_directories(${target} PRIVATE
        "${cube_source}/shared" "${cube_source}/engine" "${cube_source}/fpsgame")
    target_compile_options(${target} PRIVATE -fsigned-char)
    target_link_libraries(${target} PRIVATE cube2_transport ZLIB::ZLIB)
    set_target_properties(${target} PROPERTIES CXX_STANDARD 14 CXX_STANDARD_REQUIRED YES)
endfunction()

set(engine_server "${cube_source}/engine/server.cpp")
set_source_files_properties("${engine_server}" PROPERTIES
    COMPILE_OPTIONS "-include;${CMAKE_CURRENT_SOURCE_DIR}/remap.hpp")

add_executable(cube2_server "${engine_server}"
    "${cube_source}/shared/crypto.cpp" "${cube_source}/shared/stream.cpp" "${cube_source}/shared/tools.cpp"
    "${cube_source}/engine/command.cpp" "${cube_source}/engine/worldio.cpp"
    "${cube_source}/fpsgame/entities.cpp" "${cube_source}/fpsgame/server.cpp")
cube_engine_target(cube2_server)
target_compile_definitions(cube2_server PRIVATE STANDALONE)

add_executable(cube2_game_trial game_trial.cpp "${cube_source}/shared/tools.cpp")
cube_engine_target(cube2_game_trial)
target_compile_definitions(cube2_game_trial PRIVATE STANDALONE)
if(APPLE)
    target_link_options(cube2_game_trial PRIVATE "LINKER:-dead_strip")
else()
    target_compile_options(cube2_game_trial PRIVATE -ffunction-sections)
    target_link_options(cube2_game_trial PRIVATE "LINKER:--gc-sections")
endif()

# The trial uses the standard C++ library's placement new/delete definitions.
# Cube's own declarations are retained in the unmodified engine sources.
set(trial_headers "${CMAKE_CURRENT_BINARY_DIR}/trial-headers")
file(COPY "${cube_source}/shared/" DESTINATION "${trial_headers}" FILES_MATCHING PATTERN "*.h")
file(READ "${cube_source}/shared/tools.h" cube_tools)
string(REGEX REPLACE "inline void [^\n]*operator (new|delete)[^\n]*\n" "" cube_tools "${cube_tools}")
file(WRITE "${trial_headers}/tools.h" "${cube_tools}")
target_include_directories(cube2_game_trial BEFORE PRIVATE "${trial_headers}")

option(CUBE2_BUILD_CLIENT "Build the graphical Sauerbraten client" OFF)
set(CUBE2_SDL_FRAMEWORK_DIR "" CACHE PATH "Directory containing matching macOS SDL2 frameworks")
if(CUBE2_BUILD_CLIENT)
    set(client_sources
        shared/crypto.cpp shared/geom.cpp shared/glemu.cpp shared/stream.cpp shared/tools.cpp shared/zip.cpp
        engine/3dgui.cpp engine/bih.cpp engine/blend.cpp engine/blob.cpp engine/client.cpp
        engine/command.cpp engine/console.cpp engine/cubeloader.cpp engine/decal.cpp engine/dynlight.cpp
        engine/glare.cpp engine/grass.cpp engine/lightmap.cpp engine/main.cpp engine/material.cpp
        engine/menus.cpp engine/movie.cpp engine/normal.cpp engine/octa.cpp engine/octaedit.cpp
        engine/octarender.cpp engine/physics.cpp engine/pvs.cpp engine/rendergl.cpp engine/rendermodel.cpp
        engine/renderparticles.cpp engine/rendersky.cpp engine/rendertext.cpp engine/renderva.cpp
        engine/server.cpp engine/serverbrowser.cpp engine/shader.cpp engine/shadowmap.cpp engine/sound.cpp
        engine/texture.cpp engine/water.cpp engine/world.cpp engine/worldio.cpp
        fpsgame/ai.cpp fpsgame/client.cpp fpsgame/entities.cpp fpsgame/fps.cpp fpsgame/monster.cpp
        fpsgame/movable.cpp fpsgame/render.cpp fpsgame/scoreboard.cpp fpsgame/server.cpp
        fpsgame/waypoint.cpp fpsgame/weapon.cpp)
    list(TRANSFORM client_sources PREPEND "${cube_source}/")
    # Route only the periodic position bundle through the replaceable snapshot lane.
    # The immediate position sends and server relay batches use the regular path.
    set(engine_client "${cube_source}/engine/client.cpp")
    set(game_client "${cube_source}/fpsgame/client.cpp")
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${engine_client}" "${game_client}")
    file(READ "${engine_client}" engine_code)
    set(engine_overlay "${CMAKE_CURRENT_BINARY_DIR}/engine-client.cpp")
    file(WRITE "${engine_overlay}" "${engine_code}" [=[

void cube_send_client_snapshot(ENetPacket *packet)
{
    if(curpeer) cube_peer_send_snapshot(curpeer, packet);
    else localclienttoserver(0, packet);
}
]=])
    set_source_files_properties("${engine_overlay}" PROPERTIES
        COMPILE_OPTIONS "-include;${CMAKE_CURRENT_SOURCE_DIR}/remap.hpp")

    file(READ "${game_client}" game_code)
    set(periodic_send "                sendclientpacket(q.finalize(), 0);
                break;")
    string(FIND "${game_code}" "${periodic_send}" periodic_offset)
    if(periodic_offset EQUAL -1)
        message(FATAL_ERROR "Could not identify the periodic position send in Cube 2's FPS client")
    endif()
    string(REPLACE "${periodic_send}" "                cube_send_client_snapshot(q.finalize());
                break;"
        game_code "${game_code}")
    set(game_overlay "${CMAKE_CURRENT_BINARY_DIR}/fps-client.cpp")
    file(WRITE "${game_overlay}" "${game_code}")
    set_source_files_properties("${game_overlay}" PROPERTIES
        COMPILE_OPTIONS "-include;${CMAKE_CURRENT_SOURCE_DIR}/transport.hpp")

    list(REMOVE_ITEM client_sources "${engine_client}" "${game_client}")
    add_executable(cube2_client ${client_sources} "${engine_overlay}" "${game_overlay}")
    cube_engine_target(cube2_client)
    find_package(OpenGL REQUIRED)
    target_link_libraries(cube2_client PRIVATE OpenGL::GL)
    if(APPLE AND CUBE2_SDL_FRAMEWORK_DIR)
        foreach(framework SDL2 SDL2_image SDL2_mixer)
            set(bundle "${CUBE2_SDL_FRAMEWORK_DIR}/${framework}.framework")
            target_include_directories(cube2_client PRIVATE "${bundle}/Headers")
            target_link_libraries(cube2_client PRIVATE "${bundle}")
        endforeach()
        set_target_properties(cube2_client PROPERTIES BUILD_RPATH "${CUBE2_SDL_FRAMEWORK_DIR}")
    else()
        find_package(PkgConfig REQUIRED)
        pkg_check_modules(CUBE2_SDL REQUIRED IMPORTED_TARGET sdl2 SDL2_image SDL2_mixer)
        target_link_libraries(cube2_client PRIVATE PkgConfig::CUBE2_SDL)
    endif()
    if(NOT APPLE)
        find_package(X11 REQUIRED)
        target_link_libraries(cube2_client PRIVATE X11::X11)
    endif()
endif()
