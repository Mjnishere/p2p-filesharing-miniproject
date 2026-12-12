cmake_minimum_required(VERSION 3.16)
project(p2p_share VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug)
endif()

add_compile_options(-Wall -Wextra -Wpedantic)
# 64-bit file offsets for pread/pwrite/ftruncate even on 32-bit Linux
# (already the default on 64-bit Linux and on macOS).
add_compile_definitions(_FILE_OFFSET_BITS=64)

find_package(Threads REQUIRED)

# Core library: all reusable code goes here so programs and tests link it.
add_library(p2p_core
  src/version.cpp
  src/platform.cpp
  src/socket.cpp
  src/framing.cpp
  src/sha256.cpp
  src/file_io.cpp
  src/bitfield.cpp
  src/metainfo.cpp
  src/piece_transfer.cpp
  src/download_state.cpp
  src/parallel_download.cpp
  src/wire.cpp
  src/tcp_service.cpp
  src/tracker.cpp
  src/peer.cpp
  src/types.cpp
  src/discovery.cpp
  src/catalog.cpp
)
target_link_libraries(p2p_core PUBLIC Threads::Threads)
target_include_directories(p2p_core PUBLIC ${CMAKE_SOURCE_DIR}/include)

# Programs.
add_executable(p2p src/main.cpp)
target_link_libraries(p2p PRIVATE p2p_core)

add_executable(tcp_server src/tcp_server.cpp)
target_link_libraries(tcp_server PRIVATE p2p_core)

add_executable(tcp_client src/tcp_client.cpp)
target_link_libraries(tcp_client PRIVATE p2p_core)

add_executable(p2p_meta src/p2p_meta.cpp)
target_link_libraries(p2p_meta PRIVATE p2p_core)

add_executable(file_server src/file_server.cpp)
target_link_libraries(file_server PRIVATE p2p_core)

add_executable(file_client src/file_client.cpp)
target_link_libraries(file_client PRIVATE p2p_core)

add_executable(tracker src/tracker_main.cpp)
target_link_libraries(tracker PRIVATE p2p_core)

add_executable(peer src/peer_main.cpp)
target_link_libraries(peer PRIVATE p2p_core)

# Tests (plain C++, no external framework; run with ctest).
enable_testing()

add_executable(test_basics tests/test_basics.cpp)
target_link_libraries(test_basics PRIVATE p2p_core)
add_test(NAME basics COMMAND test_basics)

add_executable(test_framing tests/test_framing.cpp)
target_link_libraries(test_framing PRIVATE p2p_core Threads::Threads)
add_test(NAME framing COMMAND test_framing)

add_executable(test_sha256 tests/test_sha256.cpp)
target_link_libraries(test_sha256 PRIVATE p2p_core)
add_test(NAME sha256 COMMAND test_sha256)

add_executable(test_bitfield tests/test_bitfield.cpp)
target_link_libraries(test_bitfield PRIVATE p2p_core)
add_test(NAME bitfield COMMAND test_bitfield)

add_executable(test_metainfo tests/test_metainfo.cpp)
target_link_libraries(test_metainfo PRIVATE p2p_core)
add_test(NAME metainfo COMMAND test_metainfo)

add_executable(test_pieces tests/test_pieces.cpp)
target_link_libraries(test_pieces PRIVATE p2p_core Threads::Threads)
add_test(NAME pieces COMMAND test_pieces)

add_executable(test_wire tests/test_wire.cpp)
target_link_libraries(test_wire PRIVATE p2p_core)
add_test(NAME wire COMMAND test_wire)

add_executable(test_tracker tests/test_tracker.cpp)
target_link_libraries(test_tracker PRIVATE p2p_core Threads::Threads)
add_test(NAME tracker COMMAND test_tracker)

add_executable(test_parallel tests/test_parallel.cpp)
target_link_libraries(test_parallel PRIVATE p2p_core Threads::Threads)
add_test(NAME parallel COMMAND test_parallel)

add_executable(test_discovery tests/test_discovery.cpp)
target_link_libraries(test_discovery PRIVATE p2p_core Threads::Threads)
add_test(NAME discovery COMMAND test_discovery)

add_executable(test_network tests/test_network.cpp)
target_link_libraries(test_network PRIVATE p2p_core Threads::Threads)
add_test(NAME network COMMAND test_network)

add_executable(test_catalog tests/test_catalog.cpp)
target_link_libraries(test_catalog PRIVATE p2p_core Threads::Threads)
add_test(NAME catalog COMMAND test_catalog)
