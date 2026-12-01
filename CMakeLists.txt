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

find_package(Threads REQUIRED)

# Core library: all reusable code goes here so programs and tests link it.
add_library(p2p_core
  src/version.cpp
  src/platform.cpp
  src/socket.cpp
  src/framing.cpp
  src/sha256.cpp
  src/file_transfer.cpp
)
target_include_directories(p2p_core PUBLIC ${CMAKE_SOURCE_DIR}/include)

# Programs.
add_executable(p2p src/main.cpp)
target_link_libraries(p2p PRIVATE p2p_core)

add_executable(tcp_server src/tcp_server.cpp)
target_link_libraries(tcp_server PRIVATE p2p_core)

add_executable(tcp_client src/tcp_client.cpp)
target_link_libraries(tcp_client PRIVATE p2p_core)

add_executable(file_server src/file_server.cpp)
target_link_libraries(file_server PRIVATE p2p_core)

add_executable(file_client src/file_client.cpp)
target_link_libraries(file_client PRIVATE p2p_core)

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

add_executable(test_file_transfer tests/test_file_transfer.cpp)
target_link_libraries(test_file_transfer PRIVATE p2p_core Threads::Threads)
add_test(NAME file_transfer COMMAND test_file_transfer)
