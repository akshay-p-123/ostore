cmake_minimum_required(VERSION 3.28)
project(ostore LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
find_package(Threads REQUIRED)

# For example "address,undefined" or "thread". Applies to GoogleTest too.
set(OSTORE_SANITIZE "" CACHE STRING "GCC sanitizers to build with")
if(OSTORE_SANITIZE)
  add_compile_options(-fsanitize=${OSTORE_SANITIZE} -fno-sanitize-recover=all -g)
  add_link_options(-fsanitize=${OSTORE_SANITIZE})
endif()

# Installed by tools/dev/Dockerfile.
set(INSTALL_GTEST OFF)
add_subdirectory(/usr/src/googletest googletest EXCLUDE_FROM_ALL)

add_library(metadata
  src/metadata/file.cc
  src/metadata/log.cc
  src/metadata/manifest.cc
  src/metadata/metadata_store.cc
  src/metadata/sorted_file.cc)
target_include_directories(metadata PUBLIC src)
target_compile_options(metadata PRIVATE -Wall -Wextra -Wconversion -Werror)

enable_testing()
include(GoogleTest)
add_executable(metadata_test
  tests/metadata/manifest_test.cc
  tests/metadata/metadata_store_test.cc
  tests/metadata/sorted_file_test.cc)
target_compile_options(metadata_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(metadata_test PRIVATE metadata GTest::gtest_main Threads::Threads)
gtest_discover_tests(metadata_test)

# Benchmarks. They need RocksDB, which the store itself does not use.
option(OSTORE_BENCH "Build the benchmarks" OFF)
if(OSTORE_BENCH)
  add_executable(metadata_bench bench/metadata_bench.cc)
  target_compile_options(metadata_bench PRIVATE -Wall -Wextra -Werror)
  target_link_libraries(metadata_bench PRIVATE metadata rocksdb Threads::Threads)
endif()
