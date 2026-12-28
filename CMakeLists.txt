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

# Our own LSM tree. The store does not use it: it is kept to compare with RocksDB.
add_library(lsm
  bench/lsm/file.cc
  bench/lsm/log.cc
  bench/lsm/manifest.cc
  bench/lsm/metadata_store.cc
  bench/lsm/sorted_file.cc)
target_include_directories(lsm PUBLIC bench)
target_compile_options(lsm PRIVATE -Wall -Wextra -Wconversion -Werror)

enable_testing()
include(GoogleTest)
add_executable(lsm_test
  tests/lsm/manifest_test.cc
  tests/lsm/metadata_store_test.cc
  tests/lsm/sorted_file_test.cc)
target_compile_options(lsm_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(lsm_test PRIVATE lsm GTest::gtest_main Threads::Threads)
gtest_discover_tests(lsm_test)

option(OSTORE_BENCH "Build the benchmarks" OFF)
if(OSTORE_BENCH)
  add_executable(metadata_bench bench/metadata_bench.cc)
  target_compile_options(metadata_bench PRIVATE -Wall -Wextra -Werror)
  target_link_libraries(metadata_bench PRIVATE lsm rocksdb Threads::Threads)
endif()
