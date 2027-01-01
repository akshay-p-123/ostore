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

set(ROCKSDB rocksdb)
if(OSTORE_SANITIZE STREQUAL "thread")
  # Built for the data race checker by tools/dev/Dockerfile.
  set(ROCKSDB /opt/rocksdb-tsan/librocksdb.so)
endif()

# Installed by tools/dev/Dockerfile.
set(INSTALL_GTEST OFF)
add_subdirectory(/usr/src/googletest googletest EXCLUDE_FROM_ALL)

add_library(data
  src/data/data_file.cc
  src/data/file.cc
  src/data/record_file.cc)
target_include_directories(data PUBLIC src)
target_compile_options(data PRIVATE -Wall -Wextra -Wconversion -Werror)
target_link_libraries(data PUBLIC Threads::Threads PRIVATE xxhash)

# RocksDB is installed by tools/dev/Dockerfile.
add_library(metadata
  src/metadata/metadata_store.cc)
target_include_directories(metadata PUBLIC src)
target_compile_options(metadata PRIVATE -Wall -Wextra -Wconversion -Werror)
target_link_libraries(metadata PUBLIC data PRIVATE ${ROCKSDB})

add_library(store src/store/object_store.cc)
target_include_directories(store PUBLIC src)
target_compile_options(store PRIVATE -Wall -Wextra -Wconversion -Werror)
target_link_libraries(store PUBLIC data metadata)

# Boost's headers are installed by tools/dev/Dockerfile.
find_package(OpenSSL REQUIRED)
find_package(EXPAT REQUIRED)
add_library(http
  src/http/body.cc
  src/http/delete_objects.cc
  src/http/digest.cc
  src/http/s3_error.cc
  src/http/server.cc
  src/http/signature.cc)
target_include_directories(http PUBLIC src)
target_compile_options(http PRIVATE -Wall -Wextra -Wconversion -Werror)
target_link_libraries(http PUBLIC store PRIVATE EXPAT::EXPAT OpenSSL::Crypto)
if(OSTORE_SANITIZE STREQUAL "thread")
  # The data race checker does not understand memory fences. Without Asio's fences it still checks
  # everything, and would report any code that needs them.
  target_compile_definitions(http PRIVATE BOOST_ASIO_DISABLE_FENCED_BLOCK)
endif()

add_executable(ostore_server src/server_main.cc)
target_compile_options(ostore_server PRIVATE -Wall -Wextra -Wconversion -Werror)
target_link_libraries(ostore_server PRIVATE http)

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
add_executable(data_test
  tests/data/data_file_test.cc
  tests/data/record_file_test.cc)
target_compile_options(data_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(data_test PRIVATE data GTest::gtest_main)
gtest_discover_tests(data_test)

add_executable(metadata_test tests/metadata/metadata_store_test.cc)
target_compile_options(metadata_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(metadata_test PRIVATE metadata ${ROCKSDB} GTest::gtest_main)
gtest_discover_tests(metadata_test)

add_executable(store_test tests/store/object_store_test.cc)
target_compile_options(store_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(store_test PRIVATE store ${ROCKSDB} GTest::gtest_main)
gtest_discover_tests(store_test)

add_executable(http_test tests/http/server_test.cc)
target_compile_options(http_test PRIVATE -Wall -Wextra -Werror)
target_link_libraries(http_test PRIVATE http OpenSSL::Crypto GTest::gtest_main)
gtest_discover_tests(http_test)

add_test(NAME server_program
  COMMAND ${CMAKE_SOURCE_DIR}/tests/program/server_program_test.sh $<TARGET_FILE:ostore_server>)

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
  add_executable(put_bench bench/put_bench.cc)
  target_compile_options(put_bench PRIVATE -Wall -Wextra -Werror)
  target_link_libraries(put_bench PRIVATE http OpenSSL::Crypto)
  add_executable(stall_server bench/stall_server.cc)
  target_compile_options(stall_server PRIVATE -Wall -Wextra -Werror)
  target_link_libraries(stall_server PRIVATE http)
endif()
