cmake_minimum_required(VERSION 3.16)
project(rate_limiter_gateway CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -Wpedantic)
find_package(Threads REQUIRED)

# Core library: header-only algorithms plus the Redis client.
add_library(ratelimiter src/redis_client.cpp)
target_include_directories(ratelimiter PUBLIC include)
target_link_libraries(ratelimiter PUBLIC Threads::Threads)

add_executable(gateway src/main.cpp)
target_link_libraries(gateway PRIVATE ratelimiter)

add_executable(bench bench/bench_main.cpp)
target_link_libraries(bench PRIVATE ratelimiter)

option(BUILD_TESTS "Build GoogleTest unit tests" ON)
if(BUILD_TESTS)
  include(FetchContent)
  FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz
  )
  FetchContent_MakeAvailable(googletest)
  enable_testing()
  add_executable(test_rate_limiter tests/test_rate_limiter.cpp)
  target_link_libraries(test_rate_limiter PRIVATE ratelimiter GTest::gtest_main)
  include(GoogleTest)
  gtest_discover_tests(test_rate_limiter)
endif()
