cmake_minimum_required(VERSION 3.20)
project(task_queue_tcp VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(queue_wire STATIC src/net.cpp src/protocol.cpp)
if(WIN32)
    target_compile_definitions(queue_wire PUBLIC WIN32_LEAN_AND_MEAN NOMINMAX)
    target_link_libraries(queue_wire PUBLIC ws2_32)
endif()

add_executable(queue_server src/server.cpp)
target_link_libraries(queue_server PRIVATE queue_wire Threads::Threads)

add_executable(queue_client src/client.cpp)
target_link_libraries(queue_client PRIVATE queue_wire)

foreach(target IN ITEMS queue_wire queue_server queue_client)
    if(MSVC)
        target_compile_options(${target} PRIVATE /W4)
    elseif(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    endif()
endforeach()

include(CTest)
if(BUILD_TESTING)
    find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)
    add_test(NAME queue_integration
             COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/integration.py"
                     "$<TARGET_FILE:queue_server>" "$<TARGET_FILE:queue_client>")
    set_tests_properties(queue_integration PROPERTIES TIMEOUT 60)
endif()
