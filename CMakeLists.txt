cmake_minimum_required(VERSION 3.16)

project(thpool
    VERSION 0.1.0
    DESCRIPTION "A small pthread-based C thread pool"
    LANGUAGES C
)

add_library(thpool STATIC src/thpool.c)
add_library(thpool::thpool ALIAS thpool)

target_compile_features(thpool PUBLIC c_std_11)
target_include_directories(thpool
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

find_package(Threads REQUIRED)
target_link_libraries(thpool PUBLIC Threads::Threads)

if(MSVC)
    target_compile_options(thpool PRIVATE /W4 /permissive-)
else()
    target_compile_options(thpool PRIVATE -Wall -Wextra -Wpedantic)
endif()

include(CTest)

if(BUILD_TESTING)
    add_executable(test_thpool tests/test_thpool.c)
    target_link_libraries(test_thpool PRIVATE thpool::thpool)

    if(MSVC)
        target_compile_options(test_thpool PRIVATE /W4 /permissive-)
    else()
        target_compile_options(test_thpool PRIVATE -Wall -Wextra -Wpedantic)
    endif()

    add_test(NAME thpool_tests COMMAND test_thpool)
    set_tests_properties(thpool_tests PROPERTIES TIMEOUT 10)
endif()
