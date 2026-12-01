add_executable(bench_client
    ${CMAKE_CURRENT_SOURCE_DIR}/bench_client.cpp
)

target_link_libraries(bench_client PRIVATE
    adviskv_sdk
)

target_include_directories(bench_client PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/src
)
