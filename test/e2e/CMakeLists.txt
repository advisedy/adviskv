# e2e_client 是真实集群测试的 C++ driver：起 SDK 客户端、记录操作历史、做节点探测。
find_package(nlohmann_json CONFIG REQUIRED)

add_executable(e2e_client
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/cases/linearizability_case.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_main.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_assert.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_context.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_case_util.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_kv_util.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_route_util.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_storage_test_util.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/driver/e2e_table_util.cpp
)

target_link_libraries(e2e_client PRIVATE
    adviskv_sdk
    nlohmann_json::nlohmann_json
)

target_include_directories(e2e_client PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/driver
    ${CMAKE_SOURCE_DIR}/src
)
