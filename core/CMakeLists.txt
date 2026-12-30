add_library(xiya_json_write STATIC json/src/json_write.c)
target_include_directories(xiya_json_write PUBLIC
    $<BUILD_INTERFACE:${XIYA_JSON_INCLUDE_DIR}>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_compile_features(xiya_json_write PUBLIC c_std_11)

set(XIYA_BUS_SOURCES
    ${XIYA_CORE_DIR}/bus/src/frame.c
    ${XIYA_CORE_DIR}/bus/src/bus_error.c
    ${XIYA_CORE_DIR}/bus/src/bus_net.c
    ${XIYA_CORE_DIR}/bus/src/bus_rpc.c
    ${XIYA_CORE_DIR}/bus/src/kernel/parser.c
    ${XIYA_CORE_DIR}/bus/src/kernel/message.c
    ${XIYA_CORE_DIR}/bus/src/kernel/policy.c
    ${XIYA_CORE_DIR}/bus/src/kernel/fair_queue.c
    ${XIYA_CORE_DIR}/bus/src/kernel/transport.c
    ${XIYA_CORE_DIR}/bus/src/kernel/budget.c
    ${XIYA_CORE_DIR}/bus/src/kernel/module_table.c
    ${XIYA_CORE_DIR}/bus/src/kernel/connection_table.c
    ${XIYA_CORE_DIR}/bus/src/kernel/route_table.c
    ${XIYA_CORE_DIR}/bus/src/kernel/reactor_queue.c
    ${XIYA_CORE_DIR}/bus/src/kernel/timer_wheel.c
    ${XIYA_CORE_DIR}/bus/src/kernel/session.c
    ${XIYA_CORE_DIR}/bus/src/kernel/registry.c
    ${XIYA_CORE_DIR}/bus/src/kernel/observation.c
    ${XIYA_CORE_DIR}/bus/src/kernel/transaction.c
    ${XIYA_CORE_DIR}/bus/src/kernel/flow.c
    ${XIYA_CORE_DIR}/bus/src/kernel/router.c
    ${XIYA_CORE_DIR}/bus/src/kernel/delivery.c
    ${XIYA_CORE_DIR}/bus/src/kernel/lifecycle.c
    ${XIYA_CORE_DIR}/bus/src/bus_hot.c
    ${XIYA_CORE_DIR}/bus/src/bus_shm.c
    ${XIYA_CORE_DIR}/bus/src/bus_out_pool.c
    ${XIYA_CORE_DIR}/bus/src/bus_conn_io.c
    ${XIYA_CORE_DIR}/bus/src/bus_listen.c
    ${XIYA_CORE_DIR}/bus/src/bus_reactor.c
    ${XIYA_CORE_DIR}/bus/src/bus_broker.c
    ${XIYA_CORE_DIR}/bus/src/bus_operation.c
    ${XIYA_CORE_DIR}/bus/src/bus_channel.c
    ${XIYA_CORE_DIR}/bus/src/bus_stream.c
    ${XIYA_CORE_DIR}/bus/src/bus_frame_msg.c)
if(XBUS_ENABLE_TRACE)
    list(APPEND XIYA_BUS_SOURCES ${XIYA_CORE_DIR}/bus/src/bus_trace.c)
endif()

add_library(xiya_bus STATIC ${XIYA_BUS_SOURCES})
if(XBUS_ENABLE_TRACE)
    target_compile_definitions(xiya_bus PUBLIC XBUS_ENABLE_TRACE=1)
endif()
target_include_directories(xiya_bus PUBLIC
    $<BUILD_INTERFACE:${XIYA_BUS_INCLUDE_DIR}>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(xiya_bus PUBLIC cjson xiya_json_write Threads::Threads)
target_compile_features(xiya_bus PUBLIC c_std_11 cxx_std_17)

add_library(xiya_json_template STATIC json/src/json_template.cpp)
target_include_directories(xiya_json_template PUBLIC
    $<BUILD_INTERFACE:${XIYA_JSON_INCLUDE_DIR}>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_compile_features(xiya_json_template PUBLIC cxx_std_17)

# 普通业务模块只需本地总线和 JSON，无需 MQTT、HTTP 或 TLS 网关。
add_library(xiya_bus_cpp STATIC
    bus/src/facade/async.cpp
    bus/src/facade/json_cache.cpp
    bus/src/facade/client.cpp
    bus/src/facade/module.cpp
    bus/src/facade/module_runner.cpp)
target_link_libraries(xiya_bus_cpp PUBLIC xiya_bus xiya_json_template)
target_compile_features(xiya_bus_cpp PUBLIC cxx_std_17)
