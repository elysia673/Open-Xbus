cmake_minimum_required(VERSION 3.20)
project(xbus VERSION 2.4.0 LANGUAGES C CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(CTest)
find_package(Threads REQUIRED)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
option(XBUS_ENABLE_TRACE "Enable RPC event subscriptions" ON)
option(XBUS_BUILD_EXAMPLES "Build the local Device service and client" ON)
option(XBUS_NETWORK_TESTS "Run tests that bind UDP ports and filesystem sockets" OFF)

set(XIYA_CORE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/core")
set(XIYA_BUS_INCLUDE_DIR "${XIYA_CORE_DIR}/bus/include")
set(XIYA_JSON_INCLUDE_DIR "${XIYA_CORE_DIR}/json/include")

add_library(cjson STATIC third_party/cJSON/cJSON.c third_party/cJSON/cJSON_Utils.c)
target_include_directories(cjson PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/third_party/cJSON>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_libraries(cjson PUBLIC m)
endif()
add_subdirectory(core)
add_library(module_executor STATIC modules/module_executor.cpp)
target_include_directories(module_executor PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/modules/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(module_executor PUBLIC xiya_bus_cpp)

add_library(device STATIC modules/device.cpp modules/discovery.cpp)
target_include_directories(device PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/modules/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(device PUBLIC xiya_bus_cpp)
set(xbus_libraries xiya_bus xiya_bus_cpp xiya_json_template xiya_json_write module_executor device)
foreach(lib IN LISTS xbus_libraries)
    add_library(xbus::${lib} ALIAS ${lib})
endforeach()

if(XBUS_BUILD_EXAMPLES)
    add_executable(xbus-device examples/device/main.cpp)
    target_link_libraries(xbus-device PRIVATE xbus::device)
    add_executable(xbus-read examples/device/read.cpp)
    target_link_libraries(xbus-read PRIVATE xbus::xiya_bus_cpp)
    install(TARGETS xbus-device xbus-read RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
    install(FILES config/device.json DESTINATION ${CMAKE_INSTALL_DATADIR}/xbus/config)
endif()
if(BUILD_TESTING)
    add_subdirectory(tests)
endif()

install(TARGETS ${xbus_libraries} cjson
    EXPORT xbusTargets ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY core/bus/include/ core/json/include/ modules/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
install(FILES third_party/cJSON/cJSON.h third_party/cJSON/cJSON_Utils.h
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(FILES third_party/cJSON/LICENSE DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/xbus/cJSON)
install(FILES examples/module_sdk/CMakeLists.txt examples/module_sdk/main.cpp examples/module_sdk/client.cpp
    DESTINATION ${CMAKE_INSTALL_DATADIR}/xbus/examples/echo)
set(pkgdir "${CMAKE_INSTALL_LIBDIR}/cmake/xbus")
install(EXPORT xbusTargets NAMESPACE xbus:: DESTINATION ${pkgdir})
configure_package_config_file(cmake/xbusConfig.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/xbusConfig.cmake" INSTALL_DESTINATION "${pkgdir}")
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/xbusConfigVersion.cmake"
    VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/xbusConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/xbusConfigVersion.cmake" DESTINATION "${pkgdir}")
