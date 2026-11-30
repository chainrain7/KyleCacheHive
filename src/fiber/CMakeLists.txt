# 显式列出源文件（绝对路径），替代 aux_source_directory
set(src_fiber
        ${CMAKE_CURRENT_SOURCE_DIR}/fd_manager.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/fiber.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/hook.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/iomanager.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/scheduler.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/thread.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/timer.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/utils.cpp
        CACHE INTERNAL "src/fiber 源文件列表")

add_library(fiber_lib ${src_fiber})
target_link_libraries(fiber_lib -ldl)
