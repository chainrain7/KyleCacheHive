# 显式列出源文件（绝对路径），替代 aux_source_directory
set(src_common
        ${CMAKE_CURRENT_SOURCE_DIR}/util.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/logger.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/metrics.cpp
        CACHE INTERNAL "src/common 源文件列表")
