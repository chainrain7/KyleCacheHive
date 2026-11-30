# 显式列出源文件（绝对路径），替代 aux_source_directory
set(src_raftClerk
        ${CMAKE_CURRENT_SOURCE_DIR}/clerk.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/raftServerRpcUtil.cpp
        CACHE INTERNAL "src/raftClerk 源文件列表")
