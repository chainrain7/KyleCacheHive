# 显式列出源文件（绝对路径），替代 aux_source_directory
set(src_raftCore
        ${CMAKE_CURRENT_SOURCE_DIR}/Persister.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/kvServer.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/kvSnapshot.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/raft.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/raftRpcUtil.cpp
        CACHE INTERNAL "src/raftCore 源文件列表")
