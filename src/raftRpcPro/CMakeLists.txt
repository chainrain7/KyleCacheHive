# 显式列出源文件（绝对路径），替代 aux_source_directory
set(src_raftRpcPro
        ${CMAKE_CURRENT_SOURCE_DIR}/kvServerRPC.pb.cc
        ${CMAKE_CURRENT_SOURCE_DIR}/persist.pb.cc
        ${CMAKE_CURRENT_SOURCE_DIR}/raftRPC.pb.cc
        CACHE INTERNAL "src/raftRpcPro 源文件列表")
