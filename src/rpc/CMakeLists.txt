# 显式列出源文件（绝对路径），替代 aux_source_directory
# 注意：common 需先于 rpc 处理（src/CMakeLists.txt 的 add_subdirectory 顺序），${src_common} 在此可见
set(src_rpc
        ${CMAKE_CURRENT_SOURCE_DIR}/mprpcchannel.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/mprpcconfig.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/mprpccontroller.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/handlerpool.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/rpcprovider.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/rpcheader.pb.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/rprintfault.cpp
        CACHE INTERNAL "src/rpc 源文件列表")

add_library(rpc_lib ${src_rpc} ${src_common})
target_link_libraries(rpc_lib boost_serialization)
