# 设置cmake的最低版本和项目名称
cmake_minimum_required(VERSION 3.22)
project(KyleCacheHive)






set(CMAKE_CXX_STANDARD 20)
# 全局编译告警选项，无 -Werror，不阻塞构建
add_compile_options(-Wall -Wextra)
# 构建类型可配：默认 Release，可用 -DCMAKE_BUILD_TYPE=Debug 覆盖
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

# 调试日志开关：打开之后各处的 DPrintf（现在是 KVLOG_DEBUG）才编进程序，默认关闭；压测必须保持关闭。
# 运行时的最低输出级别由环境变量 KVRAFT_LOG_LEVEL 决定（debug / info / warn / error），见 src/common/include/logger.h
option(KVRAFT_DEBUG "Enable verbose raft/kvserver debug logging" OFF)
if(KVRAFT_DEBUG)
  add_compile_definitions(KVRAFT_DEBUG=1)
endif()

# 协程库（src/fiber）自己的调试打印：都在热路径上（每触发一次定时器都会打印），默认不编进去
option(KVRAFT_FIBER_DEBUG "Enable the fiber library's own debug prints" OFF)
if(KVRAFT_FIBER_DEBUG)
  add_compile_definitions(KVRAFT_FIBER_DEBUG=1)
endif()

# 消毒器（CMake 选项 KVRAFT_SANITIZE，默认留空 = 不开）：address 查内存错误，thread 查数据竞争。
# 开了之后程序慢好几倍、占内存也多，所以不要和普通构建共用构建目录，例如：
#   cmake -DKVRAFT_SANITIZE=address -DKVRAFT_BUILD_TESTS=ON -S . -B build-asan
# 必须写在下面的 add_subdirectory 之前：只对之后定义的 target 生效
set(KVRAFT_SANITIZE "" CACHE STRING "Sanitizer to build with: address, thread, or empty (off)")
if(KVRAFT_SANITIZE)
  if(NOT KVRAFT_SANITIZE MATCHES "^(address|thread)$")
    message(FATAL_ERROR "KVRAFT_SANITIZE 只能是 address、thread 或者留空，现在是：${KVRAFT_SANITIZE}")
  endif()
  add_compile_options(-fsanitize=${KVRAFT_SANITIZE} -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=${KVRAFT_SANITIZE})
endif()

# 设置项目可执行文件输出的路径
set(EXECUTABLE_OUTPUT_PATH ${PROJECT_SOURCE_DIR}/bin)
# 设置项目库文件输出的路径
set(LIBRARY_OUTPUT_PATH ${PROJECT_SOURCE_DIR}/lib)

# 设置项目编译头文件搜索路径 -I
# 目前可能存在路径污染的问题，需要进一步解决
include_directories(${PROJECT_SOURCE_DIR}/src/common/include)
include_directories(${PROJECT_SOURCE_DIR}/src/fiber/include)
include_directories(${PROJECT_SOURCE_DIR}/src/rpc/include)
include_directories(${PROJECT_SOURCE_DIR}/example)
include_directories(${PROJECT_SOURCE_DIR}/src/raftCore/include)
include_directories(${PROJECT_SOURCE_DIR}/src/raftRpcPro/include)
include_directories(${PROJECT_SOURCE_DIR}/src/raftClerk/include)
include_directories(${PROJECT_SOURCE_DIR}/src/skipList/include)


# 设置项目库文件搜索路径 -L
link_directories(${PROJECT_SOURCE_DIR}/lib)

# src包含了所有的相关代码
add_subdirectory(src)
# example包含了使用的示例代码
add_subdirectory(example)

add_library(skip_list_on_raft STATIC ${src_rpc} ${src_fiber} ${src_raftCore} ${src_raftRpcPro})
target_link_libraries(skip_list_on_raft muduo_net muduo_base pthread dl)

# 单元测试（CMake 选项 KVRAFT_BUILD_TESTS，默认关闭）：依赖 GTest，见 tests/README.md
option(KVRAFT_BUILD_TESTS "Build unit tests (requires GTest)" OFF)
if(KVRAFT_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
# 添加格式化目标 start
# from : https://blog.csdn.net/guotianqing/article/details/121661067

add_custom_target(format
        COMMAND bash ${PROJECT_SOURCE_DIR}/format.sh
        WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
        COMMAND echo "format done!"
)


# 添加格式化目标 end