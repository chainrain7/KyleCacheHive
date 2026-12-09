# 单元测试。开启方式：cmake -DKVRAFT_BUILD_TESTS=ON ..，然后 make、ctest（详见 tests/README.md）。
# GTest 没装在系统目录里时，用 -DCMAKE_PREFIX_PATH=<它的安装前缀>/usr 指过去
find_package(GTest 1.10 REQUIRED)
find_package(Threads REQUIRED)

# 测试程序不放进 bin/：regress.sh 会把 bin/ 整个拷到运行目录，那里只要集群用的那几个程序
set(TEST_OUTPUT_DIR ${PROJECT_BINARY_DIR}/tests)

# 公共依赖：整个项目编成的一个静态库 + 它用到的外部库（和 example 里的 raftCoreRun 一样显式列出）+ gtest。
# rpc_lib 里是 src/common 的 util.cpp（myAssert、DPrintf、format）和日志器、指标，skip_list_on_raft 自己不带它
#（测试自己提供 main，见 test_util.h 的 RunTests）。
# 每个测试文件单独一个可执行文件：一个测试崩了（断言失败是 exit(1)）不影响别的，
# 环境变量这类进程级的设置也互不干扰——日志器的级别、输出文件和指标登记表都是进程级的，所以它们也各占一个程序
set(TEST_LINK_LIBS skip_list_on_raft rpc_lib protobuf boost_serialization muduo_net muduo_base pthread dl GTest::gtest)

function(kvraft_add_test name)
  add_executable(${name} ${name}.cpp ${ARGN})
  set_target_properties(${name} PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${TEST_OUTPUT_DIR})
  target_link_libraries(${name} PRIVATE ${TEST_LINK_LIBS})
  add_test(NAME ${name} COMMAND ${name})
  # 涉及选举的用例要等真实的选举超时（300~500ms），机器很卡的时候会慢，超时给得宽一些
  set_tests_properties(${name} PROPERTIES LABELS unit TIMEOUT 600)
endfunction()

kvraft_add_test(skiplist_test)
kvraft_add_test(persister_test)
kvraft_add_test(serialization_test)
kvraft_add_test(rprintfault_test)
kvraft_add_test(logger_test)
kvraft_add_test(metrics_test)
kvraft_add_test(raft_test raft_test_harness.cpp)

# Raft 的定时器协程、applier 线程、写线程都是无限循环，Raft 对象构造出来就停不掉：
# raft_test 故意不回收它们（进程退出时由内核收走）。只对这个测试程序关掉 LeakSanitizer，其余的内存检查照常
set_tests_properties(raft_test PROPERTIES ENVIRONMENT "ASAN_OPTIONS=detect_leaks=0")

# 集群回归（scripts/regress.sh，12 个用例，约 4 分钟）默认不登记成 CTest 测试：
# 它和单元测试不是一个量级的东西，而且要独占机器（共用运行目录，还会 pkill 同名进程）。
# 需要一条命令跑全部的时候打开：cmake -DKVRAFT_CTEST_REGRESS=ON ..
option(KVRAFT_CTEST_REGRESS "Also register scripts/regress.sh (about 4 minutes) as a CTest test" OFF)
if(KVRAFT_CTEST_REGRESS)
  add_test(NAME regress COMMAND bash ${PROJECT_SOURCE_DIR}/scripts/regress.sh)
  set_tests_properties(regress PROPERTIES LABELS regress TIMEOUT 1200 RUN_SERIAL TRUE)
endif()
