// 单元测试公用的小工具：临时目录、文件读写、带超时的轮询、所有测试程序共用的 main
#ifndef KVRAFT_TESTS_TEST_UTIL_H
#define KVRAFT_TESTS_TEST_UTIL_H

#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"

// 所有测试程序共用的小工具放在一起：临时目录、文件读写、带超时的轮询、所有测试程序共用的 main
namespace rafttest {

// 这次运行的全部临时目录所在的根目录（/tmp/kvraft-<进程号>）。
// 死亡测试的子进程会重新执行一遍测试程序：它沿用父进程通过环境变量传下来的根目录，
// 这样子进程里建的目录也在父进程的根目录下面，父进程最后能一次删干净
inline const std::string& TestTmpRoot() {
  static const std::string root = []() {
    const char* inherited = ::getenv("KVRAFT_TEST_TMP_ROOT");
    if (inherited != nullptr && *inherited != '\0') {
      return std::string(inherited);
    }
    std::string mine = "/tmp/kvraft-" + std::to_string(::getpid());
    ::setenv("KVRAFT_TEST_TMP_ROOT", mine.c_str(), 1);
    return mine;
  }();
  return root;
}

// 测试专用的临时目录：构造时建好，析构时（removeOnDestruct 为 true）连同里面的东西一起删掉。
// 同一个测试程序里的多个用例各用一个，互不干扰
class TempDir {
 public:
  explicit TempDir(const std::string& tag, bool removeOnDestruct = true) : remove_(removeOnDestruct) {
    static std::atomic<int> counter{0};
    path_ = TestTmpRoot() + "/" + tag + "-" + std::to_string(counter.fetch_add(1));
    std::filesystem::create_directories(path_);
  }
  ~TempDir() {
    if (remove_) {
      Remove();
    }
  }
  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;

  const std::string& path() const { return path_; }
  void Remove() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }

 private:
  bool remove_;
  std::string path_;
};

// 给"后台线程一直活着"的测试程序（raft_tests）用：目录不随用例结束而删——线程还在用它，删了之后
// 它要新建文件就会失败。等全部用例跑完再调 RemoveAllTempDirs() 统一删
inline std::unique_ptr<TempDir> KeepTempDir(const std::string& tag) {
  return std::make_unique<TempDir>(tag, /*removeOnDestruct=*/false);
}

inline void RemoveAllTempDirs() {
  std::error_code ec;
  std::filesystem::remove_all(TestTmpRoot(), ec);  // 连同死亡测试的子进程留下的目录
}

inline std::string ReadFile(const std::string& path) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (f == nullptr) {
    return std::string();
  }
  std::string content;
  char buf[1 << 16];
  size_t n;
  while ((n = std::fread(buf, 1, sizeof(buf), f)) > 0) {
    content.append(buf, n);
  }
  std::fclose(f);
  return content;
}

// 覆盖写（文件不存在就建）
inline void WriteFile(const std::string& path, const std::string& content) {
  FILE* f = std::fopen(path.c_str(), "wb");
  ASSERT_NE(f, nullptr) << "打不开文件 " << path;
  ASSERT_EQ(std::fwrite(content.data(), 1, content.size(), f), content.size());
  std::fclose(f);
}

inline bool FileExists(const std::string& path) {
  struct stat st {};
  return ::stat(path.c_str(), &st) == 0;
}

// 轮询直到 predicate 返回 true；超时返回 false。每 10ms 看一次
template <class Predicate>
bool WaitFor(Predicate predicate, int timeoutMs) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  for (;;) {
    if (predicate()) {
      return true;
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}

// 所有测试程序共用的 main。beforeRun 在 gtest 解析完命令行之后、跑用例之前执行，给需要做进程级准备的程序用
//（rprintfault_tests 要先设环境变量，raft_tests 要在结束时直接退出）
inline int RunTests(int argc, char** argv, const std::function<void()>& beforeRun = nullptr) {
  ::testing::InitGoogleTest(&argc, argv);
  // 死亡测试用 threadsafe 风格：子进程重新执行测试程序、只跑到那条死亡语句。
  // 默认的 fast 风格是直接 fork，父进程里别的线程此刻持有的锁在子进程里永远不会释放
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  if (beforeRun) {
    beforeRun();
  }
  return RUN_ALL_TESTS();
}

}  // namespace rafttest

#endif  // KVRAFT_TESTS_TEST_UTIL_H
