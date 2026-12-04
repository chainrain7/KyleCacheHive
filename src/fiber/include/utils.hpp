#ifndef __MONSOON_UTIL_H__
#define __MONSOON_UTIL_H__

#include <assert.h>
#include <cxxabi.h>
#include <execinfo.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>
#include <iostream>
#include <sstream>
#include <vector>

namespace monsoon {
pid_t GetThreadId();
u_int32_t GetFiberId();
// 获取当前启动的毫秒数
// 系统从启动到当前时刻的毫秒数
static uint64_t GetElapsedMS() {
  struct timespec ts = {0};
  clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
  return ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

// 将原始函数名解析为可读函数名
static std::string demangle(const char *str) {
  size_t size = 0;
  int status = 0;
  std::string rt;
  rt.resize(256);
  if (1 == sscanf(str, "%*[^(]%*[^_]%255[^)+]", &rt[0])) {
    // 解析函数
    char *v = abi::__cxa_demangle(&rt[0], nullptr, &size, &status);
    if (v) {
      std::string result(v);
      free(v);
      return result;
    }
  }
  // 解析失败，返回原始函数名
  if (1 == sscanf(str, "%255s", &rt[0])) {
    return rt;
  }
  return str;
}
// 获取当前线程的调用栈信息
static void Backtrace(std::vector<std::string> &bt, int size, int skip) {
  // 分配用于存储调用栈信息的数组
  void **array = (void **)malloc((sizeof(void *) * size));
  size_t s = ::backtrace(array, size);

  // 获取调用栈信息
  char **strings = backtrace_symbols(array, s);
  if (strings == NULL) {
    std::cout << "backtrace_synbols error" << std::endl;
    return;
  }
  // 解析每一个调用栈的信息，并将解析后的函数名添加到bt中
  for (size_t i = skip; i < s; ++i) {
    bt.push_back(demangle(strings[i]));
  }

  free(strings);
  free(array);
}

static std::string BacktraceToString(int size, int skip, const std::string &prefix) {
  std::vector<std::string> bt;
  Backtrace(bt, size, skip);
  std::stringstream ss;
  for (size_t i = 0; i < bt.size(); ++i) {
    ss << prefix << bt[i] << std::endl;
  }
  return ss.str();
}

// 断言处理：条件不成立就是致命错误——打印位置和调用栈后直接终止进程。
// 不能用 assert：Release（-DNDEBUG）下 assert 被编译掉，协程调度器的状态机出错后会带着损坏的状态继续运行
//（getcontext/swapcontext/epoll_ctl 失败后没有任何恢复手段）。用 abort 而不是 exit：exit 会跑静态对象的
// 析构，其中 IOManager 的析构又会调回 CondPanic。错误行以 "Error:" 开头，与 myAssert 一致，便于日志检索
static void CondPanic(bool condition, std::string err) {
  if (condition) {
    return;
  }
  std::cerr << "Error: [fiber] " << __FILE__ << ":" << __LINE__ << ": " << err << std::endl;
  std::cerr << "[backtrace]\n" << BacktraceToString(6, 3, "") << std::endl;
  std::cerr.flush();
  std::abort();
}
}  // namespace monsoon

#endif