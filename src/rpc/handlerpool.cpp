#include "handlerpool.h"

#include <cstdlib>
#include <pthread.h>
#include <string>

#include "logger.h"
#include "metrics.h"

namespace {

// handler 线程数的环境变量（正整数才生效）
constexpr const char *kWorkerEnv = "KVRAFT_RPC_WORKERS";
// 默认线程数：进池的只有会阻塞的 handler（等共识的写、被注入延迟的请求），16 足够
constexpr int kDefaultThreads = 16;

int DefaultThreadCount() {
  const char *env = std::getenv(kWorkerEnv);
  if (env != nullptr) {
    const int n = atoi(env);
    if (n > 0) {
      return n;
    }
  }
  return kDefaultThreads;
}

// 指标登记一次（第一次用到时），之后无锁更新
kvmetrics::Gauge *QueuedGauge() {
  static kvmetrics::Gauge *gauge = kvmetrics::GetGauge("rpc_worker_queued");
  return gauge;
}
kvmetrics::Counter *ExceptionCounter() {
  static kvmetrics::Counter *counter = kvmetrics::GetCounter("rpc_handler_exceptions_total");
  return counter;
}

}  // namespace

HandlerPool::HandlerPool(int threadCount) {
  if (threadCount <= 0) {
    threadCount = DefaultThreadCount();
  }
  m_workers.reserve(static_cast<size_t>(threadCount));
  for (int i = 0; i < threadCount; ++i) {
    // 线程名方便排查时辨认（ps -L、top -H 里显示为 rpc-handler）
    m_workers.emplace_back([this]() {
      pthread_setname_np(pthread_self(), "rpc-handler");
      WorkerLoop();
    });
  }
  KVLOG_INFO("rpc handler pool started: threads=%d", threadCount);
}

HandlerPool::~HandlerPool() {
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_stopping = true;
  }
  m_cv.notify_all();
  for (auto &worker : m_workers) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}

void HandlerPool::Submit(Task task) {
  {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_tasks.push(std::move(task));
  }
  QueuedGauge()->Add(1);
  m_cv.notify_one();
}

size_t HandlerPool::Queued() const {
  std::lock_guard<std::mutex> lock(m_mutex);
  return m_tasks.size();
}

void HandlerPool::WorkerLoop() {
  while (true) {
    Task task;
    {
      std::unique_lock<std::mutex> lock(m_mutex);
      m_cv.wait(lock, [this] { return m_stopping || !m_tasks.empty(); });
      if (m_tasks.empty()) {
        return;  // 只会在停止且任务已清空时发生
      }
      task = std::move(m_tasks.front());
      m_tasks.pop();
    }
    QueuedGauge()->Add(-1);
    // handler 抛异常不能让工作线程退出（之后这个线程池就少一个线程，而且没有任何提示）
    try {
      task();
    } catch (const std::exception &e) {
      ExceptionCounter()->Inc();
      KVLOG_ERROR("rpc handler threw an exception: %s", e.what());
    } catch (...) {
      ExceptionCounter()->Inc();
      KVLOG_ERROR("rpc handler threw an unknown exception");
    }
  }
}
