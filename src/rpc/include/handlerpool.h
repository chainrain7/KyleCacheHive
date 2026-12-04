#pragma once

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

// RPC handler 的工作线程池。handler 默认在收包的网络线程里直接执行；只有会长时间阻塞的 handler
// 通过 RpcProvider::DeferToWorkerPool() 把请求转交到这里，所以慢 handler 不会占住网络线程。
//（如果所有 handler 都无条件丢进线程池：每个请求多两次线程切换，读路径这种亚毫秒级的 handler 延迟明显变大）
class HandlerPool {
 public:
  using Task = std::function<void()>;

  // threadCount <= 0 时取默认值：环境变量 KVRAFT_RPC_WORKERS（须为正数），没设置则取 16
  explicit HandlerPool(int threadCount = 0);
  ~HandlerPool();

  HandlerPool(const HandlerPool &) = delete;
  HandlerPool &operator=(const HandlerPool &) = delete;

  // 提交一个任务。队列不设上限，提交方不会被阻塞（背压由 RPC 调用方的一次一个在途请求天然限制）
  void Submit(Task task);

  // 排队等着执行的任务数，观测用
  size_t Queued() const;

 private:
  void WorkerLoop();

  mutable std::mutex m_mutex;
  std::condition_variable m_cv;
  std::queue<Task> m_tasks;
  std::vector<std::thread> m_workers;
  bool m_stopping = false;
};
