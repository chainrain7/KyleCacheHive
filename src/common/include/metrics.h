//
//

#ifndef KVRAFT_METRICS_H
#define KVRAFT_METRICS_H

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

// 进程内的指标：计数器（只增）、量表（可增减的当前值）、直方图（耗时分布）。
// 更新都是无锁的原子操作，热路径上把拿到的指针存起来直接用（GetXxx 里有一把锁，不要每次更新都来取）。
// Report() 输出 Prometheus 文本格式，由日志的快照（SIGUSR1 或者定时，见 logger.h）写进日志
//
// 指标名和标签一旦登记就不能改：同类型、同名、同标签的指标全进程只有一个对象
namespace kvmetrics {

class Counter {
 public:
  void Inc() { value_.fetch_add(1, std::memory_order_relaxed); }
  void Add(uint64_t n) { value_.fetch_add(n, std::memory_order_relaxed); }
  uint64_t Value() const { return value_.load(std::memory_order_relaxed); }

 private:
  std::atomic<uint64_t> value_{0};
};

class Gauge {
 public:
  void Set(int64_t value) { value_.store(value, std::memory_order_relaxed); }
  void Add(int64_t delta) { value_.fetch_add(delta, std::memory_order_relaxed); }
  int64_t Value() const { return value_.load(std::memory_order_relaxed); }

 private:
  std::atomic<int64_t> value_{0};
};

// 固定边界的直方图：一次观察落进"第一个不小于它的边界"对应的区间；区间数 = 边界数 + 1（最后一个是 +Inf）。
// NaN / 无穷不计入
class Histogram {
 public:
  // upperBounds 要升序、都是有限数，而且不能为空
  explicit Histogram(const std::vector<double>& upperBounds);

  void Observe(double value);

  uint64_t Count() const { return count_.load(std::memory_order_relaxed); }
  double Sum() const { return static_cast<double>(sumNanos_.load(std::memory_order_relaxed)) / 1e9; }
  const std::vector<double>& UpperBounds() const { return upperBounds_; }

  // 每个边界的累计计数（值 <= 这个边界的观察数），末尾再补一个 +Inf 的（等于总数）
  std::vector<uint64_t> CumulativeBuckets() const;

 private:
  std::vector<double> upperBounds_;
  std::unique_ptr<std::atomic<uint64_t>[]> buckets_;
  std::atomic<uint64_t> count_{0};
  std::atomic<int64_t> sumNanos_{0};  // 以纳秒为单位的整数和：不受浮点累加误差影响，平均下来精度也够
};

using Labels = std::vector<std::pair<std::string, std::string>>;

// 取得（没有就创建）一个指标
Counter* GetCounter(const std::string& name, const Labels& labels = {});
Gauge* GetGauge(const std::string& name, const Labels& labels = {});
Histogram* GetHistogram(const std::string& name, const Labels& labels, const std::vector<double>& upperBounds);
// 耗时专用的直方图（单位秒），区间边界是所有耗时指标共用的一套，见 metrics.cpp 的 kLatencyBounds
Histogram* GetLatencyHistogram(const std::string& name, const Labels& labels = {});

// 进程级标签，输出的时候每一行都带（例如 node="1"）。value 为空表示去掉这个标签
void SetLabel(const std::string& name, const std::string& value);

// 全部指标的快照，Prometheus 文本格式（不带 HELP 行）
std::string Report();

// 记一次耗时：start 是 steady_clock 的时刻
inline void ObserveSince(Histogram* histogram, std::chrono::steady_clock::time_point start) {
  histogram->Observe(std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
}

}  // namespace kvmetrics

#endif  // KVRAFT_METRICS_H
