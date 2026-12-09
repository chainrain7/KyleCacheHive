//
//

#include "metrics.h"

#include <algorithm>
#include <cstdarg>
#include <cmath>
#include <cstdio>
#include <map>
#include <mutex>
#include <stdexcept>

namespace kvmetrics {

namespace {

// 耗时直方图共用的区间边界（秒）：本机回环上的 RPC 在 0.1 毫秒上下，WAL 落盘在 1 毫秒上下，
// 再往上留给快照传输、重试、超时那一段（RPC 收发超时是 1 秒）
const std::vector<double>& LatencyBounds() {
  static const std::vector<double> bounds = {0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0};
  return bounds;
}

enum class Kind { kCounter, kGauge, kHistogram };

struct Entry {
  Kind kind;
  std::string name;
  Labels labels;
  Counter counter;
  Gauge gauge;
  std::shared_ptr<Histogram> histogram;  // 只有 kHistogram 有
};

struct Registry {
  std::mutex mutex;
  std::map<std::string, Entry> entries;       // key 按类型、名字排序，输出也就按这个顺序
  std::map<std::string, std::string> labels;  // 进程级标签
};

// 故意不析构：交出去的裸指针要一直有效
Registry& R() {
  static Registry* registry = new Registry();
  return *registry;
}

std::string Fmt(const char* format, ...) __attribute__((format(printf, 1, 2)));
std::string Fmt(const char* format, ...) {
  va_list args;
  va_start(args, format);
  const int wanted = std::vsnprintf(nullptr, 0, format, args);
  va_end(args);
  std::string out(wanted > 0 ? static_cast<size_t>(wanted) : 0, '\0');
  if (wanted > 0) {
    va_start(args, format);
    std::vsnprintf(&out[0], static_cast<size_t>(wanted) + 1, format, args);
    va_end(args);
  }
  return out;
}

std::string MakeKey(Kind kind, const std::string& name, const Labels& labels) {
  std::string key = std::to_string(static_cast<int>(kind)) + "|" + name;
  for (const auto& label : labels) {
    key += '|';
    key += label.first;
    key += '=';
    key += label.second;
  }
  return key;
}

std::string Escape(const std::string& text) {
  std::string out;
  out.reserve(text.size());
  for (const char c : text) {
    if (c == '\\' || c == '"') {
      out.push_back('\\');
    } else if (c == '\n') {
      out += "\\n";
      continue;
    }
    out.push_back(c);
  }
  return out;
}

// 指标自己的标签（登记时的顺序）后面再接一对额外的标签（直方图的 le）；调用方持有登记表的锁
std::string RenderLabels(const Labels& labels, const std::string& extraName, const std::string& extraValue) {
  std::string out = "{";
  bool first = true;
  for (const auto& label : R().labels) {  // 进程级标签在前，按名字排序
    if (!first) {
      out += ',';
    }
    out += label.first + "=\"" + Escape(label.second) + "\"";
    first = false;
  }
  for (const auto& label : labels) {
    if (!first) {
      out += ',';
    }
    out += label.first + "=\"" + Escape(label.second) + "\"";
    first = false;
  }
  if (!extraName.empty()) {
    if (!first) {
      out += ',';
    }
    out += extraName + "=\"" + Escape(extraValue) + "\"";
    first = false;
  }
  if (first) {
    return "";
  }
  out += '}';
  return out;
}

std::string BoundText(double bound) { return Fmt("%.9g", bound); }

// 取得指标；没有就建。整个过程持锁，所以同一个名字不会被两个线程各建一份
Entry& Find(Kind kind, const std::string& name, const Labels& labels, const std::vector<double>* upperBounds) {
  Registry& registry = R();
  std::lock_guard<std::mutex> lock(registry.mutex);
  for (const auto& [key, other] : registry.entries) {
    if (other.name == name && other.kind != kind) {
      throw std::invalid_argument("metric " + name + " is already registered with another type");
    }
  }
  auto it = registry.entries.find(MakeKey(kind, name, labels));
  if (it == registry.entries.end()) {
    it = registry.entries.try_emplace(MakeKey(kind, name, labels)).first;
    it->second.kind = kind;
    it->second.name = name;
    it->second.labels = labels;
  }
  Entry& entry = it->second;
  if (kind == Kind::kHistogram) {
    if (entry.histogram == nullptr) {
      entry.histogram = std::make_shared<Histogram>(*upperBounds);
    } else if (entry.histogram->UpperBounds() != *upperBounds) {
      throw std::invalid_argument("metric " + name + " is already registered with other upper bounds");
    }
  }
  return entry;
}

const char* TypeName(Kind kind) {
  switch (kind) {
    case Kind::kCounter:
      return "counter";
    case Kind::kGauge:
      return "gauge";
    case Kind::kHistogram:
      return "histogram";
  }
  return "unknown";
}

}  // namespace

Histogram::Histogram(const std::vector<double>& upperBounds) : upperBounds_(upperBounds) {
  if (upperBounds.empty()) {
    throw std::invalid_argument("Histogram needs at least one upper bound");
  }
  for (size_t i = 0; i < upperBounds.size(); ++i) {
    if (!std::isfinite(upperBounds[i]) || (i > 0 && !(upperBounds[i - 1] < upperBounds[i]))) {
      throw std::invalid_argument("Histogram upper bounds must be finite and strictly increasing");
    }
  }
  buckets_ = std::make_unique<std::atomic<uint64_t>[]>(upperBounds.size());
}

void Histogram::Observe(double value) {
  if (!std::isfinite(value)) {
    return;  // NaN / 无穷：区间没法定，转成整数和也是未定义行为，不计入
  }
  count_.fetch_add(1, std::memory_order_relaxed);
  size_t index = 0;
  while (index < upperBounds_.size() && !(value <= upperBounds_[index])) {  // 比最大边界还大的落到 +Inf
    ++index;
  }
  if (index < upperBounds_.size()) {
    buckets_[index].fetch_add(1, std::memory_order_relaxed);
  }
  sumNanos_.fetch_add(static_cast<int64_t>(value * 1e9), std::memory_order_relaxed);
}

std::vector<uint64_t> Histogram::CumulativeBuckets() const {
  const uint64_t total = count_.load(std::memory_order_relaxed);
  std::vector<uint64_t> out(upperBounds_.size() + 1);
  uint64_t running = 0;
  for (size_t i = 0; i < upperBounds_.size(); ++i) {
    running += buckets_[i].load(std::memory_order_relaxed);
    out[i] = std::min(running, total);  // 有观察正在进行的时候区间和总数可能差一次，不让它反过来超过总数
  }
  out[upperBounds_.size()] = total;
  return out;
}

Counter* GetCounter(const std::string& name, const Labels& labels) { return &Find(Kind::kCounter, name, labels, nullptr).counter; }

Gauge* GetGauge(const std::string& name, const Labels& labels) { return &Find(Kind::kGauge, name, labels, nullptr).gauge; }

Histogram* GetHistogram(const std::string& name, const Labels& labels, const std::vector<double>& upperBounds) {
  return Find(Kind::kHistogram, name, labels, &upperBounds).histogram.get();
}

Histogram* GetLatencyHistogram(const std::string& name, const Labels& labels) {
  return GetHistogram(name, labels, LatencyBounds());
}

void SetLabel(const std::string& name, const std::string& value) {
  Registry& registry = R();
  std::lock_guard<std::mutex> lock(registry.mutex);
  if (value.empty()) {
    registry.labels.erase(name);  // 空值 = 去掉这个标签
  } else {
    registry.labels[name] = value;
  }
}

std::string Report() {
  Registry& registry = R();
  std::string out;
  std::lock_guard<std::mutex> lock(registry.mutex);
  std::string lastName;
  for (const auto& [key, entry] : registry.entries) {
    const std::string tags = RenderLabels(entry.labels, "", "");
    if (entry.name != lastName) {  // 同名的几组标签只输出一次 TYPE
      out += Fmt("# TYPE %s %s\n", entry.name.c_str(), TypeName(entry.kind));
      lastName = entry.name;
    }
    if (entry.kind == Kind::kCounter) {
      out += Fmt("%s%s %llu\n", entry.name.c_str(), tags.c_str(), static_cast<unsigned long long>(entry.counter.Value()));
    } else if (entry.kind == Kind::kGauge) {
      out += Fmt("%s%s %lld\n", entry.name.c_str(), tags.c_str(), static_cast<long long>(entry.gauge.Value()));
    } else {
      const Histogram& histogram = *entry.histogram;
      const std::vector<uint64_t> buckets = histogram.CumulativeBuckets();
      const std::vector<double>& bounds = histogram.UpperBounds();
      for (size_t i = 0; i < bounds.size(); ++i) {
        out += Fmt("%s_bucket%s %llu\n", entry.name.c_str(),
                   RenderLabels(entry.labels, "le", BoundText(bounds[i])).c_str(),
                   static_cast<unsigned long long>(buckets[i]));
      }
      out += Fmt("%s_bucket%s %llu\n", entry.name.c_str(), RenderLabels(entry.labels, "le", "+Inf").c_str(),
                 static_cast<unsigned long long>(buckets[bounds.size()]));
      out += Fmt("%s_sum%s %.9f\n", entry.name.c_str(), tags.c_str(), histogram.Sum());
      // 总数用和上面各区间同一份快照：另外再读一次的话，并发更新时它可能比 +Inf 那一格大
      out += Fmt("%s_count%s %llu\n", entry.name.c_str(), tags.c_str(),
                 static_cast<unsigned long long>(buckets[bounds.size()]));
    }
  }
  return out;
}

}  // namespace kvmetrics
