// 指标（src/common/metrics.cpp）的单元测试：计数器、量表、直方图的区间与累计计数、登记表（同名同标签是同一个对象、
// 名字不能换类型）、输出格式（Prometheus 文本）、标签转义、多线程更新
#include <gtest/gtest.h>

#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "metrics.h"
#include "test_util.h"

namespace {

class MetricsTest : public ::testing::Test {
 protected:
  void TearDown() override { kvmetrics::SetLabel("node", ""); }
};

std::vector<std::string> SplitLines(const std::string& text) {
  std::vector<std::string> lines;
  size_t begin = 0;
  for (;;) {
    const size_t end = text.find('\n', begin);
    if (end == std::string::npos) {
      break;
    }
    lines.push_back(text.substr(begin, end - begin));
    begin = end + 1;
  }
  return lines;
}

bool StartsWith(const std::string& text, const std::string& prefix) { return text.compare(0, prefix.size(), prefix) == 0; }

// 取一行末尾的那个数（"name{...} 12" 的 12）
uint64_t TrailingNumber(const std::string& line) {
  const size_t space = line.rfind(' ');
  return space == std::string::npos ? 0 : std::strtoull(line.c_str() + space + 1, nullptr, 10);
}

}  // namespace

TEST_F(MetricsTest, CounterOnlyIncreases) {
  kvmetrics::Counter counter;
  EXPECT_EQ(counter.Value(), 0u);
  counter.Inc();
  counter.Inc();
  counter.Add(41);
  EXPECT_EQ(counter.Value(), 43u);
}

TEST_F(MetricsTest, GaugeTracksTheLatestValue) {
  kvmetrics::Gauge gauge;
  EXPECT_EQ(gauge.Value(), 0);
  gauge.Set(7);
  gauge.Add(3);
  EXPECT_EQ(gauge.Value(), 10);
  gauge.Set(-4);
  EXPECT_EQ(gauge.Value(), -4);
  gauge.Add(1);
  EXPECT_EQ(gauge.Value(), -3);
}

TEST_F(MetricsTest, HistogramCountsEachValueInEveryBucketUpToIt) {
  const std::vector<double> bounds = {1, 2, 3};
  kvmetrics::Histogram histogram(bounds);
  const double values[] = {0.5, 1, 1.5, 2, 2.5, 3, 3.5, 10};
  double sum = 0;
  for (double value : values) {
    histogram.Observe(value);
    sum += value;
  }
  // 区间是累计的：le=1 有两个（0.5、1），le=2 有四个……超过最大边界的落在 +Inf
  const std::vector<uint64_t> expected = {2, 4, 6, 8};
  EXPECT_EQ(histogram.CumulativeBuckets(), expected);
  EXPECT_EQ(histogram.Count(), 8u);
  EXPECT_NEAR(histogram.Sum(), sum, 1e-9);
}

TEST_F(MetricsTest, HistogramPutsSmallValuesInTheFirstBucketAndIgnoresNonFiniteOnes) {
  kvmetrics::Histogram histogram({1});
  histogram.Observe(-5);  // 比最小边界还小：落在第一个区间
  histogram.Observe(std::numeric_limits<double>::quiet_NaN());
  histogram.Observe(std::numeric_limits<double>::infinity());
  histogram.Observe(2);
  const std::vector<uint64_t> expected = {1, 2};  // NaN 和无穷不计入
  EXPECT_EQ(histogram.CumulativeBuckets(), expected);
  EXPECT_EQ(histogram.Count(), 2u);
  EXPECT_EQ(histogram.Sum(), -3);
}

TEST_F(MetricsTest, HistogramRejectsBadUpperBounds) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::vector<std::vector<double>> bad = {
      {},        // 空
      {1, 1},    // 不严格递增
      {2, 1},    // 递减
      {0, nan},  // NaN
      {0, inf},  // 无穷
  };
  for (const std::vector<double>& bounds : bad) {
    // 用花括号初始化：EXPECT_THROW 把语句原样放进一个语句位置，圆括号会被当成变量声明
    EXPECT_THROW(kvmetrics::Histogram{bounds}, std::invalid_argument);
  }
}

TEST_F(MetricsTest, SameNameAndLabelsGiveTheSameObject) {
  kvmetrics::Counter* first = kvmetrics::GetCounter("ut_same_total", {{"kind", "a"}});
  kvmetrics::Counter* second = kvmetrics::GetCounter("ut_same_total", {{"kind", "a"}});
  EXPECT_EQ(first, second);
  first->Add(5);
  EXPECT_EQ(second->Value(), 5u);  // 同一个对象，一处更新另一处也看得见

  // 标签的值不同就是不同的指标；标签的顺序也算（调用处按固定的顺序写）
  EXPECT_NE(kvmetrics::GetCounter("ut_same_total", {{"kind", "b"}}), first);
  EXPECT_NE(kvmetrics::GetCounter("ut_same_total"), first);
  EXPECT_NE(kvmetrics::GetCounter("ut_same_total", {{"kind", "a"}, {"peer", "1"}}),
            kvmetrics::GetCounter("ut_same_total", {{"peer", "1"}, {"kind", "a"}}));
}

TEST_F(MetricsTest, ANameCannotBeReusedForAnotherType) {
  kvmetrics::Counter* counter = kvmetrics::GetCounter("ut_typed");
  EXPECT_EQ(kvmetrics::GetCounter("ut_typed"), counter);
  EXPECT_THROW(kvmetrics::GetGauge("ut_typed"), std::invalid_argument);
  EXPECT_THROW(kvmetrics::GetHistogram("ut_typed", {}, {1}), std::invalid_argument);

  // 同名的另一组标签也不行
  kvmetrics::Gauge* gauge = kvmetrics::GetGauge("ut_typed_gauge", {{"peer", "1"}});
  EXPECT_EQ(kvmetrics::GetGauge("ut_typed_gauge", {{"peer", "1"}}), gauge);
  EXPECT_THROW(kvmetrics::GetCounter("ut_typed_gauge", {{"peer", "2"}}), std::invalid_argument);
}

TEST_F(MetricsTest, AHistogramKeepsTheBoundsItWasCreatedWith) {
  kvmetrics::Histogram* histogram = kvmetrics::GetHistogram("ut_bounds", {}, {1, 2});
  EXPECT_EQ(kvmetrics::GetHistogram("ut_bounds", {}, {1, 2}), histogram);
  EXPECT_THROW(kvmetrics::GetHistogram("ut_bounds", {}, {1, 3}), std::invalid_argument);
  EXPECT_THROW(kvmetrics::GetLatencyHistogram("ut_bounds"), std::invalid_argument);  // 区间边界不一样
}

TEST_F(MetricsTest, LatencyHistogramsShareOneSetOfBounds) {
  kvmetrics::Histogram* first = kvmetrics::GetLatencyHistogram("ut_latency_a");
  kvmetrics::Histogram* second = kvmetrics::GetLatencyHistogram("ut_latency_b");
  EXPECT_EQ(first->UpperBounds(), second->UpperBounds());
  // 本机回环上的 RPC 在 0.1 毫秒上下，WAL 落盘在 1 毫秒上下，所以 1 毫秒以下取得密，再往上留给快照传输、重试、超时
  const std::vector<double> expected = {0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0};
  EXPECT_EQ(first->UpperBounds(), expected);
}

TEST_F(MetricsTest, ReportLooksLikePrometheusText) {
  kvmetrics::SetLabel("node", "1");
  kvmetrics::GetCounter("ut_report_total", {{"op", "get"}})->Add(5);
  kvmetrics::GetGauge("ut_report_gauge")->Set(-2);
  kvmetrics::Histogram* histogram = kvmetrics::GetHistogram("ut_report_seconds", {}, {0.1, 1});
  histogram->Observe(0.05);
  histogram->Observe(2);
  // 同名的几组标签：TYPE 只输出一次
  kvmetrics::GetCounter("ut_types_total", {{"a", "1"}})->Inc();
  kvmetrics::GetCounter("ut_types_total", {{"a", "2"}})->Inc();

  const std::string report = kvmetrics::Report();
  // 输出按类型、名字排序（计数器、量表、直方图），所以每个指标的几行是连在一起的，中间可能夹着别的指标；
  // 进程级标签在前，指标自己的标签在后；直方图每个边界一个累计计数，最后是 +Inf、总和、总数
  const std::string counterBlock = "# TYPE ut_report_total counter\n"
                                   "ut_report_total{node=\"1\",op=\"get\"} 5\n";
  const std::string gaugeBlock = "# TYPE ut_report_gauge gauge\n"
                                 "ut_report_gauge{node=\"1\"} -2\n";
  const std::string histogramBlock =
      "# TYPE ut_report_seconds histogram\n"
      "ut_report_seconds_bucket{node=\"1\",le=\"0.1\"} 1\n"
      "ut_report_seconds_bucket{node=\"1\",le=\"1\"} 1\n"
      "ut_report_seconds_bucket{node=\"1\",le=\"+Inf\"} 2\n"
      "ut_report_seconds_sum{node=\"1\"} 2.050000000\n"
      "ut_report_seconds_count{node=\"1\"} 2\n";
  EXPECT_NE(report.find(counterBlock), std::string::npos) << report;
  EXPECT_NE(report.find(gaugeBlock), std::string::npos) << report;
  EXPECT_NE(report.find(histogramBlock), std::string::npos) << report;

  size_t typeLines = 0;
  size_t samples = 0;
  for (const std::string& line : SplitLines(report)) {
    if (line == "# TYPE ut_types_total counter") {
      ++typeLines;
    } else if (StartsWith(line, "ut_types_total{")) {
      ++samples;
    }
  }
  EXPECT_EQ(typeLines, 1u);
  EXPECT_EQ(samples, 2u);
}

TEST_F(MetricsTest, LabelValuesAreEscaped) {
  kvmetrics::SetLabel("ut_quoted", "a\"b\\c\nd");
  kvmetrics::GetCounter("ut_escape_total")->Inc();
  const std::string report = kvmetrics::Report();
  EXPECT_NE(report.find("ut_escape_total{ut_quoted=\"a\\\"b\\\\c\\nd\"} 1\n"), std::string::npos) << report;
}

TEST_F(MetricsTest, UpdatesFromManyThreadsAreNotLost) {
  kvmetrics::Counter* counter = kvmetrics::GetCounter("ut_threads_total");
  kvmetrics::Histogram* histogram = kvmetrics::GetLatencyHistogram("ut_threads_seconds");
  // 8 个值分别落进耗时直方图的前 8 个区间（都不在边界上）
  const double values[] = {0.00005, 0.0003, 0.0007, 0.002, 0.007, 0.02, 0.07, 0.3};
  constexpr int kThreads = 8;
  constexpr int kPerThread = 20000;
  const uint64_t total = static_cast<uint64_t>(kThreads) * kPerThread;  // 能被 8 整除
  const uint64_t before = counter->Value();
  const uint64_t countBefore = histogram->Count();

  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&]() {
      for (int i = 0; i < kPerThread; ++i) {
        counter->Inc();
        histogram->Observe(values[i % 8]);
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }

  EXPECT_EQ(counter->Value() - before, total);
  EXPECT_EQ(histogram->Count() - countBefore, total);
  // 累计计数：到第 k 个边界为止是前 k+1 种值的个数（第 8 种值 0.3 落在 le=0.5 的区间里）；
  // 这个直方图是本用例新建的，没有别的观察，所以是精确值
  const std::vector<uint64_t> buckets = histogram->CumulativeBuckets();
  const std::vector<uint64_t> expected = {total / 8, total / 4,     3 * total / 8, total / 2, 5 * total / 8,
                                          3 * total / 4, 7 * total / 8, total,         total,      total};
  EXPECT_EQ(buckets, expected);
}

TEST_F(MetricsTest, ObserveSinceMeasuresTheTimeSinceStart) {
  kvmetrics::Histogram* histogram = kvmetrics::GetLatencyHistogram("ut_since_seconds");
  kvmetrics::ObserveSince(histogram, std::chrono::steady_clock::now() - std::chrono::milliseconds(5));
  EXPECT_EQ(histogram->Count(), 1u);
  EXPECT_GE(histogram->Sum(), 0.005);
  EXPECT_LT(histogram->Sum(), 5.0);
}

// 一边有线程在更新、一边输出快照：快照自己必须是自洽的（累计计数不减，总数和 +Inf 那一格相等）
TEST_F(MetricsTest, ReportStaysConsistentWhileOtherThreadsUpdate) {
  kvmetrics::Histogram* histogram = kvmetrics::GetLatencyHistogram("ut_live_seconds");
  const size_t bucketLines = histogram->UpperBounds().size() + 1;
  std::atomic<bool> stop{false};
  std::thread writer([&]() {
    while (!stop.load()) {
      histogram->Observe(0.0002);
    }
  });

  std::string evidence;
  for (int round = 0; round < 300 && evidence.empty(); ++round) {
    uint64_t previous = 0;
    uint64_t plusInf = 0;
    uint64_t count = 0;
    size_t seenBuckets = 0;
    for (const std::string& line : SplitLines(kvmetrics::Report())) {
      if (StartsWith(line, "ut_live_seconds_bucket{")) {
        const uint64_t value = TrailingNumber(line);
        if (value < previous) {
          evidence = "累计计数往回退了：" + line;
        }
        previous = value;
        plusInf = value;
        ++seenBuckets;
      } else if (StartsWith(line, "ut_live_seconds_count{")) {
        count = TrailingNumber(line);
      }
    }
    if (seenBuckets != bucketLines) {
      evidence = "区间数不对：" + std::to_string(seenBuckets);
    } else if (count != plusInf) {
      evidence = "总数 " + std::to_string(count) + " 和 +Inf 那一格 " + std::to_string(plusInf) + " 不相等";
    }
  }
  stop = true;
  writer.join();
  EXPECT_TRUE(evidence.empty()) << evidence;
  EXPECT_GT(histogram->Count(), 0u);
}

int main(int argc, char** argv) { return rafttest::RunTests(argc, argv); }
