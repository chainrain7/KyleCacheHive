// 日志器（src/common/logger.cpp）的单元测试：级别过滤、行格式、多线程下各自的先后顺序、写到文件、Flush / Shutdown、
// 写盘跟不上时丢日志、指标快照（信号 / 定时）、Flush 期间不生成快照
#include <gtest/gtest.h>

#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <regex>
#include <string>
#include <thread>
#include <vector>

#include "logger.h"
#include "test_util.h"

namespace {

// 整个程序的日志默认写到这里（main 里设置），不刷到测试的输出里
std::string g_defaultFile;

size_t CountOccurrences(const std::string& text, const std::string& needle) {
  size_t count = 0;
  for (size_t pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) {
    ++count;
  }
  return count;
}

size_t CountLines(const std::string& text) { return CountOccurrences(text, "\n"); }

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

// 写得慢的输出端：命名管道。闸门关着的时候没人读，后台线程写满管道缓冲（64KB）之后就卡在 write 上；
// 打开闸门它才能继续。用来造"写盘跟不上"的局面（队列满、Flush 等待）
class PipeSink {
 public:
  PipeSink(const std::string& dir, const std::string& tag) : path_(dir + "/" + tag + ".fifo") {
    // 构造函数里不能用 ASSERT_*（它会从函数里返回），出错记下来，用例开头检查 ok()
    if (::mkfifo(path_.c_str(), 0600) != 0) {
      error_ = std::string("mkfifo: ") + std::strerror(errno);
      return;
    }
    readFd_ = ::open(path_.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);  // 先开读端：否则打开写端会一直阻塞
    if (readFd_ < 0) {
      error_ = std::string("open: ") + std::strerror(errno);
      ::unlink(path_.c_str());
      return;
    }
    kvlog::SetFile(path_);
    reader_ = std::thread([this]() { ReadLoop(); });
  }
  ~PipeSink() {
    if (!ok()) {
      return;
    }
    OpenGate();  // 后台线程可能正卡在 write 上，先让它能写完
    kvlog::SetFile(g_defaultFile);  // 等它手上这一批写完才返回
    stop_ = true;
    reader_.join();
    ::close(readFd_);
    ::unlink(path_.c_str());
  }
  PipeSink(const PipeSink&) = delete;
  PipeSink& operator=(const PipeSink&) = delete;

  bool ok() const { return error_.empty(); }
  const std::string& error() const { return error_; }
  void OpenGate() { gate_ = true; }

  std::string Text() {
    std::lock_guard<std::mutex> lock(mutex_);
    return text_;
  }
  bool WaitForText(const std::string& marker, int timeoutMs) {
    return rafttest::WaitFor([&]() { return Text().find(marker) != std::string::npos; }, timeoutMs);
  }

 private:
  void ReadLoop() {
    char buf[1 << 16];
    while (!stop_) {
      if (!gate_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      const ssize_t n = ::read(readFd_, buf, sizeof(buf));
      if (n > 0) {
        std::lock_guard<std::mutex> lock(mutex_);
        text_.append(buf, static_cast<size_t>(n));
      } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));  // EAGAIN：暂时没有新数据
      }
    }
  }

  const std::string path_;
  std::string error_;
  int readFd_ = -1;
  std::thread reader_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> gate_{false};
  std::mutex mutex_;
  std::string text_;  // 归 mutex_ 保护
};

class LoggerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    savedLevel_ = kvlog::GetLevel();
    dir_ = std::make_unique<rafttest::TempDir>("logger");
  }
  void TearDown() override {
    kvlog::SetDumpInterval(0);
    kvlog::SetDumper(nullptr);  // 要在快照函数引用到的成员（stateMutex_）销毁之前清掉
    kvlog::SetLevel(savedLevel_);
    kvlog::SetNodeId(-1);
    kvlog::SetFile(g_defaultFile);  // 后面的用例不再往这个用例的文件里写
  }
  // 这个用例专属的目录和日志文件
  const std::string& dir() const { return dir_->path(); }
  std::string NewFile() const { return dir_->path() + "/log.txt"; }
  std::string Read(const std::string& path) const { return rafttest::ReadFile(path); }

  std::mutex stateMutex_;  // 给"快照函数要去拿一把锁"的用例用

 private:
  kvlog::Level savedLevel_ = kvlog::Level::kInfo;
  std::unique_ptr<rafttest::TempDir> dir_;
};

TEST_F(LoggerTest, LevelNameParsing) {
  kvlog::Level level = kvlog::Level::kError;
  EXPECT_TRUE(kvlog::ParseLevelName("debug", &level));
  EXPECT_EQ(level, kvlog::Level::kDebug);
  EXPECT_TRUE(kvlog::ParseLevelName("INFO", &level));
  EXPECT_EQ(level, kvlog::Level::kInfo);
  EXPECT_TRUE(kvlog::ParseLevelName("Warn", &level));
  EXPECT_EQ(level, kvlog::Level::kWarn);
  EXPECT_TRUE(kvlog::ParseLevelName("warning", &level));
  EXPECT_EQ(level, kvlog::Level::kWarn);
  EXPECT_TRUE(kvlog::ParseLevelName("error", &level));
  EXPECT_EQ(level, kvlog::Level::kError);
  EXPECT_TRUE(kvlog::ParseLevelName("", &level));  // 设了但是空的：按 info
  EXPECT_EQ(level, kvlog::Level::kInfo);
  EXPECT_FALSE(kvlog::ParseLevelName("verbose", &level));
  EXPECT_FALSE(kvlog::ParseLevelName("off", &level));
}

TEST_F(LoggerTest, DumpIntervalParsing) {
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("5"), 5);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("1"), 1);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("0"), 0);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("-3"), 0);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("abc"), 0);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("5s"), 0);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds(""), 0);
  EXPECT_EQ(kvlog::ParseDumpIntervalSeconds("999999999999"), 24 * 60 * 60);  // 最多一天
}

TEST_F(LoggerTest, LinesBelowTheLevelAreNotWritten) {
  kvlog::SetFile(NewFile());
  kvlog::SetLevel(kvlog::Level::kWarn);
  KVLOG_DEBUG("below-level debug");
  KVLOG_INFO("below-level info");
  KVLOG_WARN("kept warning %d", 1);
  KVLOG_ERROR("kept error %d", 2);
  kvlog::Flush();
  const std::string text = Read(NewFile());
  EXPECT_EQ(text.find("below-level"), std::string::npos);
  EXPECT_NE(text.find("[WARN ]"), std::string::npos);
  EXPECT_NE(text.find("[ERROR]"), std::string::npos);
  EXPECT_NE(text.find("kept warning 1"), std::string::npos);
  EXPECT_NE(text.find("kept error 2"), std::string::npos);
}

TEST_F(LoggerTest, ArgumentsOfDisabledLinesAreNotEvaluated) {
  kvlog::SetLevel(kvlog::Level::kError);
  int calls = 0;
  KVLOG_DEBUG("side effect %d", calls++);
  KVLOG_INFO("side effect %d", calls++);
  KVLOG_WARN("side effect %d", calls++);
  EXPECT_EQ(calls, 0);
}

TEST_F(LoggerTest, DebugLinesAreWrittenWhenTheLevelIsDebug) {
  if (KVRAFT_DEBUG == 0) {
    GTEST_SKIP() << "Release 构建不编 DEBUG 日志（cmake -DKVRAFT_DEBUG=ON 才有有）";
  }
  kvlog::SetFile(NewFile());
  kvlog::SetLevel(kvlog::Level::kDebug);
  KVLOG_DEBUG("debug line %d", 42);
  kvlog::Flush();
  const std::string text = Read(NewFile());
  EXPECT_NE(text.find("[DEBUG]"), std::string::npos);
  EXPECT_NE(text.find("debug line 42"), std::string::npos);
}

TEST_F(LoggerTest, LineFormat) {
  kvlog::SetFile(NewFile());
  KVLOG_INFO("hello world %d%%", 7);
  KVLOG_INFO("first line\nsecond line\n");
  kvlog::Flush();
  const std::vector<std::string> lines = SplitLines(Read(NewFile()));
  ASSERT_EQ(lines.size(), 2u);
  // 时间 级别 代码位置 消息；一条日志占一行（消息里的换行换成空格，末尾的去掉）
  const std::regex pattern(
      R"(^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}\] \[INFO \] \[logger_test\.cpp:\d+\] hello world 7%$)");
  EXPECT_TRUE(std::regex_match(lines[0], pattern)) << lines[0];
  const std::regex twoLines(
      R"(^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}\] \[INFO \] \[logger_test\.cpp:\d+\] first line second line$)");
  EXPECT_TRUE(std::regex_match(lines[1], twoLines)) << lines[1];
}

TEST_F(LoggerTest, LongLinesAreTruncated) {
  kvlog::SetFile(NewFile());
  const std::string longText(10000, 'x');
  KVLOG_INFO("long %s", longText.c_str());
  kvlog::Flush();
  const std::string text = Read(NewFile());
  const size_t begin = text.find("] [INFO ] [");
  ASSERT_NE(begin, std::string::npos);
  const size_t end = text.find('\n', begin);
  ASSERT_NE(end, std::string::npos);
  // 这一行 = 前缀（不到 100 个字符）+ 最多 4096 个字符的消息 + 省略号
  EXPECT_LT(end - begin, 100u + 4096u + 4u) << (end - begin);
  EXPECT_EQ(text.compare(end - 3, 4, "...\n"), 0);  // 被截断的消息以省略号结尾
}

TEST_F(LoggerTest, LinesFromDifferentThreadsKeepTheirOwnOrder) {
  kvlog::SetFile(NewFile());
  constexpr int kThreads = 4;
  constexpr int kPerThread = 500;
  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([t]() {
      for (int i = 0; i < kPerThread; ++i) {
        KVLOG_INFO("ordered thread=%d seq=%d", t, i);
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }
  kvlog::Flush();

  std::vector<int> lastSeq(kThreads, -1);
  size_t total = 0;
  for (const std::string& line : SplitLines(Read(NewFile()))) {
    const size_t pos = line.find("ordered thread=");
    if (pos == std::string::npos) {
      continue;
    }
    const int thread = std::atoi(line.c_str() + pos + std::strlen("ordered thread="));
    const size_t seqPos = line.find("seq=");
    ASSERT_NE(seqPos, std::string::npos) << line;
    const int seq = std::atoi(line.c_str() + seqPos + std::strlen("seq="));
    ASSERT_GE(thread, 0);
    ASSERT_LT(thread, kThreads);
    // 同一个线程的日志先后不变；不同线程之间可以穿插
    EXPECT_EQ(seq, lastSeq[static_cast<size_t>(thread)] + 1) << line;
    lastSeq[static_cast<size_t>(thread)] = seq;
    ++total;
  }
  EXPECT_EQ(total, static_cast<size_t>(kThreads) * kPerThread);
}

TEST_F(LoggerTest, NodeIdIsExpandedInTheFileName) {
  kvlog::SetNodeId(7);
  kvlog::SetFile(dir() + "/node%d.log");
  KVLOG_INFO("goes to the node file");
  kvlog::Flush();
  EXPECT_TRUE(rafttest::FileExists(dir() + "/node7.log"));
  EXPECT_NE(Read(dir() + "/node7.log").find("goes to the node file"), std::string::npos);
  EXPECT_FALSE(rafttest::FileExists(dir() + "/node%d.log"));

  // 没设节点号的时候按 0
  kvlog::SetNodeId(-1);
  kvlog::SetFile(dir() + "/other%d.log");
  KVLOG_INFO("node zero");
  kvlog::Flush();
  EXPECT_NE(Read(dir() + "/other0.log").find("node zero"), std::string::npos);
}

TEST_F(LoggerTest, UnopenableFileIsReportedAndLoggingContinues) {
  kvlog::SetFile(NewFile());                      // 先有一个能写的
  kvlog::SetFile(dir() + "/no-such-dir/log.txt");  // 打不开：提示写回原来的输出，程序不退出
  kvlog::Flush();
  const std::string text = Read(NewFile());
  EXPECT_NE(text.find("cannot open log file"), std::string::npos) << text;
  EXPECT_NE(text.find("[WARN ]"), std::string::npos);
  KVLOG_INFO("still logging");
  kvlog::Flush();
  EXPECT_NE(Read(NewFile()).find("still logging"), std::string::npos);
  EXPECT_FALSE(rafttest::FileExists(dir() + "/no-such-dir/log.txt"));
}

TEST_F(LoggerTest, FlushWritesEverythingQueuedBeforeIt) {
  kvlog::SetFile(NewFile());
  for (int i = 0; i < 2000; ++i) {
    KVLOG_INFO("queued %d", i);
  }
  kvlog::Flush();
  const std::string text = Read(NewFile());
  EXPECT_EQ(CountLines(text), 2000u);
  EXPECT_NE(text.find("queued 1999"), std::string::npos);
}

TEST_F(LoggerTest, ShutdownDrainsTheQueueAndLoggingRestarts) {
  kvlog::SetFile(NewFile());
  KVLOG_INFO("before shutdown");
  kvlog::Shutdown();  // 返回时队列里的都写出去了，不用再 Flush
  EXPECT_NE(Read(NewFile()).find("before shutdown"), std::string::npos);
  KVLOG_INFO("after shutdown");
  kvlog::Flush();
  EXPECT_NE(Read(NewFile()).find("after shutdown"), std::string::npos);
}

// 写盘跟不上：队列（65536 行）满了之后 DEBUG / INFO 被丢掉并计数，之后补一条 WARN 说明丢了多少；
// "写出去的 + 丢掉的" 等于一共打的
TEST_F(LoggerTest, DroppedLinesAreCountedAndReportedWhenTheQueueIsFull) {
  PipeSink sink(dir(), "drop");
  ASSERT_TRUE(sink.ok()) << sink.error();
  kvlog::SetLevel(kvlog::Level::kInfo);
  constexpr int kProduced = 200000;
  const uint64_t droppedBefore = kvlog::DroppedLines();
  for (int i = 0; i < kProduced; ++i) {
    KVLOG_INFO("flood line %d", i);
  }
  const uint64_t dropped = kvlog::DroppedLines() - droppedBefore;
  EXPECT_GT(dropped, 0u);
  EXPECT_LT(dropped, static_cast<uint64_t>(kProduced));  // 队列里那几万条还在，不算丢

  sink.OpenGate();
  // 警告里的数字就是实际丢掉的条数，它在最后一批的最后一行
  const std::string expected = "dropped " + std::to_string(dropped) + " log lines because the queue was full\n";
  ASSERT_TRUE(sink.WaitForText(expected, 15000));
  const std::string text = sink.Text();
  const size_t written = CountOccurrences(text, "flood line ");
  EXPECT_EQ(written + dropped, static_cast<size_t>(kProduced));
}

// WARN / ERROR 不丢：队列满了也照常入队
TEST_F(LoggerTest, WarningsAndErrorsAreNeverDropped) {
  PipeSink sink(dir(), "keep");
  ASSERT_TRUE(sink.ok()) << sink.error();
  kvlog::SetLevel(kvlog::Level::kWarn);
  const uint64_t droppedBefore = kvlog::DroppedLines();
  for (int i = 0; i < 20000; ++i) {
    KVLOG_WARN("important line %d", i);
  }
  EXPECT_EQ(kvlog::DroppedLines(), droppedBefore);
  sink.OpenGate();
  ASSERT_TRUE(sink.WaitForText("important line 19999\n", 15000));
  EXPECT_EQ(CountOccurrences(sink.Text(), "important line "), 20000u);
}

TEST_F(LoggerTest, SignalTriggersAMetricsDump) {
  kvlog::SetFile(NewFile());
  kvlog::SetDumper([]() { return "# TYPE demo_total counter\ndemo_total 5\n"; });
  ASSERT_TRUE(kvlog::InstallDumpSignal(SIGUSR1));
  KVLOG_INFO("before the dump");
  kvlog::Flush();
  EXPECT_EQ(Read(NewFile()).find("demo_total 5"), std::string::npos);  // 没发信号之前没有快照

  ::raise(SIGUSR1);
  const std::string marker = "] [INFO ] [metrics] demo_total 5\n";
  EXPECT_TRUE(rafttest::WaitFor([&]() { return Read(NewFile()).find(marker) != std::string::npos; }, 3000));
  EXPECT_EQ(Read(NewFile()).find("# TYPE"), std::string::npos);  // 注释行不要
}

TEST_F(LoggerTest, DumpsAreRepeatedWhileAnIntervalIsSet) {
  kvlog::SetFile(NewFile());
  kvlog::SetDumper([]() {
    static int count = 0;  // 只有日志线程调用它
    return "periodic " + std::to_string(++count) + "\n";
  });
  kvlog::SetDumpInterval(1);
  // 设了间隔之后先马上输出一份，之后每秒一份
  EXPECT_TRUE(rafttest::WaitFor([&]() { return Read(NewFile()).find("periodic 1\n") != std::string::npos; }, 3000));
  EXPECT_TRUE(rafttest::WaitFor([&]() { return Read(NewFile()).find("periodic 2\n") != std::string::npos; }, 3000));
}

// 快照要去拿某把锁，而一个线程正拿着这把锁卡在 Flush 里：后台线程不能这时候去生成快照（三方互相等，
// Flush 只能等满它自己的 2 秒超时）。请求留着，Flush 结束之后再输出
TEST_F(LoggerTest, ADumpIsPostponedWhileSomeoneIsFlushing) {
  PipeSink sink(dir(), "postpone");
  ASSERT_TRUE(sink.ok()) << sink.error();
  std::mutex& stateMutex = stateMutex_;
  kvlog::SetDumper([&stateMutex]() {
    std::lock_guard<std::mutex> lock(stateMutex);
    return "dump with lock 1\n";
  });
  ASSERT_TRUE(kvlog::InstallDumpSignal(SIGUSR1));
  kvlog::SetLevel(kvlog::Level::kInfo);

  std::atomic<bool> inFlush{false};
  std::atomic<int> flushMs{-1};
  std::jthread flusher([&](std::stop_token) {
    std::lock_guard<std::mutex> lock(stateMutex);
    for (int i = 0; i < 200000; ++i) {
      KVLOG_INFO("backlog line %d", i);  // 闸门关着，后台线程卡在 write 上，队列里压着几万行
    }
    inFlush = true;
    const auto start = std::chrono::steady_clock::now();
    kvlog::Flush();  // 要等后台线程把积压的写完
    flushMs = static_cast<int>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count());
  });

  ASSERT_TRUE(rafttest::WaitFor([&]() { return inFlush.load(); }, 30000));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));  // flusher 已经在 Flush 里等着了
  ::raise(SIGUSR1);
  sink.OpenGate();  // 后台线程现在才能继续写；它发现快照请求的时候 flusher 还在 Flush 里
  flusher.join();
  EXPECT_GE(flushMs.load(), 0);
  EXPECT_LT(flushMs.load(), 1500) << "Flush 等了 " << flushMs.load() << " ms：像是去等一份拿不到锁的快照了";

  // Flush 结束、锁放开之后，那份被推迟的快照要出来
  ASSERT_TRUE(sink.WaitForText("dump with lock 1\n", 5000));
}

}  // namespace

int main(int argc, char** argv) {
  const int code = rafttest::RunTests(argc, argv, []() {
    // 这两个环境变量会改变日志器的默认行为，CI 机器上碰巧设了的话用例会莫名失败
    ::unsetenv("KVRAFT_LOG_LEVEL");
    ::unsetenv("KVRAFT_METRICS_INTERVAL");
    std::filesystem::create_directories(rafttest::TestTmpRoot());
    g_defaultFile = rafttest::TestTmpRoot() + "/logger-test.log";
    kvlog::SetFile(g_defaultFile);
  });
  kvlog::Shutdown();
  rafttest::RemoveAllTempDirs();
  return code;
}
