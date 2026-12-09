//
//

#include "logger.h"

#include <fcntl.h>
#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdarg>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <mutex>
#include <thread>

namespace kvlog {

namespace {

constexpr size_t kMaxQueuedLines = 1u << 16;  // 队列里最多压这么多行
constexpr size_t kMaxMessageBytes = 4096;     // 单条日志的消息部分最长这么多字节，再长截断
constexpr int kWakeUpMs = 100;                // 后台线程最长睡这么久，醒来检查有没有快照请求
constexpr int kFlushWaitMs = 2000;            // Flush 最多等多久

const char* LevelName(Level level) {
  switch (level) {
    case Level::kDebug:
      return "DEBUG";
    case Level::kInfo:
      return "INFO ";
    case Level::kWarn:
      return "WARN ";
    case Level::kError:
      return "ERROR";
  }
  return "?????";
}

int LevelFromEnv() {
  const char* text = ::getenv("KVRAFT_LOG_LEVEL");
  if (text == nullptr) {
    // 没设环境变量：Debug 构建默认全开（既然专门开了 KVRAFT_DEBUG），Release 构建默认从 INFO 起
    return (KVRAFT_DEBUG != 0) ? static_cast<int>(Level::kDebug) : static_cast<int>(Level::kInfo);
  }
  Level level = Level::kInfo;
  if (ParseLevelName(text, &level)) {
    return static_cast<int>(level);
  }
  // 这里不能走日志器（它正在初始化，会绕回来）；空串也当没设
  if (*text != '\0') {
    std::fprintf(stderr, "[logger] 环境变量 KVRAFT_LOG_LEVEL 的值 \"%s\" 无法识别（可用 debug / info / warn / error），按 info 处理\n",
                 text);
  }
  return static_cast<int>(Level::kInfo);
}

int IntervalFromEnv() {
  const char* text = ::getenv("KVRAFT_METRICS_INTERVAL");
  if (text == nullptr) {
    return 0;
  }
  const int seconds = ParseDumpIntervalSeconds(text);
  if (seconds == 0 && *text != '\0') {
    std::fprintf(stderr, "[logger] 环境变量 KVRAFT_METRICS_INTERVAL 的值 \"%s\" 无法识别（应为正整数秒），不定期输出指标快照\n",
                 text);
  }
  return seconds;
}

// 故意不析构（new 出来不 delete）：日志线程可能一直活到进程结束，静态对象的析构顺序管不到它
struct State {
  std::mutex mutex;
  std::condition_variable cv;
  std::deque<std::string> queue;  // 每个元素是一整行（末尾带换行）
  std::function<std::string()> dumper;
  int dumpIntervalSec = IntervalFromEnv();  // 0 = 不定期输出
  int fd = 2;          // 2 = stderr
  bool ownFd = false;  // fd 是我们自己打开的文件
  bool started = false;
  bool stopping = false;
  bool writing = false;  // 后台线程拿着一批日志正在写（此时不能换 fd）
  int flushing = 0;      // 有几个线程正卡在 Flush 里等队列写完
  uint64_t dropped = 0;  // 队列满的时候丢掉的行数（还没汇报）
  std::thread worker;
  std::thread::id workerId;
};

State& S() {
  static State* state = new State();
  return *state;
}

std::atomic<int> g_minLevel{-1};  // -1 = 还没读环境变量
std::atomic<bool> g_dumpRequested{false};
std::atomic<int> g_nodeId{-1};
std::atomic<uint64_t> g_droppedTotal{0};
std::once_flag g_atexitOnce;

void AppendStamp(std::string* out, Level level, const char* file, int line) {
  struct timespec ts {};
  ::clock_gettime(CLOCK_REALTIME, &ts);
  struct tm local {};
  ::localtime_r(&ts.tv_sec, &local);
  const char* base = ::strrchr(file, '/');
  base = (base != nullptr) ? base + 1 : file;
  char head[128];
  int n = std::snprintf(head, sizeof(head), "[%04d-%02d-%02d %02d:%02d:%02d.%03d] [%s] ", local.tm_year + 1900, local.tm_mon + 1,
                        local.tm_mday, local.tm_hour, local.tm_min, local.tm_sec, static_cast<int>(ts.tv_nsec / 1000000),
                        LevelName(level));
  if (n > 0 && line > 0) {  // 指标快照这类不是代码位置的只写来源名
    n += std::snprintf(head + n, sizeof(head) - static_cast<size_t>(n), "[%s:%d] ", base, line);
  } else if (n > 0) {
    n += std::snprintf(head + n, sizeof(head) - static_cast<size_t>(n), "[%s] ", base);
  }
  if (n > 0) {
    out->append(head, static_cast<size_t>(n));
  }
}

// 一整行：时间 级别 位置 消息。消息末尾的换行去掉，中间的换行换成空格，保证一条日志占一行
std::string MakeLine(Level level, const char* file, int line, const char* message, size_t length) {
  while (length > 0 && (message[length - 1] == '\n' || message[length - 1] == '\r')) {
    --length;
  }
  std::string text;
  text.reserve(length + 128);
  AppendStamp(&text, level, file, line);
  const size_t n = std::min(length, kMaxMessageBytes);
  for (size_t i = 0; i < n; ++i) {
    text.push_back(message[i] == '\n' ? ' ' : message[i]);
  }
  if (length > n) {
    text.append("...");
  }
  text.push_back('\n');
  return text;
}

void WriteAll(int fd, const std::string& text) {
  size_t done = 0;
  while (done < text.size()) {
    const ssize_t n = ::write(fd, text.data() + done, text.size() - done);
    if (n > 0) {
      done += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    return;  // 文件关了、管道断了：这条写不出去，不去阻塞业务
  }
}

void WorkerLoop() {
  State& s = S();
  std::string out;
  auto nextDump = std::chrono::steady_clock::now();
  for (;;) {
    // 这次要不要出一份快照：要的话先把快照函数拷出来，锁外再调
    std::function<std::string()> dumper;
    {
      std::unique_lock<std::mutex> lock(s.mutex);
      s.cv.wait_for(lock, std::chrono::milliseconds(kWakeUpMs), [&] { return s.stopping || !s.queue.empty(); });
      if (s.stopping && s.queue.empty()) {
        s.started = false;  // 之后再有日志会重新起线程
        return;
      }
      const auto now = std::chrono::steady_clock::now();
      const bool wantDump = g_dumpRequested.load() || (s.dumpIntervalSec > 0 && now >= nextDump);
      if (s.dumpIntervalSec > 0 && wantDump) {
        // 周期从这一次算起；落后很多（比如刚从断点续跑）也不连着补好几份
        do {
          nextDump += std::chrono::seconds(s.dumpIntervalSec);
        } while (nextDump <= now);
      }
      // 有人正卡在 Flush 里（多半是出了错、马上要退出进程）的时候不生成快照：快照可能要去拿那个线程
      // 手里的锁（比如 raft 锁），Flush 又在等后台线程把队列写完，三方互相等。信号留下的标志不清，
      // Flush 结束后下一次醒来再输出
      if (wantDump && s.dumper && !s.stopping && s.flushing == 0) {
        g_dumpRequested.store(false);
        dumper = s.dumper;
      }
    }
    // 快照函数必须在锁外调用：它会去拿别的锁（raft 状态锁），而拿着那些锁的线程随时可能来打日志、要日志锁。
    // 持着日志锁调它，两边就会互相等死
    const std::string dump = dumper ? dumper() : std::string();
    int fd = 2;
    out.clear();
    {
      std::lock_guard<std::mutex> lock(s.mutex);
      std::deque<std::string> batch;
      batch.swap(s.queue);
      for (const std::string& text : batch) {
        out += text;
      }
      if (s.dropped > 0) {
        const std::string warning = "dropped " + std::to_string(s.dropped) + " log lines because the queue was full";
        out += MakeLine(Level::kWarn, "logger", 0, warning.c_str(), warning.size());
        s.dropped = 0;
      }
      if (!dump.empty()) {
        // 快照的每一行各加一个时间戳前缀；以 "metrics" 开头的行之间不会夹进别的日志（整批一次 write）
        size_t begin = 0;
        while (begin < dump.size()) {
          const size_t end = dump.find('\n', begin);
          const size_t stop = (end == std::string::npos) ? dump.size() : end;
          const size_t length = stop - begin;
          if (length > 0 && dump[begin] != '#') {  // 注释行（# TYPE）不要
            out += MakeLine(Level::kInfo, "metrics", 0, dump.data() + begin, length);
          }
          if (end == std::string::npos) {
            break;
          }
          begin = end + 1;
        }
      }
      fd = s.fd;
      s.writing = !out.empty();
    }
    WriteAll(fd, out);  // 不持锁写
    {
      std::lock_guard<std::mutex> lock(s.mutex);
      s.writing = false;
      s.cv.notify_all();  // Flush / SetFile 在等
    }
  }
}

void Enqueue(std::string&& text, Level level) {
  State& s = S();
  {
    std::lock_guard<std::mutex> lock(s.mutex);
    if (!s.started) {
      try {
        s.worker = std::thread(&WorkerLoop);
      } catch (const std::system_error&) {
        WriteAll(s.fd, text);  // 起不了线程（资源不够）：这一条同步写掉，不让日志把业务搞崩
        return;
      }
      s.stopping = false;
      s.workerId = s.worker.get_id();
      s.started = true;
    }
    if (s.queue.size() >= kMaxQueuedLines && level < Level::kWarn) {
      ++s.dropped;
      g_droppedTotal.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    s.queue.push_back(std::move(text));
  }
  std::call_once(g_atexitOnce, [] { std::atexit(&Shutdown); });
  s.cv.notify_one();
}

std::string ExpandNodeId(const std::string& path) {
  const size_t pos = path.find("%d");
  if (pos == std::string::npos) {
    return path;
  }
  const int id = g_nodeId.load(std::memory_order_relaxed);
  return path.substr(0, pos) + std::to_string(id >= 0 ? id : 0) + path.substr(pos + 2);
}

void OnDumpSignal(int) { g_dumpRequested.store(true); }

}  // namespace

int MinLevel() {
  int level = g_minLevel.load(std::memory_order_relaxed);
  if (level < 0) {
    level = LevelFromEnv();
    g_minLevel.store(level, std::memory_order_relaxed);
  }
  return level;
}

void Write(Level level, const char* file, int line, const char* format, ...) {
  char stackBuffer[1024];
  va_list args;
  va_start(args, format);
  const int wanted = std::vsnprintf(stackBuffer, sizeof(stackBuffer), format, args);
  va_end(args);
  const char* message = stackBuffer;
  size_t length = 0;
  std::string heap;
  if (wanted < 0) {
    message = "(log message could not be formatted)";
  } else if (static_cast<size_t>(wanted) < sizeof(stackBuffer)) {
    length = static_cast<size_t>(wanted);
  } else {
    heap.assign(static_cast<size_t>(wanted) + 1, '\0');
    va_start(args, format);
    std::vsnprintf(&heap[0], heap.size(), format, args);
    va_end(args);
    heap.resize(static_cast<size_t>(wanted));
    message = heap.data();
    length = heap.size();
  }
  Enqueue(MakeLine(level, file, line, message, length), level);
}

void WriteText(Level level, const std::string& text) {
  // 快照是有人明确要的（信号 / 定时），不因为级别设得高就不见：至少抬到当前的最低级别
  if (static_cast<int>(level) < MinLevel()) {
    level = static_cast<Level>(MinLevel());
  }
  size_t begin = 0;
  while (begin < text.size()) {
    const size_t end = text.find('\n', begin);
    const size_t stop = (end == std::string::npos) ? text.size() : end;
    if (stop > begin) {
      Enqueue(MakeLine(level, "metrics", 0, text.data() + begin, stop - begin), level);
    }
    if (end == std::string::npos) {
      break;
    }
    begin = end + 1;
  }
}

void SetFile(const std::string& path) {
  State& s = S();
  const std::string name = ExpandNodeId(path);
  const int fd = ::open(name.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd < 0) {
    KVLOG_WARN("cannot open log file %s, logs stay on stderr (errno=%d)", name.c_str(), errno);
    return;
  }
  int oldFd = -1;
  bool oldOwn = false;
  {
    std::unique_lock<std::mutex> lock(s.mutex);
    s.cv.wait(lock, [&] { return !s.writing; });  // 后台线程可能正拿着旧的 fd 在写
    oldFd = s.fd;
    oldOwn = s.ownFd;
    s.fd = fd;
    s.ownFd = true;
  }
  if (oldOwn && oldFd >= 0) {
    ::close(oldFd);
  }
}

void SetNodeId(int id) { g_nodeId.store(id, std::memory_order_relaxed); }

void SetLevel(Level level) { g_minLevel.store(static_cast<int>(level), std::memory_order_relaxed); }

Level GetLevel() { return static_cast<Level>(MinLevel()); }

bool ParseLevelName(const char* text, Level* level) {
  std::string name;
  for (const char* p = text; *p != '\0'; ++p) {
    name.push_back(static_cast<char>(::tolower(static_cast<unsigned char>(*p))));
  }
  if (name == "debug") {
    *level = Level::kDebug;
  } else if (name == "info" || name.empty()) {
    *level = Level::kInfo;
  } else if (name == "warn" || name == "warning") {
    *level = Level::kWarn;
  } else if (name == "error") {
    *level = Level::kError;
  } else {
    return false;
  }
  return true;
}

int ParseDumpIntervalSeconds(const char* text) {
  char* end = nullptr;
  const long seconds = ::strtol(text, &end, 10);
  if (end == text || *end != '\0' || seconds <= 0) {
    return 0;
  }
  return static_cast<int>(std::min<long>(seconds, 24 * 60 * 60));
}

void Flush() {
  State& s = S();
  std::unique_lock<std::mutex> lock(s.mutex);
  if (!s.started || s.workerId == std::this_thread::get_id()) {
    return;
  }
  ++s.flushing;
  s.cv.wait_for(lock, std::chrono::milliseconds(kFlushWaitMs),
                [&] { return !s.started || (!s.writing && s.queue.empty()); });
  --s.flushing;
}

void Shutdown() {
  State& s = S();
  std::thread worker;
  {
    std::lock_guard<std::mutex> lock(s.mutex);
    s.stopping = true;
    worker = std::move(s.worker);  // 接过来：之后再有日志会往 s.worker 里放新线程，互不干扰
  }
  s.cv.notify_all();
  if (worker.joinable()) {
    if (worker.get_id() == std::this_thread::get_id()) {
      worker.detach();
    } else {
      worker.join();
    }
  }
}

void SetDumper(std::function<std::string()> dumper) {
  State& s = S();
  std::lock_guard<std::mutex> lock(s.mutex);
  s.dumper = std::move(dumper);
}

void SetDumpInterval(int seconds) {
  State& s = S();
  std::lock_guard<std::mutex> lock(s.mutex);
  s.dumpIntervalSec = seconds > 0 ? seconds : 0;
}

bool InstallDumpSignal(int signalNumber) {
  struct sigaction action {};
  action.sa_handler = &OnDumpSignal;
  ::sigemptyset(&action.sa_mask);
  action.sa_flags = SA_RESTART;  // 不要打断网络线程里正在等的系统调用
  return ::sigaction(signalNumber, &action, nullptr) == 0;
}

uint64_t DroppedLines() { return g_droppedTotal.load(std::memory_order_relaxed); }

}  // namespace kvlog
