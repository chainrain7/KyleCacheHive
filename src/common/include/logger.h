//
//

#ifndef KVRAFT_LOGGER_H
#define KVRAFT_LOGGER_H

#include <cstdint>
#include <functional>
#include <string>

#include "config.h"

// 异步分级日志。调用线程只做格式化和入队，写文件在后台线程里做：持 raft 锁的路径上打日志不会卡住整个节点
//（原来是同步 printf，每条日志都要等系统调用返回）。
//
// 四个级别：DEBUG / INFO / WARN / ERROR
//  - 进程的最低输出级别由环境变量 KVRAFT_LOG_LEVEL 决定（debug / info / warn / error，默认 info），第一次用到时读一次
//  - Release 构建（没开 CMake 选项 KVRAFT_DEBUG）里 DEBUG 日志整个不编进去：连参数都不求值，不开就没有开销。
//    各处原来的 DPrintf 现在就是它
//  - 输出到 stderr；环境变量 KVRAFT_LOG_FILE 指定文件时追加写到文件，路径里可以带一个 %d，换成节点号
//
// 队列有上限（65536 行）。写盘跟不上时 DEBUG / INFO 会被丢掉并计数（之后补一条 WARN 说明丢了多少），
// 业务线程最多等一次很短的入队；WARN / ERROR 量小，满了也照常入队，不丢
//
// 指标快照：SetDumper 登记一个"生成快照文本"的函数，InstallDumpSignal(SIGUSR1) 之后给进程发这个信号，
// 后台线程就会把快照写进日志（信号处理函数里只设一个标志）。SetDumpInterval 还可以让它定期输出
namespace kvlog {

enum class Level : int { kDebug = 0, kInfo = 1, kWarn = 2, kError = 3 };

// 当前的最低输出级别。第一次调用时读环境变量 KVRAFT_LOG_LEVEL（debug / info / warn / error，默认 info）
int MinLevel();

// 这个级别现在要不要输出。Release 构建里对 DEBUG 恒为 false（编译期常量：调用点传进去的参数不会被执行）
inline bool Enabled(Level level) {
  constexpr int kLowestCompiledLevel = (KVRAFT_DEBUG != 0) ? static_cast<int>(Level::kDebug) : static_cast<int>(Level::kInfo);
  return static_cast<int>(level) >= kLowestCompiledLevel && static_cast<int>(level) >= MinLevel();
}

// 一条日志：按 printf 的格式化，放进队列。级别没开的时候调用方自己用 Enabled 先判过
void Write(Level level, const char* file, int line, const char* format, ...) __attribute__((format(printf, 4, 5)));

// 已经格式化好的多行文本，去掉空行之后每一行各成一条日志（指标快照用）
void WriteText(Level level, const std::string& text);

// 输出到文件（追加）。path 里的 %d 换成节点号（SetNodeId 设过的；没设过就是 0）。
// 打不开文件时继续写 stderr，并输出一条 WARN
void SetFile(const std::string& path);
void SetNodeId(int id);

// 改 / 看当前最低输出级别（环境变量 KVRAFT_LOG_LEVEL 是它的初值）
void SetLevel(Level level);
Level GetLevel();

// 环境变量取值的解析（单独拿出来是为了能测）
// 级别名：debug / info / warn / error（不分大小写，warn 也接受 warning）；认不出来返回 false
bool ParseLevelName(const char* text, Level* level);
// KVRAFT_METRICS_INTERVAL 的取值：正整数秒，认出来返回秒数（上限一天），认不出来返回 0（= 不定期输出）
int ParseDumpIntervalSeconds(const char* text);

// 等后台线程把已经入队的日志写出去。进程要退出（尤其是出错退出）之前调，免得最后几条日志丢了
void Flush();
// 写完队列、停后台线程。正常退出的程序（测试、命令行工具）用；第一次打日志时会自动把这一步登记成 atexit 钩子
void Shutdown();

// 指标快照
void SetDumper(std::function<std::string()> dumper);
// 每隔多少秒输出一次快照，设了之后先马上输出一份；0 = 不定期输出（默认，环境变量 KVRAFT_METRICS_INTERVAL 是初值）。
// 快照在后台线程上生成、不持日志锁：dumper 可以去拿别的锁，也可以自己打日志（那些行排在快照前面）；
// 但不要做耗时的事——它运行期间日志没有人写
void SetDumpInterval(int seconds);
// 让给进程发 signalNumber 等于"输出一份快照"。返回 false 表示注册失败（信号被占用）
bool InstallDumpSignal(int signalNumber);

// 因为队列满丢掉的日志条数（累计）
uint64_t DroppedLines();

}  // namespace kvlog

// 用法同 printf：KVLOG_INFO("node %d became leader at term %d", me, term);
// 名字带 KV 前缀是因为 muduo 的 Logging.h 里已经有一组叫 LOG_INFO / LOG_ERROR 的宏
#define KVRAFT_LOG(level, fmt, ...)                              \
  do {                                                           \
    if (::kvlog::Enabled(level)) {                               \
      ::kvlog::Write((level), __FILE__, __LINE__, fmt, ##__VA_ARGS__); \
    }                                                            \
  } while (false)
#define KVLOG_DEBUG(fmt, ...) KVRAFT_LOG(::kvlog::Level::kDebug, fmt, ##__VA_ARGS__)
#define KVLOG_INFO(fmt, ...) KVRAFT_LOG(::kvlog::Level::kInfo, fmt, ##__VA_ARGS__)
#define KVLOG_WARN(fmt, ...) KVRAFT_LOG(::kvlog::Level::kWarn, fmt, ##__VA_ARGS__)
#define KVLOG_ERROR(fmt, ...) KVRAFT_LOG(::kvlog::Level::kError, fmt, ##__VA_ARGS__)

#endif  // KVRAFT_LOGGER_H
