#include "rprintfault.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace rpcfault {

namespace {

constexpr const char *kFaultFileEnv = "KVRAFT_FAULT_FILE";
// 两次检查规则文件是否变化之间的最小间隔
constexpr int64_t kReloadCheckIntervalMs = 100;
// 单条延迟规则允许的最大毫秒数（防止手滑写出一个把集群卡死的延迟）
constexpr int kMaxDelayMs = 60000;

struct Rule {
  int localPort = 0;  // 0 表示 *（任何本机端口）
  bool inbound = false;
  bool drop = true;
  int peerPort = 0;  // 0 表示 *
  int percent = 0;   // drop：丢弃百分比
  int minMs = 0;     // delay：延迟区间
  int maxMs = 0;
};

struct Decision {
  bool drop = false;
  int delayMs = 0;
};

int64_t NowMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

// 是否设置了 KVRAFT_FAULT_FILE。进程启动后第一次调用时读一次，之后不变
bool Enabled() {
  static const bool enabled = (std::getenv(kFaultFileEnv) != nullptr);
  return enabled;
}

int RandomBetween(int lo, int hi) {
  thread_local std::mt19937 rng(static_cast<uint32_t>(std::random_device{}()) ^
                                static_cast<uint32_t>(std::hash<std::thread::id>{}(std::this_thread::get_id())));
  return std::uniform_int_distribution<int>(lo, hi)(rng);
}

// 解析一个 [lo, hi] 范围内的十进制非负整数
bool ParseInt(const std::string &token, int lo, int hi, int *out) {
  if (token.empty() || token.size() > 9) {
    return false;
  }
  for (char c : token) {
    if (c < '0' || c > '9') {
      return false;
    }
  }
  const int value = std::atoi(token.c_str());
  if (value < lo || value > hi) {
    return false;
  }
  *out = value;
  return true;
}

// 解析一行规则；格式不对返回 false，reason 带回原因
bool ParseRule(const std::string &line, Rule *rule, std::string *reason) {
  std::istringstream iss(line);
  std::string local, direction, action, peer;
  if (!(iss >> local >> direction >> action >> peer)) {
    *reason = "字段不够，应为 <本机端口|*> <in|out> <drop|delay> <对端端口|*> <百分比 | 最小毫秒 最大毫秒>";
    return false;
  }
  if (local != "*" && !ParseInt(local, 1, 65535, &rule->localPort)) {
    *reason = "本机端口应是 * 或 1~65535 的整数：" + local;
    return false;
  }
  if (direction == "in") {
    rule->inbound = true;
  } else if (direction == "out") {
    rule->inbound = false;
  } else {
    *reason = "方向只能是 in 或 out：" + direction;
    return false;
  }
  if (peer != "*" && !ParseInt(peer, 1, 65535, &rule->peerPort)) {
    *reason = "对端端口应是 * 或 1~65535 的整数：" + peer;
    return false;
  }
  std::string extra1, extra2, extra3;
  if (action == "drop") {
    rule->drop = true;
    if (!(iss >> extra1) || !ParseInt(extra1, 0, 100, &rule->percent) || (iss >> extra2)) {
      *reason = "drop 的百分比应是 0~100 的整数";
      return false;
    }
    return true;
  }
  if (action == "delay") {
    rule->drop = false;
    if (!(iss >> extra1 >> extra2) || !ParseInt(extra1, 0, kMaxDelayMs, &rule->minMs) ||
        !ParseInt(extra2, 0, kMaxDelayMs, &rule->maxMs) || rule->minMs > rule->maxMs || (iss >> extra3)) {
      *reason = "delay 应写成 <最小毫秒> <最大毫秒>（0~" + std::to_string(kMaxDelayMs) + " 的整数，最小值不大于最大值）";
      return false;
    }
    return true;
  }
  *reason = "动作只能是 drop 或 delay：" + action;
  return false;
}

class FaultTable {
 public:
  static FaultTable &Instance() {
    static FaultTable table;
    return table;
  }

  void SetLocalPort(int port) { m_localPort.store(port, std::memory_order_relaxed); }
  int LocalPort() const { return m_localPort.load(std::memory_order_relaxed); }

  Decision Decide(bool inbound, int peerPort) {
    MaybeReload();
    std::shared_lock<std::shared_mutex> lock(m_rulesMtx);
    Decision decision;
    const int local = LocalPort();
    for (const Rule &rule : m_rules) {
      if (rule.inbound != inbound || (rule.localPort != 0 && rule.localPort != local) ||
          (rule.peerPort != 0 && rule.peerPort != peerPort)) {
        continue;
      }
      if (rule.drop) {
        if (RandomBetween(0, 99) < rule.percent) {
          return Decision{true, 0};
        }
      } else {
        decision.delayMs = std::max(decision.delayMs, RandomBetween(rule.minMs, rule.maxMs));
      }
    }
    return decision;
  }

  int ActiveRules() {
    MaybeReload();
    std::shared_lock<std::shared_mutex> lock(m_rulesMtx);
    return static_cast<int>(m_rules.size());
  }

 private:
  FaultTable() = default;

  // 每隔 kReloadCheckIntervalMs 最多读一次规则文件；内容与上次加载的不同才重新解析。
  // 用文件内容而不是修改时间来判断变化：测试会在同一秒内反复改写这个小文件，
  // 而且有些文件系统（跨系统挂载盘）的修改时间只有秒级精度
  void MaybeReload() {
    const char *path = std::getenv(kFaultFileEnv);
    if (path == nullptr) {
      return;
    }
    const int64_t now = NowMs();
    const int64_t last = m_lastCheckMs.load(std::memory_order_relaxed);
    if (m_loadedOnce && now - last < kReloadCheckIntervalMs) {
      return;
    }
    // 多个线程同时发现到了检查时间，只让一个去读文件；其余的用现有规则，下次再用新的
    std::unique_lock<std::mutex> reloadLock(m_reloadMtx, std::try_to_lock);
    if (!reloadLock.owns_lock()) {
      return;
    }
    m_lastCheckMs.store(now, std::memory_order_relaxed);
    std::string content;
    {
      std::ifstream in(path);
      if (!in.is_open()) {
        content = "";  // 文件不存在：当成没有规则
      } else {
        std::ostringstream ss;
        ss << in.rdbuf();
        content = ss.str();
      }
    }
    {
      std::shared_lock<std::shared_mutex> lock(m_rulesMtx);
      if (m_loadedOnce && content == m_rulesContent) {
        return;
      }
    }
    std::vector<Rule> rules;
    int skipped = 0;
    std::istringstream lines(content);
    std::string line;
    while (std::getline(lines, line)) {
      const size_t hash = line.find('#');
      if (hash != std::string::npos) {
        line = line.substr(0, hash);
      }
      if (line.find_first_not_of(" \t\r\n") == std::string::npos) {
        continue;
      }
      Rule rule;
      std::string reason;
      if (ParseRule(line, &rule, &reason)) {
        rules.push_back(rule);
      } else {
        ++skipped;
        std::cout << "[rpcfault] 规则无法解析，已跳过：" << line << "（" << reason << "）" << std::endl;
      }
    }
    {
      std::unique_lock<std::shared_mutex> lock(m_rulesMtx);
      m_rules = std::move(rules);
      m_rulesContent = std::move(content);
      m_loadedOnce = true;
    }
    std::cout << "[rpcfault] 已加载规则 " << ActiveRulesNoReload() << " 条（" << path << "，无法解析 " << skipped
              << " 行）" << std::endl;
  }

  int ActiveRulesNoReload() {
    std::shared_lock<std::shared_mutex> lock(m_rulesMtx);
    return static_cast<int>(m_rules.size());
  }

  std::atomic<int> m_localPort{0};
  // 规则表读多写少：每次 RPC 判定读一次，规则文件变化时才写。
  // m_rulesContent / m_loadedOnce 也归这把锁保护
  std::shared_mutex m_rulesMtx;
  std::vector<Rule> m_rules;
  std::string m_rulesContent;
  bool m_loadedOnce = false;
  std::mutex m_reloadMtx;
  std::atomic<int64_t> m_lastCheckMs{0};
};

}  // namespace

void SetLocalPort(int port) { FaultTable::Instance().SetLocalPort(port); }
int LocalPort() { return FaultTable::Instance().LocalPort(); }

bool ShouldDropOut(int peerPort) {
  if (!Enabled()) {
    return false;
  }
  return FaultTable::Instance().Decide(false, peerPort).drop;
}

int DelayMsOut(int peerPort) {
  if (!Enabled()) {
    return 0;
  }
  return FaultTable::Instance().Decide(false, peerPort).delayMs;
}

bool ShouldDropIn(int callerPort) {
  if (!Enabled()) {
    return false;
  }
  return FaultTable::Instance().Decide(true, callerPort).drop;
}

int DelayMsIn(int callerPort) {
  if (!Enabled()) {
    return 0;
  }
  return FaultTable::Instance().Decide(true, callerPort).delayMs;
}

int ActiveRules() { return FaultTable::Instance().ActiveRules(); }

}  // namespace rpcfault
