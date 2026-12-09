// RPC 故障注入的单元测试：规则解析（ParseFaultRule）和规则表（按规则文件丢弃 / 延迟、改动后自动生效）
#include <gtest/gtest.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "rprintfault.h"
#include "test_util.h"

namespace {

// 规则文件放在哪。main 里在跑任何用例之前设置环境变量 KVRAFT_FAULT_FILE 指向它：
// 故障注入是否开启是在进程里第一次用到时读一次环境变量，之后就不再看了
std::string g_rulesPath;

class FaultRuleParseTest : public ::testing::Test {};

TEST_F(FaultRuleParseTest, DropRule) {
  rpcfault::FaultRule rule;
  std::string reason = "untouched";
  ASSERT_TRUE(rpcfault::ParseFaultRule("7788 out drop 9000 30", &rule, &reason));
  EXPECT_EQ(rule.localPort, 7788);
  EXPECT_FALSE(rule.inbound);
  EXPECT_TRUE(rule.drop);
  EXPECT_EQ(rule.peerPort, 9000);
  EXPECT_EQ(rule.percent, 30);
}

TEST_F(FaultRuleParseTest, DelayRule) {
  rpcfault::FaultRule rule;
  std::string reason;
  ASSERT_TRUE(rpcfault::ParseFaultRule("7788 in delay 9000 50 150", &rule, &reason));
  EXPECT_EQ(rule.localPort, 7788);
  EXPECT_TRUE(rule.inbound);
  EXPECT_FALSE(rule.drop);
  EXPECT_EQ(rule.peerPort, 9000);
  EXPECT_EQ(rule.minMs, 50);
  EXPECT_EQ(rule.maxMs, 150);
}

TEST_F(FaultRuleParseTest, WildcardsAndBoundaries) {
  // * 表示任意端口；百分比 0 和 100、延迟 0 和上限都是合法的
  const std::vector<std::string> valid = {
      "*    out drop   *   0",   "*    out drop   *   100", "*    in  drop   *   100",
      "1    in  drop   65535 100", "65535 out delay 1 0 0", "*    out delay  *   60000 60000",
  };
  for (const std::string& line : valid) {
    rpcfault::FaultRule rule;
    std::string reason;
    EXPECT_TRUE(rpcfault::ParseFaultRule(line, &rule, &reason)) << line << " -> " << reason;
  }

  rpcfault::FaultRule rule;
  std::string reason;
  ASSERT_TRUE(rpcfault::ParseFaultRule("* out drop * 100", &rule, &reason));
  EXPECT_EQ(rule.localPort, 0);
  EXPECT_EQ(rule.peerPort, 0);
  EXPECT_EQ(rule.percent, 100);
}

TEST_F(FaultRuleParseTest, RejectsMalformedRules) {
  const std::vector<std::string> invalid = {
      "",                                  // 空行
      "7788 out",                          // 字段不够
      "0 out drop * 100",                  // 端口从 1 开始
      "65536 out drop * 100",              // 端口到 65535 为止
      "abc out drop * 100",                // 不是数字
      "7788 sideways drop * 100",          // 方向只能是 in / out
      "7788 out bounce * 100",             // 动作只能是 drop / delay
      "7788 out drop * 101",               // 百分比超过 100
      "7788 out drop * -1",                // 只认十进制非负整数
      "7788 out drop * 50 extra",          // 多了一个字段
      "7788 out drop * 0 extra",           //
      "7788 out delay * 150 50",           // 最小值大于最大值
      "7788 out delay * 60001 60001",      // 延迟上限 60000ms
      "7788 out delay * 10",               // delay 要两个数
      "7788 out delay * 10 20 30",         // 多了一个字段
      "7788 out drop 0 100",               // 对端端口 0 不合法（* 才表示任意）
  };
  for (const std::string& line : invalid) {
    rpcfault::FaultRule rule;
    std::string reason;
    EXPECT_FALSE(rpcfault::ParseFaultRule(line, &rule, &reason)) << "[" << line << "]";
    EXPECT_FALSE(reason.empty()) << "[" << line << "] 解析失败却没有带回原因";
  }
}

// ---------------- 规则表：环境变量 + 规则文件 ----------------

class FaultTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    WriteRules("");
    rpcfault::SetLocalPort(7788);
    ASSERT_TRUE(rafttest::WaitFor([]() { return rpcfault::ActiveRules() == 0; }, 3000));
  }

  // 改规则文件，等规则表重新读一遍（它最多每 100ms 检查一次文件）。返回 false 表示等了 3 秒规则条数还不是 expected。
  // 不能只等"条数变成 expected"：新旧规则条数相同时条数一开始就是对的，表里却还是旧规则，所以先睡过一个检查间隔
  static bool LoadRules(const std::string& content, int expected) {
    WriteRules(content);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    return rafttest::WaitFor([expected]() { return rpcfault::ActiveRules() == expected; }, 3000);
  }

  static void WriteRules(const std::string& content) { rafttest::WriteFile(g_rulesPath, content); }
};

TEST_F(FaultTableTest, OutDropRuleOnlyMatchesItsDirection) {
  ASSERT_TRUE(LoadRules("7788 out drop * 100\n", 1));
  EXPECT_TRUE(rpcfault::ShouldDropOut(9000));
  EXPECT_FALSE(rpcfault::ShouldDropIn(9000));
  EXPECT_EQ(rpcfault::DelayMsOut(9000), 0);
  EXPECT_EQ(rpcfault::LocalPort(), 7788);
}

TEST_F(FaultTableTest, InDropRuleOnlyMatchesItsDirection) {
  ASSERT_TRUE(LoadRules("* in drop 9000 100\n", 1));
  EXPECT_TRUE(rpcfault::ShouldDropIn(9000));
  EXPECT_FALSE(rpcfault::ShouldDropIn(9001));
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
}

TEST_F(FaultTableTest, LocalPortMustMatchUnlessWildcard) {
  ASSERT_TRUE(LoadRules("7789 out drop * 100\n", 1));
  // 本机端口是 7788，规则写的是 7789：不生效
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
}

TEST_F(FaultTableTest, PeerPortMustMatchUnlessWildcard) {
  ASSERT_TRUE(LoadRules("7788 out drop 9001 100\n", 1));
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
  EXPECT_TRUE(rpcfault::ShouldDropOut(9001));
}

TEST_F(FaultTableTest, PercentZeroNeverDropsAndHundredAlwaysDrops) {
  ASSERT_TRUE(LoadRules("* out drop * 0\n", 1));
  for (int i = 0; i < 200; ++i) {
    EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
  }
  ASSERT_TRUE(LoadRules("* out drop * 100\n", 1));
  for (int i = 0; i < 200; ++i) {
    EXPECT_TRUE(rpcfault::ShouldDropOut(9000));
  }
}

TEST_F(FaultTableTest, PercentRoughlyMatchesFrequency) {
  // 丢一半：2000 次里丢弃的次数应该落在 45%~55%（标准差约 1.1%，这个范围有十几个标准差那么宽）
  ASSERT_TRUE(LoadRules("* out drop * 50\n", 1));
  int dropped = 0;
  const int trials = 2000;
  for (int i = 0; i < trials; ++i) {
    if (rpcfault::ShouldDropOut(9000)) {
      ++dropped;
    }
  }
  EXPECT_GE(dropped, trials * 45 / 100);
  EXPECT_LE(dropped, trials * 55 / 100);
}

TEST_F(FaultTableTest, DelayIsWithinRangeAndOnlyInItsDirection) {
  ASSERT_TRUE(LoadRules("7788 out delay 9000 10 20\n", 1));
  for (int i = 0; i < 200; ++i) {
    const int delay = rpcfault::DelayMsOut(9000);
    EXPECT_GE(delay, 10);
    EXPECT_LE(delay, 20);
  }
  EXPECT_EQ(rpcfault::DelayMsOut(9001), 0);
  EXPECT_EQ(rpcfault::DelayMsIn(9000), 0);
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
}

TEST_F(FaultTableTest, FixedDelayRuleIsExact) {
  ASSERT_TRUE(LoadRules("* in delay * 40 40\n", 1));
  for (int i = 0; i < 50; ++i) {
    EXPECT_EQ(rpcfault::DelayMsIn(9000), 40);
  }
}

TEST_F(FaultTableTest, SeveralDelayRulesCombineToTheLongest) {
  ASSERT_TRUE(LoadRules("* out delay 9000 5 5\n* out delay * 30 30\n", 2));
  for (int i = 0; i < 50; ++i) {
    EXPECT_EQ(rpcfault::DelayMsOut(9000), 30);
  }
  EXPECT_EQ(rpcfault::DelayMsOut(9001), 30);
}

TEST_F(FaultTableTest, CommentsAndBadLinesAreSkipped) {
  // 注释、空行、行尾注释不算规则；解析不了的那一行被跳过，其余照常生效
  ASSERT_TRUE(LoadRules("# 全部丢弃\n\n   \n7788 out drop * 100   # 行尾注释\nthis is not a rule\n", 1));
  EXPECT_TRUE(rpcfault::ShouldDropOut(9000));
}

TEST_F(FaultTableTest, EditingTheFileTakesEffectWithoutRestart) {
  ASSERT_TRUE(LoadRules("* out drop * 100\n", 1));
  EXPECT_TRUE(rpcfault::ShouldDropOut(9000));
  // 愈合：清空规则文件，请求恢复通行
  ASSERT_TRUE(LoadRules("", 0));
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
  EXPECT_EQ(rpcfault::DelayMsOut(9000), 0);
  // 再换成分区另一半（入站丢弃）
  ASSERT_TRUE(LoadRules("* in drop * 100\n", 1));
  EXPECT_TRUE(rpcfault::ShouldDropIn(9000));
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
}

TEST_F(FaultTableTest, MissingFileMeansNoRules) {
  ASSERT_TRUE(LoadRules("* out drop * 100\n", 1));
  std::remove(g_rulesPath.c_str());
  ASSERT_TRUE(rafttest::WaitFor([]() { return rpcfault::ActiveRules() == 0; }, 3000));
  EXPECT_FALSE(rpcfault::ShouldDropOut(9000));
}

}  // namespace

int main(int argc, char** argv) {
  // 规则文件放在一个临时目录里，全部用例跑完之后连同目录一起删掉
  std::unique_ptr<rafttest::TempDir> rulesDir;
  return rafttest::RunTests(argc, argv, [&rulesDir]() {
    rulesDir = std::make_unique<rafttest::TempDir>("rules");
    g_rulesPath = rulesDir->path() + "/fault.conf";
    ::setenv("KVRAFT_FAULT_FILE", g_rulesPath.c_str(), 1);
  });
}
