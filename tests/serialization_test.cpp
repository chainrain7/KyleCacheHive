// 序列化格式的单元测试：raft 日志里的命令（Op）、RPC 分帧（rpcframe）、KV 状态机快照（kvSnapshot）
#include <gtest/gtest.h>

#include <map>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "kvSnapshot.h"
#include "rpcframe.h"
#include "skipList.h"
#include "test_util.h"
#include "util.h"

namespace {

// ---------------- Op：KV 层写进 raft 日志的命令 ----------------

TEST(OpTest, RoundTripsEveryField) {
  // key / value 里的任意字节都要能原样往返：控制字符、引号、反斜杠、非 ASCII、很大的值
  Op op;
  op.Operation = "Append";
  op.Key = std::string("k\x01\"\n\\") + "中文";
  op.Value = std::string(300 * 1024, 'x') + std::string("\0\1\2", 3);
  op.ClientId = "client-7";
  op.RequestId = 42;

  Op back;
  ASSERT_TRUE(back.parseFromString(op.asString()));
  EXPECT_EQ(back.Operation, op.Operation);
  EXPECT_EQ(back.Key, op.Key);
  EXPECT_EQ(back.Value, op.Value);
  EXPECT_EQ(back.ClientId, op.ClientId);
  EXPECT_EQ(back.RequestId, op.RequestId);
}

TEST(OpTest, DefaultOpIsTheNoOpEntry) {
  // leader 当选时追加的 no-op 是一个值初始化的 Op：Operation 为空、RequestId 为 0
  Op op;
  Op back;
  ASSERT_TRUE(back.parseFromString(op.asString()));
  EXPECT_EQ(back.Operation, "");
  EXPECT_EQ(back.Key, "");
  EXPECT_EQ(back.Value, "");
  EXPECT_EQ(back.ClientId, "");
  EXPECT_EQ(back.RequestId, 0);
}

TEST(OpTest, RejectsBytesThatAreNotAnOp) {
  Op op;
  // 字段号 31、wire type 7：不是合法的 protobuf
  EXPECT_FALSE(op.parseFromString(std::string("\xff\xff\xff\xff", 4)));
}

TEST(OpTest, SameOpSameBytes) {
  // 同样的命令序列化结果相同：日志条目按 (下标, 任期) 比较命令时依赖这一点
  Op a;
  a.Operation = "Put";
  a.Key = "k";
  Op b = a;
  EXPECT_EQ(a.asString(), b.asString());
}

// ---------------- rpcframe：RPC 的线上格式 ----------------

TEST(RpcFrameTest, LengthPrefixedRoundTrip) {
  // 大小取 TCP 包边界前后的值：分帧之后消息大小不再受单个包限制
  for (size_t size : {0u, 1u, 3u, 255u, 256u, 65535u, 65536u, 300000u}) {
    const std::string payload(size, static_cast<char>(size % 128));
    const std::string frame = rpcframe::Encode(payload);
    ASSERT_EQ(frame.size(), 4 + size);
    ASSERT_EQ(rpcframe::DecodeLength(frame.data()), size);
    EXPECT_EQ(frame.substr(4), payload);
  }
}

TEST(RpcFrameTest, LengthIsFourBytesBigEndian) {
  char buf[4] = {0, 0, 0, 0};
  rpcframe::EncodeLength(0x01020304u, buf);
  EXPECT_EQ(buf[0], 1);
  EXPECT_EQ(buf[1], 2);
  EXPECT_EQ(buf[2], 3);
  EXPECT_EQ(buf[3], 4);
  EXPECT_EQ(rpcframe::DecodeLength(buf), 0x01020304u);

  rpcframe::EncodeLength(0u, buf);
  EXPECT_EQ(rpcframe::DecodeLength(buf), 0u);
  rpcframe::EncodeLength(0xffffffffu, buf);
  EXPECT_EQ(rpcframe::DecodeLength(buf), 0xffffffffu);
}

TEST(RpcFrameTest, FrameLimitCoversTheLargestValue) {
  // 单个值的上限是 300KB 上下（t7），一帧的上限必须远大于它
  EXPECT_GE(rpcframe::kMaxFrameLength, 4u * 1024 * 1024);
}

// ---------------- kvSnapshot：KV 状态机快照 ----------------

using KeyValue = std::pair<std::string, std::string>;

TEST(KvSnapshotTest, RoundTripsDataAndDedupTable) {
  const std::vector<KeyValue> kv = {{"a", "1"}, {"b", "2"}, {"c", "3"}};
  const std::unordered_map<std::string, int> lastRequestId = {{"client-1", 7}, {"client-2", 100}};
  const std::string bytes = kvSnapshot::Encode(kv, lastRequestId);

  const kvSnapshot::Decoded decoded = kvSnapshot::Decode(bytes);
  EXPECT_EQ(decoded.kv, kv);
  EXPECT_EQ(decoded.lastRequestId, lastRequestId);
}

TEST(KvSnapshotTest, EmptySnapshotIsEmptyState) {
  const std::string bytes = kvSnapshot::Encode({}, {});
  // 空快照是合法状态（没有任何数据），解码出来也是空的，不能和解码失败混在一起
  const kvSnapshot::Decoded decoded = kvSnapshot::Decode(bytes);
  EXPECT_TRUE(decoded.kv.empty());
  EXPECT_TRUE(decoded.lastRequestId.empty());
}

TEST(KvSnapshotTest, SpecialBytesSurvive) {
  // key / value 里的任意字节、重复出现的 value、空串，都要原样回来。kv 按字典序排好：
  // 带 \0 的 "a\0b" 排在最前，UTF-8 编码的中文排在 ASCII 之后
  const std::vector<KeyValue> kv = {
      {std::string("a\0b", 3), std::string("\n\1\2", 3)}, {"empty", ""}, {"same", "dup"}, {"zzz", "dup"}, {"中文", "值"}};
  const kvSnapshot::Decoded decoded = kvSnapshot::Decode(kvSnapshot::Encode(kv, {{"c", -1}}));
  EXPECT_EQ(decoded.kv, kv);
  EXPECT_EQ(decoded.lastRequestId.at("c"), -1);
}

TEST(KvSnapshotTest, InsertionOrderOfTheDedupTableDoesNotMatter) {
  // 去重表是 unordered_map，两份内容相同的快照，去重表的插入顺序可以不同。
  // protobuf 的 map 字段按它内部迭代的顺序输出，所以编码结果不保证逐字节相同；
  // 这里检查的是解码之后内容一样（比较快照只能这样比，不能比字节）
  std::unordered_map<std::string, int> a;
  std::unordered_map<std::string, int> b;
  for (int i = 0; i < 50; ++i) {
    a["client" + std::to_string(i)] = i;
    b["client" + std::to_string(49 - i)] = 49 - i;
  }
  const std::vector<KeyValue> kv = {{"k", "v"}};
  const kvSnapshot::Decoded fromA = kvSnapshot::Decode(kvSnapshot::Encode(kv, a));
  const kvSnapshot::Decoded fromB = kvSnapshot::Decode(kvSnapshot::Encode(kv, b));
  EXPECT_EQ(fromA.kv, fromB.kv);
  EXPECT_EQ(fromA.lastRequestId, fromB.lastRequestId);
  ASSERT_EQ(fromB.lastRequestId.size(), 50u);
  EXPECT_EQ(fromB.lastRequestId.at("client33"), 33);
}

// 快照出错时进程直接断言退出（退出码 1）。死亡测试放在单独的 suite 里，gtest 会在同一个程序里最先跑它们
TEST(KvSnapshotDeathTest, EncodeRejectsUnsortedInput) {
  // 快照里的 kv 约定按 key 升序保存，安装时按这个约定整体装载；乱序的输入不能悄悄编进去
  const std::vector<KeyValue> unsorted = {{"b", "2"}, {"a", "1"}};
  EXPECT_EXIT(kvSnapshot::Encode(unsorted, {}), ::testing::ExitedWithCode(EXIT_FAILURE), "kvSnapshot::Encode");
}

TEST(KvSnapshotDeathTest, DecodeRefusesCorruptBytes) {
  // 快照解不开说明文件坏了：必须报错，不能当成空快照装进状态机（那样等于把数据清空）
  EXPECT_EXIT(kvSnapshot::Decode(std::string("\xff\xff\xff\xff", 4)), ::testing::ExitedWithCode(EXIT_FAILURE),
              "kvSnapshot::Decode");
}

TEST(KvSnapshotTest, InstallingSnapshotReplacesStaleStateMachine) {
  // 一个节点落后了很久：它的状态机里是旧值，还有快照之后已经不存在的 key。
  // 装 leader 的快照之后，它的状态机必须和 leader 做快照那一刻一模一样
  SkipList<std::string, std::string> leader(16, 0.25);
  for (const KeyValue& item : std::vector<KeyValue>{{"a", "new-a"}, {"b", "new-b"}, {"c", "new-c"}}) {
    std::string key = item.first;
    std::string value = item.second;
    leader.insert_set_element(key, value);
  }
  std::vector<KeyValue> leaderKv;
  leader.for_each([&leaderKv](const std::string& key, const std::string& value) { leaderKv.emplace_back(key, value); });
  const std::string snapshot = kvSnapshot::Encode(leaderKv, {{"client-1", 9}});

  SkipList<std::string, std::string> follower(16, 0.25);
  for (const KeyValue& item : std::vector<KeyValue>{{"a", "old-a"}, {"b", "old-b"}, {"removed", "old-removed"}}) {
    std::string key = item.first;
    std::string value = item.second;
    follower.insert_set_element(key, value);
  }

  const kvSnapshot::Decoded decoded = kvSnapshot::Decode(snapshot);
  follower.reload_sorted(decoded.kv);

  std::vector<KeyValue> followerKv;
  follower.for_each([&followerKv](const std::string& key, const std::string& value) { followerKv.emplace_back(key, value); });
  EXPECT_EQ(followerKv, leaderKv);
  EXPECT_EQ(follower.size(), 3);
  EXPECT_EQ(decoded.lastRequestId.at("client-1"), 9);
}

}  // namespace

int main(int argc, char** argv) { return rafttest::RunTests(argc, argv); }
