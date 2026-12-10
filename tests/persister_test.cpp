// 持久化层（Persister：checkpoint + WAL）的单元测试：恢复、截断回放、换段、写坏的尾部、拒绝启动、落盘策略，
// 以及和参考模型对比的随机操作
#include <unistd.h>

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "Persister.h"
#include "test_util.h"

namespace {

using raftPersistProctoc::RaftState;
using raftRpcProctoc::LogEntry;

LogEntry Entry(int index, int term) {
  LogEntry entry;
  entry.set_logindex(index);
  entry.set_logterm(term);
  entry.set_command("cmd:t" + std::to_string(term) + ":i" + std::to_string(index));
  return entry;
}

struct LogRef {
  int index;
  int term;
};

// 检查恢复出来的状态。logs 是快照点之后的日志，下标从 snapshotIndex + 1 起连续
void ExpectState(const RaftState& state, int term, int votedFor, int snapshotIndex, int snapshotTerm,
                 const std::vector<LogRef>& logs) {
  EXPECT_EQ(state.current_term(), term);
  EXPECT_EQ(state.voted_for(), votedFor);
  EXPECT_EQ(state.last_snapshot_include_index(), snapshotIndex);
  EXPECT_EQ(state.last_snapshot_include_term(), snapshotTerm);
  ASSERT_EQ(state.logs_size(), static_cast<int>(logs.size()));
  for (size_t i = 0; i < logs.size(); ++i) {
    ASSERT_LT(static_cast<int>(i), state.logs_size());
    EXPECT_EQ(state.logs(static_cast<int>(i)).logindex(), logs[i].index);
    EXPECT_EQ(state.logs(static_cast<int>(i)).logterm(), logs[i].term);
  }
}

uint32_t BigEndian32(const std::string& raw, size_t offset) {
  return (static_cast<uint32_t>(static_cast<unsigned char>(raw[offset])) << 24) |
         (static_cast<uint32_t>(static_cast<unsigned char>(raw[offset + 1])) << 16) |
         (static_cast<uint32_t>(static_cast<unsigned char>(raw[offset + 2])) << 8) |
         static_cast<unsigned char>(raw[offset + 3]);
}

// 一个 WAL 段里各条记录的起始偏移（文件本身是完好的）。记录格式见 Persister.h：[4B 长度][4B crc][body]
std::vector<size_t> RecordOffsets(const std::string& raw) {
  std::vector<size_t> offsets;
  size_t offset = 0;
  while (offset < raw.size()) {
    offsets.push_back(offset);
    offset += 8 + BigEndian32(raw, offset);
  }
  return offsets;
}

std::string WalPath(const std::string& dir, uint64_t segment) {
  return dir + "/persist0.wal." + std::to_string(segment);
}

std::string CheckpointPath(const std::string& dir) { return dir + "/persist0.txt"; }

// ---------------- 拒绝启动：进程以退出码 70 终止 ----------------
// 70 是持久化出错时进程主动终止用的退出码，区别于断言失败的 1 和被信号杀掉。
// 死亡测试放在单独的 suite 里，gtest 会在同一个程序里最先跑它们，这时进程里还没有别的线程

TEST(PersisterDeathTest, UnreadableCheckpointRefusesToStart) {
  rafttest::TempDir dir("persister");
  rafttest::WriteFile(CheckpointPath(dir.path()), "this is not a checkpoint file");
  // 读不懂的 checkpoint 不能当成空状态：那等于丢掉全部数据
  EXPECT_EXIT({ Persister persister(0, dir.path()); }, ::testing::ExitedWithCode(70), "persist0");
}

TEST(PersisterDeathTest, OldFormatCheckpointRefusesToStart) {
  rafttest::TempDir dir("persister");
  // 旧版本的持久化文件（boost text archive，一串十进制长度打头）开头没有 magic "KVCP"
  rafttest::WriteFile(CheckpointPath(dir.path()), "22 serialization::archive 17 0 3 1 0 0 0 0");
  EXPECT_EXIT({ Persister persister(0, dir.path()); }, ::testing::ExitedWithCode(70), "persist0");
}

TEST(PersisterDeathTest, TruncatedCheckpointRefusesToStart) {
  rafttest::TempDir dir("persister");
  Persister writer(0, dir.path());
  writer.SaveTermVote(3, 1);
  writer.SaveCheckpoint(RaftState(), "a-snapshot-that-makes-the-file-longer");
  const uint64_t marker = writer.SaveTermVote(4, 2);
  ASSERT_TRUE(writer.WaitDurable(marker, 5000));
  // checkpoint 是原子写的，正常读不到写了一半的内容；这里是文件被人为截短。
  // 截掉的是快照的末尾：RaftState 靠长度前缀照样读得出来，没有校验和的话这一截丢失根本发现不了
  const std::string raw = rafttest::ReadFile(CheckpointPath(dir.path()));
  ASSERT_GT(raw.size(), 16u);
  rafttest::WriteFile(CheckpointPath(dir.path()), raw.substr(0, raw.size() - 3));
  EXPECT_EXIT({ Persister persister(0, dir.path()); }, ::testing::ExitedWithCode(70), "persist0");
}

TEST(PersisterDeathTest, CheckpointWithFlippedByteRefusesToStart) {
  rafttest::TempDir dir("persister");
  Persister writer(0, dir.path());
  writer.SaveCheckpoint(RaftState(), "snapshot-bytes-here");
  const uint64_t marker = writer.SaveTermVote(1, -1);
  ASSERT_TRUE(writer.WaitDurable(marker, 5000));
  std::string raw = rafttest::ReadFile(CheckpointPath(dir.path()));
  ASSERT_GT(raw.size(), 20u);
  raw[raw.size() - 6] = static_cast<char>(raw[raw.size() - 6] ^ 0x01);  // 快照里的一个字节
  rafttest::WriteFile(CheckpointPath(dir.path()), raw);
  EXPECT_EXIT({ Persister persister(0, dir.path()); }, ::testing::ExitedWithCode(70), "persist0");
}

TEST(PersisterDeathTest, OldFormatCheckpointWithoutChecksumRefusesToStart) {
  rafttest::TempDir dir("persister");
  // 换成带校验和的格式之前写的 checkpoint：magic 和长度前缀都在，只是末尾没有 crc32
  Persister writer(0, dir.path());
  writer.SaveCheckpoint(RaftState(), "written-by-the-new-code");
  const uint64_t marker = writer.SaveTermVote(1, -1);
  ASSERT_TRUE(writer.WaitDurable(marker, 5000));
  const std::string raw = rafttest::ReadFile(CheckpointPath(dir.path()));
  rafttest::WriteFile(CheckpointPath(dir.path()), raw.substr(0, raw.size() - 4));
  EXPECT_EXIT({ Persister persister(0, dir.path()); }, ::testing::ExitedWithCode(70), "persist0");
}

TEST(PersisterDeathTest, MissingCheckpointWithLaterSegmentRefusesToStart) {
  rafttest::TempDir dir("persister");
  rafttest::WriteFile(WalPath(dir.path(), 1), "whatever");
  // 换过段说明 checkpoint 曾经存在过：它丢了的话，只回放第 0 段会丢掉后面的全部数据
  EXPECT_EXIT({ Persister persister(0, dir.path()); }, ::testing::ExitedWithCode(70), "checkpoint");
}

TEST(PersisterDeathTest, MissingDirectoryRefusesToStart) {
  const std::string nowhere = "/tmp/kvraft-no-such-dir-" + std::to_string(::getpid());
  EXPECT_EXIT({ Persister persister(0, nowhere); }, ::testing::ExitedWithCode(70), "WAL");
}

// ---------------- 正常路径 ----------------

class PersisterTest : public ::testing::Test {
 protected:
  PersisterTest() { ::unsetenv("KVRAFT_FSYNC"); }

  void SetUp() override { dir_ = std::make_unique<rafttest::TempDir>("persister"); }

  // 先停 Persister（关文件、停写线程），再删目录
  void TearDown() override {
    persister_.reset();
    dir_.reset();
  }

  void Open() { persister_ = std::make_unique<Persister>(0, dir_->path()); }
  void Close() { persister_.reset(); }
  Persister& persister() { return *persister_; }
  const RaftState& restored() const { return persister_->RestoredRaftState(); }

  // 在 checkpoint 后面放一条记录并等它落盘，用来等 checkpoint 真正写完（写线程按顺序处理请求）。
  // 记录的内容取 checkpoint 里的任期和投票，对状态没有影响
  uint64_t MarkerAfterCheckpoint(int term, int votedFor) {
    const uint64_t marker = persister_->SaveTermVote(term, votedFor);
    EXPECT_TRUE(persister_->WaitDurable(marker, 5000));
    return marker;
  }

  std::unique_ptr<rafttest::TempDir> dir_;
  std::unique_ptr<Persister> persister_;
};

TEST_F(PersisterTest, FreshPersisterStartsEmpty) {
  Open();
  ExpectState(restored(), /*term=*/0, /*votedFor=*/-1, /*snapshotIndex=*/0, /*snapshotTerm=*/0, {});
  // votedFor 的 protobuf 默认值是 0，必须显式置成 -1（没有投过票）
  EXPECT_EQ(restored().voted_for(), -1);
  EXPECT_EQ(persister().LastDurableSeq(), 0u);
  EXPECT_EQ(persister().RaftStateBytes(), 0);
  EXPECT_EQ(persister().ReadSnapshot()->size(), 0u);
  EXPECT_FALSE(rafttest::FileExists(CheckpointPath(dir_->path())));
  EXPECT_TRUE(rafttest::FileExists(WalPath(dir_->path(), 0)));
}

TEST_F(PersisterTest, RecordsAreDurableBeforeWaitReturnsAndSurviveReopen) {
  Open();
  EXPECT_EQ(persister().SaveTermVote(5, 2), 1u);
  const std::vector<LogEntry> entries = {Entry(1, 3), Entry(2, 3)};
  EXPECT_EQ(persister().AppendLog(1, false, entries), 2u);
  EXPECT_TRUE(persister().WaitDurable(2, 5000));
  EXPECT_EQ(persister().LastDurableSeq(), 2u);
  EXPECT_GT(persister().RaftStateBytes(), 0);
  // 落盘了：文件里已经有字节
  EXPECT_GT(rafttest::ReadFile(WalPath(dir_->path(), 0)).size(), 0u);
  Close();

  Open();
  ExpectState(restored(), 5, 2, 0, 0, {{1, 3}, {2, 3}});
}

TEST_F(PersisterTest, TruncateAppendAndTruncateOnlyAreReplayed) {
  {
    Open();
    persister().AppendLog(1, false, {Entry(1, 1), Entry(2, 1), Entry(3, 1)});
    // 冲突截断：从下标 2 起整个换掉，后面的 3 也没了
    const uint64_t truncateAppend = persister().AppendLog(2, true, {Entry(2, 2)});
    EXPECT_TRUE(persister().WaitDurable(truncateAppend, 5000));
    Close();

    Open();
    ExpectState(restored(), 0, -1, 0, 0, {{1, 1}, {2, 2}});
    // 只截断、不追加：从下标 1 起（也就是全部日志）
    const uint64_t truncateOnly = persister().AppendLog(1, true, {});
    EXPECT_TRUE(persister().WaitDurable(truncateOnly, 5000));
    Close();

    Open();
    ExpectState(restored(), 0, -1, 0, 0, {});
  }
}

TEST_F(PersisterTest, CheckpointRotatesSegmentAndCarriesSnapshot) {
  {
    Open();
    persister().AppendLog(1, false, {Entry(1, 1), Entry(2, 1), Entry(3, 2), Entry(4, 2)});
    RaftState checkpoint;
    checkpoint.set_current_term(2);
    checkpoint.set_voted_for(-1);
    checkpoint.set_last_snapshot_include_index(2);
    checkpoint.set_last_snapshot_include_term(1);
    *checkpoint.add_logs() = Entry(3, 2);
    *checkpoint.add_logs() = Entry(4, 2);
    persister().SaveCheckpoint(checkpoint, "SNAP-A");
    // 快照在入队时就换好了：leader 给落后节点发快照时读的就是它
    EXPECT_EQ(*persister().ReadSnapshot(), "SNAP-A");
    MarkerAfterCheckpoint(2, -1);

    EXPECT_TRUE(rafttest::FileExists(CheckpointPath(dir_->path())));
    EXPECT_FALSE(rafttest::FileExists(WalPath(dir_->path(), 0)));  // 旧段在新 checkpoint 落盘之后被删
    EXPECT_TRUE(rafttest::FileExists(WalPath(dir_->path(), 1)));
    EXPECT_FALSE(rafttest::FileExists(CheckpointPath(dir_->path()) + ".tmp"));
    Close();
  }

  Open();
  ExpectState(restored(), 2, -1, 2, 1, {{3, 2}, {4, 2}});
  EXPECT_EQ(*persister().ReadSnapshot(), "SNAP-A");
  EXPECT_EQ(restored().wal_segment(), 1u);
  // 新段里只有排在 checkpoint 之后的那条标记记录；旧段的日志不用再回放
  EXPECT_GT(rafttest::ReadFile(WalPath(dir_->path(), 1)).size(), 0u);
  EXPECT_LT(persister().RaftStateBytes(), 64);
}

TEST_F(PersisterTest, RecordsAfterCheckpointContinueInTheNewSegment) {
  // 这是个真实出过的缺陷：checkpoint 请求占了记录序号，新段里第一条记录的序号和 checkpoint 里记的对不上，
  // 重启之后整段被当成读不出来而丢掉
  {
    Open();
    persister().AppendLog(1, false, {Entry(1, 1)});
    RaftState checkpoint;
    checkpoint.set_current_term(1);
    checkpoint.set_voted_for(-1);
    checkpoint.set_last_snapshot_include_index(1);
    checkpoint.set_last_snapshot_include_term(1);
    persister().SaveCheckpoint(checkpoint, "SNAP");
    const uint64_t seq = persister().AppendLog(2, false, {Entry(2, 1), Entry(3, 1)});
    EXPECT_TRUE(persister().WaitDurable(seq, 5000));
    EXPECT_GT(rafttest::ReadFile(WalPath(dir_->path(), 1)).size(), 0u);
    Close();
  }

  Open();
  ExpectState(restored(), 1, -1, 1, 1, {{2, 1}, {3, 1}});
  EXPECT_EQ(*persister().ReadSnapshot(), "SNAP");
  EXPECT_EQ(restored().last_wal_seq(), 1u);  // 做 checkpoint 时已经分配出去的最后一个序号
}

TEST_F(PersisterTest, VoterListComesFromTheCheckpointAndFromTheRecordsAfterIt) {
  // 成员表存在两个地方：做 checkpoint 时整份存进 RaftState（voters），之后每次成员变更生效再记一条 VOTERS 记录
  {
    Open();
    const uint64_t before = persister().SaveVoters({0, 1, 2});  // checkpoint 之前的变更：进了 checkpoint 就不用回放
    EXPECT_TRUE(persister().WaitDurable(before, 5000));
    RaftState checkpoint;
    checkpoint.set_current_term(1);
    checkpoint.set_voted_for(-1);
    checkpoint.set_last_snapshot_include_index(1);
    checkpoint.set_last_snapshot_include_term(1);
    checkpoint.add_voters(0);
    checkpoint.add_voters(1);
    persister().SaveCheckpoint(checkpoint, "SNAP");
    MarkerAfterCheckpoint(1, -1);
    // 快照点时的成员表跟着快照走（leader 发快照时要带给对方），之后再有变更也不动它
    std::vector<int> snapshotVoters;
    EXPECT_EQ(*persister().ReadSnapshot(&snapshotVoters), "SNAP");
    EXPECT_EQ(snapshotVoters, (std::vector<int>{0, 1}));
    const uint64_t after = persister().SaveVoters({0});  // checkpoint 之后的变更：只在新段的 WAL 里
    EXPECT_TRUE(persister().WaitDurable(after, 5000));
    persister().ReadSnapshot(&snapshotVoters);
    EXPECT_EQ(snapshotVoters, (std::vector<int>{0, 1}));
    Close();
  }

  Open();
  EXPECT_EQ(std::vector<int>(restored().voters().begin(), restored().voters().end()), (std::vector<int>{0}));  // 最近一次生效的
  std::vector<int> snapshotVoters;
  EXPECT_EQ(*persister().ReadSnapshot(&snapshotVoters), "SNAP");
  EXPECT_EQ(snapshotVoters, (std::vector<int>{0, 1}));  // 快照点时的那一份
}

TEST_F(PersisterTest, EveryTornTailIsCutAtTheLastWholeRecord) {
  std::string raw;
  {
    Open();
    for (int i = 1; i <= 4; ++i) {
      persister().AppendLog(i, false, {Entry(i, 1)});
    }
    ASSERT_TRUE(persister().WaitDurable(4, 5000));
    Close();
    raw = rafttest::ReadFile(WalPath(dir_->path(), 0));
  }
  const std::vector<size_t> offsets = RecordOffsets(raw);
  ASSERT_EQ(offsets.size(), 4u);
  const size_t lastRecordBytes = raw.size() - offsets[3];
  ASSERT_GT(lastRecordBytes, 8u);

  // 最后一条记录里的任何一个字节处断掉（写到一半进程被杀 / 机器掉电）：重启后只看得到前 3 条
  for (size_t cut = 1; cut <= lastRecordBytes; ++cut) {
    rafttest::WriteFile(WalPath(dir_->path(), 0), raw.substr(0, raw.size() - cut));
    Open();
    ExpectState(restored(), 0, -1, 0, 0, {{1, 1}, {2, 1}, {3, 1}});
    // 文件被截到最后一条完整记录的末尾，新记录从那里接着写
    EXPECT_EQ(rafttest::ReadFile(WalPath(dir_->path(), 0)).size(), offsets[3]);
    const uint64_t seq = persister().AppendLog(4, false, {Entry(4, 2)});
    ASSERT_TRUE(persister().WaitDurable(seq, 5000));
    Close();

    Open();
    ExpectState(restored(), 0, -1, 0, 0, {{1, 1}, {2, 1}, {3, 1}, {4, 2}});
    Close();
  }
}

TEST_F(PersisterTest, GarbageAfterTheLastRecordIsDiscarded) {
  // 回归脚本 t12 里的一种坏法：最后是一条 crc 不对的记录，后面还跟着 20 个字节
  std::string raw;
  {
    Open();
    for (int i = 1; i <= 3; ++i) {
      persister().AppendLog(i, false, {Entry(i, 1)});
    }
    ASSERT_TRUE(persister().WaitDurable(3, 5000));
    Close();
    raw = rafttest::ReadFile(WalPath(dir_->path(), 0));
  }
  const std::vector<size_t> offsets = RecordOffsets(raw);
  ASSERT_EQ(offsets.size(), 3u);

  std::string damaged = raw;
  // 一条 body 长度 12 的记录头，crc 是错的，后面只有 8 个字节 body，再跟 12 个字节的垃圾
  damaged.append("\x00\x00\x00\x0c\xde\xad\xbe\xef", 8);
  damaged.append(20, '\xa5');
  rafttest::WriteFile(WalPath(dir_->path(), 0), damaged);

  Open();
  ExpectState(restored(), 0, -1, 0, 0, {{1, 1}, {2, 1}, {3, 1}});
  EXPECT_EQ(rafttest::ReadFile(WalPath(dir_->path(), 0)).size(), raw.size());
}

TEST_F(PersisterTest, CorruptRecordStopsReplayAndEverythingAfterItIsDiscarded) {
  std::string raw;
  {
    Open();
    for (int i = 1; i <= 4; ++i) {
      persister().AppendLog(i, false, {Entry(i, 1)});
    }
    ASSERT_TRUE(persister().WaitDurable(4, 5000));
    Close();
    raw = rafttest::ReadFile(WalPath(dir_->path(), 0));
  }
  const std::vector<size_t> offsets = RecordOffsets(raw);
  ASSERT_EQ(offsets.size(), 4u);

  std::string damaged = raw;
  damaged[offsets[1] + 9] = static_cast<char>(damaged[offsets[1] + 9] ^ 0x55);  // 第 2 条记录 body 的第 2 个字节
  rafttest::WriteFile(WalPath(dir_->path(), 0), damaged);

  // 只回放到读不出来的那条为止，后面的（哪怕本身是完好的）也一并丢掉：WAL 只追加，读不出来的地方之后的
  // 内容不能保证还是按序号排的
  Open();
  ExpectState(restored(), 0, -1, 0, 0, {{1, 1}});
  EXPECT_EQ(rafttest::ReadFile(WalPath(dir_->path(), 0)).size(), offsets[1]);
}

TEST_F(PersisterTest, LeftoversFromAKilledCheckpointAreCleanedUp) {
  // 做 checkpoint 的进程死在 rename 之前：留下 .tmp 文件；死在删旧段之前：留下旧段。重启时都应清掉
  {
    Open();
    persister().AppendLog(1, false, {Entry(1, 1)});
    RaftState checkpoint;
    checkpoint.set_last_snapshot_include_index(1);
    checkpoint.set_last_snapshot_include_term(1);
    persister().SaveCheckpoint(checkpoint, "SNAP");
    MarkerAfterCheckpoint(0, -1);
    Close();
  }
  rafttest::WriteFile(CheckpointPath(dir_->path()) + ".tmp", "half-written checkpoint");
  rafttest::WriteFile(WalPath(dir_->path(), 0), "stale segment");

  Open();
  ExpectState(restored(), 0, -1, 1, 1, {});
  EXPECT_EQ(*persister().ReadSnapshot(), "SNAP");
  EXPECT_FALSE(rafttest::FileExists(CheckpointPath(dir_->path()) + ".tmp"));
  EXPECT_FALSE(rafttest::FileExists(WalPath(dir_->path(), 0)));
  EXPECT_TRUE(rafttest::FileExists(WalPath(dir_->path(), 1)));
}

TEST_F(PersisterTest, OnDurableCallbackRunsAfterRecordsAreDurable) {
  Open();
  std::atomic<int> calls{0};
  std::atomic<uint64_t> reportedSeq{0};
  persister().SetOnDurable([&]() {
    reportedSeq.store(persister().LastDurableSeq());
    calls.fetch_add(1);
  });
  const uint64_t seq = persister().AppendLog(1, false, {Entry(1, 1)});
  EXPECT_TRUE(persister().WaitDurable(seq, 5000));
  EXPECT_TRUE(rafttest::WaitFor([&]() { return calls.load() > 0; }, 5000));
  // 回调跑在写线程上，看到的是它刚刷出去的序号：Raft 靠它知道"自己这一票可以算了"
  EXPECT_EQ(reportedSeq.load(), seq);
}

// ---------------- 落盘策略（环境变量 KVRAFT_FSYNC）----------------

class PersisterFsyncPolicyTest : public ::testing::Test {
 protected:
  PersisterFsyncPolicyTest() { ::unsetenv("KVRAFT_FSYNC"); }
  void TearDown() override { ::unsetenv("KVRAFT_FSYNC"); }

  void WriteAndReopen(int records) {
    rafttest::TempDir dir("persister-fsync");
    {
      Persister persister(0, dir.path());
      for (int i = 1; i <= records; ++i) {
        const uint64_t seq = persister.AppendLog(i, false, {Entry(i, 1)});
        ASSERT_TRUE(persister.WaitDurable(seq, 5000));
      }
    }
    // WaitDurable 返回之后再崩溃（重新打开），已确认落盘的记录必须都在
    EXPECT_GT(rafttest::ReadFile(WalPath(dir.path(), 0)).size(), 0u);
    Persister reopened(0, dir.path());
    ASSERT_EQ(reopened.RestoredRaftState().logs_size(), records);
    EXPECT_EQ(reopened.LastDurableSeq(), static_cast<uint64_t>(records));
  }
};

TEST_F(PersisterFsyncPolicyTest, AlwaysIsTheDefault) { WriteAndReopen(20); }

TEST_F(PersisterFsyncPolicyTest, IntervalStillMakesEveryRecordDurable) {
  ::setenv("KVRAFT_FSYNC", "interval=5", 1);
  WriteAndReopen(60);
}

TEST_F(PersisterFsyncPolicyTest, BareIntervalUsesTheDefaultInterval) {
  ::setenv("KVRAFT_FSYNC", "interval", 1);
  WriteAndReopen(20);
}

TEST_F(PersisterFsyncPolicyTest, NeverReportsDurableWithoutWaitingForFsync) {
  // never：数据交给内核的页缓存就算落盘。进程崩溃不丢（页缓存还在），所以崩溃恢复照样完整；
  // 丢的是机器掉电时最后那一段，这个测试模拟不了
  ::setenv("KVRAFT_FSYNC", "never", 1);
  WriteAndReopen(20);
}

TEST_F(PersisterFsyncPolicyTest, UnknownValueFallsBackToAlways) {
  // 打印一句警告（stderr），按 always 处理
  ::setenv("KVRAFT_FSYNC", "sometimes", 1);
  WriteAndReopen(20);
}

TEST_F(PersisterFsyncPolicyTest, OutOfRangeIntervalFallsBackToAlways) {
  ::setenv("KVRAFT_FSYNC", "interval=99999", 1);
  WriteAndReopen(20);
}

// ---------------- 随机操作对比参考模型 ----------------

// 参考模型：只保存"raft 层眼里的状态"，不涉及文件格式。和 Persister 没有共享代码
struct Model {
  int term = 0;
  int votedFor = -1;
  int snapshotIndex = 0;
  int snapshotTerm = 0;
  std::vector<LogRef> logs;  // 快照点之后的日志
  std::string snapshot;

  int lastLogIndex() const { return snapshotIndex + static_cast<int>(logs.size()); }
  int termAt(int index) const { return index == snapshotIndex ? snapshotTerm : logs[static_cast<size_t>(index - snapshotIndex - 1)].term; }

  RaftState State() const {
    RaftState state;
    state.set_current_term(term);
    state.set_voted_for(votedFor);
    state.set_last_snapshot_include_index(snapshotIndex);
    state.set_last_snapshot_include_term(snapshotTerm);
    for (const LogRef& log : logs) {
      *state.add_logs() = Entry(log.index, log.term);
    }
    return state;
  }
};

void CheckAgainstModel(Persister& persister, const Model& model) {
  ExpectState(persister.RestoredRaftState(), model.term, model.votedFor, model.snapshotIndex, model.snapshotTerm, model.logs);
  EXPECT_EQ(*persister.ReadSnapshot(), model.snapshot);
}

TEST(PersisterModelTest, RandomOperationsSurviveReopen) {
  for (unsigned seed : {1u, 2u, 3u, 4u, 5u, 6u, 7u, 8u}) {
    rafttest::TempDir dir("persister-model");
    Model model;
    uint64_t checkpoints = 0;
    {
      Persister persister(0, dir.path());
      std::mt19937 rng(seed);
      uint64_t lastSeq = 0;
      for (int op = 0; op < 150; ++op) {
        const int choice = static_cast<int>(rng() % 100);
        if (choice < 20) {
          // 任期、投票
          model.term += 1 + static_cast<int>(rng() % 3);
          model.votedFor = (rng() % 4 == 0) ? -1 : static_cast<int>(rng() % 4);
          lastSeq = persister.SaveTermVote(model.term, model.votedFor);
        } else if (choice < 75) {
          // 冲突截断后追加 / 只截断 / 接在末尾追加，和 raft 层的调用一致：
          //  - truncate=true：first 可以落在快照点之后的任何位置（含紧接末尾），删掉它及之后的日志再追加
          //  - truncate=false：只能接在末尾（first = 最后一条的下标 + 1）。插在中间的"追加"在回放时是读不出来的记录
          const bool truncate = (rng() % 2 == 0);
          const int span = model.lastLogIndex() - model.snapshotIndex;
          const int first =
              truncate ? model.snapshotIndex + 1 + static_cast<int>(rng() % static_cast<unsigned>(span + 1)) : model.lastLogIndex() + 1;
          const int count = static_cast<int>(rng() % 5);
          std::vector<LogEntry> entries;
          std::vector<LogRef> appended;
          for (int i = 0; i < count; ++i) {
            const int index = first + i;
            const int term = 1 + static_cast<int>(rng() % 5);
            entries.push_back(Entry(index, term));
            appended.push_back({index, term});
          }
          lastSeq = persister.AppendLog(first, truncate, entries);
          if (truncate) {
            model.logs.resize(static_cast<size_t>(first - model.snapshotIndex - 1));
          }
          model.logs.insert(model.logs.end(), appended.begin(), appended.end());
        } else {
          // 做 checkpoint：快照点取已落盘日志里的某一个（含最后一条）
          if (model.logs.empty()) {
            continue;
          }
          const size_t keepFrom = rng() % model.logs.size();
          const LogRef boundary = model.logs[keepFrom];
          Model checkpointed = model;
          checkpointed.snapshotIndex = boundary.index;
          checkpointed.snapshotTerm = boundary.term;
          checkpointed.logs.assign(model.logs.begin() + static_cast<std::ptrdiff_t>(keepFrom) + 1, model.logs.end());
          // 空快照也是合法的 checkpoint
          model.snapshot = (op % 3 == 0) ? std::string() : "SNAP-" + std::to_string(op);
          persister.SaveCheckpoint(checkpointed.State(), model.snapshot);
          // 入队时快照就换好了；之后排进去的记录从下标上必须接得上新的快照点
          EXPECT_EQ(*persister.ReadSnapshot(), model.snapshot);
          model.logs = checkpointed.logs;
          model.snapshotIndex = checkpointed.snapshotIndex;
          model.snapshotTerm = checkpointed.snapshotTerm;
          ++checkpoints;
        }
        ASSERT_TRUE(persister.WaitDurable(lastSeq, 5000)) << "seed " << seed << " op " << op;
      }
    }
    Persister reopened(0, dir.path());
    SCOPED_TRACE("seed " + std::to_string(seed) + ", checkpoints " + std::to_string(checkpoints));
    CheckAgainstModel(reopened, model);
    // 恢复出来的段号就是 checkpoint 指向的那一段，文件也在
    EXPECT_TRUE(rafttest::FileExists(WalPath(dir.path(), reopened.RestoredRaftState().wal_segment())));
    EXPECT_GE(reopened.LastDurableSeq(), reopened.RestoredRaftState().last_wal_seq());
    // 崩溃恢复之后还能接着写
    const int next = model.lastLogIndex() + 1;
    const uint64_t seq = reopened.AppendLog(next, false, {Entry(next, model.term + 1)});
    ASSERT_TRUE(reopened.WaitDurable(seq, 5000));
  }
}

}  // namespace

int main(int argc, char** argv) { return rafttest::RunTests(argc, argv); }
