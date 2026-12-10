// Raft 共识逻辑的单元测试。被测对象是真正的 Raft 对象（在进程里跑，见 raft_test_harness.h），分两类：
//  1. 确定性的（IsolatedNodeTest）：三个节点互相断开，谁也选不上 leader；测试直接调用其中一个节点的 RPC handler，
//     一步一步地检查状态。覆盖的是回归脚本里要靠真实故障才碰得到的边界：冲突截断、空心跳不能越过未确认的日志
//     推进提交点、投票拒绝窗口……最后用随机消息和一份按论文 Fig2 写的参考模型对比
//  2. 走真实定时器的（ClusterTest）：三个节点互联，等选举发生，检查"恰好一个 leader""失去多数派的 leader 退位"
//     "被分区的节点不抬任期"这些性质
#include <unistd.h>

#include <gtest/gtest.h>

#include <chrono>
#include <cstdio>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft_test_harness.h"
#include "test_util.h"

namespace {

using raftRpcProctoc::AppendEntriesArgs;
using raftRpcProctoc::AppendEntriesReply;
using raftRpcProctoc::InstallSnapshotRequest;
using raftRpcProctoc::InstallSnapshotResponse;
using raftRpcProctoc::LogEntry;
using raftRpcProctoc::RequestVoteArgs;
using raftRpcProctoc::RequestVoteReply;

// 比投票拒绝窗口（config.h 的 minRandomizedElectionTime，300ms）略长
constexpr int kPastVoteWindowMs = 330;

LogEntry Entry(int index, int term) {
  LogEntry entry;
  entry.set_logindex(index);
  entry.set_logterm(term);
  // 同一下标、同一任期的日志，命令必须相同（Raft 的不变量，follower 那里有断言），所以命令由 (下标, 任期) 决定
  entry.set_command("cmd:t" + std::to_string(term) + ":i" + std::to_string(index));
  return entry;
}

AppendEntriesArgs MakeAppend(int term, int leaderId, int prevLogIndex, int prevLogTerm,
                             const std::vector<LogEntry>& entries, int leaderCommit) {
  AppendEntriesArgs args;
  args.set_term(term);
  args.set_leaderid(leaderId);
  args.set_prevlogindex(prevLogIndex);
  args.set_prevlogterm(prevLogTerm);
  for (const LogEntry& entry : entries) {
    *args.add_entries() = entry;
  }
  args.set_leadercommit(leaderCommit);
  return args;
}

// 不带日志的 AppendEntries（心跳 / 读请求的确认轮）
AppendEntriesArgs MakeHeartbeat(int term, int leaderId, int prevLogIndex, int prevLogTerm, int leaderCommit) {
  return MakeAppend(term, leaderId, prevLogIndex, prevLogTerm, {}, leaderCommit);
}

RequestVoteArgs MakeVote(int term, int candidate, int lastLogIndex, int lastLogTerm, bool isPreVote = false) {
  RequestVoteArgs args;
  args.set_term(term);
  args.set_candidateid(candidate);
  args.set_lastlogindex(lastLogIndex);
  args.set_lastlogterm(lastLogTerm);
  args.set_isprevote(isPreVote);
  return args;
}

InstallSnapshotRequest MakeInstall(int term, int leaderId, int lastIndex, int lastTerm, const std::string& data) {
  InstallSnapshotRequest args;
  args.set_term(term);
  args.set_leaderid(leaderId);
  args.set_lastsnapshotincludeindex(lastIndex);
  args.set_lastsnapshotincludeterm(lastTerm);
  args.set_data(data);
  return args;
}

// ======================= 确定性用例：直接调用一个节点的 handler =======================

class IsolatedNodeTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = rafttest::KeepTempDir("raft-isolated");
    cluster_ = &rafttest::StartCluster(3, dir_->path(), /*connected=*/false);
  }

  Raft& node(int which = 0) { return *cluster_->rafts[static_cast<size_t>(which)]; }
  RaftStateView view(int which = 0) { return node(which).GetStateView(); }

  // 下面三个等价于"对端发来一次 RPC、收到应答"
  static AppendEntriesReply Append(Raft& target, const AppendEntriesArgs& args) {
    AppendEntriesReply reply;
    rafttest::NoopClosure done;
    target.AppendEntries(nullptr, &args, &reply, &done);
    return reply;
  }
  static RequestVoteReply Vote(Raft& target, const RequestVoteArgs& args) {
    RequestVoteReply reply;
    rafttest::NoopClosure done;
    target.RequestVote(nullptr, &args, &reply, &done);
    return reply;
  }
  static InstallSnapshotResponse Install(Raft& target, const InstallSnapshotRequest& args) {
    InstallSnapshotResponse reply;
    rafttest::NoopClosure done;
    target.InstallSnapshot(nullptr, &args, &reply, &done);
    return reply;
  }

  AppendEntriesReply Append(const AppendEntriesArgs& args) { return Append(node(), args); }
  RequestVoteReply Vote(const RequestVoteArgs& args) { return Vote(node(), args); }
  InstallSnapshotResponse Install(const InstallSnapshotRequest& args) { return Install(node(), args); }

  // 等节点 0 把下标为 index 的日志交给状态机
  bool Applied(int index, ApplyMsg* out, int timeoutMs = 3000) {
    return rafttest::WaitForApplied(*cluster_, 0, index, out, timeoutMs);
  }

  // 等节点 0 的 apply 队列里出现安装快照的消息（快照点是 index）
  bool SnapshotInstalled(int index, ApplyMsg* out, int timeoutMs = 3000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    ApplyMsg msg;
    while (std::chrono::steady_clock::now() < deadline) {
      const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
      if (!cluster_->applyChs[0]->timeOutPop(static_cast<int>(remaining.count()), &msg)) {
        return false;
      }
      if (msg.SnapshotValid && msg.SnapshotIndex == index) {
        *out = msg;
        return true;
      }
    }
    return false;
  }

  // 节点刚启动时也有一段投票拒绝窗口（它可能刚确认过某个 leader 的心跳、只是自己不记得了）。等它过去
  static void SleepPastStartupVoteWindow() { std::this_thread::sleep_for(std::chrono::milliseconds(kPastVoteWindowMs)); }

  std::unique_ptr<rafttest::TempDir> dir_;
  rafttest::Cluster* cluster_ = nullptr;
};

// ---------------- AppendEntries：日志 ----------------

TEST_F(IsolatedNodeTest, StoresEntriesAndAdvancesCommitOnlyToWhatWasConfirmed) {
  const AppendEntriesReply accepted =
      Append(MakeAppend(2, /*leaderId=*/1, 0, 0, {Entry(1, 1), Entry(2, 2)}, /*leaderCommit=*/0));
  EXPECT_TRUE(accepted.success());
  EXPECT_EQ(accepted.term(), 2);
  EXPECT_EQ(accepted.appstate(), AppNormal);
  RaftStateView state = view();
  EXPECT_EQ(state.term, 2);
  EXPECT_EQ(state.logTerms, (std::vector<int>{1, 2}));
  EXPECT_EQ(state.commitIndex, 0);  // leader 没说可以提交

  // leader 说自己提交到了下标 9，但这条消息的 prevLogIndex 是 2，只确认到下标 2：提交点最多到 2
  const AppendEntriesReply confirmed = Append(MakeHeartbeat(2, 1, 2, 2, 9));
  EXPECT_TRUE(confirmed.success());
  state = view();
  EXPECT_EQ(state.logTerms, (std::vector<int>{1, 2}));
  EXPECT_EQ(state.commitIndex, 2);

  ApplyMsg msg;
  ASSERT_TRUE(Applied(1, &msg));
  EXPECT_EQ(msg.Command, Entry(1, 1).command());
  ASSERT_TRUE(Applied(2, &msg));
  EXPECT_EQ(msg.Command, Entry(2, 2).command());
}

TEST_F(IsolatedNodeTest, EmptyHeartbeatDoesNotCommitWhatItDidNotConfirm) {
  // follower 的日志比 leader 长：[1..3] 是已经提交的，[4, 5] 是上一任 leader 没提交成功留下来的
  ASSERT_TRUE(Append(MakeAppend(1, 1, 0, 0, {Entry(1, 1), Entry(2, 1), Entry(3, 1)}, 3)).success());
  ApplyMsg msg;
  ASSERT_TRUE(Applied(3, &msg));  // 等前 3 条应用完，后面才好断言"没有第 4 条"
  ASSERT_TRUE(Append(MakeAppend(1, 1, 3, 1, {Entry(4, 1), Entry(5, 1)}, 3)).success());
  ASSERT_EQ(view().commitIndex, 3);

  // 读请求的确认心跳：不带日志、prevLogIndex 取快照边界（这里是 0），leaderCommit 照实填（比 follower 的提交点靠前）。
  // 这条消息只确认了下标 0 之前的内容，提交点不能越过它。
  //（原来是拿本地日志末尾当上界：follower 只要还留着旧任期的残留条目，就会把没提交过的 4、5 应用进状态机）
  const AppendEntriesReply heartbeat = Append(MakeHeartbeat(1, 1, 0, 0, 4));
  EXPECT_TRUE(heartbeat.success());
  EXPECT_EQ(view().commitIndex, 3);
  ApplyMsg leaked;
  EXPECT_FALSE(cluster_->applyChs[0]->timeOutPop(300, &leaked)) << "残留的下标 " << leaked.CommandIndex << " 被应用了";

  // leader 把真正的下标 4 发过来：残留的旧条目被截掉，4 现在可以提交
  ASSERT_TRUE(Append(MakeAppend(1, 1, 3, 1, {Entry(4, 2)}, 4)).success());
  EXPECT_EQ(view().logTerms, (std::vector<int>{1, 1, 1, 2}));
  EXPECT_EQ(view().commitIndex, 4);
  ASSERT_TRUE(Applied(4, &msg));
  EXPECT_EQ(msg.Command, Entry(4, 2).command());
}

TEST_F(IsolatedNodeTest, ConflictingEntryTruncatesItAndEverythingAfterIt) {
  kvmetrics::Counter* discarded = kvmetrics::GetCounter("raft_log_entries_discarded_total");
  const uint64_t discardedBefore = discarded->Value();
  ASSERT_TRUE(Append(MakeAppend(1, 1, 0, 0, {Entry(1, 1), Entry(2, 1), Entry(3, 1)}, 0)).success());
  // 新 leader 的日志从下标 1 起就不一样：follower 的 1、2、3 都要删掉，不能只把 1 原地覆盖、留着 2 和 3
  //（留着的话最后日志下标和 leader 对不上，残留的旧任期条目还会让这个节点选不上 leader）
  ASSERT_TRUE(Append(MakeAppend(2, 2, 0, 0, {Entry(1, 2)}, 0)).success());
  RaftStateView state = view();
  EXPECT_EQ(state.logTerms, (std::vector<int>{2}));
  EXPECT_EQ(state.lastLogIndex(), 1);
  EXPECT_EQ(discarded->Value() - discardedBefore, 3u);  // 指标里记的是一共扔掉了几条（这个进程里只有本用例在动它）
}

TEST_F(IsolatedNodeTest, MatchingPrefixIsKeptAndOnlyTheSuffixIsReplaced) {
  ASSERT_TRUE(Append(MakeAppend(1, 1, 0, 0, {Entry(1, 1), Entry(2, 1), Entry(3, 1)}, 0)).success());
  ASSERT_TRUE(Append(MakeAppend(2, 2, 1, 1, {Entry(2, 2), Entry(3, 2), Entry(4, 2)}, 0)).success());
  EXPECT_EQ(view().logTerms, (std::vector<int>{1, 2, 2, 2}));
}

TEST_F(IsolatedNodeTest, IdenticalEntriesLeaveTheLogUnchanged) {
  ASSERT_TRUE(Append(MakeAppend(1, 1, 0, 0, {Entry(1, 1), Entry(2, 1), Entry(3, 1)}, 0)).success());
  // leader 重传旧区间（回缩 nextIndex 之后）：条目全都对得上，日志长度不变
  ASSERT_TRUE(Append(MakeAppend(1, 1, 1, 1, {Entry(2, 1), Entry(3, 1)}, 1)).success());
  EXPECT_EQ(view().logTerms, (std::vector<int>{1, 1, 1}));
  EXPECT_EQ(view().commitIndex, 1);
}

TEST_F(IsolatedNodeTest, StaleTermIsRejectedAndChangesNothing) {
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0, {Entry(1, 5)}, 0)).success());
  const AppendEntriesReply reply = Append(MakeAppend(4, 2, 0, 0, {Entry(1, 4)}, 0));
  EXPECT_FALSE(reply.success());
  EXPECT_EQ(reply.term(), 5);
  EXPECT_EQ(reply.updatenextindex(), -100);  // 任期过期的专用标记：leader 应该先更新自己的任期
  EXPECT_EQ(view().term, 5);
  EXPECT_EQ(view().logTerms, (std::vector<int>{5}));
}

TEST_F(IsolatedNodeTest, PrevLogBeyondEndIsRejectedWithNextIndexHint) {
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0, {Entry(1, 5)}, 0)).success());
  const AppendEntriesReply reply = Append(MakeHeartbeat(5, 1, 3, 5, 0));
  EXPECT_FALSE(reply.success());
  EXPECT_EQ(reply.term(), 5);
  EXPECT_EQ(reply.updatenextindex(), 2);  // 本地最后一条的下标 + 1
  EXPECT_EQ(view().logTerms, (std::vector<int>{5}));
}

TEST_F(IsolatedNodeTest, PrevLogTermMismatchIsRejectedWithEarlierIndex) {
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0, {Entry(1, 5), Entry(2, 5), Entry(3, 5)}, 0)).success());
  const AppendEntriesReply reply = Append(MakeAppend(5, 1, 3, 4, {Entry(4, 5)}, 0));
  EXPECT_FALSE(reply.success());
  EXPECT_EQ(reply.term(), 5);
  // 回缩提示不超过 prevLogIndex。具体回缩到哪是实现上的优化（一次跳过同一任期的整段），这里不比对
  EXPECT_LE(reply.updatenextindex(), 3);
  EXPECT_EQ(view().logTerms, (std::vector<int>{5, 5, 5}));
}

TEST_F(IsolatedNodeTest, HigherTermTurnsNodeIntoFollowerOfThatTerm) {
  ASSERT_TRUE(Append(MakeHeartbeat(7, 3, 0, 0, 0)).success());
  const RaftStateView state = view();
  EXPECT_EQ(state.term, 7);
  EXPECT_FALSE(state.isLeader);
  EXPECT_EQ(state.votedFor, -1);  // 任期变了，之前的投票不算数
}

// ---------------- RequestVote：投票 ----------------

TEST_F(IsolatedNodeTest, NoVoteRightAfterHearingFromALeader) {
  SleepPastStartupVoteWindow();  // 排除"刚启动"的那段窗口，下面被拒只能是因为刚收到 leader 的消息
  ASSERT_TRUE(Append(MakeHeartbeat(5, 1, 0, 0, 0)).success());

  const RequestVoteReply rejected = Vote(MakeVote(6, 1, 0, 0));
  EXPECT_FALSE(rejected.votegranted());
  EXPECT_EQ(rejected.votestate(), Voted);
  EXPECT_EQ(view().term, 5);  // 票没投出去，任期也不动

  // 窗口（minRandomizedElectionTime = 300ms）过去之后才愿意投。这是 leader 租约读的安全前提：
  // 旧 leader 的租约靠 follower 的心跳确认维持，同一个 follower 在这段时间里不可能投票选出新 leader
  std::this_thread::sleep_for(std::chrono::milliseconds(kPastVoteWindowMs));
  const RequestVoteReply granted = Vote(MakeVote(6, 1, 0, 0));
  EXPECT_TRUE(granted.votegranted());
  EXPECT_EQ(view().term, 6);
  EXPECT_EQ(view().votedFor, 1);
}

TEST_F(IsolatedNodeTest, PreVoteNeitherChangesStateNorBlocksTheRealVote) {
  SleepPastStartupVoteWindow();
  const RequestVoteReply preVote = Vote(MakeVote(6, 1, 0, 0, /*isPreVote=*/true));
  EXPECT_TRUE(preVote.votegranted());
  EXPECT_EQ(view().term, 0);      // 预投票用"下一个任期"试探，不改自己的任期
  EXPECT_EQ(view().votedFor, -1); // 也不记投票
  // 同一个预期任期只预投给一个人
  const RequestVoteReply secondCandidate = Vote(MakeVote(6, 2, 0, 0, /*isPreVote=*/true));
  EXPECT_FALSE(secondCandidate.votegranted());
  // 预投票记录和正式投票是分开的：正式选举时可以投给别人
  const RequestVoteReply realVote = Vote(MakeVote(6, 2, 0, 0));
  EXPECT_TRUE(realVote.votegranted());
  EXPECT_EQ(view().term, 6);
  EXPECT_EQ(view().votedFor, 2);
}

TEST_F(IsolatedNodeTest, StaleTermVoteIsRejected) {
  SleepPastStartupVoteWindow();
  ASSERT_TRUE(Vote(MakeVote(6, 1, 0, 0)).votegranted());
  const RequestVoteReply reply = Vote(MakeVote(5, 2, 0, 0));
  EXPECT_FALSE(reply.votegranted());
  EXPECT_EQ(reply.votestate(), Expire);
  EXPECT_EQ(reply.term(), 6);
  EXPECT_EQ(view().votedFor, 1);
}

TEST_F(IsolatedNodeTest, SecondCandidateInTheSameTermGetsNoVote) {
  SleepPastStartupVoteWindow();
  ASSERT_TRUE(Vote(MakeVote(6, 1, 0, 0)).votegranted());
  const RequestVoteReply reply = Vote(MakeVote(6, 2, 0, 0));
  EXPECT_FALSE(reply.votegranted());
  EXPECT_EQ(reply.votestate(), Voted);
  EXPECT_EQ(view().votedFor, 1);
}

TEST_F(IsolatedNodeTest, HigherTermStartsAFreshVote) {
  SleepPastStartupVoteWindow();
  ASSERT_TRUE(Vote(MakeVote(6, 1, 0, 0)).votegranted());
  ASSERT_TRUE(Vote(MakeVote(7, 2, 0, 0)).votegranted());
  EXPECT_EQ(view().term, 7);
  EXPECT_EQ(view().votedFor, 2);
}

TEST_F(IsolatedNodeTest, CandidateWithAShorterLogGetsNoVote) {
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0, {Entry(1, 5), Entry(2, 5)}, 0)).success());
  SleepPastStartupVoteWindow();  // 刚听过 leader 的心跳，窗口之内本来就不投

  const RequestVoteReply shorter = Vote(MakeVote(6, 1, /*lastLogIndex=*/1, /*lastLogTerm=*/5));
  EXPECT_FALSE(shorter.votegranted());
  // 候选人的任期比自己新：任期还是跟上去了，只是票没投
  EXPECT_EQ(view().term, 6);
  EXPECT_EQ(view().votedFor, -1);

  // 日志至少和自己一样新的候选人才拿得到票
  const RequestVoteReply asNew = Vote(MakeVote(6, 2, /*lastLogIndex=*/2, /*lastLogTerm=*/5));
  EXPECT_TRUE(asNew.votegranted());
  EXPECT_EQ(view().votedFor, 2);
}

TEST_F(IsolatedNodeTest, GrantedVoteIsOnDiskBeforeTheReply) {
  SleepPastStartupVoteWindow();
  // handler 返回（也就是应答发出去）的时候，这张票的记录必须已经落盘：
  // 没落盘就重启，本节点不记得投过他，同一任期里可能再投给别人，一个任期就选出两个 leader。
  // 这里是两条记录：任期从 0 变成 6 一条，投票一条
  ASSERT_TRUE(Vote(MakeVote(6, 1, 0, 0)).votegranted());
  EXPECT_EQ(cluster_->persisters[0]->LastDurableSeq(), 2u);
  EXPECT_GT(rafttest::ReadFile(dir_->path() + "/persist0.wal.0").size(), 0u);
}

// ---------------- 快照 ----------------

TEST_F(IsolatedNodeTest, InstallSnapshotDropsLogBeforeTheBoundary) {
  // 只提交到下标 2：这样快照点 3 一定在状态机已应用的位置之后，快照要装进状态机
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0,
                                {Entry(1, 5), Entry(2, 5), Entry(3, 5), Entry(4, 5), Entry(5, 5)}, /*leaderCommit=*/2))
                  .success());
  ApplyMsg applied;
  ASSERT_TRUE(Applied(2, &applied));

  kvmetrics::Counter* installs = kvmetrics::GetCounter("raft_snapshot_installs_total");
  const uint64_t installsBefore = installs->Value();
  const InstallSnapshotResponse reply = Install(MakeInstall(5, 1, /*lastIndex=*/3, /*lastTerm=*/5, "SNAPSHOT"));
  EXPECT_EQ(reply.term(), 5);
  EXPECT_EQ(installs->Value() - installsBefore, 1u);  // 装到了一份快照：指标加一（下面的旧快照不算）
  const RaftStateView state = view();
  EXPECT_EQ(state.snapshotIndex, 3);
  EXPECT_EQ(state.snapshotTerm, 5);
  EXPECT_EQ(state.logTerms, (std::vector<int>{5, 5}));  // 快照点之后的 4、5 留着
  EXPECT_EQ(state.commitIndex, 3);                      // 快照里的数据视为已提交
  // 快照交给状态机（由另一个线程送过去）；leader 以后再给落后节点发快照，读到的也是这一份
  ApplyMsg installed;
  ASSERT_TRUE(SnapshotInstalled(3, &installed));
  EXPECT_EQ(installed.Snapshot, "SNAPSHOT");
  EXPECT_EQ(*cluster_->persisters[0]->ReadSnapshot(), "SNAPSHOT");
}

TEST_F(IsolatedNodeTest, SnapshotBringsTheVoterListOfItsPoint) {
  InstallSnapshotRequest install = MakeInstall(5, 1, /*lastIndex=*/3, /*lastTerm=*/5, "SNAPSHOT");
  install.add_voters(1);
  install.add_voters(2);
  // 快照点之前的日志（包括里面的成员变更）不再逐条应用：成员表换成 leader 随快照带来的那一份
  EXPECT_EQ(Install(install).term(), 5);
  EXPECT_EQ(node().Voters(), (std::vector<int>{1, 2}));
  // 它跟着这份快照存了起来：以后自己当 leader、给别人发这份快照时带的就是它
  std::vector<int> snapshotVoters;
  cluster_->persisters[0]->ReadSnapshot(&snapshotVoters);
  EXPECT_EQ(snapshotVoters, (std::vector<int>{1, 2}));
  // 只有成员拉得到票：候选人是成员表之外的节点号就不投（先过启动时的投票拒绝窗口，不然被拒是因为那个窗口，
  // 测不出这条规则）
  SleepPastStartupVoteWindow();
  const RequestVoteReply outsider = Vote(MakeVote(6, /*candidate=*/0, 3, 5));
  EXPECT_FALSE(outsider.votegranted());
  EXPECT_EQ(outsider.term(), 5);
  // 自己不是成员，照样投给成员：别的节点可能还没应用这条变更、还按旧成员表来拉票
  const RequestVoteReply member = Vote(MakeVote(6, /*candidate=*/1, 3, 5));
  EXPECT_TRUE(member.votegranted());
  EXPECT_EQ(member.term(), 6);
}

TEST_F(IsolatedNodeTest, OutdatedSnapshotIsIgnored) {
  kvmetrics::Counter* installs = kvmetrics::GetCounter("raft_snapshot_installs_total");
  const uint64_t installsBefore = installs->Value();
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0,
                                {Entry(1, 5), Entry(2, 5), Entry(3, 5), Entry(4, 5), Entry(5, 5)}, /*leaderCommit=*/2))
                  .success());
  ASSERT_EQ(Install(MakeInstall(5, 1, 3, 5, "SNAP-3")).term(), 5);
  // 迟到的旧快照：边界不比现在的新，什么都不改
  const InstallSnapshotResponse stale = Install(MakeInstall(5, 1, 2, 5, "SNAP-2"));
  EXPECT_EQ(stale.term(), 5);
  EXPECT_EQ(installs->Value() - installsBefore, 1u);  // 只有第一份算装上，旧的那份不计
  const RaftStateView state = view();
  EXPECT_EQ(state.snapshotIndex, 3);
  EXPECT_EQ(state.logTerms, (std::vector<int>{5, 5}));
  EXPECT_EQ(*cluster_->persisters[0]->ReadSnapshot(), "SNAP-3");
}

TEST_F(IsolatedNodeTest, SnapshotTrimsLogAndReplicationContinuesFromTheBoundary) {
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0,
                                {Entry(1, 5), Entry(2, 5), Entry(3, 5), Entry(4, 5), Entry(5, 5)}, 5))
                  .success());
  node().Snapshot(3, "SNAP-B");  // 状态机说：做到下标 3 的快照已经做好了
  RaftStateView state = view();
  EXPECT_EQ(state.snapshotIndex, 3);
  EXPECT_EQ(state.snapshotTerm, 5);
  EXPECT_EQ(state.logTerms, (std::vector<int>{5, 5}));
  EXPECT_EQ(*cluster_->persisters[0]->ReadSnapshot(), "SNAP-B");

  // 之后的 AppendEntries 从快照边界接着对得上
  ASSERT_TRUE(Append(MakeAppend(5, 1, 3, 5, {Entry(4, 5), Entry(5, 5)}, 5)).success());
  // prevLogIndex 落到边界之前的消息被拒，并提示从边界之后重发（这时 leader 该改发快照了）
  const AppendEntriesReply reply = Append(MakeAppend(5, 1, 2, 5, {Entry(3, 5)}, 5));
  EXPECT_FALSE(reply.success());
  EXPECT_EQ(reply.updatenextindex(), 4);
}

TEST_F(IsolatedNodeTest, SnapshotBeyondTheCommitPointIsRejected) {
  ASSERT_TRUE(Append(MakeAppend(5, 1, 0, 0, {Entry(1, 5), Entry(2, 5), Entry(3, 5)}, /*leaderCommit=*/2)).success());
  node().Snapshot(3, "too-far");
  // 只提交到 2：把 3 也截掉的话，崩溃恢复之后这条日志就再也提交不了了
  EXPECT_EQ(view().snapshotIndex, 0);
  EXPECT_EQ(view().logTerms, (std::vector<int>{5, 5, 5}));
  EXPECT_EQ(cluster_->persisters[0]->ReadSnapshot()->size(), 0u);
}

// ---------------- 随机消息对比参考模型 ----------------

// Raft 论文 Fig2 里 follower 处理 AppendEntries 的规则，日志用一个 map 存，和 Raft 的实现没有共享代码
class FollowerModel {
 public:
  struct Expected {
    bool accepted;
    int term;  // 应答里的任期
  };

  int term = 0;
  int commitIndex = 0;
  int snapshotIndex = 0;
  int snapshotTerm = 0;
  std::map<int, int> logTerm;  // 快照点之后的日志：下标 -> 任期

  int lastLogIndex() const { return logTerm.empty() ? snapshotIndex : logTerm.rbegin()->first; }

  int termAt(int index) const { return index == snapshotIndex ? snapshotTerm : logTerm.at(index); }

  Expected AppendEntries(const AppendEntriesArgs& args) {
    if (args.term() < term) {
      return {false, term};
    }
    if (args.term() > term) {
      term = args.term();
    }
    if (args.prevlogindex() > lastLogIndex() || args.prevlogindex() < snapshotIndex ||
        termAt(args.prevlogindex()) != args.prevlogterm()) {
      return {false, term};
    }
    // 从第一条对不上的条目起，删掉它和它之后的全部日志，再接上本次的条目
    int index = args.prevlogindex() + 1;
    for (int i = 0; i < args.entries_size(); ++i, ++index) {
      const auto found = logTerm.find(index);
      if (found == logTerm.end() || found->second != args.entries(i).logterm()) {
        // index 可能超出末尾，这时 lower_bound 返回 end()：只能删空区间，不能对 end() 调 erase
        logTerm.erase(logTerm.lower_bound(index), logTerm.end());
        for (; i < args.entries_size(); ++i, ++index) {
          logTerm[index] = args.entries(i).logterm();
        }
        break;
      }
    }
    // 只能提交到这条消息确认过的位置
    commitIndex = std::max(commitIndex, std::min(args.leadercommit(), args.prevlogindex() + args.entries_size()));
    return {true, term};
  }

  // 状态机做快照：快照点必须是一个已经提交的下标
  void Snapshot(int index) {
    const int boundaryTerm = termAt(index);  // 先取：snapshotIndex 改了之后 termAt 就会走快照边界那个分支
    snapshotIndex = index;
    snapshotTerm = boundaryTerm;
    logTerm.erase(logTerm.begin(), logTerm.upper_bound(index));
  }
};

TEST_F(IsolatedNodeTest, RandomAppendEntriesAgainstReferenceModel) {
  // 每个种子用一个干净的节点（夹具里有三个互相断开的节点）
  const unsigned seeds[] = {1u, 2u, 3u};
  for (size_t round = 0; round < 3; ++round) {
    Raft& subject = node(static_cast<int>(round));
    FollowerModel model;
    std::mt19937 rng(seeds[round]);
    SCOPED_TRACE("seed " + std::to_string(seeds[round]));

    for (int op = 0; op < 400; ++op) {
      SCOPED_TRACE("op " + std::to_string(op) + ", 上次日志末尾 " + std::to_string(model.lastLogIndex()));
      // 偶尔做一次快照（边界取一个已经提交的下标），让日志带上下标偏移
      if (rng() % 100 < 8 && model.commitIndex > model.snapshotIndex) {
        const int index = model.snapshotIndex +
                          1 + static_cast<int>(rng() % static_cast<unsigned>(model.commitIndex - model.snapshotIndex));
        subject.Snapshot(index, "snap");
        model.Snapshot(index);
      }

      AppendEntriesArgs args;
      // 任期：比节点旧、相同、更新三种都有（节点的任期还是 0 的时候没有"更旧"可选）
      const int termChoice = static_cast<int>(rng() % 3);
      const bool staleTerm = termChoice == 0 && model.term > 0;
      args.set_term(model.term + (staleTerm ? -1 : (termChoice == 2 ? 1 : 0)));
      args.set_leaderid(2);
      // prevLogIndex 可能落在快照点之前、日志中间、或者超出末尾；prevLogTerm 多半是错的
      args.set_prevlogindex(static_cast<int>(rng() % static_cast<unsigned>(model.lastLogIndex() + 2)));
      args.set_prevlogterm(static_cast<int>(rng() % 7));
      const int count = static_cast<int>(rng() % 4);
      for (int i = 0; i < count; ++i) {
        const int index = args.prevlogindex() + 1 + i;
        // 已提交的日志 leader 是不会改写的：下标落在提交点以内的条目必须和本地一样
        const int entryTerm =
            (index > model.snapshotIndex && index <= model.commitIndex) ? model.termAt(index)
                                                                          : 1 + static_cast<int>(rng() % 4);
        *args.add_entries() = Entry(index, entryTerm);
      }
      args.set_leadercommit(static_cast<int>(rng() % 12));

      const FollowerModel::Expected expected = model.AppendEntries(args);
      const AppendEntriesReply reply = Append(subject, args);
      ASSERT_EQ(reply.appstate(), AppNormal);
      EXPECT_EQ(reply.success(), expected.accepted);
      EXPECT_EQ(reply.term(), expected.term);
      if (!reply.success() && !staleTerm) {
        // 日志对不上时的回缩提示（任期过期的应答里是 -100，不在这里比对）：
        // 不超过 prevLogIndex，也不落到快照点之前；prevLogIndex 落在快照点之前的，提示从快照点之后重发
        EXPECT_GE(reply.updatenextindex(), model.snapshotIndex);
        EXPECT_LE(reply.updatenextindex(), std::max(args.prevlogindex(), model.snapshotIndex + 1));
      }

      // 节点的状态和模型一致
      const RaftStateView state = subject.GetStateView();
      EXPECT_EQ(state.term, model.term);
      EXPECT_EQ(state.commitIndex, model.commitIndex);
      EXPECT_EQ(state.snapshotIndex, model.snapshotIndex);
      EXPECT_EQ(state.snapshotTerm, model.snapshotTerm);
      ASSERT_EQ(state.lastLogIndex(), model.lastLogIndex());
      for (int index = model.snapshotIndex + 1; index <= model.lastLogIndex(); ++index) {
        ASSERT_LT(index - model.snapshotIndex - 1, static_cast<int>(state.logTerms.size()));
        EXPECT_EQ(state.logTerms[static_cast<size_t>(index - model.snapshotIndex - 1)], model.termAt(index))
            << "日志下标 " << index;
      }
    }
  }
}

// ======================= 走真实定时器的用例：三个互联的节点 =======================

class ClusterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = rafttest::KeepTempDir("raft-cluster");
    cluster_ = &rafttest::StartCluster(3, dir_->path(), /*connected=*/true, voters_);
  }

  // 用例结束后把节点都从网络上摘掉：它们还在后台跑（心跳、选举），摘掉之后不再互相通信
  void TearDown() override {
    for (int i = 0; i < cluster_->size(); ++i) {
      cluster_->SetConnected(i, false);
    }
  }

  Raft& node(int which) { return *cluster_->rafts[static_cast<size_t>(which)]; }
  int term(int which) { return node(which).GetStateView().term; }
  std::vector<int> Others(int exclude) {
    std::vector<int> others;
    for (int i = 0; i < cluster_->size(); ++i) {
      if (i != exclude) {
        others.push_back(i);
      }
    }
    return others;
  }

  // 等集群选出 leader，节点号放在 leader_。失败返回 false
  bool ElectLeader() {
    leader_ = rafttest::WaitForLeader(*cluster_, 10000);
    return leader_ >= 0;
  }

  // 在 leader 上提交一条命令，返回它的日志下标（失败返回 -1）
  int Commit(const std::string& key, const std::string& value, int requestId) {
    Op command;
    command.Operation = "Put";
    command.Key = key;
    command.Value = value;
    command.ClientId = "unit-test";
    command.RequestId = requestId;
    int index = -1;
    int entryTerm = -1;
    bool isLeader = false;
    node(leader_).Start(command, &index, &entryTerm, &isLeader);
    return isLeader ? index : -1;
  }

  std::unique_ptr<rafttest::TempDir> dir_;
  rafttest::Cluster* cluster_ = nullptr;
  int leader_ = -1;
  std::vector<int> voters_;  // 初始成员表，空 = 全部节点都是成员
};

TEST_F(ClusterTest, ElectsExactlyOneLeaderWhoStaysInOffice) {
  ASSERT_TRUE(ElectLeader());
  EXPECT_EQ(rafttest::Leaders(*cluster_), std::vector<int>({leader_}));
  EXPECT_GE(term(leader_), 1);
  const int electedTerm = term(leader_);
  for (int i : Others(leader_)) {
    EXPECT_FALSE(node(i).IsLeader()) << "节点 " << i;
    EXPECT_EQ(term(i), electedTerm) << "节点 " << i;
  }
  // 健康的集群不重新选举：1 秒之后还是它，任期也不变
  std::this_thread::sleep_for(std::chrono::seconds(1));
  EXPECT_EQ(rafttest::Leaders(*cluster_), std::vector<int>({leader_}));
  EXPECT_EQ(term(leader_), electedTerm);
}

TEST_F(ClusterTest, CommandIsReplicatedAndAppliedOnEveryNode) {
  ASSERT_TRUE(ElectLeader());
  Op command;
  command.Operation = "Put";
  command.Key = "k1";
  command.Value = "v1";
  command.ClientId = "client-1";
  command.RequestId = 1;
  int index = -1;
  int entryTerm = -1;
  bool isLeader = false;
  node(leader_).Start(command, &index, &entryTerm, &isLeader);
  ASSERT_TRUE(isLeader);
  EXPECT_EQ(entryTerm, term(leader_));
  EXPECT_GT(index, 1);  // 下标 1 是当选时追加的 no-op

  const RaftStateView leaderView = node(leader_).GetStateView();
  for (int i = 0; i < cluster_->size(); ++i) {
    SCOPED_TRACE("节点 " + std::to_string(i));
    ApplyMsg msg;
    ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, i, index, &msg, 5000));
    EXPECT_TRUE(msg.CommandValid);
    EXPECT_EQ(msg.CommandIndex, index);
    EXPECT_EQ(msg.Command, command.asString());
    // 日志和 leader 的一致，提交点推进到了这条命令
    const RaftStateView state = node(i).GetStateView();
    EXPECT_EQ(state.logTerms, leaderView.logTerms);
    EXPECT_GE(state.commitIndex, index);
  }
}

TEST_F(ClusterTest, LeaderThatLosesQuorumStepsDownAndTheRestElectANewLeader) {
  ASSERT_TRUE(ElectLeader());
  const int oldLeader = leader_;
  const int oldTerm = term(oldLeader);
  // 退位按原因计数。前面几个用例留下的集群在后台也会各自退位，所以只能断言"至少加了一"
  kvmetrics::Counter* lostQuorum = kvmetrics::GetCounter("raft_step_down_total", {{"reason", "lost_quorum"}});
  const uint64_t lostQuorumBefore = lostQuorum->Value();
  cluster_->SetConnected(oldLeader, false);
  const std::vector<int> rest = Others(oldLeader);

  const int newLeader = rafttest::WaitForLeader(*cluster_, 10000, rest);
  ASSERT_GE(newLeader, 0);
  EXPECT_GT(term(newLeader), oldTerm);

  // 旧 leader 得不到多数派对心跳的确认，CheckQuorum 超时（1000ms）之后退位；
  // 退位之后它的读请求不能再走租约快路径（否则被分区的旧 leader 还能提供过期的读）
  EXPECT_TRUE(rafttest::WaitFor([&]() { return !node(oldLeader).IsLeader(); }, 4000));
  int readIndex = -1;
  EXPECT_FALSE(node(oldLeader).LeaseReadIndex(&readIndex));
  EXPECT_GE(lostQuorum->Value(), lostQuorumBefore + 1);

  // 状态量表平时不维护，刷新的时候才从那个节点的 raft 状态里读出来
  node(oldLeader).RefreshStateMetrics();
  EXPECT_EQ(kvmetrics::GetGauge("raft_is_leader")->Value(), 0);
  node(newLeader).RefreshStateMetrics();
  EXPECT_EQ(kvmetrics::GetGauge("raft_is_leader")->Value(), 1);
  EXPECT_EQ(kvmetrics::GetGauge("raft_term")->Value(), term(newLeader));
}

TEST_F(ClusterTest, PartitionedFollowerDoesNotInflateItsTerm) {
  ASSERT_TRUE(ElectLeader());
  const int follower = Others(leader_).front();
  const int followerTerm = term(follower);
  const int leaderTerm = term(leader_);
  cluster_->SetConnected(follower, false);

  // 选举超时是 300~500ms：1.5 秒里它会发起三四轮选举。预投票拿不到多数派，所以任期不涨
  //（没有预投票的话每一轮都会把任期加一，重新联网时用一个很大的任期把现任 leader 赶下台）
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  EXPECT_EQ(term(follower), followerTerm);
  EXPECT_EQ(rafttest::Leaders(*cluster_), std::vector<int>({leader_}));
  EXPECT_EQ(term(leader_), leaderTerm);
}

TEST_F(ClusterTest, LeaderServesLeaseReadsAndFollowersDoNot) {
  ASSERT_TRUE(ElectLeader());
  // 当选后的第一轮心跳要等 follower 应答，租约才生效
  int readIndex = -1;
  EXPECT_TRUE(rafttest::WaitFor([&]() { return node(leader_).LeaseReadIndex(&readIndex); }, 3000));
  EXPECT_EQ(readIndex, node(leader_).GetStateView().commitIndex);
  EXPECT_GE(readIndex, 1);  // 当选时的 no-op 已经提交
  // 走通了的租约读计进指标；follower 上不成立，不记
  kvmetrics::Counter* leaseReads = kvmetrics::GetCounter("raft_reads_total", {{"path", "lease"}});
  EXPECT_GE(leaseReads->Value(), 1u);
  const uint64_t afterLeader = leaseReads->Value();
  for (int i : Others(leader_)) {
    int followerIndex = -1;
    EXPECT_FALSE(node(i).LeaseReadIndex(&followerIndex)) << "节点 " << i;
  }
  EXPECT_EQ(leaseReads->Value(), afterLeader);
}

TEST_F(ClusterTest, CommandsCommittedWhileAReplicaWasAwayAreCopiedWhenItReturns) {
  ASSERT_TRUE(ElectLeader());
  const int away = Others(leader_).front();
  cluster_->SetConnected(away, false);

  // 剩下的两个节点是多数派，照常提交
  int last = -1;
  for (int i = 1; i <= 5; ++i) {
    const int index = Commit("k" + std::to_string(i), "v" + std::to_string(i), i);
    ASSERT_GE(index, 2) << "第 " << i << " 条命令没有被 leader 接受";
    last = index;
  }
  ApplyMsg msg;
  ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, leader_, last, &msg, 5000));

  // 回来的节点靠 leader 补发日志追平，把缺的命令全部应用一遍
  cluster_->SetConnected(away, true);
  ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, away, last, &msg, 5000));
  Op lastCommand;
  lastCommand.Operation = "Put";
  lastCommand.Key = "k5";
  lastCommand.Value = "v5";
  lastCommand.ClientId = "unit-test";
  lastCommand.RequestId = 5;
  EXPECT_EQ(msg.Command, lastCommand.asString());
  EXPECT_EQ(node(away).GetStateView().logTerms, node(leader_).GetStateView().logTerms);
}

// ======================= 成员变更 =======================

// 在 leader 上提出一次成员变更，返回那条日志的下标；被拒绝返回 -1，原因带回 why / retryable
int ProposeConfig(Raft& leader, const std::string& operation, int server, std::string* why, bool* retryable) {
  Op change;
  change.Operation = operation;
  change.Key = std::to_string(server);
  int index = -1;
  int entryTerm = -1;
  if (!leader.ProposeConfigChange(change, &index, &entryTerm, why, retryable)) {
    return -1;
  }
  return index;
}

// 三个节点，节点 2 以非成员身份启动（同 KVRAFT_LEARNERS=2）
class LearnerClusterTest : public ClusterTest {
 protected:
  void SetUp() override {
    voters_ = {0, 1};
    ClusterTest::SetUp();
  }
};

TEST_F(LearnerClusterTest, LearnerNeitherVotesNorRunsUntilItIsAdded) {
  ASSERT_TRUE(ElectLeader());
  ASSERT_NE(leader_, 2) << "非成员不能当选";
  for (int i = 0; i < cluster_->size(); ++i) {
    EXPECT_EQ(node(i).Voters(), (std::vector<int>{0, 1})) << "节点 " << i;
  }
  // leader 给非成员也复制日志：节点 2 一样把这条命令应用了
  const int index = Commit("k1", "v1", 1);
  ASSERT_GE(index, 2);
  ApplyMsg msg;
  ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, 2, index, &msg, 5000));

  // 把 leader 摘掉，网络上只剩成员 1 号（相对的另一个）和那个非成员。非成员的票不算数，剩下的那个成员凑不出
  // {0,1} 的多数派：1.5 秒里它发起好几轮选举，谁也选不上，任期也不涨（预投票拿不到多数派）
  cluster_->SetConnected(leader_, false);
  const int rest = 1 - leader_;
  const int termBefore = term(rest);
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  EXPECT_FALSE(node(rest).IsLeader());
  EXPECT_EQ(term(rest), termBefore);
  EXPECT_FALSE(node(2).IsLeader());

  // leader 回来之后把节点 2 加进成员表。要加的节点得先追平日志，刚当选的那条 no-op 还在路上时会被拒绝
  //（可以重试的那种），所以等到它被接受
  cluster_->SetConnected(leader_, true);
  const int newLeader = rafttest::WaitForLeader(*cluster_, 10000);
  ASSERT_GE(newLeader, 0);
  std::string why;
  bool retryable = false;
  int changeIndex = -1;
  ASSERT_TRUE(rafttest::WaitFor([&]() {
    changeIndex = ProposeConfig(node(newLeader), kOpAddServer, 2, &why, &retryable);
    return changeIndex >= 0;
  }, 5000))
      << why;
  for (int i = 0; i < cluster_->size(); ++i) {
    ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, i, changeIndex, &msg, 5000)) << "节点 " << i;
    EXPECT_EQ(node(i).Voters(), (std::vector<int>{0, 1, 2})) << "节点 " << i;
  }

  // 现在它是成员了：再摘掉 leader，剩下的两个节点凑得出 {0,1,2} 的多数派，选得出新 leader
  cluster_->SetConnected(newLeader, false);
  EXPECT_GE(rafttest::WaitForLeader(*cluster_, 10000, Others(newLeader)), 0);
}

TEST_F(ClusterTest, RemovedServerLeavesTheConfigAndTheLastVoterStillElectsItself) {
  ASSERT_TRUE(ElectLeader());
  const int oldLeader = leader_;
  const std::vector<int> others = Others(oldLeader);
  std::string why;
  bool retryable = false;
  ApplyMsg msg;

  // leader 把自己摘出成员表：三个节点都应用了它，成员表都变成剩下那两个
  const int first = ProposeConfig(node(oldLeader), kOpRemoveServer, oldLeader, &why, &retryable);
  ASSERT_GE(first, 1) << why;
  for (int i = 0; i < cluster_->size(); ++i) {
    ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, i, first, &msg, 5000)) << "节点 " << i;
    EXPECT_EQ(node(i).Voters(), others) << "节点 " << i;
  }
  // 被摘掉的 leader 退位，剩下的两个节点选出新 leader
  EXPECT_TRUE(rafttest::WaitFor([&]() { return !node(oldLeader).IsLeader(); }, 3000));
  const int newLeader = rafttest::WaitForLeader(*cluster_, 10000, others);
  ASSERT_GE(newLeader, 0);
  EXPECT_FALSE(node(oldLeader).IsLeader());
  // 旧 leader 还在收日志（leader 给非成员也复制），只是没有投票权
  leader_ = newLeader;
  const int index = Commit("k1", "v1", 1);
  ASSERT_GE(index, first + 1);
  ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, oldLeader, index, &msg, 5000));

  // 再把新 leader 摘掉：成员表里只剩一个节点，它自己就是多数派，要能当选并照常提交
  const int last = others.front() == newLeader ? others.back() : others.front();
  const int second = ProposeConfig(node(newLeader), kOpRemoveServer, newLeader, &why, &retryable);
  ASSERT_GE(second, 1) << why;
  for (int i = 0; i < cluster_->size(); ++i) {
    ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, i, second, &msg, 5000)) << "节点 " << i;
    EXPECT_EQ(node(i).Voters(), (std::vector<int>{last})) << "节点 " << i;
  }
  EXPECT_EQ(rafttest::WaitForLeader(*cluster_, 10000, {last}), last);
  leader_ = last;
  const int alone = Commit("k2", "v2", 2);
  ASSERT_GE(alone, second + 1);
  ASSERT_TRUE(rafttest::WaitForApplied(*cluster_, last, alone, &msg, 5000));

  // 最后一个成员不能再摘，不存在的节点号也不能加：都是重试也没用的
  EXPECT_EQ(ProposeConfig(node(last), kOpRemoveServer, last, &why, &retryable), -1);
  EXPECT_FALSE(retryable);
  EXPECT_FALSE(why.empty());
  EXPECT_EQ(ProposeConfig(node(last), kOpAddServer, 7, &why, &retryable), -1);
  EXPECT_FALSE(retryable);
  EXPECT_FALSE(why.empty());
  // 不是 leader 的节点提不出来，是可以重试的那种（换了 leader 再试）
  for (int i : Others(last)) {
    EXPECT_EQ(ProposeConfig(node(i), kOpAddServer, i, &why, &retryable), -1) << "节点 " << i;
    EXPECT_TRUE(retryable) << "节点 " << i;
  }
}

TEST_F(ClusterTest, ASecondConfigChangeWaitsUntilTheFirstIsCommitted) {
  ASSERT_TRUE(ElectLeader());
  // 把 leader 的两个 follower 都摘掉：它提出的变更提交不了
  for (int i : Others(leader_)) {
    cluster_->SetConnected(i, false);
  }
  std::string why;
  bool retryable = false;
  const std::vector<int> others = Others(leader_);
  ASSERT_GE(ProposeConfig(node(leader_), kOpRemoveServer, others.front(), &why, &retryable), 1) << why;
  // 上一个还没提交：第二个变更被拒绝，是"过一会儿再试"的那种；普通写请求不受影响
  EXPECT_EQ(ProposeConfig(node(leader_), kOpRemoveServer, others.back(), &why, &retryable), -1);
  EXPECT_TRUE(retryable);
  EXPECT_FALSE(why.empty());
  EXPECT_EQ(node(leader_).Voters(), (std::vector<int>{0, 1, 2}));  // 没提交就不生效
  EXPECT_GE(Commit("k1", "v1", 1), 2);
}

// ======================= 从持久化状态恢复 =======================

TEST(RaftInitTest, RestoresStateLeftByThePreviousInstance) {
  const std::unique_ptr<rafttest::TempDir> dir = rafttest::KeepTempDir("raft-restore");
  {
    Persister persister(0, dir->path());
    persister.SaveTermVote(7, 2);
    persister.AppendLog(1, false, {Entry(1, 5), Entry(2, 6), Entry(3, 7)});
    ASSERT_TRUE(persister.WaitDurable(2, 5000));
  }

  // 下一个实例从同一份文件恢复
  rafttest::Cluster& cluster = rafttest::StartCluster(1, dir->path(), /*connected=*/false);
  const RaftStateView state = cluster.rafts[0]->GetStateView();
  EXPECT_EQ(state.term, 7);
  EXPECT_EQ(state.votedFor, 2);
  EXPECT_EQ(state.logTerms, (std::vector<int>{5, 6, 7}));
  EXPECT_EQ(state.snapshotIndex, 0);
  EXPECT_EQ(state.durableLogIndex, 3);
  EXPECT_EQ(cluster.persisters[0]->ReadSnapshot()->size(), 0u);
}

TEST(RaftInitTest, RestoresTheVoterListLeftByThePreviousInstance) {
  const std::unique_ptr<rafttest::TempDir> dir = rafttest::KeepTempDir("raft-restore-voters");
  {
    // 只给节点 2 留下一份成员表（没有它自己）
    Persister persister(2, dir->path());
    persister.SaveVoters({0, 1});
    ASSERT_TRUE(persister.WaitDurable(persister.SaveTermVote(3, -1), 5000));
  }

  // 三个节点从同一个目录启动：节点 2 按恢复出来的成员表算，另外两个没有成员表，就是全部节点
  rafttest::Cluster& cluster = rafttest::StartCluster(3, dir->path(), /*connected=*/false);
  EXPECT_EQ(cluster.rafts[2]->Voters(), (std::vector<int>{0, 1}));
  EXPECT_EQ(cluster.rafts[2]->GetStateView().voters, (std::vector<int>{0, 1}));
  EXPECT_EQ(cluster.rafts[0]->Voters(), (std::vector<int>{0, 1, 2}));
}

}  // namespace

int main(int argc, char** argv) {
  const int code = rafttest::RunTests(argc, argv);
  // Raft 的定时器协程、applier 线程、写线程都是无限循环，Raft 对象停不掉也销毁不了，
  // 所以不走正常的进程退出流程（静态对象析构的时候那些线程还在跑）：删掉临时目录之后直接退出
  std::fflush(nullptr);
  rafttest::RemoveAllTempDirs();
  ::_exit(code);
}
