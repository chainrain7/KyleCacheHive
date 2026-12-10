// Raft 单元测试用的进程内集群：n 个真正的 Raft 对象（各自的 Persister、apply 队列、定时器协程、applier 线程），
// 节点之间的 RPC 不走网络，由 LocalTransport 直接交给目标节点的 handler，也就是 RPC 框架收到包之后调用的同一个函数。
// 可以把某个节点从"网络"上摘掉来模拟分区。
//
// 和线上不一样的地方（读测试结论时要知道）：
//  - handler 在调用方的线程里执行（线上在网络线程或者业务线程池里）；没有传输延迟，也不丢包、不重复、不乱序
//  - 时间是真的：选举超时 300~500ms、心跳 25ms 都和线上一致，所以涉及选举的用例要等
//  - 节点停不掉（Raft 的几个线程是无限循环），所以不模拟"杀掉节点再重启"；重启恢复的用例直接测 Persister
#ifndef KVRAFT_TESTS_RAFT_TEST_HARNESS_H
#define KVRAFT_TESTS_RAFT_TEST_HARNESS_H

#include <atomic>
#include <memory>
#include <string>
#include <vector>

#include "google/protobuf/service.h"
#include "Persister.h"
#include "raft.h"
#include "util.h"

namespace rafttest {

// RPC 框架在 handler 返回之后调用的回调对象。进程内网络不发包，所以什么都不做
class NoopClosure : public google::protobuf::Closure {
 public:
  void Run() override {}
};

// 一组互联的 Raft 节点
class Cluster;

// 节点 from 发往节点 to 的 RPC 出口（Raft 通过 RaftRpcTransport 接口调用它）
class LocalTransport : public RaftRpcTransport {
 public:
  LocalTransport(Cluster* cluster, int from, int to) : cluster_(cluster), from_(from), to_(to) {}

  bool AppendEntries(raftRpcProctoc::AppendEntriesArgs* args, raftRpcProctoc::AppendEntriesReply* response) override;
  bool InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest* args,
                       raftRpcProctoc::InstallSnapshotResponse* response) override;
  bool RequestVote(raftRpcProctoc::RequestVoteArgs* args, raftRpcProctoc::RequestVoteReply* response) override;

 private:
  Cluster* cluster_;
  int from_;
  int to_;
};

class Cluster {
 public:
  // voters：初始成员表（空 = 全部节点）。只对持久化状态里还没有成员表的节点起作用，同 Raft::init
  Cluster(int nodes, const std::string& dir, bool connected, const std::vector<int>& voters = {});

  int size() const { return static_cast<int>(connected_.size()); }
  // 把一个节点接上 / 摘掉：摘掉之后它发出的请求到不了别人，别人发的也到不了它
  void SetConnected(int node, bool connected) { connected_[static_cast<size_t>(node)].store(connected); }
  bool connected(int node) const { return connected_[static_cast<size_t>(node)].load(); }

  // 下面三个是 LocalTransport 的实现。返回 false 表示这次调用没有送到（模拟网络不通）
  bool DeliverAppendEntries(int from, int to, raftRpcProctoc::AppendEntriesArgs* args,
                            raftRpcProctoc::AppendEntriesReply* response);
  bool DeliverInstallSnapshot(int from, int to, raftRpcProctoc::InstallSnapshotRequest* args,
                              raftRpcProctoc::InstallSnapshotResponse* response);
  bool DeliverRequestVote(int from, int to, raftRpcProctoc::RequestVoteArgs* args,
                          raftRpcProctoc::RequestVoteReply* response);

  std::vector<std::shared_ptr<Raft>> rafts;
  std::vector<std::shared_ptr<Persister>> persisters;
  std::vector<std::shared_ptr<LockQueue<ApplyMsg>>> applyChs;  // 各节点收 ApplyMsg 的队列，测试从这里取

 private:
  bool LinkUp(int from, int to) const { return connected_[static_cast<size_t>(from)].load() && connected_[static_cast<size_t>(to)].load(); }

  std::vector<std::atomic<bool>> connected_;
};

// 起一个 n 节点的集群，目录是 dir（必须是已经存在的空目录）。connected=false 时所有节点一开始就是互相断开的，
// 谁也选不上 leader，适合由测试直接调用某个节点的 handler。voters 是初始成员表（空 = 全部节点都是成员）
// 返回的引用指向的对象故意不回收：Raft 对象的线程是无限循环，析构它会让进程在退出时崩掉
Cluster& StartCluster(int n, const std::string& dir, bool connected, const std::vector<int>& voters = {});

// nodes（默认全部）里此刻认为自己是 leader 的节点号，按升序
std::vector<int> Leaders(const Cluster& cluster, const std::vector<int>& nodes = {});

// 最多等 timeoutMs，返回在这段时间里稳定下来的 leader 的节点号；超时返回 -1。
// "稳定"：nodes 里恰好一个 leader，并且 200ms 之后还是它、任期也没变。
// 判断被分区旧 leader 的行为时要把 nodes 指定成还连着的节点：旧 leader 要到 CheckQuorum 超时才退位，
// 那段时间里集群里同时有两个"自认为是 leader"的节点
int WaitForLeader(const Cluster& cluster, int timeoutMs, const std::vector<int>& nodes = {});

// 等节点 node 的 apply 队列里出现下标为 index 的那条日志，取到 out；排在它前面的消息被取走丢掉。超时返回 false
bool WaitForApplied(const Cluster& cluster, int node, int index, ApplyMsg* out, int timeoutMs);

}  // namespace rafttest

#endif  // KVRAFT_TESTS_RAFT_TEST_HARNESS_H
