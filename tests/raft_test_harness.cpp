#include "raft_test_harness.h"

#include <algorithm>
#include <chrono>
#include <thread>
#include <utility>

namespace rafttest {

namespace {

// 模拟线上传输：请求序列化之后再解析出一份副本交给目标节点，它拿到的是独立于调用方的消息。
// 目标节点的 handler 在当前线程里执行（等价于 RPC 框架的网络线程收到这个包）
template <class Request, class Reply>
void Call(Raft* target, void (Raft::*handler)(google::protobuf::RpcController*, const Request*, Reply*, google::protobuf::Closure*),
          const Request* args, Reply* reply) {
  std::string bytes;
  args->SerializeToString(&bytes);
  Request copy;
  copy.ParseFromString(bytes);
  reply->Clear();
  NoopClosure done;
  (target->*handler)(nullptr, &copy, reply, &done);
}

}  // namespace

Cluster::Cluster(int nodes, const std::string& dir, bool connected, const std::vector<int>& voters)
    : connected_(static_cast<size_t>(nodes)) {
  for (int me = 0; me < nodes; ++me) {
    persisters.push_back(std::make_shared<Persister>(me, dir));
    applyChs.push_back(std::make_shared<LockQueue<ApplyMsg>>());
    rafts.push_back(std::make_shared<Raft>());
    connected_[static_cast<size_t>(me)].store(connected);
  }
  // 先把全部节点的持久化状态恢复好，再启动：先启动的节点发过来的请求到后启动的节点那里会被当成"未就绪"而丢掉
  for (int me = 0; me < nodes; ++me) {
    std::vector<std::shared_ptr<RaftRpcTransport>> peers;
    for (int to = 0; to < nodes; ++to) {
      // 自己那一格留空（Raft 的循环都会跳过自己），和 KvServer 里的做法一致
      peers.push_back(to == me ? nullptr : std::make_shared<LocalTransport>(this, me, to));
    }
    rafts[static_cast<size_t>(me)]->init(std::move(peers), me, persisters[static_cast<size_t>(me)],
                                          applyChs[static_cast<size_t>(me)], voters);
  }
}

bool Cluster::DeliverAppendEntries(int from, int to, raftRpcProctoc::AppendEntriesArgs* args,
                                   raftRpcProctoc::AppendEntriesReply* response) {
  if (!LinkUp(from, to)) {
    return false;
  }
  Call(rafts[static_cast<size_t>(to)].get(), &Raft::AppendEntries, args, response);
  return true;
}

bool Cluster::DeliverInstallSnapshot(int from, int to, raftRpcProctoc::InstallSnapshotRequest* args,
                                     raftRpcProctoc::InstallSnapshotResponse* response) {
  if (!LinkUp(from, to)) {
    return false;
  }
  // Raft 有两个同名的 InstallSnapshot：带 controller / done 的是 RPC 框架调用的入口，另一个是只带 args / reply 的重载
  Call(rafts[static_cast<size_t>(to)].get(),
       static_cast<void (Raft::*)(google::protobuf::RpcController*, const raftRpcProctoc::InstallSnapshotRequest*,
                                  raftRpcProctoc::InstallSnapshotResponse*, google::protobuf::Closure*)>(&Raft::InstallSnapshot),
       args, response);
  return true;
}

bool Cluster::DeliverRequestVote(int from, int to, raftRpcProctoc::RequestVoteArgs* args,
                                 raftRpcProctoc::RequestVoteReply* response) {
  if (!LinkUp(from, to)) {
    return false;
  }
  Call(rafts[static_cast<size_t>(to)].get(), &Raft::RequestVote, args, response);
  return true;
}

bool LocalTransport::AppendEntries(raftRpcProctoc::AppendEntriesArgs* args, raftRpcProctoc::AppendEntriesReply* response) {
  return cluster_->DeliverAppendEntries(from_, to_, args, response);
}

bool LocalTransport::InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest* args,
                                     raftRpcProctoc::InstallSnapshotResponse* response) {
  return cluster_->DeliverInstallSnapshot(from_, to_, args, response);
}

bool LocalTransport::RequestVote(raftRpcProctoc::RequestVoteArgs* args, raftRpcProctoc::RequestVoteReply* response) {
  return cluster_->DeliverRequestVote(from_, to_, args, response);
}

Cluster& StartCluster(int n, const std::string& dir, bool connected, const std::vector<int>& voters) {
  // 故意泄漏：见函数声明处的说明
  static auto* clusters = new std::vector<std::unique_ptr<Cluster>>();
  clusters->push_back(std::make_unique<Cluster>(n, dir, connected, voters));
  return *clusters->back();
}

std::vector<int> Leaders(const Cluster& cluster, const std::vector<int>& nodes) {
  std::vector<int> leaders;
  for (int i = 0; i < cluster.size(); ++i) {
    if (!nodes.empty() && std::find(nodes.begin(), nodes.end(), i) == nodes.end()) {
      continue;
    }
    if (cluster.rafts[static_cast<size_t>(i)]->IsLeader()) {
      leaders.push_back(i);
    }
  }
  return leaders;
}

int WaitForLeader(const Cluster& cluster, int timeoutMs, const std::vector<int>& nodes) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  while (std::chrono::steady_clock::now() < deadline) {
    const std::vector<int> leaders = Leaders(cluster, nodes);
    if (leaders.size() == 1) {
      const int candidate = leaders.front();
      const int term = cluster.rafts[static_cast<size_t>(candidate)]->GetStateView().term;
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
      const std::vector<int> again = Leaders(cluster, nodes);
      if (again.size() == 1 && again.front() == candidate && cluster.rafts[static_cast<size_t>(candidate)]->GetStateView().term == term) {
        return candidate;
      }
      continue;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return -1;
}

bool WaitForApplied(const Cluster& cluster, int node, int index, ApplyMsg* out, int timeoutMs) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  ApplyMsg msg;
  while (std::chrono::steady_clock::now() < deadline) {
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
    if (!cluster.applyChs[static_cast<size_t>(node)]->timeOutPop(static_cast<int>(remaining), &msg)) {
      return false;
    }
    if (msg.CommandValid && msg.CommandIndex == index) {
      *out = msg;
      return true;
    }
  }
  return false;
}

}  // namespace rafttest
