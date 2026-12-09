//
//

#ifndef RAFTRPC_H
#define RAFTRPC_H

#include "raftRPC.pb.h"

/// @brief raft 节点向另一个节点发 RPC 的出口（AppendEntries / RequestVote / InstallSnapshot）。
/// 生产环境用 RaftRpcUtil（RPC 框架 + protobuf，见下）；单元测试换成一个进程内的实现，把请求直接交给目标节点的
/// handler，不起网络（tests/raft_test_harness.h），还可以按需丢掉请求模拟分区
class RaftRpcTransport {
 public:
  virtual ~RaftRpcTransport() = default;
  // 返回 false 表示这次调用没有拿到应答（网络异常、超时、对端不存在），与应答的内容无关
  virtual bool AppendEntries(raftRpcProctoc::AppendEntriesArgs *args, raftRpcProctoc::AppendEntriesReply *response) = 0;
  virtual bool InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest *args,
                               raftRpcProctoc::InstallSnapshotResponse *response) = 0;
  virtual bool RequestVote(raftRpcProctoc::RequestVoteArgs *args, raftRpcProctoc::RequestVoteReply *response) = 0;
};

/// @brief 维护当前节点对其他某一个结点的所有rpc发送通信的功能
// 对于一个raft节点来说，对于任意其他的节点都要维护一个rpc连接，即MprpcChannel
class RaftRpcUtil : public RaftRpcTransport {
 private:
  raftRpcProctoc::raftRpc_Stub *stub_;

 public:
  //主动调用其他节点的三个方法,可以按照mit6824来调用，但是别的节点调用自己的好像就不行了，要继承protoc提供的service类才行
  bool AppendEntries(raftRpcProctoc::AppendEntriesArgs *args, raftRpcProctoc::AppendEntriesReply *response) override;
  bool InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest *args,
                       raftRpcProctoc::InstallSnapshotResponse *response) override;
  bool RequestVote(raftRpcProctoc::RequestVoteArgs *args, raftRpcProctoc::RequestVoteReply *response) override;
  //响应其他节点的方法
  /**
   *
   * @param ip  远端ip
   * @param port  远端端口
   */
  RaftRpcUtil(std::string ip, short port);
  ~RaftRpcUtil();
};

#endif  // RAFTRPC_H
