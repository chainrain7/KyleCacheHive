//
//

#include "raftRpcUtil.h"

#include <mprpcchannel.h>
#include <mprpccontroller.h>

bool RaftRpcUtil::AppendEntries(raftRpcProctoc::AppendEntriesArgs *args, raftRpcProctoc::AppendEntriesReply *response) {
  MprpcController controller;
  stub_->AppendEntries(&controller, args, response, nullptr);
  return !controller.Failed();
}

bool RaftRpcUtil::InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest *args,
                                  raftRpcProctoc::InstallSnapshotResponse *response) {
  MprpcController controller;
  stub_->InstallSnapshot(&controller, args, response, nullptr);
  return !controller.Failed();
}

bool RaftRpcUtil::RequestVote(raftRpcProctoc::RequestVoteArgs *args, raftRpcProctoc::RequestVoteReply *response) {
  MprpcController controller;
  stub_->RequestVote(&controller, args, response, nullptr);
  return !controller.Failed();
}

// 到某个节点的 RPC 客户端。构造时不建连（延迟连接）：第一次调用时才 connect，
// 对端此刻没在监听也只是这一次 RPC 失败，raft 层本来就按失败重试处理。
//（原来是构造时立即连接：节点启动阶段对端可能还没就绪，连接失败后也没有任何提示）
RaftRpcUtil::RaftRpcUtil(std::string ip, short port) {
  //*********************************************  */
  //发送rpc设置
  stub_ = new raftRpcProctoc::raftRpc_Stub(new MprpcChannel(ip, port, false));
}

RaftRpcUtil::~RaftRpcUtil() { delete stub_; }
