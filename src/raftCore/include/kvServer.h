//
//

#ifndef SKIP_LIST_ON_RAFT_KVSERVER_H
#define SKIP_LIST_ON_RAFT_KVSERVER_H

#include <condition_variable>
#include <iostream>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>
#include "kvServerRPC.pb.h"
#include "persist.pb.h"
#include "raft.h"
#include "skipList.h"

class KvServer : raftKVRpcProctoc::kvServerRpc {
 private:
  std::mutex m_mtx;
  int m_me;
  std::shared_ptr<Raft> m_raftNode;
  std::shared_ptr<LockQueue<ApplyMsg> > applyChan;  // kvServer和raft节点的通信管道
  int m_maxRaftState;                               // snapshot if log grows this big

  // Your definitions here.
  // 跳表层数上限 16，与层数概率 p=0.25 配套（原来上限只有 6：元素超过 4^6≈4096 个之后最上层退化成长链表）
  static constexpr int kSkipListMaxLevel = 16;
  SkipList<std::string, std::string> m_skipList;

  // index(raft) -> chan  //？？？字段含义   waitApplyCh是一个map，键是int，值是Op类型的管道
  // 用 shared_ptr：同一 raftIndex 上可能有多个 RPC handler 等待，谁先超时谁先 erase，
  // 队列本身由最后一个使用者释放（原来裸指针 erase+delete 会导致还在等待的一方 use-after-free）
  std::unordered_map<int, std::shared_ptr<LockQueue<Op>>> waitApplyCh;

  std::unordered_map<std::string, int> m_lastRequestId;  // clientid -> requestID  //一个kV服务器可能连接多个client

  // last SnapShot point , raftIndex
  int m_lastSnapShotRaftLogIndex;

  // 状态机已应用到的 raftIndex（ReadIndex 读路径的等待水位）
  int m_lastAppliedIndex = 0;
  // 应用推进时唤醒等待状态机追平 readIndex 的读请求
  std::condition_variable m_applyCv;

 public:
  KvServer() = delete;

  // nodeNum：集群节点总数。节点以"节点信息文件里出现全部 nodeNum 个节点的地址"作为启动信号
  //（各节点在 RPC 监听建立之后才往文件里追加自己的地址，见 RpcProvider::Run）
  KvServer(int me, int maxraftstate, std::string nodeInforFileName, short port, int nodeNum);

  void StartKVServer();

  void DprintfKVDB();

  void ExecuteAppendOpOnKVDB(Op op);

  void ExecuteGetOpOnKVDB(Op op, std::string *value, bool *exist);

  void ExecutePutOpOnKVDB(Op op);

  void Get(const raftKVRpcProctoc::GetArgs *args,
           raftKVRpcProctoc::GetReply
               *reply);  //将 GetArgs 改为rpc调用的，因为是远程客户端，即服务器宕机对客户端来说是无感的
  /**
   * 從raft節點中獲取消息  （不要誤以爲是執行【GET】命令）
   * @param message
   */
  void GetCommandFromRaft(ApplyMsg message);

  bool ifRequestDuplicate(std::string ClientId, int RequestId);

  // clerk 使用RPC远程调用
  void PutAppend(const raftKVRpcProctoc::PutAppendArgs *args, raftKVRpcProctoc::PutAppendReply *reply);

  ////一直等待raft传来的applyCh
  void ReadRaftApplyCommandLoop();

  void ReadSnapShotToInstall(const std::string &snapshot);

  bool SendMessageToWaitChan(const Op &op, int raftIndex);

  // 检查是否需要制作快照，需要的话就向raft之下制作快照
  void IfNeedToSendSnapShotCommand(int raftIndex, int proportion);

  // Handler the SnapShot from kv.rf.applyCh
  void GetSnapShotFromRaft(ApplyMsg message);

  std::string MakeSnapShot();

 public:  // for rpc
  void PutAppend(google::protobuf::RpcController *controller, const ::raftKVRpcProctoc::PutAppendArgs *request,
                 ::raftKVRpcProctoc::PutAppendReply *response, ::google::protobuf::Closure *done) override;

  void Get(google::protobuf::RpcController *controller, const ::raftKVRpcProctoc::GetArgs *request,
           ::raftKVRpcProctoc::GetReply *response, ::google::protobuf::Closure *done) override;

  /////////////////状态机快照（protobuf：raftPersistProctoc::KvSnapshot，定义见 persist.proto）///////////////
 private:
  // 快照字节 = 全部 kv（按 key 升序）+ 各客户端最后处理到的 request_id（去重表）。
  // 调用方持有 m_mtx（去重表由它保护）
  std::string getSnapshotData() {
    raftPersistProctoc::KvSnapshot snapshot;
    m_skipList.for_each([&snapshot](const std::string &key, const std::string &value) {
      auto *entry = snapshot.add_entries();
      entry->set_key(key);
      entry->set_value(value);
    });
    for (const auto &item : m_lastRequestId) {
      (*snapshot.mutable_last_request_id())[item.first] = item.second;
    }
    return snapshot.SerializeAsString();
  }

  // 用快照整体替换当前状态机。调用方持有 m_mtx
  // 快照是"做完这份快照时状态机的全部内容"，所以必须整体替换。原来是往现有跳表里逐条补插、已存在的 key
  // 不覆盖：落后很多、拿到 InstallSnapshot 的节点，本地那些旧值会原样留下来（它之后追平日志也不会再改这些 key），
  // 等它当上 leader，读出来的就是旧值
  void parseFromString(const std::string &str) {
    raftPersistProctoc::KvSnapshot snapshot;
    myAssert(snapshot.ParseFromString(str), "[func-KvServer::parseFromString] 状态机快照解析失败");
    std::vector<std::pair<std::string, std::string>> kv;
    kv.reserve(snapshot.entries_size());
    for (const auto &entry : snapshot.entries()) {
      kv.emplace_back(entry.key(), entry.value());
    }
    m_skipList.reload_sorted(kv);  // 快照里的 kv 按 key 升序保存
    m_lastRequestId.clear();
    for (const auto &item : snapshot.last_request_id()) {
      m_lastRequestId[item.first] = item.second;
    }
  }
};

#endif  // SKIP_LIST_ON_RAFT_KVSERVER_H
