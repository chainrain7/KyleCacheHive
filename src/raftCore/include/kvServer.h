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
#include "kvSnapshot.h"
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

  // ---- 指标（kvmetrics，见 metrics.h）：构造函数里登记一次，之后都是无锁的原子更新 ----
  // 客户端请求的种类，进指标 kv_requests_total 的 op 标签
  enum RequestOp { kOpGet = 0, kOpPut = 1, kOpAppend = 2, kOpConfig = 3 };
  // 客户端请求的结果，进指标 kv_requests_total 的 result 标签
  enum RequestResult { kResultOk = 0, kResultErrNoKey = 1, kResultErrWrongLeader = 2, kResultErrConfig = 3 };
  static constexpr int kRequestOpCount = 4;
  static constexpr int kRequestResultCount = 4;
  struct KvMetrics {
    kvmetrics::Counter* requests[kRequestOpCount * kRequestResultCount]{};  // kv_requests_total{op,result}，下标见 requestIndex
    // kv_applied_total{op}：真正执行进状态机的命令。读不进日志，所以没有 get
    kvmetrics::Counter* appliedPuts = nullptr;    // {op="put"}
    kvmetrics::Counter* appliedAppends = nullptr;  // {op="append"}
    kvmetrics::Counter* appliedNoop = nullptr;     // {op="noop"}：leader 当选时追加的空命令
    kvmetrics::Counter* appliedConfigs = nullptr;  // {op="config"}：成员变更（不碰状态机，raft 层在应用时已经让它生效）
    kvmetrics::Counter* duplicates = nullptr;        // kv_duplicate_commands_total：重复的写命令，没有执行
    kvmetrics::Histogram* consensusSeconds = nullptr;  // kv_consensus_seconds（写请求：从写进日志到状态机应用完）
    // 状态量表：输出指标快照的时候由 refreshStateMetrics 填上，热路径上不维护
    kvmetrics::Gauge* appliedIndex = nullptr;  // kv_applied_index
    kvmetrics::Gauge* keys = nullptr;          // kv_keys（状态机里的 key 数）
    kvmetrics::Gauge* clients = nullptr;       // kv_clients（去重表里的客户端数）
    kvmetrics::Gauge* waiters = nullptr;       // kv_waiting_writes（正在等共识的写请求数）
  };
  KvMetrics m_metrics;
  static int requestIndex(RequestOp op, RequestResult result) {
    return static_cast<int>(op) * kRequestResultCount + static_cast<int>(result);
  }
  void registerMetrics();
  // 把当前状态（应用水位、key 数……）写进指标里的状态量表。给指标快照用，在日志线程上调用
  void refreshStateMetrics();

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

  /////////////////状态机快照（编解码见 kvSnapshot.h，格式是 persist.proto 的 KvSnapshot）///////////////
 private:
  // 快照字节 = 全部 kv（按 key 升序）+ 各客户端最后处理到的 request_id（去重表）。
  // 调用方持有 m_mtx（去重表由它保护）
  std::string getSnapshotData() {
    std::vector<std::pair<std::string, std::string>> kv;
    m_skipList.for_each([&kv](const std::string &key, const std::string &value) { kv.emplace_back(key, value); });
    return kvSnapshot::Encode(kv, m_lastRequestId);
  }

  // 用快照整体替换当前状态机。调用方持有 m_mtx
  // 快照是"做完这份快照时状态机的全部内容"，所以必须整体替换。原来是往现有跳表里逐条补插、已存在的 key
  // 不覆盖：落后很多、拿到 InstallSnapshot 的节点，本地那些旧值会原样留下来（它之后追平日志也不会再改这些 key），
  // 等它当上 leader，读出来的就是旧值
  void parseFromString(const std::string &str) {
    const kvSnapshot::Decoded decoded = kvSnapshot::Decode(str);
    m_skipList.reload_sorted(decoded.kv);  // 快照里的 kv 按 key 升序保存
    m_lastRequestId = decoded.lastRequestId;
  }
};

#endif  // SKIP_LIST_ON_RAFT_KVSERVER_H
