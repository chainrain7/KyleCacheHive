#include "kvServer.h"

#include <rpcprovider.h>

#include <chrono>
#include <cstdlib>
#include <unistd.h>

#include "mprpcconfig.h"

namespace {

// 等节点信息文件里出现全部 nodeNum 个节点的 ip/port，返回按节点号排列的地址表。
// 各节点在 RPC 监听建立之后才把自己的地址追加进这个文件（RpcProvider::Run），所以文件齐全就意味着
// 所有节点都已经能接受连接。原实现是启动后固定 sleep(6) 再连、再 sleep(n-me) 才启动 raft：
// 既把每次启动拖慢 6~8 秒，又只是估算而不是保证。
// 超时仍等不齐直接退出进程：拿不到完整的节点表，raft 节点没有法定人数，启动了也无法工作
std::vector<std::pair<std::string, short>> WaitForClusterConfig(const std::string &configFileName, int nodeNum,
                                                               int timeoutMs) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  std::vector<std::pair<std::string, short>> ipPortVt;
  while (true) {
    ipPortVt.clear();
    MprpcConfig config;
    config.LoadConfigFile(configFileName.c_str());
    bool complete = true;
    for (int i = 0; i < nodeNum; ++i) {
      const std::string node = "node" + std::to_string(i);
      const std::string ip = config.Load(node + "ip");
      const std::string portStr = config.Load(node + "port");
      if (ip.empty() || portStr.empty()) {
        complete = false;
        break;
      }
      ipPortVt.emplace_back(ip, static_cast<short>(atoi(portStr.c_str())));
    }
    if (complete) {
      return ipPortVt;
    }
    if (std::chrono::steady_clock::now() > deadline) {
      std::cout << "等了 " << timeoutMs / 1000 << " 秒，" << configFileName << " 里仍然只有 " << ipPortVt.size() << "/"
                << nodeNum << " 个节点的地址，节点无法启动" << std::endl;
      exit(EXIT_FAILURE);
    }
    usleep(20 * 1000);
  }
}

// 等待全部节点地址的超时时间
constexpr int kStartupWaitMs = 30 * 1000;

}  // namespace

void KvServer::DprintfKVDB() {
  if (!Debug) {
    return;
  }
  std::lock_guard<std::mutex> lg(m_mtx);
  DEFER {
    m_skipList.display_list();
  };
}

void KvServer::ExecuteAppendOpOnKVDB(Op op) {
  // if op.IfDuplicate {   //get请求是可重复执行的，因此可以不用判复
  //	return
  // }
  m_mtx.lock();

  m_skipList.insert_set_element(op.Key, op.Value);

  m_lastRequestId[op.ClientId] = op.RequestId;
  m_mtx.unlock();

  //    DPrintf("[KVServerExeAPPEND-----]ClientId :%d ,RequestID :%d ,Key : %v, value : %v", op.ClientId, op.RequestId,
  //    op.Key, op.Value)
  DprintfKVDB();
}

void KvServer::ExecuteGetOpOnKVDB(Op op, std::string *value, bool *exist) {
  m_mtx.lock();
  *value = "";
  *exist = false;
  if (m_skipList.search_element(op.Key, *value)) {
    *exist = true;
    // *value = m_skipList.se //value已经完成赋值了
  }
  m_lastRequestId[op.ClientId] = op.RequestId;
  m_mtx.unlock();

  if (*exist) {
    //                DPrintf("[KVServerExeGET----]ClientId :%d ,RequestID :%d ,Key : %v, value :%v", op.ClientId,
    //                op.RequestId, op.Key, value)
  } else {
    //        DPrintf("[KVServerExeGET----]ClientId :%d ,RequestID :%d ,Key : %v, But No KEY!!!!", op.ClientId,
    //        op.RequestId, op.Key)
  }
  DprintfKVDB();
}

void KvServer::ExecutePutOpOnKVDB(Op op) {
  m_mtx.lock();
  m_skipList.insert_set_element(op.Key, op.Value);
  m_lastRequestId[op.ClientId] = op.RequestId;
  m_mtx.unlock();

  //    DPrintf("[KVServerExePUT----]ClientId :%d ,RequestID :%d ,Key : %v, value : %v", op.ClientId, op.RequestId,
  //    op.Key, op.Value)
  DprintfKVDB();
}

// 处理来自clerk的Get RPC
void KvServer::Get(const raftKVRpcProctoc::GetArgs *args, raftKVRpcProctoc::GetReply *reply) {
  // 不是 leader 直接拒绝，不阻塞，留在网络线程里处理
  if (!m_raftNode->IsLeader()) {
    reply->set_err(ErrWrongLeader);
    return;
  }
  // 线性一致读（raft thesis §6.4 / etcd）：leader 确认自己仍是 leader 时的 commitIndex 就是一致读位点，
  // 等状态机应用到该位点之后读本地跳表。读请求不写日志、不占 apply 通道。
  //
  // 快路径——租约有效（LeaderLeaseTimeoutMs 内得到过多数派对本次任期心跳的确认）：读位点直接取 commitIndex，
  // 整个 handler 不阻塞、不发 RPC，留在网络线程里执行。
  // 慢路径——租约无效（刚当选、follower 失联、自己被分区）：退回 ReadIndex 确认轮，要等 follower 应答，
  // 调用 RpcProvider::DeferToWorkerPool() 把请求转交业务线程池（转交后 handler 从头在池线程里重新执行，
  // 那边再调用返回 false，就走到下面的确认轮）
  int readIndex = -1;
  if (!m_raftNode->LeaseReadIndex(&readIndex)) {
    if (RpcProvider::DeferToWorkerPool()) {
      return;
    }
    if (!m_raftNode->GetReadIndex(&readIndex)) {
      reply->set_err(ErrWrongLeader);  //不是leader或多数派确认失败，让clerk换节点重试
      return;
    }
  }

  // 等待状态机应用到 readIndex。通常 applier 早就追平了，直接读；没追平（一大批日志正在应用、或者刚装完快照）
  // 才需要等，等待同样放到业务线程池里做
  std::unique_lock<std::mutex> lg(m_mtx);
  if (m_lastAppliedIndex < readIndex) {
    lg.unlock();
    if (RpcProvider::DeferToWorkerPool()) {
      return;
    }
    lg.lock();
    bool caughtUp =
        m_applyCv.wait_for(lg, std::chrono::milliseconds(CONSENSUS_TIMEOUT),
                           [this, &readIndex]() { return m_lastAppliedIndex >= readIndex; });
    if (!caughtUp) {
      reply->set_err(ErrWrongLeader);  //超时未追平（可能已易主），让clerk换节点重试
      return;
    }
  }

  std::string value;
  bool exist = m_skipList.search_element(args->key(), value);
  if (exist) {
    reply->set_err(OK);
    reply->set_value(value);
  } else {
    reply->set_err(ErrNoKey);
    reply->set_value("");
  }
}

void KvServer::GetCommandFromRaft(ApplyMsg message) {
  // 推进状态机 applied 水位并唤醒等待 readIndex 的读请求
  {
    std::lock_guard<std::mutex> lg(m_mtx);
    m_lastAppliedIndex = std::max(m_lastAppliedIndex, message.CommandIndex);
    m_applyCv.notify_all();
  }

  Op op;
  op.parseFromString(message.Command);

  DPrintf(
      "[KvServer::GetCommandFromRaft-kvserver{%d}] , Got Command --> Index:{%d} , ClientId {%s}, RequestId {%d}, "
      "Opreation {%s}, Key :{%s}, Value :{%s}",
      m_me, message.CommandIndex, op.ClientId.c_str(), op.RequestId, op.Operation.c_str(), op.Key.c_str(),
      op.Value.c_str());
  if (message.CommandIndex <= m_lastSnapShotRaftLogIndex) {
    return;
  }

  // State Machine (KVServer solute the duplicate problem)
  // duplicate command will not be exed
  if (!ifRequestDuplicate(op.ClientId, op.RequestId)) {
    // execute command
    if (op.Operation == "Put") {
      ExecutePutOpOnKVDB(op);
    }
    if (op.Operation == "Append") {
      ExecuteAppendOpOnKVDB(op);
    }
    //  kv.lastRequestId[op.ClientId] = op.RequestId  在Executexxx函数里面更新的
  }
  //到这里kvDB已经制作了快照
  if (m_maxRaftState != -1) {
    IfNeedToSendSnapShotCommand(message.CommandIndex, 9);
    //如果raft的log太大（大于指定的比例）就把制作快照
  }

  // Send message to the chan of op.ClientId
  SendMessageToWaitChan(op, message.CommandIndex);
}

bool KvServer::ifRequestDuplicate(std::string ClientId, int RequestId) {
  std::lock_guard<std::mutex> lg(m_mtx);
  if (m_lastRequestId.find(ClientId) == m_lastRequestId.end()) {
    return false;
    // todo :不存在这个client就创建
  }
  return RequestId <= m_lastRequestId[ClientId];
}

// get和put//append執行的具體細節是不一樣的
// PutAppend在收到raft消息之後執行，具體函數裏面只判斷冪等性（是否重複）
// get函數收到raft消息之後在，因爲get無論是否重複都可以再執行
void KvServer::PutAppend(const raftKVRpcProctoc::PutAppendArgs *args, raftKVRpcProctoc::PutAppendReply *reply) {
  Op op;
  op.Operation = args->op();
  op.Key = args->key();
  op.Value = args->value();
  op.ClientId = args->clientid();
  op.RequestId = args->requestid();
  int raftIndex = -1;
  int _ = -1;
  bool isleader = false;

  // follower 直接拒绝，不阻塞，留在网络线程里处理；leader 要等共识（最长 CONSENSUS_TIMEOUT），
  // 在写进日志之前把请求转交业务线程池，免得占住网络线程（转交后这里直接返回，见 DeferToWorkerPool 的说明）
  if (m_raftNode->IsLeader() && RpcProvider::DeferToWorkerPool()) {
    return;
  }
  m_raftNode->Start(op, &raftIndex, &_, &isleader);

  if (!isleader) {
    DPrintf(
        "[func -KvServer::PutAppend -kvserver{%d}]From Client %s (Request %d) To Server %d, key %s, raftIndex %d , but "
        "not leader",
        m_me, args->clientid().c_str(), args->requestid(), m_me, op.Key.c_str(), raftIndex);

    reply->set_err(ErrWrongLeader);
    return;
  }
  DPrintf(
      "[func -KvServer::PutAppend -kvserver{%d}]From Client %s (Request %d) To Server %d, key %s, raftIndex %d , is "
      "leader ",
      m_me, args->clientid().c_str(), args->requestid(), m_me, op.Key.c_str(), raftIndex);
  // create waitForCh（shared_ptr：同 Get，避免超时方 delete 导致另一方 use-after-free）
  std::shared_ptr<LockQueue<Op>> chForRaftIndex;
  {
    std::lock_guard<std::mutex> lg(m_mtx);
    auto it = waitApplyCh.find(raftIndex);
    if (it == waitApplyCh.end()) {
      chForRaftIndex = std::make_shared<LockQueue<Op>>();
      waitApplyCh.emplace(raftIndex, chForRaftIndex);
    } else {
      chForRaftIndex = it->second;
    }
  }  //直接解锁，等待任务执行完成，不能一直拿锁等待

  // timeout
  Op raftCommitOp;

  if (!chForRaftIndex->timeOutPop(CONSENSUS_TIMEOUT, &raftCommitOp)) {
    DPrintf(
        "[func -KvServer::PutAppend -kvserver{%d}]TIMEOUT PUTAPPEND !!!! Server %d , get Command <-- Index:%d , "
        "ClientId %s, RequestId %d, Opreation %s Key :%s, Value :%s",
        m_me, m_me, raftIndex, op.ClientId.c_str(), op.RequestId, op.Operation.c_str(), op.Key.c_str(),
        op.Value.c_str());

    if (ifRequestDuplicate(op.ClientId, op.RequestId)) {
      reply->set_err(OK);  // 超时了,但因为是重复的请求，返回ok，实际上就算没有超时，在真正执行的时候也要判断是否重复
    } else {
      reply->set_err(ErrWrongLeader);  ///这里返回这个的目的让clerk重新尝试
    }
  } else {
    DPrintf(
        "[func -KvServer::PutAppend -kvserver{%d}]WaitChanGetRaftApplyMessage<--Server %d , get Command <-- Index:%d , "
        "ClientId %s, RequestId %d, Opreation %s, Key :%s, Value :%s",
        m_me, m_me, raftIndex, op.ClientId.c_str(), op.RequestId, op.Operation.c_str(), op.Key.c_str(),
        op.Value.c_str());
    if (raftCommitOp.ClientId == op.ClientId && raftCommitOp.RequestId == op.RequestId) {
      //可能发生leader的变更导致日志被覆盖，因此必须检查
      reply->set_err(OK);
    } else {
      reply->set_err(ErrWrongLeader);
    }
  }

  std::lock_guard<std::mutex> lg(m_mtx);
  waitApplyCh.erase(raftIndex);
}

void KvServer::ReadRaftApplyCommandLoop() {
  while (true) {
    //如果只操作applyChan不用拿锁，因为applyChan自己带锁
    auto message = applyChan->Pop();  //阻塞弹出
    DPrintf(
        "---------------tmp-------------[func-KvServer::ReadRaftApplyCommandLoop()-kvserver{%d}] 收到了下raft的消息",
        m_me);
    // listen to every command applied by its raft ,delivery to relative RPC Handler

    if (message.CommandValid) {
      GetCommandFromRaft(message);
    }
    if (message.SnapshotValid) {
      GetSnapShotFromRaft(message);
    }
  }
}

// raft会与persist层交互，kvserver层也会，因为kvserver层开始的时候需要恢复kvdb的状态
//  关于快照raft层与persist的交互：保存kvserver传来的snapshot；生成leaderInstallSnapshot RPC的时候也需要读取snapshot；
//  因此snapshot的具体格式是由kvserver层来定的，raft只负责传递这个东西
//  snapShot里面包含kvserver需要维护的persist_lastRequestId 以及kvDB真正保存的数据persist_kvdb
void KvServer::ReadSnapShotToInstall(std::string snapshot) {
  if (snapshot.empty()) {
    // bootstrap without any state?
    return;
  }
  parseFromString(snapshot);

  //    r := bytes.NewBuffer(snapshot)
  //    d := labgob.NewDecoder(r)
  //
  //    var persist_kvdb map[string]string  //理应快照
  //    var persist_lastRequestId map[int64]int //快照这个为了维护线性一致性
  //
  //    if d.Decode(&persist_kvdb) != nil || d.Decode(&persist_lastRequestId) != nil {
  //                DPrintf("KVSERVER %d read persister got a problem!!!!!!!!!!",kv.me)
  //        } else {
  //        kv.kvDB = persist_kvdb
  //        kv.lastRequestId = persist_lastRequestId
  //    }
}

bool KvServer::SendMessageToWaitChan(const Op &op, int raftIndex) {
  std::lock_guard<std::mutex> lg(m_mtx);
  DPrintf(
      "[RaftApplyMessageSendToWaitChan--> raftserver{%d}] , Send Command --> Index:{%d} , ClientId {%s}, RequestId "
      "{%d}, Opreation {%s}, Key :{%s}, Value :{%s}",
      m_me, raftIndex, op.ClientId.c_str(), op.RequestId, op.Operation.c_str(), op.Key.c_str(), op.Value.c_str());

  if (waitApplyCh.find(raftIndex) == waitApplyCh.end()) {
    return false;
  }
  waitApplyCh[raftIndex]->Push(op);
  DPrintf(
      "[RaftApplyMessageSendToWaitChan--> raftserver{%d}] , Send Command --> Index:{%d} , ClientId {%s}, RequestId "
      "{%d}, Opreation {%s}, Key :{%s}, Value :{%s}",
      m_me, raftIndex, op.ClientId.c_str(), op.RequestId, op.Operation.c_str(), op.Key.c_str(), op.Value.c_str());
  return true;
}

void KvServer::IfNeedToSendSnapShotCommand(int raftIndex, int proportion) {
  if (m_raftNode->GetRaftStateSize() > m_maxRaftState / 10.0) {
    // Send SnapShot Command
    auto snapshot = MakeSnapShot();
    m_raftNode->Snapshot(raftIndex, snapshot);
  }
}

void KvServer::GetSnapShotFromRaft(ApplyMsg message) {
  std::lock_guard<std::mutex> lg(m_mtx);

  // 条件安装：本地状态机已应用到更晚的位置时，这条（迟到的）快照消息是过期的，直接丢弃，
  // 防止旧快照覆盖新状态（原实现无条件安装，raft 层的 CondInstallSnapshot 是恒 true 的空壳）
  if (message.SnapshotIndex <= m_lastSnapShotRaftLogIndex) {
    DPrintf("[func-KvServer::GetSnapShotFromRaft-kvserver{%d}] rejected outdated snapshot SnapshotIndex{%d} "
            "lastSnapShotRaftLogIndex{%d}",
            m_me, message.SnapshotIndex, m_lastSnapShotRaftLogIndex);
    return;
  }
  ReadSnapShotToInstall(message.Snapshot);
  m_lastSnapShotRaftLogIndex = message.SnapshotIndex;
  // 快照安装相当于状态机一次性应用到 SnapshotIndex
  m_lastAppliedIndex = std::max(m_lastAppliedIndex, message.SnapshotIndex);
  m_applyCv.notify_all();
}

std::string KvServer::MakeSnapShot() {
  std::lock_guard<std::mutex> lg(m_mtx);
  std::string snapshotData = getSnapshotData();
  return snapshotData;
}

void KvServer::PutAppend(google::protobuf::RpcController *controller, const ::raftKVRpcProctoc::PutAppendArgs *request,
                         ::raftKVRpcProctoc::PutAppendReply *response, ::google::protobuf::Closure *done) {
  KvServer::PutAppend(request, response);
  done->Run();
}

void KvServer::Get(google::protobuf::RpcController *controller, const ::raftKVRpcProctoc::GetArgs *request,
                   ::raftKVRpcProctoc::GetReply *response, ::google::protobuf::Closure *done) {
  KvServer::Get(request, response);
  done->Run();
}

KvServer::KvServer(int me, int maxraftstate, std::string nodeInforFileName, short port, int nodeNum)
    : m_skipList(kSkipListMaxLevel, 0.25) {
  std::shared_ptr<Persister> persister = std::make_shared<Persister>(me);

  m_me = me;
  m_maxRaftState = maxraftstate;

  applyChan = std::make_shared<LockQueue<ApplyMsg> >();

  m_raftNode = std::make_shared<Raft>();
  ////////////////clerk层面 kvserver开启rpc接受功能
  //    同时raft与raft节点之间也要开启rpc功能，因此有两个注册
  std::thread t([this, port, nodeInforFileName]() -> void {
    // provider是一个rpc网络服务对象。把UserService对象发布到rpc节点上
    RpcProvider provider;
    provider.NotifyService(this);
    provider.NotifyService(
        this->m_raftNode.get());  // todo：这里获取了原始指针，后面检查一下有没有泄露的问题 或者 shareptr释放的问题
    // 启动一个rpc服务发布节点   Run以后，进程进入阻塞状态，等待远程的rpc调用请求
    // 监听建立之后才会把本节点地址追加进 nodeInforFileName
    provider.Run(m_me, port, nodeInforFileName);
  });
  t.detach();

  //开启rpc远程调用能力。等节点信息文件里出现全部节点的地址（含本节点自己的）再往下走，
  //此时所有节点都已在监听
  std::cout << "raftServer node:" << m_me << " waiting for all " << nodeNum << " nodes to register" << std::endl;
  const std::vector<std::pair<std::string, short>> ipPortVt =
      WaitForClusterConfig(nodeInforFileName, nodeNum, kStartupWaitMs);
  if (m_me < 0 || m_me >= static_cast<int>(ipPortVt.size())) {
    std::cout << "节点号 " << m_me << " 超出集群范围（节点信息文件里共 " << ipPortVt.size() << " 个节点）" << std::endl;
    exit(EXIT_FAILURE);
  }
  std::cout << "raftServer node:" << m_me << " all " << nodeNum << " nodes registered, start raft" << std::endl;

  std::vector<std::shared_ptr<RaftRpcUtil> > servers;
  //为其他每个节点创建 RPC 客户端（下标 = 节点号，自己那一格留空）
  for (int i = 0; i < static_cast<int>(ipPortVt.size()); ++i) {
    if (i == m_me) {
      servers.push_back(nullptr);
      continue;
    }
    // 延迟连接：第一次调用时才建连。此刻对端已经在监听；即使没就绪也只是那一次 RPC 失败，raft 会重试
    servers.push_back(std::make_shared<RaftRpcUtil>(ipPortVt[i].first, ipPortVt[i].second));
  }
  // 监听建立到 init() 完成之间到达的 raft RPC 由 Raft 的 handler 以"未就绪"应答，不依赖各节点启动顺序
  m_raftNode->init(servers, m_me, persister, applyChan);
  // kv的server直接与raft通信，但kv不直接与raft通信，所以需要把ApplyMsg的chan传递下去用于通信，两者的persist也是共用的

  //////////////////////////////////

  // You may need initialization code here.
  m_skipList;
  waitApplyCh;
  m_lastRequestId;
  // 重启恢复：状态机将恢复到 raft 快照边界，两个水位都从快照位点起步，
  // 否则 ReadIndex 读请求会等待 applied 从 0 追到快照位点之后才能返回
  m_lastSnapShotRaftLogIndex = m_raftNode->GetLastSnapshotIncludeIndex();
  m_lastAppliedIndex = m_lastSnapShotRaftLogIndex;
  auto snapshot = persister->ReadSnapshot();
  if (!snapshot.empty()) {
    ReadSnapShotToInstall(snapshot);
  }
  std::thread t2(&KvServer::ReadRaftApplyCommandLoop, this);  //马上向其他节点宣告自己就是leader
  t2.join();  //由於ReadRaftApplyCommandLoop一直不會結束，达到一直卡在这的目的
}
