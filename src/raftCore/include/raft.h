#ifndef RAFT_H
#define RAFT_H

#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <atomic>
#include <string>
#include <thread>
#include <vector>
#include "ApplyMsg.h"
#include "Persister.h"
#include "boost/any.hpp"
#include "config.h"
#include "monsoon.h"
#include "raftRpcUtil.h"
#include "util.h"
/// @brief //////////// 网络状态表示  todo：可以在rpc中删除该字段，实际生产中是用不到的.
constexpr int Disconnected =
    0;  // 方便网络分区的时候debug，网络异常的时候为disconnected，只要网络正常就为AppNormal，防止matchIndex[]数组异常减小
constexpr int AppNormal = 1;

///////////////投票状态

constexpr int Killed = 0;
constexpr int Voted = 1;   //本轮已经投过票了
constexpr int Expire = 2;  //投票（消息、竞选者）过期
constexpr int Normal = 3;

// Raft 状态的只读快照（Raft::GetStateView）。给诊断、指标和单元测试用：外界不持 raft 锁就能读到一份自洽的状态
struct RaftStateView {
  int term = 0;          // 当前任期
  int votedFor = -1;     // 本任期的投票对象，没有投过为 -1
  bool isLeader = false;
  int commitIndex = 0;
  int lastApplied = 0;   // 已经交给状态机的最后一条日志的下标
  int durableLogIndex = 0;  // 本地已经落盘的最后一条日志的下标
  int snapshotIndex = 0;    // 快照边界（快照里最后一条日志的下标）
  int snapshotTerm = 0;
  // 快照点之后每条日志的任期：logTerms[i] 是日志下标 snapshotIndex + i + 1 的任期
  std::vector<int> logTerms;
  int lastLogIndex() const { return snapshotIndex + static_cast<int>(logTerms.size()); }
};

class Raft : public raftRpcProctoc::raftRpc {
 private:
  std::mutex m_mtx;
  std::vector<std::shared_ptr<RaftRpcTransport>> m_peers;
  std::shared_ptr<Persister> m_persister;
  int m_me;
  int m_currentTerm;
  int m_votedFor;
  // 预投票记录（易失，不落盘）：在预期任期 m_preVoteTerm 内预投给了 m_preVotedFor。
  // 必须与 m_votedFor 分开：后者是当前任期的正式投票，稳定集群里所有节点都已投给现任 leader
  int m_preVoteTerm = 0;
  int m_preVotedFor = -1;
  std::vector<raftRpcProctoc::LogEntry> m_logs;  //// 日志条目数组，包含了状态机要执行的指令集，以及收到领导时的任期号
                                                 // 这两个状态所有结点都在维护，易失
  int m_commitIndex;
  int m_lastApplied;  // 已经汇报给状态机（上层应用）的log 的index

  // 这两个状态是由服务器来维护，易失
  std::vector<int>
      m_nextIndex;  // 这两个状态的下标1开始，因为通常commitIndex和lastApplied从0开始，应该是一个无效的index，因此下标从1开始
  std::vector<int> m_matchIndex;
  // 写路径 pipeline 的在途管理：in-flight = 该 peer 上一轮 AE 尚未返回；
  // pending = 在途期间又有新日志/回缩需要再发，由在途回来后的 finishInflight 补发
  std::vector<bool> m_aeInflight;
  std::vector<bool> m_aePending;
  // AE 轮次号：新任期开始时自增，旧任期的在途 AE 返回后凭 epoch 失效，
  // 防止误清/误触发新任期的在途状态
  std::vector<int> m_aeEpoch;
  // 快照 RPC 在途标志：同一 peer 同时至多一个 InstallSnapshot 在途（对落后/不可达的 peer
  // 不再随心跳堆积线程）。当选时不重置——旧任期的在途 RPC 返回时会自行清掉
  std::vector<bool> m_snapshotInflight;
  enum Status { Follower, Candidate, Leader };
  // 身份。atomic：electionTimeOutTicker/leaderHearBeatTicker 两个协程在锁外无锁读它，
  // 普通 int 属于数据竞争；取值仍用上面 enum 的常量，写入点都在 m_mtx 内
  std::atomic<int> m_status{Follower};

  // init() 是否已恢复出持久化状态。RPC 监听先于 init() 建立，监听到 init() 完成之间到达的 raft RPC
  // 会访问到还没初始化的成员；三个 RPC handler 入口先看这个标志，未就绪时回一个对方会忽略的应答
  std::atomic<bool> m_initialized{false};

  // ---- Leader lease（线性一致读）与 CheckQuorum ----
  // follower 对本任期心跳的最近一次确认。记的是那次 AE 的发送时刻而不是应答到达的时刻，
  // 这样租约时长不受应答快慢影响（应答再慢，follower 处理它的时刻也一定不早于发送时刻）。
  // m_ackTerm[i] 不等于当前任期的记录不算数：旧任期的确认不能给新任期续租
  std::vector<std::chrono::steady_clock::time_point> m_lastAckSendTime;
  std::vector<int> m_ackTerm;
  std::chrono::steady_clock::time_point m_becameLeaderTime{};
  // 最近一次收到 leader 的 AE / 快照的时刻（init 时取启动时刻）。
  // 之后 minRandomizedElectionTime 之内本节点不响应任何投票请求——这是租约读安全的前提：
  // 旧 leader 的租约要靠某个 follower 的确认维持，而同一个 follower 在这段时间里不可能投票选出新 leader，
  // 所以租约有效期间不可能有别的 leader 当选，本地的 commitIndex 就是一致读位点。
  //（刚重启的节点也遵守：它重启前可能刚确认过某个 leader 的心跳，只是自己不记得了）
  std::chrono::steady_clock::time_point m_lastLeaderContact{};

  std::shared_ptr<LockQueue<ApplyMsg>> applyChan;  // client从这里取日志（2B），client与raft通信的接口
  // ApplyMsgQueue chan ApplyMsg // raft内部使用的chan，applyChan是用于和服务层交互，最后好像没用上

  // commitIndex 推进时唤醒 applierTicker（替代原来的 10ms 轮询，
  // 否则写路径延迟下限被轮询间隔卡住，pipeline 的提速会被吃掉一半）
  std::condition_variable m_commitCv;

  // 选举超时

  std::chrono::_V2::system_clock::time_point m_lastResetElectionTime;
  // 心跳超时，用于leader
  std::chrono::_V2::system_clock::time_point m_lastResetHearBeatTime;

  // 2D中用于传入快照点
  // 储存了快照中的最后一个日志的Index和Term
  int m_lastSnapshotIncludeIndex;
  int m_lastSnapshotIncludeTerm;

  // 协程
  std::unique_ptr<monsoon::IOManager> m_ioManager = nullptr;

  // ---- 持久化（Persister：checkpoint + WAL，落盘在它自己的写线程里做） ----
  // 最近一条入队的 WAL 记录序号。改了持久化状态的 RPC 要等它落盘之后才能应答（持锁读写）
  uint64_t m_lastPersistSeq = 0;
  // 本地已经落盘的最后一条日志的下标。leader 统计提交点时，自己这一票要等日志落盘之后才算：
  // 日志还在内存里就把自己算进多数派，万一此时崩溃，这条"已提交"的日志可能在任何节点上都没有落盘。
  // 由持久化写线程的回调推进（onWALDurable）
  int m_durableLogIndex = 0;

 public:
  // 处理一次 AppendEntries / RequestVote。返回值是应答之前必须等到落盘的 WAL 记录序号（0 = 不用等）。
  // 请求会改动持久化状态（任期、日志、投票）而当前又在网络线程上时，会把 handler 转交业务线程池
  //（RpcProvider::DeferToWorkerPool）并直接返回 0：等落盘会阻塞，不能占着网络线程
  uint64_t AppendEntries1(const raftRpcProctoc::AppendEntriesArgs *args, raftRpcProctoc::AppendEntriesReply *reply);
  uint64_t RequestVote1(const raftRpcProctoc::RequestVoteArgs *args, raftRpcProctoc::RequestVoteReply *reply);
  void applierTicker();
  void doElection();
  /**
   * \brief 发起一轮投票（预投票或正式选举）。调用前必须已持有 m_mtx。
   * PreVote（raft thesis 9.6 / etcd）：先以当前 term 试探多数派是否愿意投票，
   * 不增 term、不写 votedFor、不落盘；拿到多数派预投票才进入真正的选举。
   * 这样长期被分区/反复重启的节点不会用膨胀的 term 干扰健康集群。
   * \param isPreVote true=预投票轮；false=正式选举轮（term+1、投自己、持久化）
   */
  void startElectionRound(bool isPreVote);

  /**
   * \brief 写路径 pipeline 核心（持锁调用）：立即向单个 follower 复制从 nextIndex 起的日志。
   * 触发点：Start() 新日志提交后 / AE ack 后链式续发 / 心跳 tick 兜底。
   * 在途管理：该 peer 上一轮 AE 未返回时只置 m_aePending，由 finishInflight 补发，
   * 保证任意时刻每个 peer 至多一个在途 AE（不随提交速率堆积线程）。
   * nextIndex 已回缩到快照点及以下的 peer 改发快照（leaderSendSnapShot，自带在途保护）。
   */
  void replicateToPeer(int server);

  /// 持锁调用：AE 返回后清在途标志；有 pending 且仍是 leader 则立即补发一轮。
  /// epoch 不匹配说明这是旧任期的在途返回，直接忽略
  void finishInflight(int server, int epoch);
  /**
   * \brief 发起心跳，只有leader才需要发起心跳
   */
  void doHeartBeat();
  // 每隔一段时间检查睡眠时间内有没有重置定时器，没有则说明超时了
  // 如果有则设置合适睡眠时间：睡眠到重置时间+超时时间
  void electionTimeOutTicker();
  std::vector<ApplyMsg> getApplyLogs();
  int getNewCommandIndex();
  void getPrevLogInfo(int server, int *preIndex, int *preTerm);
  void GetState(int *term, bool *isLeader);
  void InstallSnapshot(const raftRpcProctoc::InstallSnapshotRequest *args,
                       raftRpcProctoc::InstallSnapshotResponse *reply);
  void leaderHearBeatTicker();
  void leaderSendSnapShot(int server);
  void leaderUpdateCommitIndex();
  bool matchLog(int logIndex, int logTerm);
  bool UpToDate(int index, int term);
  int getLastLogIndex();
  int getLastLogTerm();
  void getLastLogIndexAndTerm(int *lastLogIndex, int *lastLogTerm);
  int getLogTermFromLogIndex(int logIndex);
  int64_t GetRaftStateSize();
  int getSlicesIndexFromLogIndex(int logIndex);

  bool sendRequestVote(int server, std::shared_ptr<raftRpcProctoc::RequestVoteArgs> args,
                       std::shared_ptr<raftRpcProctoc::RequestVoteReply> reply, std::shared_ptr<int> votedNum,
                       uint64_t voteSeq);
  bool sendAppendEntries(int server, int epoch, std::shared_ptr<raftRpcProctoc::AppendEntriesArgs> args,
                         std::shared_ptr<raftRpcProctoc::AppendEntriesReply> reply);

  // rf.applyChan <- msg //不拿锁执行  可以单独创建一个线程执行，但是为了同意使用std:thread
  // ，避免使用pthread_create，因此专门写一个函数来执行
  void pushMsgToKvServer(ApplyMsg msg);

  void Start(Op command, int *newLogIndex, int *newLogTerm, bool *isLeader);

  // Snapshot the service says it has created a snapshot that has
  // all info up to and including index. this means the
  // service no longer needs the log through (and including)
  // that index. Raft should now trim its log as much as possible.
  // index代表是快照apply应用的index,而snapshot代表的是上层service传来的快照字节流，包括了Index之前的数据
  // 这个函数的目的是把安装到快照里的日志抛弃，并安装快照数据，同时更新快照下标，属于peers自身主动更新，与leader发送快照不冲突
  // 即服务层主动发起请求raft保存snapshot里面的数据，index是用来表示snapshot快照执行到了哪条命令
  void Snapshot(int index, std::string snapshot);

 public:
  // 重写基类方法,因为rpc远程调用真正调用的是这个方法
  //序列化，反序列化等操作rpc框架都已经做完了，因此这里只需要获取值然后真正调用本地方法即可。
  void AppendEntries(google::protobuf::RpcController *controller, const ::raftRpcProctoc::AppendEntriesArgs *request,
                     ::raftRpcProctoc::AppendEntriesReply *response, ::google::protobuf::Closure *done) override;
  void InstallSnapshot(google::protobuf::RpcController *controller,
                       const ::raftRpcProctoc::InstallSnapshotRequest *request,
                       ::raftRpcProctoc::InstallSnapshotResponse *response, ::google::protobuf::Closure *done) override;
  void RequestVote(google::protobuf::RpcController *controller, const ::raftRpcProctoc::RequestVoteArgs *request,
                   ::raftRpcProctoc::RequestVoteReply *response, ::google::protobuf::Closure *done) override;

 public:
  void init(std::vector<std::shared_ptr<RaftRpcTransport>> peers, int me, std::shared_ptr<Persister> persister,
            std::shared_ptr<LockQueue<ApplyMsg>> applyCh);

  // 当前状态的只读快照（持锁读，不在热路径上用）。init 之前成员还没有定义，返回全零的空快照（isLeader = false）
  RaftStateView GetStateView();

  /**
   * \brief 线性一致读 ReadIndex（raft thesis §6.4 / etcd）：
   * leader 记录当前 (term, commitIndex)，向所有 follower 发一轮心跳确认多数派
   * 仍然认可自己的 leader 身份；确认成功后返回该 commitIndex，调用方等状态机
   * 应用到该 index 后读本地状态机即是线性一致的。
   * 现在只在租约无效时走这条确认轮（见 LeaseReadIndex），所以要阻塞等 follower 应答的调用请放在业务线程池里
   * \param readIndex 出参：安全的一致读位点
   * \return 自己是 leader 且多数派确认成功返回 true
   */
  bool GetReadIndex(int* readIndex);

  /**
   * \brief 租约读：自己是 leader、并且 LeaderLeaseTimeoutMs 内得到过多数派对本任期心跳的确认时，
   * 直接把本地 commitIndex 作为一致读位点返回。不阻塞、不发 RPC、不起线程。
   * 安全性依赖 m_lastLeaderContact 的说明（follower 收到 leader 消息后一段时间内不投票）。
   * 租约无效时返回 false，调用方改走 GetReadIndex 的确认轮。
   */
  bool LeaseReadIndex(int* readIndex);

  /**
   * \brief 当前快照边界（重启恢复时 kvServer 用它初始化自己的 applied 水位）
   */
  int GetLastSnapshotIncludeIndex();

  // 此刻是否以 leader 身份运行（无锁读，只用于提前排除"肯定不是 leader"的请求；真正提交写入仍由 Start 判定）
  bool IsLeader() const { return m_status.load(std::memory_order_relaxed) == Leader; }

 private:
  // ---- 持久化辅助，都持 m_mtx 调用：只把记录放进 Persister 的队列就返回，不做 IO ----
  // (m_currentTerm, m_votedFor) 变了，记一条 TERM_VOTE，返回记录序号
  uint64_t persistTermVote();
  // m_logs 即将从 firstIndex 起被改写（参数含义同 Persister::AppendLog），记一条日志记录，返回记录序号
  uint64_t persistLogAppend(int firstIndex, bool truncate, const std::vector<raftRpcProctoc::LogEntry> &entries);
  // 当前完整的 raft 状态（做 checkpoint 用）
  raftPersistProctoc::RaftState checkpointStateLocked() const;
  // 做一个 checkpoint：调用前内存里的日志已经按快照边界截好，snapshot 是状态机快照字节。异步执行，不用等：
  // checkpoint 落盘之前崩溃，恢复出来的是做快照之前的状态，同样正确
  void persistCheckpoint(std::string snapshot);

  // ---- 持久化写线程的回调（Persister::SetOnDurable；在写线程上执行，不持 Persister 的锁） ----
  // WAL 里又有记录落盘了：自己是 leader 就重算提交点（自己的一票要等日志落盘才计入）。
  // 客户端的写、leader 当选后追加的 no-op 都靠它提交
  void onWALDurable();
  // 持锁调用：入队的记录全都落盘了，就把 m_durableLogIndex 推到本地日志末尾
  void advanceDurableIndexLocked();

  // ---- 持锁调用的 lease / CheckQuorum 辅助 ----
  // 过半 follower（不含自己）在 window 这段时间内确认过本任期的心跳
  bool quorumAckedWithin(std::chrono::milliseconds window, std::chrono::steady_clock::time_point now);
  // 记下 follower 对本任期（term）心跳的确认，sendTime 是那次 AE 的发送时刻
  void recordLeaderAckLocked(int server, int term, std::chrono::steady_clock::time_point sendTime);
};

#endif  // RAFT_H