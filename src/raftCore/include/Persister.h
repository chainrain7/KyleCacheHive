//
//

#ifndef SKIP_LIST_ON_RAFT_PERSISTER_H
#define SKIP_LIST_ON_RAFT_PERSISTER_H
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "persist.pb.h"
#include "raftRPC.pb.h"
#include "logger.h"
#include "metrics.h"

// Raft 状态的持久化层：checkpoint 文件 + 追加写的 WAL。
//
// 文件（都在同一个目录，按节点号区分；节点用进程工作目录，构造函数可以指定别的目录）：
//   persist{me}.txt          checkpoint：magic "KVCP" + [4B 小端 RaftState 长度] + RaftState（protobuf）+ 状态机快照字节
//                            + [4B 小端 crc32，覆盖它之前的全部字节]。校验和用来发现文件被截短、改坏：
//                            快照有多长没有记在文件里，没有校验和的话文件少了后面一截也读得"对"，状态机就静默地丢了数据
//                            raftstate 和快照必须原子地成对更新，所以放同一个文件：分成两个文件分别 rename，
//                            崩溃落在两次 rename 之间会出现"新 raftstate（日志已截断）+ 旧快照"的不一致对，
//                            截掉的日志在两边都找不到，数据永久丢失
//   persist{me}.wal.{seg}    WAL 段：一串记录，每条 [4B 大端 body 长度][4B 大端 body 的 crc32][body = WalRecord]。
//                            每做一次 checkpoint 换一段（seg 递增），新 checkpoint 落盘之后旧段被删除
//
// 成员表（有投票权的节点号，升序）：做 checkpoint 时存在 RaftState 里；每次成员变更生效时在 WAL 里记一条
// VOTERS 记录。节点重启时得到的是最近一次生效的成员表（checkpoint 里的 + 后面的 VOTERS 记录）
//
// 写路径：raft 层修改状态时调用 AppendLog / SaveTermVote，这里只把记录放进队列就返回（持 raft 锁调用，不做 IO）。
// 单独的写线程把队列里的记录成批追加到 WAL、按落盘策略 fsync，然后推进"已落盘序号"并唤醒等待者。
// 需要"落盘之后才能应答"的调用方（投票、AppendEntries）在 raft 锁外面 WaitDurable(seq)。
//
// 落盘策略（环境变量 KVRAFT_FSYNC）：
//   always（默认）   每一批都 fsync
//   interval[=N]    最多每 N 毫秒 fsync 一次（默认 10），把这段时间里的多次写合并成一次 fsync
//   never           只 write 不 fsync：进程崩溃不丢数据（数据在页缓存里），机器掉电可能丢最后一段
//
// 写失败（write / fsync 返回错误）一律打印错误并终止进程：落盘失败之后继续对外服务，
// 等于把"没有持久化"的数据当成"已经持久化"去应答，Raft 的安全性就没了
class Persister {
 private:
  enum class FsyncMode { kAlways, kInterval, kNever };

  // 写线程的一个工作项
  struct WriteRequest {
    enum Kind { kRecord, kCheckpoint } kind = kRecord;
    raftPersistProctoc::WalRecord record;  // kRecord
    uint64_t uptoSeq = 0;                  // kCheckpoint：排在本请求之前的最后一个记录序号
    raftPersistProctoc::RaftState checkpointState;
    std::shared_ptr<const std::string> snapshot;  // kCheckpoint：状态机快照（和 m_snapshot 共享同一份）
  };

  void WriterLoop();
  void Recover();
  // 以下几个只由写线程调用
  bool OpenSegment(uint64_t segment);
  bool WriteRecord(const raftPersistProctoc::WalRecord& record);
  bool WriteCheckpoint(const WriteRequest& request);
  void SyncWAL();
  void MarkDurable(uint64_t seq);
  // 写线程在一批记录落盘之后调用 m_onDurable（不持 m_mutex）
  void NotifyDurable();
  [[noreturn]] static void Fatal(const std::string& what);
  // 解析环境变量 KVRAFT_FSYNC；进程启动时调用一次
  static void ParseFsyncPolicy(FsyncMode* mode, int* intervalMs);
  // 把一个请求放进队列并分配序号，唤醒写线程
  uint64_t Enqueue(WriteRequest&& request);

  // ---- 指标（kvmetrics，见 metrics.h）：构造函数里登记一次，之后都是无锁的原子更新 ----
  struct PersisterMetrics {
    kvmetrics::Counter* records = nullptr;         // persist_wal_records_total
    kvmetrics::Counter* batches = nullptr;          // persist_wal_batches_total（写线程刷出去的批数，一批一次 fsync）
    kvmetrics::Counter* fsyncs = nullptr;           // persist_fsync_total
    kvmetrics::Counter* checkpoints = nullptr;      // persist_checkpoints_total
    kvmetrics::Counter* tailsTruncated = nullptr;   // persist_wal_tails_truncated_total（启动时发现并截掉的坏尾巴）
    kvmetrics::Histogram* fsyncSeconds = nullptr;       // persist_fsync_seconds
    kvmetrics::Histogram* checkpointSeconds = nullptr;  // persist_checkpoint_seconds
    kvmetrics::Histogram* waitDurableSeconds = nullptr;  // persist_wait_durable_seconds（调用方等一批落盘花的时间）
    kvmetrics::Histogram* batchRecords = nullptr;       // persist_batch_records（一批里的记录条数）
    kvmetrics::Gauge* raftStateBytes = nullptr;     // persist_raft_state_bytes（同 RaftStateBytes）
    kvmetrics::Gauge* durableSeq = nullptr;         // persist_durable_seq
  };
  PersisterMetrics m_metrics;
  void registerMetrics();

  const std::string m_dir;   // 持久化文件所在目录，空表示进程的当前目录
  const std::string m_base;  // "persist{me}"，各文件名由它拼出来
  const std::string m_checkpointFileName;  // 不带目录的文件名
  // 带上目录的完整路径（name 是不带目录的文件名）
  std::string Path(const std::string& name) const;
  // 第 segment 段 WAL 的完整路径
  std::string WalName(uint64_t segment) const;

  std::mutex m_mutex;                    // 保护本段以下的成员
  std::condition_variable m_cv;          // 写线程：等新请求，或者等 interval 模式的下一次 fsync 时间
  std::condition_variable m_durableCv;   // WaitDurable 的等待者
  std::deque<WriteRequest> m_queue;
  uint64_t m_nextSeq = 1;                // 下一个记录序号（只增不减）
  uint64_t m_durableSeq = 0;             // 已经按落盘策略刷出去的最大序号
  uint64_t m_writtenSeq = 0;             // 已经 write 进 WAL（未必 fsync）的最大序号
  int64_t m_checkpointStateBytes = 0;    // checkpoint 里 RaftState 的字节数
  int64_t m_walBytes = 0;                // 当前 WAL 段已经落盘的字节数
  // 最近一次 checkpoint 里的状态机快照：恢复时从 checkpoint 文件读出来的，或者最近一次 SaveCheckpoint 传进来的
  std::shared_ptr<const std::string> m_snapshot;
  // m_snapshot 所在快照点已经生效的成员表（升序）。和 m_snapshot 同时更新、同受 m_mutex 保护：
  // leader 发快照时要把成员表随快照带过去（快照里的成员变更日志不会再被逐条应用）
  std::vector<int> m_snapshotVoters;
  bool m_stopping = false;
  // 构造函数里 ParseFsyncPolicy() 赋值，之后不变
  FsyncMode m_fsyncMode = FsyncMode::kAlways;
  int m_fsyncIntervalMs = 10;

 public:
  // 构造时读 checkpoint、回放 WAL，完成恢复。
  // dir 是持久化文件所在目录（按节点号在里面建 persist{me}.*），空串表示进程的当前目录（节点就这么用）；
  // 目录必须已经存在。单元测试给每个用例一个独立的临时目录
  explicit Persister(int me, const std::string& dir = std::string());
  ~Persister();
  Persister(const Persister&) = delete;
  Persister& operator=(const Persister&) = delete;

  // 恢复出来的 raft 状态（checkpoint 加 WAL 回放的结果）。只在启动阶段（Raft::init）读一次
  const raftPersistProctoc::RaftState& RestoredRaftState() const { return m_restoredState; }
  // 最近一次 checkpoint 里的状态机快照（KvServer 启动时恢复状态机、leader 给落后节点发快照时用）。
  // voters 非空时顺带带回这份快照所在的快照点已经生效的成员表
  std::shared_ptr<const std::string> ReadSnapshot(std::vector<int>* voters = nullptr);

  // 持 raft 锁调用：日志从 firstIndex 起被改写。
  // truncate=false：接在末尾追加——firstIndex 必须等于最后一条日志的下标 + 1（entries 为空时什么都不做）。
  //   插在日志中间的追加是不合法的：回放时它接不上日志末尾，从那条记录起都会被当成读不出来的
  // truncate=true：删掉 firstIndex 及其之后的全部日志，再追加 entries。firstIndex 可以落在快照点之后的任何位置
  //   （含紧接末尾的位置，也就是纯粹的追加）；entries 可以是空的，即只截断。
  // 返回记录序号
  uint64_t AppendLog(int firstIndex, bool truncate, const std::vector<raftRpcProctoc::LogEntry>& entries);
  // 持 raft 锁调用：(currentTerm, votedFor) 变了。返回记录序号
  uint64_t SaveTermVote(int currentTerm, int votedFor);
  // 持 raft 锁调用：成员变更生效了，voters 是变更之后的成员表（升序）。恢复的时候直接读出它，
  // 不用等快照点之后的变更日志重新提交。异步执行，不用等。返回记录序号
  uint64_t SaveVoters(const std::vector<int>& voters);
  // 持 raft 锁调用：做一个 checkpoint：把 state（此刻完整的 raft 状态）和状态机快照原子地写成新的 checkpoint
  // 文件，之后换到新的 WAL 段。异步执行，不用等：checkpoint 落盘之前崩溃，恢复出来的是做快照之前的状态，同样正确
  void SaveCheckpoint(const raftPersistProctoc::RaftState& state, std::string snapshot);

  // 等到 seq 及之前的记录都已经按落盘策略刷出去。超时返回 false
  bool WaitDurable(uint64_t seq, int timeoutMs);
  uint64_t LastDurableSeq();
  // 已落盘的 raft 状态字节数：checkpoint 里 RaftState 的大小 + 当前 WAL 段的大小。上层用它判断该不该做快照
  int64_t RaftStateBytes();

  // 注册"又有记录落盘了"的回调：写线程每处理完一批（m_durableSeq 前进之后）调用一次，在写线程上执行、
  // 不持 Persister 的锁。回调里不要做耗时的事——它运行期间 WAL 没人写。
  // 只能在恢复完成之后、任何记录入队之前设置（Raft::init 里）
  void SetOnDurable(std::function<void()> callback) { m_onDurable = std::move(callback); }

 private:
  // 写线程每批落盘之后调用（见 SetOnDurable）；构造完成之后只读
  std::function<void()> m_onDurable;
  // 以下成员只由写线程访问
  int m_walFd = -1;
  uint64_t m_segment = 0;
  int64_t m_walBytesWritten = 0;  // 当前段的字节数（写线程本地计数，随 MarkDurable 发布到 m_walBytes）
  std::chrono::steady_clock::time_point m_lastFsyncTime{};
  std::thread m_writer;
  // Recover() 的结果，构造完成之后只读
  raftPersistProctoc::RaftState m_restoredState;
};

#endif  // SKIP_LIST_ON_RAFT_PERSISTER_H
