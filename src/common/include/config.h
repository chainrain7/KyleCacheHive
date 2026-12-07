//
//

#ifndef CONFIG_H
#define CONFIG_H

// 调试日志开关：默认关闭，cmake -DKVRAFT_DEBUG=ON 打开（对应 -DKVRAFT_DEBUG 编译宏）
// 基准测试必须在日志关闭状态下运行
#ifndef KVRAFT_DEBUG
#define KVRAFT_DEBUG 0
#endif
const bool Debug = KVRAFT_DEBUG;

const int debugMul = 1;  // 时间单位：time.Millisecond，不同网络环境rpc速度不同，因此需要乘以一个系数
const int HeartBeatTimeout = 25 * debugMul;  // 心跳时间一般要比选举超时小一个数量级
const int ApplyInterval = 10 * debugMul;     //

const int minRandomizedElectionTime = 300 * debugMul;  // ms
const int maxRandomizedElectionTime = 500 * debugMul;  // ms

const int CONSENSUS_TIMEOUT = 500 * debugMul;  // ms

// 单次 AppendEntries 携带日志条数上限：原实现每次心跳全量重发剩余日志，
// 日志积压时单包体积和网络开销失控
const int MaxEntriesPerAppendEntries = 256;

// RPC 收发超时（SO_RCVTIMEO/SO_SNDTIMEO，毫秒）：
// 原实现 recv 无限期阻塞，对端 STOP/卡死时调用线程永久挂起（分区模拟实测死锁）
const int RpcRecvTimeoutMs = 1000;

// RPC 建连超时（毫秒）：阻塞 connect 在 SYN 被丢弃（对端不回包）时要等内核重试完才返回（约 2 分钟），
// 期间调用线程一直卡在 channel 的串行锁上
const int RpcConnectTimeoutMs = 1000;

// 等 WAL 记录落盘的最长时间（毫秒）：投票、追加日志的应答之前要等改动过的状态落盘（落盘策略见 Persister.h）。
// 取得比 RPC 收发超时略短：对方已经超时的应答没有意义，不如当这次请求失败、让对方重试
const int PersistWaitMs = 900;

// Leader lease（线性一致读）：leader 在最近 LeaderLeaseTimeoutMs 内得到过多数派对本任期心跳的确认，
// 就可以直接用本地 commitIndex 作为一致读位点，不用每次读都发一轮确认。
// 安全前提：follower 在收到 leader 的 AE/快照之后 minRandomizedElectionTime 之内不响应任何投票请求，
// 所以旧 leader 的租约有效期间不可能有新 leader 当选——租约时长必须小于最小的选举超时
const int LeaderLeaseTimeoutMs = 150;

// CheckQuorum：leader 连续这么久没有得到多数派的确认就退位。取得比选举超时宽：follower 落盘慢、
// 快照传输卡住的时候心跳确认会暂时中断，不该因此重新选举；真正失联时它能更快让位，
// 客户端直接得到 ErrWrongLeader，不用每个写请求都白等一个共识超时
const int CheckQuorumTimeoutMs = 1000;

// 协程相关设置

const int FIBER_THREAD_NUM = 1;              // 协程库中线程池大小
const bool FIBER_USE_CALLER_THREAD = false;  // 是否使用caller_thread执行调度任务

#endif  // CONFIG_H
