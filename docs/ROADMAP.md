# ROADMAP — 后续优化方向

> 每一节里标 **【未做】** 的是还没有动的方向；标 **【已完成】** 的保留了完成情况，方便对照。
>
> 已完成的轮次（提交都在分支 `workflow/backlog-20261130`，**未合并到 `main`、未推送**）：
> - 第一轮（2026-11-20）：12 项正确性修复 + PreVote + ReadIndex
> - 第二轮（2026-11-20）：RPC 收发超时 + 写路径 pipeline + no-op leader entry + applier 条件变量 + 快照阈值修正
> - 第三轮（2026-11-27）：快照同步与 PreVote 故障转移的回归修复、**RPC 协议分帧**（两个方向）、每请求内存泄漏修复、`scripts/regress.sh` 集群回归 + `scripts/bench.sh` 性能测试
> - 第四轮（2026-11-30，工作流 backlog-improver 第一轮）：验收脚本 3 项修复（`5570145`、`8e27f64`、`8dc0c71`）
> - 第五轮（2026-11-30，工作流 backlog-improver 第二轮）：6 项改造（`80649d8`、`ec14c3f`、`702728c`、`b3a5c09`、`4abbf61`、`5bd883b`）
> - 第六轮（2026-12-04 ~ 12-07，直接逐项完成）：9 个提交，每项构建 + 全量回归通过后各自成一个提交，详见各节的【已完成】

## 一、Raft 协议继续深化

### 1. 成员变更（单节点增删 / joint consensus）【未做】
- 现状：`m_peers` 在 `init` 后固定（raft.cpp init），多数派按初始集群规模硬算
- 方案：单服务器成员变更（单步）实现简单、面试讲得清；proto 增加 AddServer/RemoveServer RPC
- 价值：简历加分项，体现对配置变更安全性的理解

### 2. Leader Lease / CheckQuorum【已完成 2026-12-04，提交 `59431c1`】
- leader 在 `LeaderLeaseTimeoutMs`（150ms）内得到过多数派 follower 对本任期心跳的确认（按 AE 的**发送时刻**计），`LeaseReadIndex` 直接返回本地 commitIndex；租约失效时才退回 `GetReadIndex` 的心跳确认轮
- 安全前提同步落实：follower 收到 leader 的 AE / 快照之后 `minRandomizedElectionTime`（300ms）内拒绝一切投票请求（预投票和正式投票都拒）；刚启动的节点从启动时刻起同样遵守
- CheckQuorum：leader 当选满 1000ms 之后，连续 1000ms 没有得到多数派确认就退位
- 实测：纯读 12,891.8 → 93,299.6 QPS，P50 0.288 → 0.041ms；t9 的 leader RSS 增量从 +7~12MB 降到 +536KB（读不再为每次请求起线程）
- 遗留：投票拒绝窗口（300ms）和最小选举超时相同，follower 比候选人晚收到一次心跳时，候选人的第一轮预投票可能被拒、要多等一个选举超时。t6 两次实测故障转移的最长请求耗时 335ms 和 665ms

### 3. 日志冲突截断与提交点上界【已完成 2026-12-04，提交 `52d92da`、`8a9a52d`】
- AppendEntries 遇到冲突条目（同下标不同任期）时删掉它和它之后的全部日志（原来只原地覆盖，残留的旧任期条目留在末尾）；提交点改为 `max(原值, min(leaderCommit, prevLogIndex + 本次条数))`
- t10 在不含该修复的构建上实测到：愈合后 `SAME(lastIdx)=False`，旧 leader 因为日志任期更旧而拿不到选票

## 二、RPC 框架

### 1. handler 分发到业务线程池【已完成 2026-12-04，提交 `aa9fb99`】
- handler 默认仍在网络线程里直接执行；在即将长时间阻塞的位置调用 `RpcProvider::DeferToWorkerPool()`，整个 handler 转到业务线程池（默认 16 线程，`KVRAFT_RPC_WORKERS`）从头重新执行
- 没有「全部丢进线程池」：同一次会话的交替 A/B 里那样做纯读 QPS 掉一半、出现 1~2.5 秒长尾
- 使用它的位置：leader 上等共识的 PutAppend、租约失效时的读确认、状态机没追平时的读、follower 上需要等落盘的追加日志和投票（`405d5af`）
- 遗留：等共识的写请求在池里同步等待，同时等待的写请求数不超过线程池大小

### 2. 协程化 RPC（让自带 fiber 库真正落地）【未做】
- 现状：选举、日志复制、快照、读确认的外发 RPC 是 `std::thread + detach`（每 peer 每轮一个线程，有在途上限但线程不复用）；自研协程库只用于 ticker 定时
- 方案：RPC 收发跑进 IOManager 协程（hook connect/read），fan-out 从线程改为协程并发
- 动手前要先解决的三个问题（读代码确认）：
  - `MprpcChannel` 用 `std::mutex` 串行化同一连接上的调用，不是协程感知的：两个协程争同一连接时，后一个会把整个调度线程阻塞在 `pthread_mutex_lock` 上，而持锁的协程正挂在 I/O 上等这个线程调度——死锁
  - 建连用的是「非阻塞 connect + `poll`」，`poll` 不在 hook 列表里，在协程里会阻塞调度线程（对端宕机时最长 1 秒），要用库里的 `connect_with_timeout`
  - 协程栈默认 128KB；fiber 库在 `addEvent`、`tickle` 等热路径上有 `std::cout` 调试输出，跑 RPC 前要去掉

### 3. RPC 故障注入【已完成 2026-12-04，提交 `f50b46b`】
- `KVRAFT_FAULT_FILE` 指向规则文件时启用，按「本机端口 / in|out / drop|delay / 对端端口 / 比例或延迟范围」丢弃或延迟请求，文件改动 100ms 内生效；请求头里带 `caller_port` 供 in 规则识别请求来自哪个节点
- 用它写了 t10（分区安全）和 t11（快照安装）

## 三、存储引擎

### 1. 跳表
- 层数概率参数化（p=0.25）、KV 层层数上限提到 16、析构改迭代【已完成 2026-12-04，提交 `086c907`】
- 整表锁改 `std::shared_mutex`（读共享、写独占）【已完成 2026-11-30，提交 `4abbf61`】
- per-node mark-delete + epoch 回收（对标 Redis/LevelDB memtable）【未做】

### 2. 序列化【已完成 2026-12-07，提交 `405d5af`】
- raft 日志里的命令（Op）、raftstate、状态机快照全部换成 protobuf（`src/raftRpcPro/persist.proto`），不再用 boost text archive
- 状态机快照的装回改为整体替换（`SkipList::reload_sorted`）。原来是往现有跳表里补插、已存在的 key 不覆盖，靠 InstallSnapshot 追上的节点会留着旧值（t11 验证）

### 3. 落盘移出 raft 锁 + group commit / WAL【已完成 2026-12-07，提交 `405d5af`】
- 持久化层重写为 checkpoint + WAL：状态改动只往 WAL 追加一条记录，持 raft 锁时只入队；单独的写线程成批写入、组提交 fsync；checkpoint（raftstate + 快照）原子替换并换段
- 需要落盘之后才能应答的路径（投票、追加日志）在 raft 锁外面等；leader 统计提交点时自己的一票要等本地日志落盘才算数
- 落盘策略 `KVRAFT_FSYNC=always / interval[=N] / never`；WAL 尾部写坏自动截掉；checkpoint 读不懂时拒绝启动
- 实测（fsync 中位 0.85 → 0.81ms）：纯写 367.1 → 1,324.5 QPS，P50 10.666 → 2.964ms；混合 1,595.2 → 6,549.6 QPS，P99 12.584 → 3.443ms

## 四、测试与可观测性

### 1. RPC 故障注入 + 混沌测试
- 故障注入框架与 t10 / t11【已完成 2026-12-04 ~ 12-07，提交 `f50b46b`、`405d5af`】
- 更系统的混沌测试（one-third 分区、乱序 RPC、随机 kill 重启的长时间循环）【未做】

### 2. 单元测试与 CI【未做】
- 现状：集群级回归已有 `scripts/regress.sh`（12 个场景），但没有接进 CTest，也没有 CI；`test/` 目录仍是零散的手动试验代码
- 方案：gtest 接入构建（跳表、Persister、Raft 状态机单测），regress.sh 接成 CTest；GitHub Actions 里构建 muduo 后跑单测 + 回归；TSAN/ASAN 全面过一遍
- 需要一个确定性的用例：空心跳不能把提交点推过未确认的日志（`52d92da` 修的那条竞态路径，靠集群回归没有稳定复现）

### 3. 可观测性【未做】
- 现状：DPrintf 是同步 printf，无 metrics
- 方案：异步分级日志（spdlog 或自研队列——common/util.h 的 LockQueue 本来就是为日志队列设计的，注释还写着 like go chan）；选举次数/commit 速率/RPC RTT 直方图暴露

## 五、工程化小项

- CMake 重写 **【已完成 2026-11-30，提交 `5bd883b`】**
- 清理死代码 **【已完成 2026-11-30，提交 `b3a5c09`】**
- 启动去 sleep：改用配置文件就绪协议，集群 0.4 秒可用，回归从 6 分 20 秒缩到 3 分 19 秒 **【已完成 2026-12-04，提交 `1af5022`】**
- ticker 协程无锁读 `m_status` → 改 `std::atomic` **【已完成 2026-11-30，提交 `80649d8`】**
- 回归脚本的判读缺口（拼错的用例名被静默跳过、callerMain 不校验、t7/t8 不判退出码、缺 `alive` 检查）**【已完成 2026-12-04，提交 `15546bc`】**；存活进程统计排除僵尸进程、`WAIT_READY` 不再把已死 leader 的旧文件认成在任 **【已完成 2026-12-07，提交 `405d5af`】**
- fiber 库 `CondPanic` 在 Release 下被 `assert` 编译掉 → 改为打印后 abort **【已完成 2026-12-04，提交 `15546bc`】**
- `Raft::Snapshot` 与 InstallSnapshot 接收端直接调 `Persister::Save`，绕过去重 **【已被 `405d5af` 的 WAL 持久化取代】**
- InstallSnapshot 接收端只和快照边界比较，没有和 lastApplied 比较 **【已完成 2026-11-30，提交 `702728c`】**
- 每次 RPC 一个 detached 线程：选举、心跳、快照、读确认都是现起线程，改成固定线程池或协程【未做，见二.2】
