# ROADMAP — 后续优化方向

> 每一节里标 **【未做】** 的是还没有动的方向；标 **【已完成】** 的保留了完成情况，方便对照。
>
> 已完成的轮次（各轮的提交先落在分支 `workflow/backlog-20261130` 上，2026-12-10 快进合并进 `main`）：
> - 第一轮（2026-11-20）：12 项正确性修复 + PreVote + ReadIndex
> - 第二轮（2026-11-20）：RPC 收发超时 + 写路径 pipeline + no-op leader entry + applier 条件变量 + 快照阈值修正
> - 第三轮（2026-11-27）：快照同步与 PreVote 故障转移的回归修复、**RPC 协议分帧**（两个方向）、每请求内存泄漏修复、`scripts/regress.sh` 集群回归 + `scripts/bench.sh` 性能测试
> - 第四轮（2026-11-30，工作流 backlog-improver 第一轮）：验收脚本 3 项修复（`5570145`、`8e27f64`、`8dc0c71`）
> - 第五轮（2026-11-30，工作流 backlog-improver 第二轮）：6 项改造（`80649d8`、`ec14c3f`、`702728c`、`b3a5c09`、`4abbf61`、`5bd883b`）
> - 第六轮（2026-12-04 ~ 12-07，直接逐项完成）：9 个提交，每项构建 + 全量回归通过后各自成一个提交，详见各节的【已完成】
> - 第七轮（2026-12-07 ~ 12-10，直接逐项完成）：单元测试与 CI（`616e8ef`）、可观测性（`88ba470`，见四.3）、投票拒绝窗口评估后决定不改（见一.2 的遗留）、协程化 RPC 评估后决定不做（见二.2）、成员变更（`2d3494d`，见一.1）

## 一、Raft 协议继续深化

### 1. 成员变更（单节点增删）【已完成 2026-12-10，提交 `2d3494d`】
- 做法（raft 论文 9.3 的单步变更，同 etcd）：成员表 `m_voters` 是有投票权的节点号，提交点、选举过半线、租约和 CheckQuorum 的确认、读确认轮都只按它算；`m_peers` 仍是全部已知节点，leader 也给非成员复制日志
- 变更是一条普通的日志条目（`Op.Operation` 为 `AddServer` / `RemoveServer`，`Op.Key` 是节点号），**没有新增 RPC 方法**，走现成的 PutAppend；提交并应用时才生效（`Raft::applyConfigChangeLocked`）。同一时间只允许一个在途；要加的节点得先追平日志；去掉最后一个成员、节点号不存在，拒绝且重试也没用（`ErrConfig`）
- 谁能投票：非成员不参选，也拉不到票；但**照样投票**，因为别的节点可能还没应用那条变更、还按旧成员表来拉票。leader 把自己摘掉时，退位前先发一轮心跳把最新提交点带出去
- 持久化：checkpoint 的 `RaftState.voters`，每次生效再记一条 `VOTERS` 的 WAL 记录；`InstallSnapshotRequest` 带上快照点的成员表。客户端：`kvCli addserver|removeserver <节点号>`；`KVRAFT_LEARNERS` 让节点以非成员身份启动
- 和原方案的差别：没有做 joint consensus（单步变更一次只改一个节点，够用也好讲）；没有做 leader 转移
- 写的过程中发现并修掉的：
  - 第一版规则是「非成员既不投票也不拉票」，leader 把自己摘掉之后**集群永久卡死**：另一个成员不知道那条日志已经提交，还按旧成员表（两个成员）拉票，又拉不到已经退位的那个节点的票。单测第一次跑就抓住了
  - 快照会跳过成员变更日志：装快照时快照点之前的条目不再逐条应用，其中的成员变更也就不会生效，成员表只能由 leader 随快照带过来
  - 单成员选不出 leader：当选的代码只写在收到投票应答的地方，成员表里只剩自己时没有应答可收。以前到不了这个状态，所以一直没暴露
  - `readstate.py` 按「每个元素一个整数」解 `repeated int32`，而 proto3 默认是打包编码
- 验证：新增单测 6 个（共 131 个全过）、回归新增 t14（四节点：非成员启动 → 加入 → 摘掉宕机节点 → 重启 → 加回来）；全量回归 t1~t14 PASS（3 分 56 秒）；变异测试 `voterpull`（谁都能拉票、非成员的票也算数）被抓住；AddressSanitizer 下 131 个用例全过、零报告；bench 纯读 95,159 / 纯写 1,314 / 混合 6,603 QPS（fsync 中位 0.84ms），没有回退
- 遗留：
  - 节点列表在启动时由节点信息文件确定，往集群里加节点要让全部节点带着新的节点信息文件重启，不能在线扩容
  - 没有 leader 转移：摘掉 leader 要等一轮选举（约 0.3~0.5 秒）才有新 leader
  - 重启后成员变更日志会被重新应用一次（结果是幂等的），日志里会多出几条 `raft config changed`
  - 回归脚本的就绪判定 `WAIT_READY` 有一个盲区：全集群刚重启、选举还没发生时会把上一任 leader 认成现任。t14 里踩到，t14 改看日志里的 `raft became leader`；t1~t13 只在全新启动之后靠它挑要杀的 leader，没有这个盲区，所以没改（见 `scripts/README.md`）

### 2. Leader Lease / CheckQuorum【已完成 2026-12-04，提交 `59431c1`】
- leader 在 `LeaderLeaseTimeoutMs`（150ms）内得到过多数派 follower 对本任期心跳的确认（按 AE 的**发送时刻**计），`LeaseReadIndex` 直接返回本地 commitIndex；租约失效时才退回 `GetReadIndex` 的心跳确认轮
- 安全前提同步落实：follower 收到 leader 的 AE / 快照之后 `minRandomizedElectionTime`（300ms）内拒绝一切投票请求（预投票和正式投票都拒）；刚启动的节点从启动时刻起同样遵守
- CheckQuorum：leader 当选满 1000ms 之后，连续 1000ms 没有得到多数派确认就退位
- 实测：纯读 12,891.8 → 93,299.6 QPS，P50 0.288 → 0.041ms；t9 的 leader RSS 增量从 +7~12MB 降到 +536KB（读不再为每次请求起线程）
- 遗留：投票拒绝窗口（300ms）和最小选举超时相同，follower 比候选人晚收到一次心跳时，候选人的第一轮预投票可能被拒、要多等一个选举超时。t6 两次实测故障转移的最长请求耗时 335ms 和 665ms。
  2026-12-09 评估过要不要把窗口缩短，**结论是不改**：t6 连跑 30 次，单次请求最长 324.5~501.4ms（中位约 416ms），没有复现 664.6ms 那一档；两个 follower 的"上次收到 leader 消息"是同一次心跳刷的，窗口等于最小选举超时并不会让第一轮预投票被拒，缩短只会压缩租约读的安全余量（150ms → 50ms）

### 3. 日志冲突截断与提交点上界【已完成 2026-12-04，提交 `52d92da`、`8a9a52d`】
- AppendEntries 遇到冲突条目（同下标不同任期）时删掉它和它之后的全部日志（原来只原地覆盖，残留的旧任期条目留在末尾）；提交点改为 `max(原值, min(leaderCommit, prevLogIndex + 本次条数))`
- t10 在不含该修复的构建上实测到：愈合后 `SAME(lastIdx)=False`，旧 leader 因为日志任期更旧而拿不到选票

## 二、RPC 框架

### 1. handler 分发到业务线程池【已完成 2026-12-04，提交 `aa9fb99`】
- handler 默认仍在网络线程里直接执行；在即将长时间阻塞的位置调用 `RpcProvider::DeferToWorkerPool()`，整个 handler 转到业务线程池（默认 16 线程，`KVRAFT_RPC_WORKERS`）从头重新执行
- 没有「全部丢进线程池」：同一次会话的交替 A/B 里那样做纯读 QPS 掉一半、出现 1~2.5 秒长尾
- 使用它的位置：leader 上等共识的 PutAppend、租约失效时的读确认、状态机没追平时的读、follower 上需要等落盘的追加日志和投票（`405d5af`）
- 遗留：等共识的写请求在池里同步等待，同时等待的写请求数不超过线程池大小

### 2. 协程化 RPC（让自带 fiber 库真正落地）【评估后不做，2026-12-09】
- 现状：选举、日志复制、快照、读确认的外发 RPC 是 `std::thread + detach`（每 peer 每轮一个线程，有在途上限但线程不复用）；自研协程库只用于 ticker 定时
- 原方案：RPC 收发跑进 IOManager 协程（hook connect/read），fan-out 从线程改为协程并发
- 动手前要先解决的问题（读代码确认）：
  - `MprpcChannel` 用 `std::mutex` 串行化同一连接上的调用，不是协程感知的：两个协程争同一连接时，后一个会把整个调度线程阻塞在 `pthread_mutex_lock` 上，而持锁的协程正挂在 I/O 上等这个线程调度——死锁
  - 建连用的是「非阻塞 connect + `poll`」，`poll` 不在 hook 列表里，在协程里会阻塞调度线程（对端宕机时最长 1 秒），要用库里的 `connect_with_timeout`
  - 协程栈默认 128KB；fiber 库在 `addEvent`、`tickle` 等热路径上有 `std::cout` 调试输出——这一条已经在可观测性那一轮解决（默认不编进去，见四.3）
- 评估（2026-12-09 实测），**结论是不做**：
  - 起线程的代价：`std::thread` 创建 + detach 26.02µs（创建 + join 是 45.05µs）
  - 线程的量：纯写 1,316 QPS 时 leader 每秒外发约 1,117 个 RPC（其中约 80 次是心跳），也就是每秒约 1,117 个线程；花在起线程上的时间约占一个核的 3%，摊到 3ms 的写 P50 上不到 1%。纯读走租约，不外发 RPC，这项开销是 0
  - 协程化要付出的：hook connect、把 channel 的互斥改成协程感知、协程栈按并发数分配；能换回来的上限就是上面那 3%
  - 什么时候值得重新考虑：fan-out 的规模大得多（几十上百个 follower），或者 RPC 变成长连接流式的时候
- 遗留：每次外发 RPC 仍是一个 detached 线程，有在途上限但不复用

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

### 2. 单元测试与 CI【已完成 2026-12-09，提交 `616e8ef`】
- `tests/`：GoogleTest 接入构建（CMake 选项 `KVRAFT_BUILD_TESTS`，默认关）。`616e8ef` 时是 5 个程序 94 个用例（跳表 12、持久化 24、序列化 14、故障注入 16、Raft 28），`ctest -L unit` 约 16 秒全过
- Raft 的测试不起网络：外发 RPC 抽成 `RaftRpcTransport` 接口，测试用进程内的实现直接调目标节点的 handler，可以摘掉节点模拟分区。21 个确定性用例覆盖冲突截断、空心跳不能越过未确认的日志推进提交点、投票拒绝窗口、预投票、快照边界；另有按论文 Fig2 写的参考模型做随机对比，和 6 个走真实定时器的三节点集群用例
- 方案里说的"需要一个确定性用例：空心跳不能把提交点推过未确认的日志"：`EmptyHeartbeatDoesNotCommitWhatItDidNotConfirm`
- 写测试的过程中发现并修掉：checkpoint 里的状态机快照没有校验和（文件被截短时节点带着残缺的状态机照常启动），现在末尾带整文件的 crc32
- 变异测试：把之前修过的 9 个缺陷逐个改回去，全部被对应用例抓住（2026-12-10 成员变更又加了一个 `voterpull`，10/10）
- 消毒器：AddressSanitizer 可用（94 个用例全过、零报告）；ThreadSanitizer 在这台机器的工具链上不可用，三个原因都做过对照实验（见 `tests/README.md`）。方案里说的"TSAN/ASAN 全面过一遍"只做到了 ASAN
- 之后的增长：可观测性新增 31 个（`88ba470`），成员变更新增 6 个（`2d3494d`）。2026-12-10 是 7 个程序 131 个用例，约 23 秒全过；同一天在 ASAN 下 131 个全过、零报告
- CTest：单元测试已登记；集群回归可以用 `KVRAFT_CTEST_REGRESS` 选配登记（默认关，它要独占机器）
- CI：`.github/workflows/ci.yml`（构建 + 单测、ASAN 单测、集群回归三个 job）已经在 GitHub 上跑通——2026-12-10 第一次跑只有 t8 失败（示例 consumer 把地址写死成 127.0.1.1），2026-12-11 `dddfb7d` 修完后 run 48700604084 三个 job 全绿，回归失败时现场归档成 `regress-logs` artifact

### 3. 可观测性【已完成 2026-12-09，提交 `88ba470`】
- **异步分级日志**（`src/common/logger.*`）：DEBUG / INFO / WARN / ERROR。调用线程只格式化入队，写盘在后台线程，持 raft 锁的路径上打日志不再卡住节点（原来是同步 printf）。最低级别由 `KVRAFT_LOG_LEVEL` 决定，Release 构建不编 DEBUG 日志；`KVRAFT_LOG_FILE` 指定文件（路径里的 `%d` 换成节点号）。队列上限 65536 行，写盘跟不上时丢弃 DEBUG / INFO 并补一条 WARN，WARN / ERROR 不丢
- **指标**（`src/common/metrics.*`）：自研的计数器 / 量表 / 耗时直方图，无锁原子更新，输出 Prometheus 文本格式。埋在 Raft（选举、当选、退位及原因、任期 / 提交点 / 应用水位、读走租约还是 ReadIndex、外发 RPC 的次数 / 失败 / 耗时、等落盘超时）、持久化（WAL 记录、批大小、fsync 与 checkpoint 耗时）、KvServer（请求按操作和结果的分布、共识耗时）和 RPC 框架（每个方法的请求数、handler 耗时、转交线程池的请求数、协议错误）。方案里举的"选举次数 / commit 速率 / RPC RTT 直方图"都在里面
- 快照：给节点发 `SIGUSR1` 或者设 `KVRAFT_METRICS_INTERVAL`，日志线程把一份快照写进日志；`scripts/obscheck.py` 解析和核对（t13 用）。没有做 HTTP 暴露端点
- **Raft 事件日志**：启动、预投票 / 选举开始、当选、退位（带原因）、冲突截断、快照的制作 / 发送 / 安装。7 处"回到 follower"的重复代码收拢成 `becomeFollowerLocked`
- 顺带修掉：两个 ticker 睡醒后不持锁读 `m_lastResetElectionTime` / `m_lastResetHearBeatTime` 的数据竞争；4 处调试日志的格式错误（给日志函数加 `format(printf)` 属性后编译器报出来的：3 处用 `%d` 打印 `size_t` / `long`，1 处格式串里有 `%d` 却没传参数）；日志器第一版持着日志锁生成指标快照，会和正持 raft 锁打日志的线程互相等死（写用例时发现）
- fiber 库的调试打印（`tickle`、`add event success`，热路径上每次定时器触发都打一行）默认不编进去（`KVRAFT_FIBER_DEBUG`），二.2 方案里列的第三个前置问题已解决
- 验证：新增单测 31 个（`logger_test` 17、`metrics_test` 14），回归新增 t13；全量回归 t1~t13 PASS（3 分 42 秒）。性能：和上一个提交做交替 A/B，纯读 6 轮中位 87,346 → 86,538 QPS、P50 都是 0.041ms、P99 都在 0.14ms 上下，持平。**这一项没有做变异测试，新增的两个单测程序也没有在消毒器下跑过**（2026-12-10 补跑了 ASAN：7 个程序 131 个用例全过、零报告）
- 遗留：指标只能通过日志里的快照看；日志器在进程被 `kill -9` 时队列里没写出的几行会丢（出错退出的路径会先 `Flush`）

## 五、工程化小项

- CMake 重写 **【已完成 2026-11-30，提交 `5bd883b`】**
- 清理死代码 **【已完成 2026-11-30，提交 `b3a5c09`】**
- 启动去 sleep：改用配置文件就绪协议，集群 0.4 秒可用，回归从 6 分 20 秒缩到 3 分 19 秒 **【已完成 2026-12-04，提交 `1af5022`】**
- ticker 协程无锁读 `m_status` → 改 `std::atomic` **【已完成 2026-11-30，提交 `80649d8`】**
- 回归脚本的判读缺口（拼错的用例名被静默跳过、callerMain 不校验、t7/t8 不判退出码、缺 `alive` 检查）**【已完成 2026-12-04，提交 `15546bc`】**；存活进程统计排除僵尸进程、`WAIT_READY` 不再把已死 leader 的旧文件认成在任 **【已完成 2026-12-07，提交 `405d5af`】**
- fiber 库 `CondPanic` 在 Release 下被 `assert` 编译掉 → 改为打印后 abort **【已完成 2026-12-04，提交 `15546bc`】**
- `Raft::Snapshot` 与 InstallSnapshot 接收端直接调 `Persister::Save`，绕过去重 **【已被 `405d5af` 的 WAL 持久化取代】**
- InstallSnapshot 接收端只和快照边界比较，没有和 lastApplied 比较 **【已完成 2026-11-30，提交 `702728c`】**
- 每次 RPC 一个 detached 线程：选举、心跳、快照、读确认都是现起线程，改成固定线程池或协程 **【评估后不做，2026-12-09，见二.2：纯写时每秒约 1,100 个线程，约占 leader 一个核的 3%】**
