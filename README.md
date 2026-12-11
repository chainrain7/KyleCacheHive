# KyleCacheHive

基于 Raft 共识算法的分布式键值存储系统（C++20）。多节点组成集群对外表现为一个强一致的 KV 数据库，少数节点故障不影响整体可用性；读请求走 Leader Lease 线性一致读，写请求经 pipelined 日志复制达成多数派提交，日志以 WAL 方式异步落盘。

> 本项目基于开源项目 KVstorageBaseRaft-cpp 深度改造，改造范围与来源见文末「项目来源」。

```
client(clerk) ──Get/Put/Append──▶ KvServer(RPC) ──状态机──▶ SkipList
                                     │ applyCh
                                   Raft ◀──AppendEntries/RequestVote/InstallSnapshot──▶ Raft
                                     │                                          (peer 间 RPC, protobuf)
                                  Persister（checkpoint + WAL，写线程异步落盘）
```

## 核心特性

**共识层（Raft）**
- Leader 选举 + 日志复制 + 心跳，选举超时 300~500ms 随机化
- **PreVote 预投票**：两阶段选举。候选人先用「下一个任期」试探多数派，拿到多数派预投票才真正增加任期、落盘并发起选举，被分区或反复重启的节点不会用膨胀的 term 干扰健康集群。预投票记录与正式投票记录（votedFor）相互独立，所以 leader 宕机后其余节点仍然选得出新 leader
- **Leader Lease 线性一致读**（raft thesis §6.4 / etcd）：leader 在 150ms 内得到过多数派 follower 对本任期心跳的确认，就直接按本地 commitIndex 读状态机，读请求不写日志、不发 RPC。安全前提：follower 收到 leader 的 AE / 快照之后 300ms 之内拒绝一切投票请求，旧 leader 的租约有效期内不可能选出新 leader。租约失效时（刚当选、失联、被分区）退回 ReadIndex 的心跳确认轮
- **CheckQuorum**：leader 连续 1000ms 没有得到多数派确认就退位，被分区的 leader 不用等到写请求超时才发现自己已经不是 leader
- **Pipelined 日志复制**：新日志提交后立即复制（不等心跳 tick）+ ack 链式续发 + per-peer 在途管理（epoch 失效旧任期返回）；提交判定为 matchIndex 多数派扫描，且 leader 自己的一票要等本地日志落盘才计入
- 冲突截断：follower 遇到同下标不同任期的条目时，删掉它和它之后的全部日志；提交点不越过本次消息确认过的位置
- **Leader no-op 条目**（etcd/TiKV 实践）：当选即追加空操作，保证新 term 能间接提交历史日志
- 日志压缩与 InstallSnapshot 快照同步：单次 AE 最多携带 256 条；落后的节点自动改走快照，同一节点同时至多一个快照在途，快照装完立即接着复制后续日志；**安装快照是整体替换状态机**，不会残留安装前的旧值
- **成员变更（单节点增删，raft 论文 §9.3 的单步变更）**：变更是一条普通的日志条目，提交并应用之后才生效，同一时间只允许一个在途。多数派、提交点、租约和 CheckQuorum 的确认、读确认都只按成员表算。被摘掉的节点不参选、拉不到票，但照样投票（别的节点可能还没应用这条变更，还按旧成员表来拉票）；leader 也给非成员复制日志，所以要加进来的节点先以非成员身份把日志追平，摘掉的节点随时可以再加回来。leader 把自己摘掉时，退位前先把最新的提交点发出去；成员表里只剩一个节点时它自己就是多数派

**RPC 层**
- protobuf + muduo 网络库多线程服务端
- **协议分帧**：请求、响应都带 4 字节长度前缀，按长度收满再解析，支持超过单个 TCP 段的大消息（已验证 300KB 的值、260KB 的快照）
- 长连接复用、per-channel 互斥、收发超时（SO_RCVTIMEO/SNDTIMEO）与部分写处理
- **handler 线程池**：会阻塞的 handler（等共识的写、等落盘的追加日志、租约失效时的读确认）按需转交业务线程池执行，不阻塞、不改状态的请求（租约读、心跳）仍留在网络线程上
- RPC 故障注入（测试用）：按规则文件丢弃 / 延迟指定节点之间的请求，用来模拟分区、丢包、延迟

**可观测性**
- **异步分级日志**（`src/common/logger.*`）：DEBUG / INFO / WARN / ERROR 四级。调用线程只做格式化并入队，写文件在后台线程里做，持 raft 锁的路径上打日志不会卡住节点；写盘跟不上时丢弃低级别日志并补一条警告，WARN / ERROR 不丢。Release 构建不编 DEBUG 日志，最低输出级别由 `KVRAFT_LOG_LEVEL` 控制
- **Raft 事件日志**（INFO 级）：节点启动、预投票 / 选举开始、当选、退位（带原因：看到更高的任期 / 丢掉多数派 / 被摘出成员表）、冲突截断、成员变更生效、快照的制作 / 发送 / 安装。一行一条，`key=value` 形式，便于 grep，例如 `raft step down: me=0 was=leader reason=lost_quorum term=3 new_term=3`
- **进程内指标**（`src/common/metrics.*`）：计数器、量表、耗时直方图，更新是无锁的原子操作。覆盖选举与退位、任期 / 提交点 / 应用水位、成员变更次数与成员数、读写走的是租约还是 ReadIndex、各类外发 RPC 的次数 / 失败数 / 耗时分布、WAL 记录数 / fsync 次数与耗时 / 每批条数 / 等待落盘的耗时、客户端请求按操作和结果的分布
- **指标快照**：给节点进程发 `SIGUSR1`，或者设置 `KVRAFT_METRICS_INTERVAL` 定时，节点就把一份 Prometheus 文本格式的快照写进自己的日志；`scripts/obscheck.py` 负责解析和核对

**存储层**
- 跳表状态机（std::shared_mutex 读共享 / 写独占 + thread_local 随机层数引擎）
- **checkpoint + WAL 持久化**：状态改动只往 WAL 追加一条记录，单独的写线程成批写入、组提交 fsync；持 raft 锁时只入队、不做 IO。checkpoint（raftstate + 状态机快照，同一个文件原子替换）在后台生成。落盘策略可配（`KVRAFT_FSYNC=always / interval[=N] / never`），写失败时进程终止、不带着坏状态继续服务
- 恢复：读 checkpoint，回放 WAL（crc32 校验、序号连续性校验），写到一半的尾部记录自动截掉；checkpoint 读不懂时拒绝启动
- clientId + requestId 幂等去重，保证客户端重试不重复执行
- 序列化全部用 protobuf（raft 日志命令、raftstate、状态机快照）

## 性能

3 节点集群（WSL2 Ubuntu 22.04，回环网络），4 并发客户端线程，key 空间 100（已预先写满），日志关闭，每种负载 3 轮 × 10 秒取中位。`bash scripts/bench.sh` 可复现。下表为 2026-12-07 实测，测试时磁盘 fsync 中位 0.81ms。

| 负载 | QPS | P50 | P99 |
|---|---|---|---|
| 混合 80% 读 / 20% 写 | **6,549.6** | 0.049 ms | 3.44 ms |
| 纯读（Leader Lease） | **91,543.8** | 0.040 ms | 0.121 ms |
| 纯写（共识提交） | **1,324.5** | 2.96 ms | 4.13 ms |

改造过程中实测的三组数字（数字随机器负载和 fsync 延迟波动，不要跨行直接比；每一行的 bench 都连同当时的 fsync 中位一起记在这里）：

| 版本 | 测试日期 | fsync 中位 | 纯读 QPS | 纯写 QPS | 混合 QPS |
|---|---|---|---|---|---|
| `43608ed`（ReadIndex 读、全量重写持久化文件） | 2026-12-04 | 1.02 ms | 14,218 | 345 | 1,294 |
| Leader Lease + CheckQuorum 之后（`59431c1`） | 2026-12-04 | 0.85 ms | 93,300 | 367 | 1,595 |
| 再加 WAL 持久化之后（`405d5af`，当前） | 2026-12-07 | 0.81 ms | 91,544 | 1,324 | 6,550 |

第 2、3 两行是「改动前 / 改动后」的对比：读和写的 QPS 都只和相邻那行比才有意义。

作为对照，原项目实现的读写都走 raft 日志共识，在同一台机器上混合负载吞吐约 169 QPS（2026-11-20 测得），当前约为它的 39 倍。

2026-12-09 加了日志与指标之后，和加之前的构建（`616e8ef`）做过一次交替 A/B（两个构建轮流跑，各 3 轮 × 2 次，纯读）：6 轮中位 87,346 → 86,538 QPS，P50 都是 0.041ms、P99 都在 0.14ms 上下，埋点没有带来可测出的开销。这两组数字比上表的 91,544 低，是两次测试之间机器状态不同，所以只在 A/B 内部互相比较。

2026-12-10 加了成员变更之后又测了一次（fsync 中位 0.84ms）：纯读 95,159 QPS / P50 0.039ms，纯写 1,314 QPS，混合 6,603 QPS，和同一天早些时候的数字在同一水平。读路径上这一步没有新增工作（算多数派的循环从「全部节点」换成「成员表」，次数一样），所以没有再做交替 A/B。

纯读的 QPS 来自租约读：正常情况下读请求不写日志、不发 RPC，也不离开网络线程。纯写的延迟主要是等落盘和两轮 RPC：一次写要等 leader 本地和多数派 follower 的 WAL 记录 fsync（两边并行），所以写性能取决于磁盘 fsync 延迟，看数字时要连同 `bench.sh` 打印的 fsync 延迟一起看。

## 可靠性验证

以下各项都由 `scripts/regress.sh` 覆盖（14 个用例，一条命令 3 分 56 秒，判读标准见 [scripts/README.md](scripts/README.md)）：

- **leader 故障转移**：压测进行中 `kill -9` leader，其余节点选出新 leader，客户端单次请求最长耗时 0.33~0.66 秒（几次全量回归 t6 的 `max_ms`，含选举超时和客户端换节点重试；多数在 0.33 秒左右，出现过一次 0.66 秒），零失败
- **掉队节点通过快照追上**：`kill -9` leader → 故障转移后继续写入并触发快照 → 重启全集群，旧 leader 通过快照加后续日志追平。快照 1.7KB / 95KB / 240KB 三档均验证，一致性按三个节点的最后日志下标（snapIdx+nlogs）判定（`SAME(lastIdx)=True`），快照点允许各节点差几条
- **快照安装整体替换状态机**（t11）：隔离一个 follower → 改写 5 个 key 并写到触发快照 → 愈合让它靠安装快照追上 → 让它当 leader，读到的必须是新值。把实现改回「往现有跳表里补插」的旧语义，这个用例会报 0/5
- **分区愈合**：`kill -STOP` 冻结 leader 期间触发快照，解冻后旧 leader 退位并在 1 秒内追平
- **分区安全**（t10）：RPC 故障注入隔离旧 leader，新 leader 提交新值之后，旧 leader 上的读必须失败、写必须不返回 OK；愈合后日志一致；杀掉新 leader，旧 leader 重新当选后读到的是新值
- **崩溃恢复**：`kill -9` 全集群 → 重启，已确认写入 10/10 完整恢复（t5）；`KVRAFT_FSYNC=interval` / `never` 下运行、kill -9 后重启同样 10/10（t12）
- **持久化文件损坏**（t12）：WAL 尾部分别是「半条记录」「crc 不对的记录 + 多余字节」「最后一条记录被截掉 5 字节」，三种情况节点都截掉尾部正常启动，靠 leader 补回缺的日志，数据完整；删掉 checkpoint 之后节点拒绝启动（退出码 70），其余两个节点照常服务
- **大值**：1KB / 64KB / 300KB 的值 put 后 get 一致
- **内存**：15 秒约 138 万次纯读（9.2 万 QPS），结束后等 10 秒采样三个节点的常驻内存，增量 +524 / +164 / +164 KB（2026-12-10 全量回归实测；读不为每次请求起线程）
- **可观测性**（t13）：三个节点用 `KVRAFT_LOG_FILE` 各写自己的日志文件，事件日志记下启动和当选；发 `SIGUSR1` 之后每个节点出一份指标快照，写入 10 个 key 前后各一份，快照里的 leader 身份、任期、提交点（1 → 11）、应用数（10 个 put）和实际数据对得上；协程库原来的调试打印（每秒一两百行）不再输出
- **成员变更**（t14，四节点）：node3 以非成员身份启动，日志照样复制给它；加进成员表、摘掉一个已宕机的节点之后，4 个节点里 2 个宕机仍能写入（成员表没变的话多数派要 3 个，这一步会超时）；全集群重启后成员表从持久化状态恢复，宕机期间被摘掉的节点追平之后任期和 leader 一致、集群没有重新选举；再把它加回来，6 个 key 全部读回
- 500 轮顺序写读回归全过；压测零失败

## 快速开始

依赖：Linux（muduo/boost/protobuf，仅 Linux 编译）、CMake ≥ 3.22、C++20。

```bash
mkdir -p build && cd build && cmake .. && make -j$(nproc)   # 构建类型默认 Release（-DCMAKE_BUILD_TYPE=Debug 可覆盖），全局 -Wall -Wextra；调试日志: cmake -DKVRAFT_DEBUG=ON ..
cd .. && bash scripts/regress.sh                            # 集群回归测试（t1~t14，3 分 56 秒）；不带参数 = 默认跑全部，出现失败标记时以非零退出码结束
bash scripts/bench.sh                                       # 性能测试

# 单元测试（需要 GTest，见 tests/README.md）：cmake 时加 -DKVRAFT_BUILD_TESTS=ON
ctest --test-dir build -L unit --output-on-failure          # 7 个程序 131 个用例，约 23 秒

# 手动跑一遍：把 bin 拷到原生 Linux 文件系统下的目录再执行
cp -r bin ~/run && cd ~/run && rm -f persist*.txt persist*.wal.*
./raftCoreRun -n 3 -f test.conf                    # 终端1：启动 3 节点集群（fork 子进程）
./benchMain -t 4 -d 15 -g 80 -k 100 -f test.conf   # 终端2：混合负载压测（QPS/P50/P99）
./kvCli -f test.conf put key1 value1               # 读写单个 key（get key1 / append key1 value2）

# 成员变更：4 个节点，node3 先以非成员身份启动，再把 node3 加进成员表 / 摘掉
KVRAFT_LEARNERS=3 ./raftCoreRun -n 4 -f test.conf
./kvCli -f test.conf addserver 3                   # 输出 OK voters=0,1,2,3；removeserver 3 把它摘掉

# 日志与指标：每个节点写自己的日志文件；给节点进程发 SIGUSR1，它就往日志里写一份指标快照
KVRAFT_LOG_FILE=node%d.log ./raftCoreRun -n 3 -f test.conf
kill -USR1 <某个 raftCoreRun 节点进程的 pid> && grep '\[metrics\]' node0.log

# 崩溃恢复演示
./kvRecoverTest put
pkill -9 raftCoreRun && ./raftCoreRun -n 3 -f test.conf
./kvRecoverTest get   # expect: PASS (10/10)
```

## 目录结构

```
├── src/
│   ├── raftCore/      # Raft 共识 + KvServer 状态机层 + 持久化（Persister：checkpoint + WAL）
│   ├── raftRpcPro/    # protobuf 定义：节点间 RPC（raftRPC.proto）、持久化格式与日志命令（persist.proto）、KV 接口（kvServerRPC.proto）
│   ├── raftClerk/     # 客户端（自动寻主 + 重试 + 幂等）
│   ├── rpc/           # RPC 框架（protobuf + muduo，分帧 + 超时 + 长连接 + handler 线程池 + 故障注入）
│   ├── skipList/      # 跳表 KV 引擎（状态机存储）
│   ├── fiber/         # ucontext 协程库（ticker 定时任务）
│   └── common/        # 配置、工具、阻塞队列、异步日志（logger）、指标（metrics）
├── example/
│   ├── raftCoreExample/   # 集群启动器 / 压测 / 崩溃恢复、大值、分区、快照安装验证客户端 / kvCli
│   └── rpcExample/        # RPC 框架独立示例
├── tests/             # 单元测试（GoogleTest，7 个程序 131 个用例）
├── scripts/           # 集群回归测试、性能测试、持久化文件解析、指标快照核对、fsync 探针
├── docs/ROADMAP.md    # 后续优化方向
└── bin/               # 编译产物
```

## 设计取舍与已知限制

- RPC 为同步调用（无异步/流式）；raft 节点每次外发 RPC（选举、日志复制、快照、读确认）起一个 detached 线程，有在途上限但不复用。评估过改成协程：起一个线程并 detach 实测 26µs，纯写 1,316 QPS 时 leader 每秒约 1,100 个这样的线程，约占一个核的 3%，读路径上是 0，为它改造 RPC 框架不划算（见 [ROADMAP 二.2](docs/ROADMAP.md)）
- 等共识的写请求在业务线程池里等待，同时等待的写请求数不超过线程池大小（默认 16，`KVRAFT_RPC_WORKERS` 可调）
- 跳表为整表一把锁（`std::shared_mutex`，读共享、写独占；per-node 锁与 epoch 回收未做）
- 成员变更只做了单节点增删，没有 joint consensus 和 leader 转移：摘掉 leader 之后要等一轮选举（约 0.3~0.5 秒）才有新 leader。节点列表在启动时由节点信息文件确定，往集群里加节点要让全部节点带着包含新节点的节点信息文件重启，不能在线扩容。重启后成员变更日志会被重新应用一次（结果是幂等的），日志里会多出几条 `raft config changed`
- CI 的三个 job（构建 + 单测、ASAN 单测、集群回归）已经在 GitHub 上跑通（2026-12-11 run 48700604084 全绿）；指标只能通过日志里的快照看，没有 HTTP 暴露端点
- 持久化文件格式在 2026-12 换成了 checkpoint + WAL，旧格式的 `persist*.txt` 不能沿用（节点会拒绝启动，清掉再启动）
- `KVRAFT_FSYNC=never` 只写页缓存不 fsync：进程崩溃不丢数据，机器掉电可能丢最后一段

后续方向见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 项目来源

本项目基于开源项目 [KVstorageBaseRaft-cpp](https://github.com/youngyangyang04/KVstorageBaseRaft-cpp)（作者 youngyangyang04）深度改造而来。原项目提供了 Raft 共识、RPC 框架、跳表与协程库的基础实现；本项目在其之上完成的工作包括：

**正确性修复**
- 持久化读回失败与非原子落盘导致的丢数据、快照边界崩溃分支、RPC 并发帧交错、use-after-free、clientId 重复导致的丢写等 12 处缺陷
- RPC 协议分帧：原协议没有长度前缀，超过约 64KB 的快照传不过去，字段全为默认值的空响应客户端收不到，单个值最大只能约 4KB
- 服务端每个 RPC 泄漏请求、响应两个消息对象（15 秒纯读 leader 内存增长约 61MB）
- AppendEntries 遇到冲突条目时只原地覆盖，残留的旧任期条目留在日志末尾（违反 Raft 的日志匹配性质）；提交点可能越过本次消息确认过的位置
- 安装快照时往现有跳表里补插、已存在的 key 不覆盖，靠快照追上的节点会留着旧值

**功能与性能**
- PreVote 预投票、ReadIndex / Leader Lease 线性一致读、CheckQuorum、写路径 pipeline 复制、leader no-op 条目
- 成员变更（单节点增删）：多数派只按成员表算，非成员不参选；成员表随 checkpoint / WAL 持久化，随快照传给落后节点
- RPC 收发超时与部分写处理；applier 由固定轮询改为条件变量通知；快照同步的在途保护与「快照装完立即续发日志」
- RPC handler 线程池（会阻塞的 handler 按需转交）；节点启动改用「配置文件里登记全部地址」的就绪协议，集群约 0.4 秒可用
- 持久化由「全量重写文件 + 两次 fsync、持 raft 锁」改为 checkpoint + WAL、写线程组提交，纯写吞吐约为原来的 3.6 倍
- 跳表层数概率 p=0.25、层数上限 16、析构改迭代；序列化由 boost text archive 换成 protobuf

**工程质量**
- ticker 协程对 `m_status` 的无锁读改 `std::atomic<int>`；跳表整表锁改 `std::shared_mutex`；清理死代码；CMake 重写（显式源文件列表、构建类型可配、全局 -Wall -Wextra）
- 单元测试：`tests/` 下 GoogleTest，7 个程序 131 个用例；Raft 的测试用进程内的假网络直接调各节点的 handler，不需要起进程。对之前修过的 9 个缺陷和成员变更的投票规则做过变异测试（逐个改回去，全部被对应用例抓住）；AddressSanitizer 下全过
- 异步分级日志、进程内指标和 Raft 事件日志（见上文「可观测性」）；修掉两个定时器协程里不持锁读时间戳的数据竞争

**测试工具**
- `benchMain` 压测，`kvRecoverTest` 崩溃恢复验证，`kvBigValueTest` 大值验证，`kvPartitionTest` 分区安全验证，`kvCli` 读写单个 key、增删成员
- `scripts/regress.sh` 集群回归 14 个用例（故障转移、快照追赶、分区愈合、大值、内存、分区安全、快照安装、持久化恢复、可观测性、成员变更）与 `scripts/bench.sh` 性能测试；RPC 故障注入（`KVRAFT_FAULT_FILE`）；`scripts/obscheck.py` 核对日志里的指标快照

上文性能与可靠性数据均为本项目改造后的实测结果。原项目未附带开源许可证，本项目仅用于个人学习与作品展示。
