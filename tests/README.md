# 单元测试

KyleCacheHive 的单元测试（GoogleTest）。和 `scripts/regress.sh` 的集群回归是两回事：回归是起真实的 3 节点进程看端到端行为（t14 是 4 节点），这里是不起网络、在进程里直接测各个模块，全部跑完约 23 秒。

## 怎么跑

```bash
# 依赖 GTest。系统里装了 libgtest-dev 的话直接配置；没装（或者没有 root）可以把 apt 的 deb 包解到任意目录，
# 再用 CMAKE_PREFIX_PATH 指过去（办法见下）
cmake -DKVRAFT_BUILD_TESTS=ON -DCMAKE_PREFIX_PATH=<解包目录>/usr -S . -B build
cmake --build build -j$(nproc)

ctest --test-dir build -L unit --output-on-failure        # 全部单元测试
build/tests/raft_test --gtest_filter='ClusterTest.*'      # 只跑一部分（gtest 的过滤语法）
```

测试程序在 `build/tests/`（不放进 `bin/`，回归脚本会把 `bin/` 整个拷到运行目录，那里只要集群用的程序）。CMake 选项 `KVRAFT_BUILD_TESTS` 默认关闭，普通构建不会去找 GTest。

没有 root 时拿 GTest 的办法（Ubuntu 22.04，实测）：头文件、静态库和 CMake 配置文件都在 `libgtest-dev` 这一个包里，下载后解到任意目录就能用，不需要安装：

```bash
mkdir -p gtest/debs && cd gtest/debs
apt-get download libgtest-dev          # 1.11.0-3：usr/include/gtest、usr/lib/x86_64-linux-gnu/libgtest.a、cmake/GTest/GTestConfig.cmake
dpkg -x libgtest-dev_*.deb ../root
# 然后 -DCMAKE_PREFIX_PATH=$PWD/../root/usr
```

## 测试程序

| 程序 | 用例数 | 测什么 |
|---|---|---|
| `skiplist_test` | 12 | 跳表（状态机存储）：增删查、`for_each` 升序、`reload_sorted` 整体替换（2 万个 key 逐个查）、和 `std::map` 对比的随机操作、多线程读写；乱序输入被断言拦下 |
| `persister_test` | 25 | checkpoint + WAL：落盘后才返回、重开恢复、截断回放、换段、快照随 checkpoint 保存、WAL 尾部在任意一个字节处断掉、中间一条记录损坏、残留的临时文件和旧段被清理、落盘回调、`KVRAFT_FSYNC` 的各种取值、随机操作对比参考模型；7 种必须拒绝启动的情况；成员表从 checkpoint 和它之后的 VOTERS 记录里恢复 |
| `serialization_test` | 14 | raft 日志命令（Op）、RPC 分帧（`rpcframe`）、KV 状态机快照的编解码 |
| `rprintfault_test` | 16 | RPC 故障注入：规则的合法/非法写法、规则表的匹配（方向、本机端口、对端端口、百分比、延迟区间、多条延迟规则取最长）、注释和坏行跳过、改了规则文件自动生效 |
| `logger_test` | 17 | 异步日志（`src/common/logger.cpp`）：级别过滤、级别没开时参数不执行、行格式、多线程下各自的先后顺序、按节点号分文件、打不开文件时继续写、`Flush` / `Shutdown`、写盘跟不上时丢日志并补一条警告（用命名管道造"没人读"的局面）、WARN / ERROR 不丢、SIGUSR1 和定时的指标快照、有线程卡在 `Flush` 里时快照推迟 |
| `metrics_test` | 14 | 指标（`src/common/metrics.cpp`）：计数器、量表、直方图的区间与累计计数、非法的区间边界、同名同标签是同一个对象、名字不能换类型、Prometheus 文本格式、标签转义、多线程更新不丢、并发更新时快照自洽 |
| `raft_test` | 33 | Raft：22 个确定性的 handler 用例、9 个真实定时器的 3 节点集群用例、2 个从持久化状态恢复。成员变更相关的 5 个见下文 |

共 131 个用例。

日志器的级别、输出文件和指标登记表都是进程级的，所以 `logger_test`、`metrics_test` 各自占一个程序，用例之间靠 fixture 保存和恢复进程级设置（不能 `--gtest_shuffle` 乱序跑）。

**死亡测试**（断言失败或拒绝启动时进程以指定的退出码终止）放在单独的 suite 里（名字带 `DeathTest`），用 gtest 的 threadsafe 风格：子进程重新执行测试程序、只跑到那条语句，父进程里有没有别的线程都不影响。

## `raft_test` 是怎么测 Raft 的

被测对象是真正的 `Raft` 对象：各自的 `Persister`、apply 队列、定时器、applier 线程都在跑，只是节点之间的 RPC 不走网络——`tests/raft_test_harness.h` 里的 `LocalTransport` 把请求直接交给目标节点的 handler，也就是 RPC 框架收到包之后调用的同一个函数（请求先序列化再解析出一份副本，和线上的路径一致）。Raft 通过 `RaftRpcTransport` 接口向外发 RPC，生产环境用的是 `RaftRpcUtil`，测试换成进程内的实现；摘掉一个节点就能模拟分区。

两类用例：

- **确定性的**（`IsolatedNodeTest`，22 个）：三个节点互相断开，谁也选不上 leader。测试直接调用其中一个节点的 AppendEntries / RequestVote / InstallSnapshot，一步一步地检查状态。覆盖的是回归脚本里要靠真实故障才碰得到的边界：冲突截断、空心跳不能越过未确认的日志推进提交点、投票拒绝窗口、预投票、快照边界前后的日志匹配……最后一个用例对每个种子做 400 步随机操作（AppendEntries 消息，偶尔做一次快照），和一份按论文 Fig2 写的参考模型逐步对比。
- **走真实定时器的**（`ClusterTest` 8 个、`LearnerClusterTest` 1 个）：三个节点互联，等选举发生。检查：恰好一个 leader 且健康集群不重新选举、命令在所有节点上应用、失去多数派的 leader 退位而其余节点选出新 leader、被分区的节点任期不膨胀、leader 能走租约读而 follower 不能、掉队的节点回来后补齐日志，以及下文的成员变更。
- **从持久化状态恢复**（`RaftInitTest`，2 个）：先往一个目录里写持久化状态，再从同一个目录启动 Raft，检查任期、投票、日志、成员表都恢复出来。

### 成员变更的用例（2026-12-10 新增 6 个）

| 用例 | 检查什么 |
|---|---|
| `IsolatedNodeTest.SnapshotBringsTheVoterListOfItsPoint` | 快照里带着快照点的成员表（快照之前的变更不再逐条应用）；只有成员拉得到票；自己不是成员时照样投给成员 |
| `ClusterTest.RemovedServerLeavesTheConfigAndTheLastVoterStillElectsItself` | leader 把自己摘掉之后退位、其余节点选出新 leader；被摘掉的节点还在收日志；摘到只剩一个成员时它自己当选并照常提交；最后一个成员不能再摘、不存在的节点号不能加（都是重试也没用的）；不是 leader 的节点提不出来（可以重试） |
| `ClusterTest.ASecondConfigChangeWaitsUntilTheFirstIsCommitted` | 上一个变更没提交时拒绝第二个；没提交就不生效；普通写请求不受影响 |
| `LearnerClusterTest.LearnerNeitherVotesNorRunsUntilItIsAdded` | 节点 2 以非成员身份启动：leader 照样给它复制日志；leader 被摘掉之后，剩下的那个成员拉不到它的票，选不上 leader、任期也不涨；加进成员表之后它的票就算数了 |
| `RaftInitTest.RestoresTheVoterListLeftByThePreviousInstance` | 重启时成员表从持久化状态恢复，优先于「全部节点都是成员」的默认值 |
| `persister_test.VoterListComesFromTheCheckpointAndFromTheRecordsAfterIt` | 成员表从 checkpoint 的 RaftState 和它之后的 VOTERS 记录里恢复；快照点的那一份跟着快照走 |

`RemovedServerLeavesTheConfig…` 第一次跑就抓到一个真问题：leader 把自己摘掉之后集群永久卡住。第一版的规则是「非成员既不投票也不拉票」，leader 一应用这条变更就退位，可是另一个成员只知道日志复制到了、不知道它提交了，还按旧成员表（两个成员）算多数派，又拉不到已经退位的那个节点的票。现在的规则和 etcd 一样：**非成员不参选、拉不到票，但照样投票**；leader 把自己摘掉时退位前先发一轮心跳，把最新的提交点带出去。

和线上不一样的地方（读结论时要知道）：

- 时间是真的：选举超时 300~500ms、心跳 25ms 都和线上一致，所以涉及选举的用例要等，机器很卡的时候会变慢
- handler 在调用方的线程里执行，没有传输延迟，也不丢包、不重复、不乱序
- 节点停不掉（Raft 的几个线程是无限循环），所以不模拟"杀掉节点再重启"；重启恢复只在 `Persister` 层测

## 这些用例确实抓得住问题：变异测试

"用例跑过了"不等于"用例能发现问题"。2026-12-09 做了一次变异测试：把之前修过的每个缺陷在一份单独的构建里逐个改回去，看对应用例会不会失败。**9 个变异全部被抓住**：

| 改回去的修复 | 抓住它的用例 |
|---|---|
| follower 的提交点上界改回"本地日志末尾" | `EmptyHeartbeatDoesNotCommitWhatItDidNotConfirm`（提交点从 3 变成 4，残留条目被应用进状态机） |
| 冲突截断改回"原地覆盖" | `ConflictingEntryTruncatesItAndEverythingAfterIt`（日志成 `{2, 1, 1}`，残留两条旧任期条目） |
| 去掉投票拒绝窗口 | `NoVoteRightAfterHearingFromALeader` |
| 选举不走预投票 | `PartitionedFollowerDoesNotInflateItsTerm` |
| 去掉 CheckQuorum | `LeaderThatLosesQuorumStepsDownAndTheRestElectANewLeader` |
| checkpoint 不带 crc32 | `TruncatedCheckpointRefusesToStart`、`CheckpointWithFlippedByteRefusesToStart`、`OldFormatCheckpointWithoutChecksumRefusesToStart` |
| 安装快照改回"往现有跳表里补插" | `ReloadSortedReplacesPreviousContent` |
| checkpoint 请求占一个记录序号 | `RecordsAfterCheckpointContinueInTheNewSegment`、`RandomOperationsSurviveReopen` |
| 故障规则解析不再拒绝多余字段 | `RejectsMalformedRules` |

2026-12-09 做可观测性（日志器、指标）的时候**没有再做变异测试**，那一轮的验证是单测全过 + 集群回归 t1~t13。`raft_test` 里顺带用指标断言了几处行为（冲突截断扔掉的条数、装了几次快照、丢多数派后按原因计一次退位、租约读的计数）。

2026-12-10 做成员变更时做了一个：`voterpull`（去掉「只投给成员」和「只数成员的票」两处检查），被 `LearnerClusterTest.LearnerNeitherVotesNorRunsUntilItIsAdded` 和 `IsolatedNodeTest.SnapshotBringsTheVoterListOfItsPoint` 抓住。`RemovedServerLeavesTheConfig…` 在这个变异下照常通过，这是对的：那个集群里所有节点都是成员，数不数非成员的票没有区别。反方向那一条不需要专门做变异——第一版代码就是「非成员也不投票」，`RemovedServerLeavesTheConfigAndTheLastVoterStillElectsItself` 第一次跑就抓住了（见上文）。之前的 9 个变异这一天**没有**在成员变更之后的代码上重跑。

## 消毒器

CMake 选项 `KVRAFT_SANITIZE=address|thread`（默认留空 = 不开）。开了之后程序慢好几倍，单独用一个构建目录：

```bash
cmake -DKVRAFT_SANITIZE=address -DKVRAFT_BUILD_TESTS=ON -S . -B build-asan
cmake --build build-asan -j$(nproc)
ctest --test-dir build-asan -L unit --output-on-failure
```

- **AddressSanitizer：可用。** 2026-12-10 实测 7 个程序 131 个用例全过（含后来新增的 `logger_test`、`metrics_test` 和成员变更的用例），没有内存错误，也没有泄漏（`raft_test` 除外：它的线程是故意不回收的，只对它关掉了 LeakSanitizer）。上一次是 2026-12-09，5 个程序 94 个用例
- **ThreadSanitizer：在这台机器的工具链上不可用**（gcc 11.4 + Ubuntu 22.04 的 libtsan + WSL2 内核 6.18）。三个原因都做过实验确认，不是代码问题：
  1. 内核的 mmap 随机化范围变大了，旧 TSAN 一启动就报 `FATAL: ThreadSanitizer: unexpected memory mapping`。要关掉地址随机化才能跑：`setarch -R ./build-tsan/tests/xxx`
  2. libstdc++ 的 `condition_variable::wait_for` / `wait_until` 在 glibc ≥ 2.32 上走 `pthread_cond_clockwait`，而这份 libtsan 里没有它的拦截器。结果凡是用了带超时的等待，TSAN 就跟丢了锁的状态，报出成片的 `double lock of a mutex` 和 `data race`。用一个只有"一把锁 + 条件变量 + 队列"的几十行程序对照过：等待用 `wait` 是 0 条报告，换成 `wait_for` 或 `wait_until` 各 23 条。Persister 和 Raft 都靠带超时的等待，所以它们的 TSAN 报告不能采信
  3. fiber 库用 `makecontext` / `swapcontext` 切栈，TSAN 在切过去的那条线程上直接段错误（崩在它自己的 `__tsan::FuncEntry` 里），`raft_test` 一个用例都跑不了

  不用条件变量的三个程序（`skiplist_test`、`serialization_test`、`rprintfault_test`）在 TSAN 下是干净的；`metrics_test` 也不用条件变量，但没有在 TSAN 下跑过。`logger_test` 靠带超时的等待工作，TSAN 下同样会有误报。要查 Raft / Persister 的数据竞争，需要换一个 TSAN 运行库更新的工具链（例如较新的 clang），这里没有验证过。

## 没有覆盖到的

- leader 统计提交点时"自己这一票要等日志落盘"、论文 Fig8（旧任期的日志靠当前任期间接提交）：需要控制写线程的时序，没有确定性的写法；只有集群回归覆盖
- InstallSnapshot / 发快照的 leader 一侧：需要 leader 和落后节点两个角色配合，回归脚本的 t1~t3、t11 覆盖
- KvServer：幂等去重、读请求等待状态机水位、什么时候触发快照，回归脚本的 t5、t11、t12 覆盖；成员变更请求的处理（PutAppend 里的 AddServer / RemoveServer、`Clerk::Configure` 重试和 `ErrConfig`）由 t14 覆盖，单测里是直接调 `Raft::ProposeConfigChange`
- 成员变更里靠时序的几处没有确定性的写法，只有代码审查和 t14 的端到端覆盖：leader 当选时从日志里扫出还没提交的变更、重启后把成员变更日志重新应用一遍（幂等）、leader 把自己摘掉时退位前发的那一轮心跳
- RPC 框架本身（连接、收发、分帧的接收侧、handler 线程池）：t7（大值）和 t8（冒烟）覆盖；这里只测了分帧的编解码函数
- fiber 库

## 持续集成

见 [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)。三个 job 已经在 GitHub 上跑通（2026-12-11 run 48700604084 全绿），详见文件开头的说明。
