# scripts/

集群回归测试与诊断脚本。全部在 **Linux** 下运行（项目依赖 muduo）。

## regress.sh —— 集群回归测试

```bash
mkdir -p build && cd build && cmake .. && make -j$(nproc) && cd ..   # 先编译出 bin/
bash scripts/regress.sh            # 跑全部 t1~t13（2026-12-09 实测 3 分 42 秒；其中 t8 固定占 50 秒）
bash scripts/regress.sh t6 t4      # 只跑指定用例（拼错的用例名会直接报错退出）
```

脚本会把 `bin/` 里的可执行文件拷到 `WORK` 目录（默认 `~/kvcachehive-regress`）再运行，
`WORK` 请放在原生 Linux 文件系统上，不要放到 `/mnt/*` 这类跨系统挂载盘。
不带参数默认跑全部用例；退出码 0 = 通过，1 = 输出里出现失败标记（`FAIL` / `!!!` / `READSTATE_ERROR` / `SAME(...)=False` / `parse_error`、`rpc_fail_lines`、`assert_or_exit` 计数非 0），完整输出同时存档在 WORK 下的 `regress-output-<时间戳>.log`。

| 用例 | 验证内容 | 通过标准 |
|---|---|---|
| t1 / t2 / t3 | kill -9 当前 leader → 故障转移 → 持续写入直到快照达到 1KB / 50KB / 200KB → 重启全集群 | 旧 leader 追平：三节点 `SAME(lastIdx)=True`（最后日志下标一致即追平；快照点允许各节点差几条，输出里 INFO(snapshot) 仅作参考），`PASS (10/10)`，`alive=4` |
| t4 | kill -STOP 冻结 leader（模拟分区）→ 触发快照 → 解冻 | 旧 leader 解冻后退位并在 1~2 秒内追平 |
| t5 | 500 轮顺序写读、混合压测、kill -9 全集群后重启恢复 | `[CALLER] PASS (500/500)`、`fail=0`、`PASS (10/10)` |
| t6 | 压测进行中 kill -9 leader | 压测正常结束、`fail=0`，`max_ms` 约等于一次选举超时 |
| t7 | 1KB / 64KB / 300KB 的值 put + get | `[BIGVALUE] PASS` |
| t8 | RPC 框架独立冒烟（rpcExample） | `success=10/10` |
| t9 | 15 秒纯读压测，结束后等 10 秒再采样三个节点的 RSS | `rss_delta_kb` 只有几百 KB 量级（读走 leader 租约，不再为每次读起线程；2026-12-04 实测 +536 / +136 / +136 KB） |
| t10 | RPC 故障注入隔离旧 leader → 另两个节点选出新 leader 并提交新值 → 旧 leader 上的读写必须失败 → 愈合 → 杀新 leader → 旧 leader 当选 | `[PARTITION] phase1 PASS`、愈合后 `SAME(lastIdx)=True`、`[PARTITION] PASS (partkey = v2, expect v2)` |
| t11 | 隔离一个 follower → 改写 5 个 key 并写到触发快照 → 愈合，让它靠安装快照追上 → 杀 leader 让它当选 → 读这 5 个 key | `[SNAP-INSTALL] PASS (5/5 keys 返回新值)`（快照安装是整体替换状态机，读不到隔离前的旧值） |
| t12 | 持久化恢复：WAL 尾部写坏的三种情况各重启一次；删掉 checkpoint 再启动；`KVRAFT_FSYNC=interval=5` / `never` 下运行后 kill -9 重启 | 三个损坏轮次各 `SAME(lastIdx)=True` + `PASS (10/10)` + `截掉提示=1`；`raftCoreRun_procs=3` + `checkpoint_lost_refused=1`；两种落盘策略各 `PASS (10/10)` |
| t13 | 可观测性：三个节点用 `KVRAFT_LOG_FILE` 各写自己的日志文件 → 给节点发 SIGUSR1 输出指标快照 → 写 10 个 key 之后再出一份（由 `obscheck.py` 核对） | 没发信号时 `snapshots_before_signal=0`；两份快照各 `[OBSERVE] PASS`：leader 身份只落在 `WAIT_READY` 认定的那个节点上，三个节点任期一致，写入后提交点都是 11（下标 1 是当选时的空命令）、应用了 10 个 put，leader 收到了 10 个 PutAppend；`fiber_debug_lines=0`（协程库的调试打印不再输出）；`PASS (10/10)` |

说明：

- t1~t4 用「一直写到快照达标」而不是固定时长，因为写入速率取决于磁盘 fsync 延迟（见 `fsync_probe.py`），固定时长在不同机器上不一定触发快照。
- t3 的快照超过单个 TCP 段（64KB），用来验证 RPC 分帧；去掉分帧后该用例会失败（旧 leader 停在 `snapIdx=0`，并出现 `parse error`）。
- t10、t11 用到故障注入：规则文件由环境变量 `KVRAFT_FAULT_FILE` 交给节点进程，规则格式见 `src/rpc/include/rprintfault.h`。
- t12 第 4 步是「预期失败」的检查：checkpoint 丢了节点必须拒绝启动（退出码 70）。节点进程退出后父进程不回收它，它会以僵尸进程的形式留着，所以脚本统计存活进程时排除状态为 Z 的（`LIVE_PROCS`）；这一点对 `alive=4` 的判读同样适用——断言失败后退出的节点不再被数成存活。
- 测试会 `pkill -9 raftCoreRun` 等进程名，不要和其它正在运行的同名程序混用。
- `WAIT_READY` 判定 leader 的依据是「参与判定的节点持久化状态里 term 相同、且投给同一个节点」。指定了存活节点列表时，leader 必须在其中：刚被杀掉的 leader 的文件还停在「大家都投给它」的旧状态上。

## bench.sh —— 性能测试

```bash
bash scripts/bench.sh
```

3 节点集群，4 并发客户端线程，纯读 / 纯写 / 混合（80% 读）各 3 轮 × 10 秒。结果取每种负载 3 轮的中位数。**不同版本的数字只能在同一次会话里对比**：机器负载会让数字波动两成左右，写性能还随磁盘 fsync 延迟变化。

## readstate.py —— 解析持久化文件

持久化文件分两种（格式定义见 `src/raftCore/include/Persister.h`）：

- `persist{节点号}.txt`：checkpoint，内容是 `magic "KVCP"` + `[4 字节小端 RaftState 长度]` + `RaftState`（protobuf）+ 状态机快照。raftstate 和快照在同一个文件里原子替换，永远是配对的。
- `persist{节点号}.wal.{段号}`：WAL 段，一串记录，每条 `[4 字节大端 body 长度][4 字节大端 body 的 crc32][WalRecord（protobuf）]`。每做一次 checkpoint 换一段，旧段随之删除。

节点的状态 = checkpoint 里的 RaftState + 回放当前 WAL 段。脚本不依赖 protobuf 库，按 wire format 手工解出用得到的字段。WAL 末尾读不出来的部分（节点正在写最后一条记录）会被忽略，不算错误。

```bash
python3 scripts/readstate.py persist0.txt persist1.txt persist2.txt            # 逐个打印 term / votedFor / snapIdx / 日志条数 / 最后日志下标
python3 scripts/readstate.py persist0.txt persist1.txt persist2.txt --leader   # 三个节点都投了同一个节点时，该节点即 leader；文件还没写出时打印 LEADER=unknown
python3 scripts/readstate.py persist0.txt persist1.txt persist2.txt --leader --live 0,2   # 只看指定的节点（有节点宕机时它的文件停在最旧的状态）
python3 scripts/readstate.py persist0.txt persist1.txt persist2.txt --same     # 三个节点最后日志下标（snapIdx+nlogs）是否一致；快照点只作信息打印，不算失败
python3 scripts/readstate.py persist0.txt persist1.txt --atleast 200000        # 快照是否都达到指定字节数
```

除了 `--leader`，解析失败会打印 `READSTATE_ERROR` 并以退出码 3 结束（regress.sh 结尾会扫描这个标记）。旧版本格式（boost text archive）的 `persist*.txt` 解析不了，节点启动时也会拒绝沿用，需要清掉再启动。

## fsync_probe.py —— 磁盘 fsync 延迟

```bash
python3 scripts/fsync_probe.py
```

测两种落盘的耗时：只 fsync 文件（WAL 每次落盘走这种），以及 fsync 文件 + rename + fsync 目录（checkpoint 走这种）。
**写路径的性能数字要连同 fsync 延迟一起看**：默认落盘策略下一次写要等 WAL 记录 fsync 之后才应答（leader 自己的一份和 follower 的一份并行），纯写延迟主要取决于一次 fsync 的耗时。脚本每次都会把 fsync 延迟打印出来。

## obscheck.py —— 核对日志里的指标快照

节点日志里一份指标快照长这样（每行带日志器的时间戳前缀，内容由 `kvmetrics::Report()` 生成，Prometheus 文本格式）：

```
[2026-12-09 16:19:02.766] [INFO ] [raft.cpp:1092] raft became leader: me=1 term=1 last_log_index=0 peers=3
[2026-12-09 16:19:03.968] [INFO ] [metrics] raft_elections_won_total{node="1"} 1
[2026-12-09 16:19:03.968] [INFO ] [metrics] kv_requests_total{node="1",op="put",result="ok"} 0
```

第一行是事件日志，后两行是指标快照里的行（内容来自 `kvmetrics::Report()`，Prometheus 文本格式）。

```bash
python3 scripts/obscheck.py --leader 1 --puts 10 --log 0=t13-node0.log --log 1=t13-node1.log --log 2=t13-node2.log
```

取出每个节点日志里的最后一份快照，核对它们自洽：leader 标志只在 leader 上是 1、任期和提交点三个节点一致、写入的 put 个数和提交点符合预期、leader 收到过写请求、没有 ERROR 级别的日志、没有丢过日志。输出一行各节点的摘要和 `[OBSERVE] PASS (n/n checks)`；有检查没通过时是 `[OBSERVE] FAIL (...)`、退出码 1（t13 用它判读）。平时想知道有哪些指标，直接看节点日志里的快照就行。

## 环境变量

| 变量 | 含义 | 默认 |
|---|---|---|
| `KVRAFT_FSYNC` | WAL 落盘策略：`always`（每批都 fsync）/ `interval[=N]`（负载高时最多每 N 毫秒 fsync 一次）/ `never`（只 write 不 fsync：进程崩溃不丢数据，机器掉电可能丢最后一段） | `always` |
| `KVRAFT_RPC_WORKERS` | RPC 业务线程池的线程数。会阻塞的 handler（等共识的写、等落盘的追加日志、租约失效时的读确认）转到这个池里执行，不占网络线程 | 16 |
| `KVRAFT_FAULT_FILE` | RPC 故障注入规则文件（测试用），不设置则不注入 | 无 |
| `KVRAFT_LOG_LEVEL` | 日志的最低输出级别：`debug` / `info` / `warn` / `error`。`debug` 只在 `cmake -DKVRAFT_DEBUG=ON` 的构建里有输出（Release 构建不编 DEBUG 日志） | `info`（开了 `KVRAFT_DEBUG` 的构建是 `debug`） |
| `KVRAFT_LOG_FILE` | 日志写到这个文件（追加），路径里的 `%d` 换成节点号，例如 `node%d.log`；不设置则写 stderr | stderr |
| `KVRAFT_METRICS_INTERVAL` | 每隔多少秒往日志里写一份指标快照（设了之后先马上写一份）；不设置或不是正整数就不定期写。任何时候都可以给节点进程发 `SIGUSR1` 让它立刻写一份 | 不定期 |
