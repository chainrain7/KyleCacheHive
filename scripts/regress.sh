#!/bin/bash
# 集群回归测试。用法：bash scripts/regress.sh [t1 t2 ...]   （不带参数 = 默认跑全部）
# 前置：已经编译出 bin/（mkdir -p build && cd build && cmake .. && make -j$(nproc)）
# 环境：Linux（依赖 muduo，只能在 Linux 下构建运行）。脚本会把 bin/ 里的可执行文件拷到 WORK 目录再跑，
#       WORK 请指向原生 Linux 文件系统上的目录（跨系统挂载盘上新编译的二进制偶发 exec 失败，而且慢）。
# 可配置：BIN=可执行文件目录（默认 <仓库>/bin）   WORK=运行目录（默认 ~/kvcachehive-regress）
# 判读：每个用例末尾会打印结论行；出现 FAIL / FAILED / SAME(...)=False 即为回归。脚本结尾自动扫描
#       全程输出里的失败标记（FAIL、!!!、SAME(...)=False、各类计数非 0 等）并决定退出码：0 = 通过，1 = 出现失败标记
#
#   t1 小快照(>=1KB)  t2 大快照(>=50KB)  t3 超大快照(>=200KB，验证分帧)
#        —— 三组流程相同：kill -9 当前 leader（验证故障转移）-> 持续纯写直到快照达到目标大小 -> 重启全集群 -> 旧 leader 应追上
#   t4 分区愈合：kill -STOP 冻结 leader -> 持续纯写直到触发快照 -> 解冻 -> 旧 leader 应退位并追上（逐秒采样）
#   t5 常规回归（callerMain / 混合压测 / 崩溃恢复）
#   t6 leader 故障转移耗时（压测进行中 kill -9 leader，bench 的 max_ms 约等于故障转移耗时）
#   t7 大值回归（1KB / 64KB / 300KB 的值 put + get，验证两个方向的分帧）
#   t8 RPC 框架独立冒烟（rpcExample 的 provider + consumer；示例客户端每次请求间隔 5s，10 次约 50s）
#   t9 内存泄漏检查（15s 纯读压测前后三个节点的 RSS）
#   t10 分区安全（RPC 故障注入：隔离旧 leader -> 新 leader 提交新值 -> 旧 leader 上的读写必须失败 -> 愈合 ->
#       杀掉新 leader -> 旧 leader 当选后必须读到新值）
#   t11 快照安装整体替换状态机（隔离一个 follower -> 改写 5 个 key 并写到触发快照 -> 愈合让它靠安装快照追上 ->
#       让它当 leader -> 读到的必须是新值，不能是隔离前的旧值）
#   t12 持久化恢复（刚应答的写入 kill -9 后不丢 / WAL 尾部写坏的三种情况都应截掉尾巴正常启动 / checkpoint 丢了拒绝启动 /
#       KVRAFT_FSYNC=interval、never 下运行、kill -9 后重启数据都在）
#   t13 可观测性（三个节点各写自己的日志文件：事件日志记下启动和当选 -> 给节点发 SIGUSR1 输出一份指标快照 ->
#       写 10 个 key 之后再出一份，快照里的身份、任期、提交点、应用数和数据对得上 -> 节点输出里不再有协程库的调试打印）
#   t14 成员变更（4 个节点，node3 以非成员身份启动 -> 加进成员表 -> kill 一个成员、再把它摘掉之后多数派要求变小 ->
#       再挂一个节点、再挂 leader 都能照常写 -> 全集群重启，成员表从持久化状态恢复、宕机期间被摘掉的节点追平后
#       知道自己已不是成员 -> 把它重新加回来）
set -u
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$SCRIPT_DIR/.." && pwd)
BIN=${BIN:-$REPO/bin}
WORK=${WORK:-$HOME/kvcachehive-regress}
mkdir -p "$WORK" && cd "$WORK" || exit 1
OUT_LOG=$WORK/regress-output-$(date +%Y%m%d-%H%M%S).log
exec > >(tee "$OUT_LOG") 2>&1
STOP_ALL() { pkill -9 -x raftCoreRun 2>/dev/null; pkill -9 -x benchMain 2>/dev/null; pkill -9 -x kvRecoverTest 2>/dev/null; pkill -9 -x kvBigValueTest 2>/dev/null; pkill -9 -x kvPartitionTest 2>/dev/null; pkill -9 -x kvCli 2>/dev/null; }
# 持久化文件：checkpoint（persist*.txt）和 WAL 段（persist*.wal.*），见 src/raftCore/include/Persister.h
FRESH() { STOP_ALL; sleep 1; rm -f persist*.txt persist*.txt.tmp persist*.wal.* test.conf; }
START() { setsid ./raftCoreRun -n 3 -f test.conf > "$1" 2>&1 < /dev/null & }
STATE() { for n in 0 1 2; do python3 "$SCRIPT_DIR/readstate.py" persist$n.txt; done; }
SAME() { python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt --same; }
# 节点号 -> RPC 监听端口（节点信息文件 test.conf 里的 node{n}port= 一行）
PORT_OF() { sed -n "s/^node$1port=//p" test.conf | tr -d '\r\n'; }
# 整体替换故障规则文件：节点上的故障表会不时读它，不能让它读到写了一半的内容（参数：一行一条规则）
WRITE_FAULT() { printf '%s\n' "$@" > $WORK/fault.conf.tmp; mv -f "$WORK/fault.conf.tmp" "$WORK/fault.conf"; }
# LIVE（空格分隔的节点号）非空时只看这些节点的文件：有节点宕机时它的文件停在最旧的状态，不能参与 leader 判定
LIVE=""
LEADER_ID() {
  local livecsv=""
  [ -n "$LIVE" ] && livecsv="--live $(echo $LIVE | tr ' ' ',')"
  python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt --leader $livecsv | cut -d= -f2
}
# 等集群就绪：选出 leader（参与判定的节点持久化状态里 term 相同、且投给同一个节点，见 readstate.py --leader）之后再留 1 秒，
# 给首次心跳和 no-op 提交。最多等 30 秒，超时打印失败标记。就绪后 leader 的节点号放在全局变量 LEADER 里。
# 可选参数：参与判定的节点号列表（默认三个节点都算）。
#（原来是固定 sleep 14：节点启动靠 sleep(6)+sleep(n-me) 错开；现在改为配置文件就绪协议，启动约 1 秒）
WAIT_READY() {
  local i
  LEADER=""
  LIVE="$*"
  for i in $(seq 1 60); do
    LEADER=$(LEADER_ID)
    case "$LEADER" in 0|1|2)
      # 指定了存活节点时，leader 必须在其中。刚被杀掉的 leader 的文件还停在"大家都投给它"的旧状态上，
      # 光看文件会把它认成 leader
      if [ -z "$LIVE" ] || case " $LIVE " in *" $LEADER "*) true;; *) false;; esac; then
        sleep 1
        echo "集群就绪，leader=node$LEADER"
        return 0
      fi;;
    esac
    sleep 0.5
  done
  echo "!!! 30 秒内集群没有选出 leader（readstate.py --leader 返回 ${LEADER:-unknown}）"
  LEADER=""
  return 1
}
PID_OF() { pgrep -x raftCoreRun | sort -n | sed -n "$(( $1 + 2 ))p"; }   # 节点号 -> pid（第 1 个是父进程）
RSS_ALL() { for n in 0 1 2; do printf "%s " "$(ps -o rss= -p "$(PID_OF "$n")" 2>/dev/null | tr -d ' ')"; done; }
# 持续纯写，直到给定节点的快照都达到目标字节数（写入速率随磁盘 fsync 延迟波动，所以不能按固定时长触发快照）
#   $1=目标字节数  $2=key 空间  $3=最多轮数  其余=节点号。第一轮同时验证集群能否正常服务（选不出 leader 会卡住）
WRITE_UNTIL_SNAPSHOT() {
  local target=$1 ksp=$2 maxr=$3 round=0 files="" n line
  shift 3
  for n in "$@"; do files="$files persist$n.txt"; done
  while [ $round -lt "$maxr" ]; do
    round=$((round + 1))
    line=$(timeout 60 ./benchMain -t 4 -d 5 -g 0 -k "$ksp" -f test.conf | grep RESULT | head -1)
    echo "  round$round ${line:-!!! BENCH FAILED (集群无法服务)}"
    line=$(python3 "$SCRIPT_DIR/readstate.py" $files --atleast "$target")
    echo "  round$round $line"
    case "$line" in SNAP_OK*) return 0;; esac
  done
  echo "  !!! 写入 $round 轮后快照仍未达到 $target 字节"
  return 1
}
cp -f "$BIN/raftCoreRun" "$BIN/benchMain" "$BIN/kvRecoverTest" "$BIN/callerMain" "$BIN/provider" "$BIN/consumer" . 2>/dev/null
cp -f "$BIN/kvBigValueTest" "$BIN/kvPartitionTest" "$BIN/kvCli" . 2>/dev/null

ALL_CASES="t1 t2 t3 t4 t5 t6 t7 t8 t9 t10 t11 t12 t13 t14"
# 用例名先校验：拼错的用例名（如 t99）以前会被 case 静默跳过，结尾照样打印 PASS
for t in "$@"; do
  case " $ALL_CASES " in
    *" $t "*) ;;
    *) echo "!!! 未知用例名：$t（可用：$ALL_CASES）"; exit 2;;
  esac
done
if [ $# -eq 0 ]; then set -- $ALL_CASES; echo "未指定用例，默认跑全部：$*"; fi

# 存活的 raftCoreRun 进程数。节点进程自己退出（断言失败、持久化出错）之后父进程不会回收它，
# 它会以僵尸进程的形式留着，pgrep 照样数得到——所以这里排除状态是 Z 的，否则"节点崩了"也会被数成存活
LIVE_PROCS() { ps -eo stat=,comm= | awk '$2 == "raftCoreRun" && $1 !~ /^Z/ {n++} END {print n + 0}'; }
# 节点存活检查：3 个节点 + 1 个父进程 = 4 个 raftCoreRun 进程，少了说明有节点崩溃
EXPECT_ALIVE() {
  local alive
  alive=$(LIVE_PROCS)
  if [ "$alive" -ne 4 ]; then echo "!!! 存活的 raftCoreRun 进程只有 $alive 个（应为 4：3 个节点 + 父进程）"; fi
}

for t in "$@"; do
case "$t" in
t1|t2|t3)
  case "$t" in
    t1) TARGET=1000 KSP=60 MAXR=12;;
    t2) TARGET=50000 KSP=20000 MAXR=20;;
    t3) TARGET=200000 KSP=200000 MAXR=45;;
  esac
  echo "########## $t: kill -9 leader -> 持续写入直到快照 >= $TARGET 字节 -> 重启全集群 -> 旧 leader 应追上"
  FRESH
  START $WORK/fix_${t}a.log
  WAIT_READY || { STOP_ALL; continue; }
  SURV=""
  for n in 0 1 2; do [ "$n" != "$LEADER" ] && SURV="$SURV $n"; done
  echo "当前 leader=node$LEADER（本次就杀它，顺带验证 leader 故障转移）；存活节点:$SURV"
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  kill -9 "$(PID_OF "$LEADER")"
  echo "--- kill -9 leader 后开始写入："
  if ! WRITE_UNTIL_SNAPSHOT "$TARGET" "$KSP" "$MAXR" $SURV; then STOP_ALL; continue; fi
  echo "--- 掉线结束时两个存活节点："
  for n in $SURV; do python3 "$SCRIPT_DIR/readstate.py" persist$n.txt; done
  STOP_ALL
  sleep 1
  START $WORK/fix_${t}b.log
  WAIT_READY || { STOP_ALL; continue; }
  echo "--- 重启就绪后三个节点（被杀的是 node$LEADER）："
  STATE
  SAME
  echo "--- 再写 10 个 key，1s 后（验证快照之后的日志复制也恢复了）："
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  sleep 1
  STATE
  SAME
  echo "parse_error=$(grep -c 'parse error' $WORK/fix_${t}b.log) assert_or_exit=$(grep -c '^Error' $WORK/fix_${t}b.log) alive=$(LIVE_PROCS)"
  EXPECT_ALIVE
  timeout 20 ./kvRecoverTest get -f test.conf | tail -1
  STOP_ALL
  ;;
t4)
  echo "########## t4: 分区愈合（kill -STOP 冻结 leader -> 持续写入直到触发快照 -> 解冻 -> 旧 leader 应退位并追上）"
  FRESH
  START $WORK/fix_t4.log
  WAIT_READY || { STOP_ALL; continue; }
  SURV=""
  for n in 0 1 2; do [ "$n" != "$LEADER" ] && SURV="$SURV $n"; done
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  echo "当前 leader=node$LEADER，冻结它；存活节点:$SURV"
  kill -STOP "$(PID_OF "$LEADER")"
  echo "--- 冻结期间开始写入（应先故障转移，再继续服务）："
  if ! WRITE_UNTIL_SNAPSHOT 1000 60 12 $SURV; then echo "!!! 解冻"; kill -CONT "$(PID_OF "$LEADER")"; STOP_ALL; continue; fi
  echo "--- 解冻旧 leader，逐秒采样它的状态"
  kill -CONT "$(PID_OF "$LEADER")"
  for i in 1 2 3 4 5 6 7 8 9 10; do
    sleep 1
    echo "+${i}s node$LEADER: $(python3 "$SCRIPT_DIR/readstate.py" persist$LEADER.txt | sed 's/.*| //')"
  done
  echo "--- 最终三个节点："
  STATE
  SAME
  echo "parse_error=$(grep -c 'parse error' $WORK/fix_t4.log) assert_or_exit=$(grep -c '^Error' $WORK/fix_t4.log) alive=$(LIVE_PROCS)"
  EXPECT_ALIVE
  timeout 20 ./kvRecoverTest get -f test.conf | tail -1
  STOP_ALL
  ;;
t5)
  echo "########## t5: 常规回归（callerMain 500 轮写读校验 / 混合压测 / 崩溃恢复）"
  FRESH
  START $WORK/fix_t5a.log
  WAIT_READY || { STOP_ALL; continue; }
  timeout 90 ./callerMain > $WORK/fix_t5_caller.log 2>&1
  CALLER_EXIT=$?
  echo "callerMain exit=$CALLER_EXIT $(grep -o '\[CALLER\] [A-Za-z]* ([0-9]*/[0-9]*' $WORK/fix_t5_caller.log)"
  if [ "$CALLER_EXIT" -ne 0 ] || ! grep -q '\[CALLER\] PASS (500/500' $WORK/fix_t5_caller.log; then
    echo "!!! callerMain 没有通过：500 轮写读不一致或没跑完（见 $WORK/fix_t5_caller.log）"
  fi
  line=$(./benchMain -t 4 -d 10 -g 80 -k 100 -f test.conf | grep RESULT)
  echo "${line:-!!! 混合压测没有输出 RESULT}"
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  STOP_ALL
  sleep 1
  START $WORK/fix_t5b.log
  WAIT_READY || { STOP_ALL; continue; }
  timeout 20 ./kvRecoverTest get -f test.conf | tail -1
  echo "assert_or_exit=$(grep -c '^Error' $WORK/fix_t5a.log $WORK/fix_t5b.log | tr '\n' ' ')"
  EXPECT_ALIVE
  STOP_ALL
  ;;
t6)
  echo "########## t6: leader 故障转移耗时（单线程压测进行到第 3 秒时 kill -9 leader）"
  FRESH
  START $WORK/fix_t6.log
  WAIT_READY || { STOP_ALL; continue; }
  echo "当前 leader=node$LEADER"
  ./benchMain -t 1 -d 8 -g 0 -k 50 -f test.conf > $WORK/fix_t6_bench.log 2>&1 &
  BPID=$!
  sleep 3
  kill -9 "$(PID_OF "$LEADER")"
  wait $BPID
  grep RESULT $WORK/fix_t6_bench.log || echo "!!! FAILOVER FAILED (bench 未正常结束)"
  sleep 1
  STATE
  echo "assert_or_exit=$(grep -c '^Error' $WORK/fix_t6.log)"
  STOP_ALL
  ;;
t7)
  echo "########## t7: 大值回归（1KB / 64KB / 300KB 的值 put + get）"
  FRESH
  START $WORK/fix_t7.log
  WAIT_READY || { STOP_ALL; continue; }
  timeout 60 ./kvBigValueTest -f test.conf > $WORK/fix_t7_client.log 2>&1
  BIG_EXIT=$?
  echo "exit=$BIG_EXIT"
  if [ "$BIG_EXIT" -ne 0 ]; then echo "!!! kvBigValueTest 退出码 $BIG_EXIT（应为 0）"; fi
  grep BIGVALUE $WORK/fix_t7_client.log
  echo "rpc_fail_lines=$(grep -c 'rpc failed\|connect fail' $WORK/fix_t7_client.log) alive=$(LIVE_PROCS)"
  EXPECT_ALIVE
  STOP_ALL
  ;;
t8)
  echo "########## t8: RPC 框架独立冒烟（provider 监听本机地址并写进 rpc_test.conf，consumer 读它再连；10 次请求，每次间隔 5s）"
  pkill -x provider 2>/dev/null
  sleep 1
  rm -f $WORK/rpc_test.conf   # provider 监听之后才写这个文件；留着上一轮的内容会让 consumer 连到旧地址
  setsid ./provider > $WORK/fix_t8_provider.log 2>&1 < /dev/null &
  sleep 1
  timeout 70 ./consumer > $WORK/fix_t8_consumer.log 2>&1
  CONSUMER_EXIT=$?
  CONSUMER_OK=$(grep -c 'response success' $WORK/fix_t8_consumer.log)
  echo "consumer exit=$CONSUMER_EXIT success=$CONSUMER_OK/10"
  if [ "$CONSUMER_EXIT" -ne 0 ] || [ "$CONSUMER_OK" -ne 10 ]; then
    echo "!!! RPC 冒烟只有 $CONSUMER_OK/10 次成功（consumer 退出码 $CONSUMER_EXIT）"
  fi
  pkill -x provider 2>/dev/null
  ;;
t9)
  echo "########## t9: 内存泄漏检查（15s 纯读压测，结束后等 10s 确认线程排空再采样三个节点的 RSS，单位 KB）"
  FRESH
  START $WORK/fix_t9.log
  WAIT_READY || { STOP_ALL; continue; }
  ./benchMain -t 1 -d 3 -g 100 -k 100 -f test.conf > /dev/null   # 预热
  R0=$(RSS_ALL)
  line=$(./benchMain -t 4 -d 15 -g 100 -k 100 -f test.conf | grep RESULT)
  echo "${line:-!!! 纯读压测没有输出 RESULT}"
  # 采样前等 10 秒让状态稳定，并留出余量看有没有线程/内存随时间继续增长。
  #（读请求现在走 leader 租约，不再为每次读起确认线程；2026-11-30 那会儿增量虚高到 +123152~+487680 KB，
  #  就是确认线程没排空就采样造成的）单次 RPC 超时 1 秒（config.h 的 RpcRecvTimeoutMs）
  sleep 10
  R1=$(RSS_ALL)
  echo "rss_before_kb: $R0"
  echo "rss_after_kb:  $R1"
  python3 - "$R0" "$R1" <<'EOF'
import sys
b = [int(x) for x in sys.argv[1].split()]
a = [int(x) for x in sys.argv[2].split()]
print("rss_delta_kb:  " + " ".join(str(y - x) for x, y in zip(b, a)) + "   (node0 node1 node2)")
EOF
  STOP_ALL
  ;;
t10)
  echo "########## t10: 分区安全（故障注入隔离旧 leader -> 旧 leader 上的读写必须失败 -> 愈合 -> 杀新 leader -> 旧 leader 当选后读到新值）"
  FRESH
  # 故障规则文件经环境变量交给三个节点进程；规则内容由 kvPartitionTest 改写，节点最多 100ms 自动重新加载
  : > $WORK/fault.conf
  KVRAFT_FAULT_FILE=$WORK/fault.conf START $WORK/fix_t10.log
  WAIT_READY || { : > $WORK/fault.conf; STOP_ALL; continue; }
  OLDL=$LEADER
  timeout 60 ./kvPartitionTest -f test.conf -r $WORK/fault.conf -l "$OLDL" > $WORK/fix_t10_p1.log 2>&1
  P1=$?
  cat $WORK/fix_t10_p1.log
  NEWL=$(grep -o 'new_leader=node[0-9]' $WORK/fix_t10_p1.log | tail -1 | cut -d= -f2 | tr -d 'node')
  LASTF=""
  for n in 0 1 2; do [ "$n" != "$OLDL" ] && [ "$n" != "$NEWL" ] && LASTF=$n; done
  echo "partition_phase1_exit=$P1 old_leader=node$OLDL new_leader=node${NEWL:-unknown} other_follower=node${LASTF:-unknown}"
  if [ "$P1" -ne 0 ] || ! grep -q '\[PARTITION\] phase1 PASS' $WORK/fix_t10_p1.log || [ -z "$NEWL" ] || [ -z "$LASTF" ]; then
    echo "!!! 分区测试第一阶段没有通过（见 $WORK/fix_t10_p1.log）"
    : > $WORK/fault.conf; STOP_ALL; continue
  fi
  # 第一阶段结束时已解除对旧 leader 的隔离，并让另一个 follower 发不出请求（收发应答不受影响，仍可投票）
  sleep 1
  echo "--- 愈合后三个节点（旧 leader 上没提交的写入应已被新 leader 的日志覆盖，最后日志下标一致）："
  STATE
  SAME
  kill -9 "$(PID_OF "$NEWL")"
  # 新 leader 已死，只看剩下两个节点的文件
  WAIT_READY "$OLDL $LASTF" || { : > $WORK/fault.conf; STOP_ALL; continue; }
  if [ "$LEADER" != "$OLDL" ]; then
    echo "!!! 杀掉新 leader 后当选的是 node$LEADER，应为旧 leader node$OLDL（另一个 follower 发不出请求的规则没生效？）"
  fi
  timeout 20 ./kvPartitionTest -f test.conf -c v2 | tail -1
  echo "check_exit=${PIPESTATUS[0]}"
  : > $WORK/fault.conf
  STOP_ALL
  ;;
t11)
  echo "########## t11: 快照安装整体替换状态机（隔离一个 follower -> 改写 5 个 key 并写到触发快照 -> 愈合让它靠安装快照追上 -> 让它当 leader -> 读到的必须是新值）"
  FRESH
  : > $WORK/fault.conf
  KVRAFT_FAULT_FILE=$WORK/fault.conf START $WORK/fix_t11.log
  WAIT_READY || { : > $WORK/fault.conf; STOP_ALL; continue; }
  L=$LEADER
  F=""; X=""
  for n in 0 1 2; do
    [ "$n" != "$L" ] && { if [ -z "$F" ]; then F=$n; else X=$n; fi; }
  done
  # 1. 写入 5 个 key 的旧值，三个节点都应用掉
  for i in 1 2 3 4 5; do timeout 20 ./kvCli -f test.conf put snapkey$i old$i > /dev/null || echo "!!! 写入 snapkey$i 失败"; done
  sleep 0.5   # 提交点靠心跳带去 follower，等它们应用
  # 2. 隔离 node F：leader 和另一个节点发给它的请求全部丢弃，它自己发不出任何请求。
  #    测试客户端没有监听端口（caller_port=0），不受 in 规则影响
  echo "--- 隔离 node$F（leader=node$L，另一个节点=node$X），期间改写 5 个 key，并持续写入直到 leader 触发快照："
  WRITE_FAULT "# isolate follower $F" "$(PORT_OF "$F") in drop $(PORT_OF "$L") 100" "$(PORT_OF "$F") in drop $(PORT_OF "$X") 100" \
    "$(PORT_OF "$F") out drop * 100"
  sleep 0.3   # 等规则生效（节点最多 100ms 检查一次规则文件）
  for i in 1 2 3 4 5; do timeout 20 ./kvCli -f test.conf put snapkey$i new$i > /dev/null || echo "!!! 写入 snapkey$i 失败"; done
  if ! WRITE_UNTIL_SNAPSHOT 1000 60 12 "$L" "$X"; then : > $WORK/fault.conf; STOP_ALL; continue; fi
  # 3. 确认 node F 确实落后到了快照点之前：这样愈合之后它只能靠安装快照追上（要测的正是这一步）
  LSNAP=$(python3 "$SCRIPT_DIR/readstate.py" persist$L.txt | sed -n 's/.*snapIdx=\([0-9]*\).*/\1/p')
  FLAST=$(python3 "$SCRIPT_DIR/readstate.py" persist$F.txt | sed -n 's/.*lastIdx=\([0-9]*\).*/\1/p')
  echo "隔离结束时：leader 的快照点 snapIdx=$LSNAP，node$F 的最后日志下标 lastIdx=$FLAST"
  if [ -z "$LSNAP" ] || [ -z "$FLAST" ] || [ "$FLAST" -ge "$LSNAP" ]; then
    echo "!!! node$F 没有落后到快照点之前（隔离没生效？），这个用例测不到快照安装"
    : > $WORK/fault.conf; STOP_ALL; continue
  fi
  # 4. 愈合。同时让 node X 发不出请求：之后杀掉 leader，只有 node F 能当选，读请求一定落在它的状态机上
  echo "--- 愈合，等 node$F 追上："
  WRITE_FAULT "# only the isolated follower may campaign" "$(PORT_OF "$X") out drop * 100"
  SAME_LINE=""
  for i in $(seq 1 60); do
    SAME_LINE=$(python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt --same)
    case "$SAME_LINE" in SAME\(lastIdx\)=True*) break;; esac
    sleep 0.5
  done
  echo "$SAME_LINE（愈合后约 $((i / 2)) 秒）"
  if ! echo "$SAME_LINE" | grep -q 'SAME(lastIdx)=True'; then echo "!!! 愈合 30 秒后三个节点的最后日志下标仍不一致"; STATE; fi
  FSNAP=$(python3 "$SCRIPT_DIR/readstate.py" persist$F.txt | sed -n 's/.*snapIdx=\([0-9]*\).*/\1/p')
  echo "愈合后 node$F 的快照点 snapIdx=${FSNAP:-?}（大于 0 说明它是靠安装快照追上的）"
  if [ -z "$FSNAP" ] || [ "$FSNAP" -le 0 ]; then
    echo "!!! node$F 没有安装快照（snapIdx=${FSNAP:-?}），这个用例测不到快照安装"
    : > $WORK/fault.conf; STOP_ALL; continue
  fi
  # 5. 杀掉 leader，node F 当选后读这 5 个 key
  kill -9 "$(PID_OF "$L")"
  WAIT_READY "$F $X" || { : > $WORK/fault.conf; STOP_ALL; continue; }
  if [ "$LEADER" != "$F" ]; then
    echo "!!! 杀掉 leader 后当选的是 node$LEADER，应为被隔离过的 node$F"
  fi
  ok=0
  for i in 1 2 3 4 5; do
    got=$(timeout 20 ./kvCli -f test.conf get snapkey$i)
    if [ "$got" = "new$i" ]; then ok=$((ok + 1)); else echo "  snapkey$i 读到 '$got'，应为 'new$i'"; fi
  done
  if [ $ok -eq 5 ]; then verdict=PASS; else verdict=FAIL; fi
  echo "[SNAP-INSTALL] $verdict ($ok/5 keys 返回新值)"
  echo "assert_or_exit=$(grep -c '^Error' $WORK/fix_t11.log)"
  : > $WORK/fault.conf
  STOP_ALL
  ;;
t12)
  echo "########## t12: 持久化恢复（刚应答的写入 kill -9 后不丢 / WAL 尾部写坏的三种情况都应截掉尾巴正常启动 / checkpoint 丢了拒绝启动 / KVRAFT_FSYNC=interval、never）"
  FRESH
  START $WORK/fix_t12a.log
  WAIT_READY || { STOP_ALL; continue; }
  # 三个节点都做出一次快照（之后日志写到下一段 WAL），再写一批，返回后马上 kill -9：这 10 个 key 都已经应答
  WRITE_UNTIL_SNAPSHOT 1000 60 12 0 1 2 || { STOP_ALL; continue; }
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  STOP_ALL
  sleep 1
  # --- WAL 尾部损坏：每轮改坏 node1 当前 WAL 段的尾部再重启。节点应打印"尾部有读不出来的记录"，截掉尾巴，
  #     靠 leader 把缺的补回来；三个节点最后日志下标一致，10 个 key 都读得回来
  for round in a b c; do
    WAL1=$(ls persist1.wal.* | head -n 1)
    case $round in
      a)
        printf '\x00\x00\x00' >> "$WAL1"
        DESC="帧头只写了 3 个字节"
        ;;
      b)
        # 一条 crc 不对的完整记录，后面再跟 20 个多余字节：恢复应停在坏记录处，后面的也一并丢掉
        python3 - "$WAL1" <<'EOF'
import struct, sys
body = b"\x08\x02\x10\x07"  # 一条内容无关紧要的记录
with open(sys.argv[1], "ab") as f:
    f.write(struct.pack(">II", len(body), 0x7A7A7A7A) + body + b"\x11" * 20)
EOF
        DESC="一条 crc 不对的完整记录 + 20 个多余字节"
        ;;
      c)
        truncate -s -5 "$WAL1"
        DESC="最后一条记录被截掉 5 个字节"
        ;;
    esac
    START $WORK/fix_t12$round.log
    WAIT_READY || { STOP_ALL; continue 2; }
    SAME_LINE=$(python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt --same)
    RECOVER_LINE=$(timeout 20 ./kvRecoverTest get -f test.conf | tail -1)
    NOTICE=$(grep -c '尾部有读不出来的记录' $WORK/fix_t12$round.log)
    echo "round $round（node1 的 $WAL1：$DESC）：$SAME_LINE"
    echo "  截掉提示=$NOTICE（应为 1） $RECOVER_LINE assert_or_exit=$(grep -c '^Error' $WORK/fix_t12$round.log)"
    if [ "$NOTICE" -ne 1 ]; then echo "!!! round $round：节点没有报告截掉 WAL 尾部"; fi
    STOP_ALL
    sleep 1
  done
  # --- checkpoint 丢了：拒绝启动（只回放第 0 段会丢掉后面的全部数据）。其余两个节点照常启动（2/3 仍是多数派）
  echo "--- 删掉 node1 的 checkpoint 文件（WAL 段还在）再启动：node1 应拒绝启动并退出，node0、node2 照常服务"
  rm -f persist1.txt
  START $WORK/fix_t12d.log
  WAIT_READY "0 2" || { STOP_ALL; continue; }
  PROCS=$(LIVE_PROCS)
  REFUSED=$(grep -c '没有 checkpoint 文件 persist1.txt' $WORK/fix_t12d.log)
  RECOVER_LINE=$(timeout 20 ./kvRecoverTest get -f test.conf | tail -1)
  echo "raftCoreRun_procs=$PROCS（应为 3：node0、node2 和父进程；node1 已退出） checkpoint_lost_refused=$REFUSED（应为 1） $RECOVER_LINE"
  if [ "$PROCS" -ne 3 ] || [ "$REFUSED" -ne 1 ]; then echo "!!! checkpoint 丢失时的行为不对（见上一步的进程数和提示次数）"; fi
  STOP_ALL
  sleep 1
  # --- 落盘策略（环境变量 KVRAFT_FSYNC）：interval / never 下运行的集群，kill -9 之后按默认策略重启，应答过的写入都在
  for mode in interval=5 never; do
    FRESH
    KVRAFT_FSYNC=$mode START $WORK/fix_t12_mode_$mode.log
    WAIT_READY || { STOP_ALL; continue; }
    timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
    STOP_ALL
    sleep 1
    START $WORK/fix_t12_mode_${mode}_restart.log
    WAIT_READY || { STOP_ALL; continue; }
    echo "KVRAFT_FSYNC=$mode: $(timeout 20 ./kvRecoverTest get -f test.conf | tail -1) assert_or_exit=$(grep -c '^Error' $WORK/fix_t12_mode_$mode.log $WORK/fix_t12_mode_${mode}_restart.log | tr '\n' ' ')"
    STOP_ALL
    sleep 1
  done
  ;;
t13)
  echo "########## t13: 可观测性（每个节点写自己的日志文件 -> SIGUSR1 输出指标快照 -> 写入前后各出一份、内容和数据对得上 -> 协程库的调试打印不再输出）"
  FRESH
  # 日志文件名里的 %d 换成节点号；文件是追加写的，先清掉上一轮的
  rm -f $WORK/t13-node*.log
  KVRAFT_LOG_FILE=$WORK/t13-node%d.log START $WORK/fix_t13.log
  WAIT_READY || { STOP_ALL; continue; }
  # 快照没被要求过就不该有（默认不定期的输出）
  PRE=$(grep -c '\[metrics\]' $WORK/t13-node0.log)
  echo "snapshots_before_signal=$PRE（应为 0：没发信号也没有定时间隔时不出快照）"
  if [ "$PRE" -ne 0 ]; then echo "!!! 没有发 SIGUSR1 节点就输出了指标快照"; fi
  DUMP_METRICS() { for n in 0 1 2; do kill -USR1 "$(PID_OF "$n")" 2>/dev/null; done; }
  # 等每个节点的日志里至少有 $1 份指标快照（信号处理只是设一个标志，日志线程最长 100ms 之后输出）
  WAIT_SNAPSHOTS() {
    local n i
    for i in $(seq 1 50); do
      for n in 0 1 2; do
        [ "$(grep -c '\[metrics\] raft_term{' $WORK/t13-node$n.log 2>/dev/null)" -ge "$1" ] || { sleep 0.1; continue 2; }
      done
      return 0
    done
    return 1
  }
  OBSCHECK() { python3 "$SCRIPT_DIR/obscheck.py" --leader "$LEADER" "$@" --log 0=$WORK/t13-node0.log --log 1=$WORK/t13-node1.log --log 2=$WORK/t13-node2.log; }
  echo "--- 刚启动，给三个节点各发一次 SIGUSR1："
  DUMP_METRICS
  WAIT_SNAPSHOTS 1 || echo "!!! 发了 SIGUSR1 之后 5 秒内没有等齐三个节点的指标快照"
  OBSCHECK
  echo "--- 写入 10 个 key（commit 到下标 11：下标 1 是 leader 当选时的空命令），再各发一次 SIGUSR1："
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  sleep 1   # 等两个 follower 也应用完
  DUMP_METRICS
  WAIT_SNAPSHOTS 2 || echo "!!! 第二次发 SIGUSR1 之后 5 秒内没有等齐新的指标快照"
  OBSCHECK --puts 10
  # 协程库的调试打印（原来每触发一次定时器打一行，每秒一两百行）默认不编进去
  FIBER=$(grep -c -e '^tickle$' -e 'add event success' -e '^run exit$' -e 'scheduler init success' $WORK/fix_t13.log)
  echo "fiber_debug_lines=$FIBER（应为 0）"
  if [ "$FIBER" -ne 0 ]; then echo "!!! 节点的输出里还有协程库的调试打印"; fi
  echo "$(timeout 20 ./kvRecoverTest get -f test.conf | tail -1) assert_or_exit=$(grep -c '^Error' $WORK/fix_t13.log)"
  EXPECT_ALIVE
  STOP_ALL
  ;;
t14)
  echo "########## t14: 成员变更（4 个节点，node3 以非成员身份启动 -> 加进成员表 -> 摘掉一个宕机的节点后多数派要求变小 -> 全集群重启后成员表还在 -> 再把它加回来）"
  # ---- 四节点版本的辅助函数：上面那套写死了节点号 0~2 和文件 persist0~2 ----
  # 参数：日志文件。设置 KVRAFT_LEARNERS 的调用方自己带（KVRAFT_LEARNERS=3 START4 ...）
  START4() { setsid ./raftCoreRun -n 4 -f test.conf > "$1" 2>&1 < /dev/null & }
  # 参数：允许当选的节点号（逗号分隔）、日志里至少要有几条 "raft became leader"。就绪后 leader 在 LEADER 里。
  # 不用 readstate.py --leader：全集群刚重启、选举还没发生的那一小段时间里，各节点文件里记的还是上一任投给谁，
  # 会把旧 leader 认成现任（重启后换了 leader 的那次真出过）
  WAIT_LEADER4() {
    local i n line
    LEADER=""
    for i in $(seq 1 60); do
      n=$(grep -c 'raft became leader: me=' "$LOG")
      if [ "$n" -ge "$2" ]; then
        line=$(grep 'raft became leader: me=' "$LOG" | tail -n 1)
        LEADER=${line##*me=}
        LEADER=${LEADER%% *}
        case ",$1," in
          *",$LEADER,"*) sleep 1; echo "选出 leader=node$LEADER（允许的节点：$1）"; return 0;;
        esac
        LEADER=""   # 当选的不在允许的节点里（比如是被摘掉的节点）：继续等
      fi
      sleep 0.5
    done
    echo "!!! 30 秒内没有选出符合条件的 leader（日志里一共 $n 条当选记录，最近的一条是 node${LEADER:-无}）"
    LEADER=""
    return 1
  }
  WON_COUNT() { grep -c 'raft became leader: me=' "$LOG"; }
  CLI() { timeout 20 ./kvCli -f test.conf "$@"; }
  # 第一个参数是说明，其余是 kvCli 的参数。输出放在 OUT 里，以 OK 开头才算成功
  EXPECT_OK() {
    local desc=$1
    shift
    OUT=$(CLI "$@")
    echo "$desc：$OUT"
    case "$OUT" in
      OK*) return 0;;
      *) echo "!!! $desc 没有成功（输出应当以 OK 开头；为空是 20 秒内没有返回）"; return 1;;
    esac
  }
  # 等当前日志 LOG 里出现至少 $1 条匹配 $2 的行，最多等 10 秒
  WAIT_LINES() {
    local i n=0
    for i in $(seq 1 100); do
      n=$(grep -c -e "$2" "$LOG")
      [ "$n" -ge "$1" ] && return 0
      sleep 0.1
    done
    echo "!!! 10 秒内日志里只有 $n 条 '$2'（应有 $1 条）"
    return 1
  }
  TERM_OF() { python3 "$SCRIPT_DIR/readstate.py" "persist$1.txt" | sed -n 's/.* | term=\([0-9-]*\) .*/\1/p'; }
  # 日志行前缀 "[2026-12-11 10:46:59.626]" -> 毫秒时间戳；前缀取不到就留空
  LINE_MS() { date -d "$(sed -n 's/^\[\([^]]*\)\].*/\1/p' <<< "$1")" +%s%3N 2>/dev/null; }

  FRESH
  LOG=$WORK/fix_t14a.log
  KVRAFT_LEARNERS=3 START4 "$LOG"
  WAIT_LEADER4 0,1,2 1 || { STOP_ALL; continue; }
  L=$LEADER
  # 各节点的 pid 趁 4 个都还活着先取好：PID_OF 是按 pid 排序的位置数节点号的，死了节点之后位置就错了
  PIDS=()
  for n in 0 1 2 3; do PIDS[$n]=$(PID_OF "$n"); done
  STARTED=$(grep -c 'raft node started: me=[0-9] .*voters=0,1,2 is_voter=' "$LOG")
  LEARNER=$(grep -c 'raft node started: me=3 .*voters=0,1,2 is_voter=0' "$LOG")
  echo "启动时成员表是 0,1,2 的节点=$STARTED（应为 4） 其中 node3 不是成员=$LEARNER（应为 1）"
  if [ "$STARTED" -ne 4 ] || [ "$LEARNER" -ne 1 ]; then echo "!!! KVRAFT_LEARNERS 没有生效"; fi
  EXPECT_OK "node3 还不是成员时写入" put base done || { STOP_ALL; continue; }
  timeout 20 ./kvRecoverTest put -f test.conf > /dev/null
  sleep 1   # 等 node3 追平
  echo "node3 虽然不是成员，日志照样复制给它：$(python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt persist3.txt --same)"
  python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt persist3.txt --same | grep -q 'SAME(lastIdx)=True' || echo "!!! 四个节点的最后日志下标不一致"

  OUT=$(CLI addserver 9); RC=$?
  echo "加入不存在的节点 9：返回码=$RC（应为 1），输出：$OUT"
  if [ "$RC" -ne 1 ]; then echo "!!! 加入不存在的节点号应当被拒绝（返回码 1）"; fi

  EXPECT_OK "把 node3 加进成员表" addserver 3 || { STOP_ALL; continue; }
  WAIT_LINES 4 "raft config changed: .*op=add server=3 voters=0,1,2,3" || { STOP_ALL; continue; }
  EXPECT_OK "加进来之后写入" put afteradd done || { STOP_ALL; continue; }

  # 摘掉一个成员（先 kill -9 它）：4 个成员摘掉一个之后剩 3 个
  X=""
  for n in 0 1 2 3; do
    if [ "$n" != "$L" ]; then X=$n; break; fi
  done
  kill -9 "${PIDS[$X]}"
  echo "--- kill -9 node$X（成员，不是 leader）"
  sleep 1
  EXPECT_OK "4 个成员挂着 1 个，照常写入" put afterkill done || { STOP_ALL; continue; }
  EXPECT_OK "把宕机的 node$X 摘出成员表" removeserver "$X" || { STOP_ALL; continue; }
  V3=${OUT#OK voters=}
  WAIT_LINES 3 "raft config changed: .*op=remove server=$X voters=$V3" || { STOP_ALL; continue; }

  # 再挂一个：现在 4 个节点里 2 个宕机。node$X 已经摘掉，多数派按 3 个成员算（要 2 个），活着的 leader 和另一个成员正好够。
  # 摘除没有生效的话多数派还是要 3 个，下面的写入会卡到超时
  Y=""
  for n in 0 1 2 3; do
    if [ "$n" != "$L" ] && [ "$n" != "$X" ]; then Y=$n; break; fi
  done
  kill -9 "${PIDS[$Y]}"
  echo "--- 再 kill -9 node$Y：4 个节点里 2 个宕机（node$X 已摘掉），成员=$V3"
  sleep 1
  EXPECT_OK "摘掉宕机节点之后又挂一个，仍能写入" put afterremove done || { STOP_ALL; continue; }
  GOT=0
  for k in base afteradd afterkill afterremove; do
    got=$(CLI get "$k")
    if [ "$got" = "done" ]; then GOT=$((GOT + 1)); else echo "  $k 读到 '$got'，应为 'done'"; fi
  done
  echo "重启前读回：$GOT/4"
  if [ "$GOT" -ne 4 ]; then echo "!!! 重启前有 key 读不回来"; fi

  # 全集群重启（这次不带 KVRAFT_LEARNERS）：成员表从持久化状态里恢复。node$X 是宕机期间被摘掉的，
  # 它恢复出来的成员表还是旧的（里面有自己），追平日志、应用了那条变更之后才知道自己已经不是成员
  STOP_ALL
  sleep 1
  LOG=$WORK/fix_t14b.log
  START4 "$LOG"
  WAIT_LEADER4 "$V3" 1 || { STOP_ALL; continue; }
  NEW=$LEADER
  for n in 0 1 2 3; do PIDS[$n]=$(PID_OF "$n"); done
  RESTORED=$(grep -c "raft node started: .*voters=$V3 is_voter=1" "$LOG")
  echo "重启后成员表从持久化状态恢复的节点=$RESTORED（应为 3：$V3）"
  if [ "$RESTORED" -ne 3 ]; then echo "!!! 重启后成员表没有恢复"; fi
  WAIT_LINES 1 "raft config changed: me=$X .*op=remove server=$X voters=$V3" || { STOP_ALL; continue; }
  # ---- 追平之后再等 3 秒：这段时间里不该再有新的选举；真有了也要分清是谁 ----
  # 判据：只有「被摘掉的 node$X 又当上了 leader」才判失败；其它成员自己超时重选只记 INFO。
  # 旧的判读数的是日志里所有当选记录，成员自己重选也会报「被摘掉的节点重启后集群又选了一次 leader」，和实际情况对不上。
  WON_BEFORE=$(WON_COUNT)
  STARTS_BEFORE=$(grep -c -e 'raft prevote started: me=' -e 'raft election started: me=' "$LOG")
  BASE_LINE=$(grep 'raft became leader: me=' "$LOG" | tail -n 1)
  sleep 3
  WON_AFTER=$(WON_COUNT)
  # 这 3 秒里新增的选举行（最后 WON_AFTER - WON_BEFORE 条）和发起选举的节点
  EXTRA_LINES=$(grep 'raft became leader: me=' "$LOG" | tail -n $((WON_AFTER - WON_BEFORE)))
  EXTRA_LIST=$(sed -n 's/.*raft became leader: me=\([0-9]*\).*/node\1/p' <<< "$EXTRA_LINES" | tr '\n' ' ')
  STARTS_AFTER=$(grep -c -e 'raft prevote started: me=' -e 'raft election started: me=' "$LOG")
  STARTER_LIST=$(grep -e 'raft prevote started: me=' -e 'raft election started: me=' "$LOG" | tail -n $((STARTS_AFTER - STARTS_BEFORE)) | sed -n 's/.*started: me=\([0-9]*\).*/node\1/p' | sort -u | tr '\n' ' ')
  # 之后的步骤（任期对比、杀 leader、等故障转移）都按现在的 leader 和当选次数算：这 3 秒里可能已经换过人
  CUR=$(sed -n 's/.*raft became leader: me=\([0-9]*\).*/\1/p' <<< "$(grep 'raft became leader: me=' "$LOG" | tail -n 1)")
  if [ -n "$CUR" ]; then NEW=$CUR; fi
  WON=$WON_AFTER
  echo "node$X 追平 3 秒后：当选次数=$WON_AFTER（追平时是 $WON_BEFORE） 新增当选：${EXTRA_LIST:-无} term(node$X)=$(TERM_OF "$X") term(node$NEW)=$(TERM_OF "$NEW")"
  case " $EXTRA_LIST " in
    *" node$X "*)
      echo "!!! 被摘掉的 node$X 重启后又当上了 leader（新增当选：$EXTRA_LIST）";;
    *)
      if [ "$WON_AFTER" != "$WON_BEFORE" ]; then
        T1=$(LINE_MS "$(head -n 1 <<< "$EXTRA_LINES")")
        T0=$(LINE_MS "$BASE_LINE")
        if [ -n "$T1" ] && [ -n "$T0" ]; then
          GAP_MS=$((T1 - T0))
          GAP=$(printf '%d.%03d' $((GAP_MS / 1000)) $((GAP_MS % 1000)))
        else
          GAP="?"
        fi
        echo "INFO 这 3 秒里成员自己又选了一次 leader（发起选举：${STARTER_LIST:-不明}；当选：$EXTRA_LIST；距追平前最后一次当选 $GAP 秒）；当选的不是被摘掉的 node$X，不判失败"
      fi;;
  esac
  # node$X 发起过选举（哪怕没当选）也单独记一行：按现在的判据这不算失败，但它可能正是别的成员重选的原因。
  # 预投票不抬高任期，进了正式选举才会让 leader 退位，所以分开记
  X_PREVOTES=$(grep -c "raft prevote started: me=$X " "$LOG")
  X_ELECTIONS=$(grep -c "raft election started: me=$X " "$LOG")
  if [ "$X_ELECTIONS" -ne 0 ]; then
    echo "INFO 被摘掉的 node$X 重启后发起过正式选举（election started $X_ELECTIONS 行，prevote $X_PREVOTES 行）；按现在的判据只有它当选才算失败"
  elif [ "$X_PREVOTES" -ne 0 ]; then
    echo "INFO 被摘掉的 node$X 重启后只发起过预投票（prevote $X_PREVOTES 行，没有进正式选举）；按现在的判据只有它当选才算失败"
  fi
  if [ "$(TERM_OF "$X")" != "$(TERM_OF "$NEW")" ]; then echo "!!! 被摘掉的节点重启后任期和 leader 不一致（它可能自己发起过选举）"; fi

  # 杀掉 leader：node$X 不是成员、不算数，剩下两个成员凑得出 3 个成员的多数派
  kill -9 "${PIDS[$NEW]}"
  echo "--- kill -9 leader node$NEW"
  LIVECSV2=$(printf '%s\n' ${V3//,/ } | grep -v -x -e "$NEW" | tr '\n' ',' | sed 's/,$//')
  WAIT_LEADER4 "$LIVECSV2" $((WON + 1)) || { STOP_ALL; continue; }
  EXPECT_OK "leader 故障转移之后仍能写入" put afterfailover done || { STOP_ALL; continue; }

  EXPECT_OK "把 node$X 重新加回来" addserver "$X" || { STOP_ALL; continue; }
  WAIT_LINES 3 "raft config changed: .*op=add server=$X voters=0,1,2,3" || { STOP_ALL; continue; }
  EXPECT_OK "加回来之后写入" put back done
  GOT=0
  for k in base afteradd afterkill afterremove afterfailover back; do
    got=$(CLI get "$k")
    if [ "$got" = "done" ]; then GOT=$((GOT + 1)); else echo "  $k 读到 '$got'，应为 'done'"; fi
  done
  echo "最后读回：$GOT/6 $(timeout 20 ./kvRecoverTest get -f test.conf | tail -1) assert_or_exit=$(grep -c '^Error' "$LOG")"
  if [ "$GOT" -ne 6 ]; then echo "!!! 有 key 读不回来"; fi
  PROCS=$(LIVE_PROCS)
  echo "raftCoreRun_procs=$PROCS（应为 4：node$NEW 已被 kill -9，其余 3 个节点 + 父进程）"
  if [ "$PROCS" -ne 4 ]; then echo "!!! 有节点崩溃了"; fi
  STOP_ALL
  ;;
esac
done
echo done

# 结尾扫描全程输出里的失败标记并决定退出码：0 = 通过，1 = 出现失败标记（见头注释判读一节）
sleep 1   # 等 tee 把缓冲写完
MARK='FAIL|!!!|READSTATE_ERROR|SAME\([A-Za-z]+\)=False|parse_error=[1-9]|rpc_fail_lines=[1-9]|assert_or_exit=[1-9]|assert_or_exit=.*\.log:[1-9]|fail=[1-9]|alive=[0-3]([^0-9]|$)|exit=[1-9]'
FAILS=$(grep -nE "$MARK" "$OUT_LOG")
if [ -n "$FAILS" ]; then
  echo "$FAILS"
  echo "regress FAILED（完整输出：$OUT_LOG）"
  exit 1
fi
echo "regress PASS（本次用例：$*；完整输出：$OUT_LOG）"
exit 0
