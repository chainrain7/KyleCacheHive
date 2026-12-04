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
set -u
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$SCRIPT_DIR/.." && pwd)
BIN=${BIN:-$REPO/bin}
WORK=${WORK:-$HOME/kvcachehive-regress}
mkdir -p "$WORK" && cd "$WORK" || exit 1
OUT_LOG=$WORK/regress-output-$(date +%Y%m%d-%H%M%S).log
exec > >(tee "$OUT_LOG") 2>&1
STOP_ALL() { pkill -9 -x raftCoreRun 2>/dev/null; pkill -9 -x benchMain 2>/dev/null; pkill -9 -x kvRecoverTest 2>/dev/null; pkill -9 -x kvBigValueTest 2>/dev/null; pkill -9 -x kvPartitionTest 2>/dev/null; }
FRESH() { STOP_ALL; sleep 1; rm -f persist*.txt test.conf; }
START() { setsid ./raftCoreRun -n 3 -f test.conf > "$1" 2>&1 < /dev/null & }
STATE() { for n in 0 1 2; do python3 "$SCRIPT_DIR/readstate.py" persist$n.txt; done; }
SAME() { python3 "$SCRIPT_DIR/readstate.py" persist0.txt persist1.txt persist2.txt --same; }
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
    case "$LEADER" in 0|1|2) sleep 1; echo "集群就绪，leader=node$LEADER"; return 0;; esac
    sleep 0.5
  done
  echo "!!! 30 秒内集群没有选出 leader（readstate.py --leader 返回 ${LEADER:-空}）"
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
cp -f "$BIN/kvBigValueTest" "$BIN/kvPartitionTest" . 2>/dev/null

ALL_CASES="t1 t2 t3 t4 t5 t6 t7 t8 t9 t10"
# 用例名先校验：拼错的用例名（如 t99）以前会被 case 静默跳过，结尾照样打印 PASS
for t in "$@"; do
  case " $ALL_CASES " in
    *" $t "*) ;;
    *) echo "!!! 未知用例名：$t（可用：$ALL_CASES）"; exit 2;;
  esac
done
if [ $# -eq 0 ]; then set -- $ALL_CASES; echo "未指定用例，默认跑全部：$*"; fi

# 节点存活检查：3 个节点 + 1 个父进程 = 4 个 raftCoreRun 进程，少了说明有节点崩溃
EXPECT_ALIVE() {
  local alive
  alive=$(pgrep -x raftCoreRun | wc -l)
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
  echo "parse_error=$(grep -c 'parse error' $WORK/fix_${t}b.log) assert_or_exit=$(grep -c '^Error' $WORK/fix_${t}b.log) alive=$(pgrep -x raftCoreRun | wc -l)"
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
  echo "parse_error=$(grep -c 'parse error' $WORK/fix_t4.log) assert_or_exit=$(grep -c '^Error' $WORK/fix_t4.log) alive=$(pgrep -x raftCoreRun | wc -l)"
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
  echo "rpc_fail_lines=$(grep -c 'rpc failed\|connect fail' $WORK/fix_t7_client.log) alive=$(pgrep -x raftCoreRun | wc -l)"
  EXPECT_ALIVE
  STOP_ALL
  ;;
t8)
  echo "########## t8: RPC 框架独立冒烟（provider 监听 127.0.1.1:7788，consumer 发 10 次请求，每次间隔 5s）"
  pkill -x provider 2>/dev/null
  sleep 1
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
  # Raft::GetReadIndex（src/raftCore/raft.cpp，确认线程创建在 1068 行附近）每次读都给每个 follower
  # 起一个 detached 确认线程，纯读压测刚结束时这批线程还没排空，瞬时 RSS 虚高且随机
  # （2026-11-30 实测 4 次增量 +123152~+487680 KB）。
  # 单次 RPC 超时 1 秒（config.h 的 RpcRecvTimeoutMs），等 10 秒足够排空，采样测的才是稳态内存。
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
