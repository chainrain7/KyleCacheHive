#!/usr/bin/env python3
"""可观测性回归（t13）的检查：从各节点的日志里取出最后一份指标快照，核对它们和预期是否一致。

用法：
    python3 obscheck.py --leader <leader 节点号> --log 0=<节点 0 的日志> --log 1=<节点 1 的日志> ... [--puts N]

节点用环境变量 KVRAFT_LOG_FILE=<路径含 %d> 启动时，日志器的输出（含 SIGUSR1 触发的指标快照）写在这些文件里。
每一行是 "[时间] [级别] [位置] 内容"；快照的内容行是 "[时间] [INFO ] [metrics] 指标名{标签} 数值"。

--puts N：另外核对"集群里写过 N 个 key"之后的状态（N 是 kvRecoverTest put 写的 key 数）。
输出一行 [OBSERVE] PASS (通过的检查数/检查总数) 或者 FAIL (...)；有检查没通过时退出码为 1。
"""
import argparse
import re
import sys

METRIC_LINE = re.compile(r'^\[[^\]]*\] \[INFO \] \[metrics\] (\w+)(?:\{(.*)\})? (-?\d+(?:\.\d+)?)$')
LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def read_snapshots(path):
    """返回 ([{(指标名, 标签): 数值}, ...], 日志里的全部行)。
    同一个指标在一份快照里只出现一次，再遇到就是下一份快照开始了（两份快照之间不一定隔着别的日志行）"""
    snapshots = []
    current = None
    with open(path, encoding="utf-8", errors="replace") as f:
        lines = f.read().splitlines()
    for line in lines:
        m = METRIC_LINE.match(line)
        if not m:
            continue
        name, labels_text, value = m.group(1), m.group(2) or "", float(m.group(3))
        labels = tuple(sorted(LABEL.findall(labels_text)))
        key = (name, labels)
        if current is None or key in current:
            current = {}
            snapshots.append(current)
        current[key] = value
    return snapshots, lines


class Checks:
    def __init__(self):
        self.total = 0
        self.failed = []

    def expect(self, ok, what):
        self.total += 1
        if not ok:
            self.failed.append(what)

    def verdict(self):
        if self.failed:
            return "[OBSERVE] FAIL (%d/%d checks; first problems: %s)" % (
                self.total - len(self.failed), self.total, "; ".join(self.failed[:3]))
        return "[OBSERVE] PASS (%d/%d checks)" % (self.total, self.total)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--leader", required=True, type=int)
    parser.add_argument("--log", action="append", default=[], help="节点号=日志文件")
    parser.add_argument("--puts", type=int, default=None)
    args = parser.parse_args()

    logs = {}
    for item in args.log:
        node, _, path = item.partition("=")
        logs[int(node)] = path
    checks = Checks()
    summaries = []
    last = {}

    for node in sorted(logs):
        snapshots, lines = read_snapshots(logs[node])
        # 事件日志：这个节点记了自己的启动；只有 leader 记了当选
        checks.expect(any("raft node started: me=%d " % node in line for line in lines),
                      "node%d 的日志里没有启动事件" % node)
        won = sum(1 for line in lines if "raft became leader: me=%d " % node in line)
        checks.expect(won == (1 if node == args.leader else 0),
                      "node%d 的当选事件有 %d 条（leader=node%d）" % (node, won, args.leader))
        errors = [line for line in lines if "] [ERROR] [" in line]
        checks.expect(not errors, "node%d 的日志里有 %d 条 ERROR" % (node, len(errors)))
        checks.expect(not any("because the queue was full" in line for line in lines),
                      "node%d 丢过日志" % node)
        if not snapshots:
            checks.expect(False, "node%d 的日志里没有指标快照" % node)
            summaries.append("node%d: 没有快照" % node)
            continue
        snap = snapshots[-1]
        last[node] = snap

        def value(name, **labels):
            return snap.get((name, tuple(sorted(labels.items()))))

        is_leader = value("raft_is_leader", node=str(node))
        term = value("raft_term", node=str(node))
        commit = value("raft_commit_index", node=str(node))
        puts = value("kv_applied_total", node=str(node), op="put")
        received = value("rpc_requests_total", node=str(node), service="kvServerRpc", method="PutAppend")
        checks.expect(is_leader == (1 if node == args.leader else 0),
                      "node%d 的 raft_is_leader=%s（应为 %s）" % (node, is_leader, 1 if node == args.leader else 0))
        checks.expect(term is not None and term >= 1, "node%d 的 raft_term=%s" % (node, term))
        checks.expect(value("persist_wal_records_total", node=str(node)) is not None
                      and value("persist_wal_records_total", node=str(node)) > 0, "node%d 没有写过 WAL" % node)
        if node == args.leader:
            won_total = value("raft_elections_won_total", node=str(node))
            checks.expect(won_total is not None and won_total >= 1, "leader node%d 的当选次数=%s" % (node, won_total))
        if args.puts is not None:
            # 写请求只落在 leader 上（测试客户端只找 leader），所以只有它收到过 PutAppend
            if node == args.leader:
                checks.expect(received is not None and received >= args.puts,
                              "leader node%d 收到的 PutAppend 请求数=%s（应不少于 %d）" % (node, received, args.puts))
            checks.expect(puts == args.puts, "node%d 应用了 %s 个 put（应为 %d）" % (node, puts, args.puts))
            checks.expect(value("kv_applied_total", node=str(node), op="noop") == 1,
                          "node%d 的空命令应用次数不对" % node)
            checks.expect(commit == args.puts + 1, "node%d 的提交点=%s（应为 %d）" % (node, commit, args.puts + 1))
        summaries.append("node%d: is_leader=%s term=%s commit_index=%s puts_applied=%s put_rpc_received=%s" % (
            node, is_leader, term, commit, puts, received))

    # 三个节点的任期、提交点一致
    for name in ("raft_term", "raft_commit_index"):
        values = {node: snap.get((name, (("node", str(node)),))) for node, snap in last.items()}
        checks.expect(len(set(values.values())) == 1 and None not in values.values(),
                      "各节点的 %s 不一致：%s" % (name, values))
    print(" | ".join(summaries))
    print("snapshots: " + " ".join("node%d=%d" % (node, len(read_snapshots(logs[node])[0])) for node in sorted(logs)))
    verdict = checks.verdict()
    print(verdict)
    return 1 if verdict.startswith("[OBSERVE] FAIL") else 0


if __name__ == "__main__":
    sys.exit(main())
