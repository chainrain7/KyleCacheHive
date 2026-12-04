import struct
import sys


# 解析 persist{me}.txt：[8B 小端 raftstate 长度][raftstate][snapshot]
# raftstate 是 boost text archive，token[5..8] = term / votedFor / snapIdx / snapTerm，token[11] = 日志条数
# 文件不存在或内容还没写够 8 字节时抛 ValueError（集群刚启动时轮询会遇到），由下面的统一出口处理
def parse(path):
    f = open(path, "rb").read()
    if len(f) < 8:
        raise ValueError("%s 不存在完整的长度头（%d 字节），文件可能还没写出" % (path, len(f)))
    n = struct.unpack("<Q", f[:8])[0]
    t = f[8:8 + n].decode(errors="replace").split()
    return {"term": t[5], "votedFor": t[6], "snapIdx": t[7], "snapTerm": t[8], "nlogs": t[11],
            "raftstate": n, "snapshot": len(f) - 8 - n, "file": len(f)}


args = sys.argv[1:]
paths = [a for a in args if a.endswith(".txt")]
# --live 0,2：只看这些节点的文件。有节点宕机时（如 t10 杀掉新 leader 之后）它的文件永远停在最旧的状态，
# 旧文件和另一个节点的文件可能凑成"过半一致"，把已经死掉的节点误判成 leader
if "--live" in args:
    live = set(args[args.index("--live") + 1].split(","))
    paths = [p for p in paths if p[len("persist"):-len(".txt")] in live]
try:
    rows = [parse(p) for p in paths]
except (OSError, ValueError, IndexError) as e:
    # --leader 用于启动阶段的轮询：文件还没写出时按"未知"处理，让调用方继续等；
    # 其他模式解析不了就是真问题，打印错误标记（regress.sh 结尾会扫描 READSTATE_ERROR）并以非 0 退出
    if "--leader" in args:
        print("LEADER=unknown")
        sys.exit(0)
    print("READSTATE_ERROR %s" % e)
    sys.exit(3)
if "--leader" in args:
    # 参与判定的节点里过半数（不含 dead 节点时由 --live 指定）持久化状态里 term 相同、且投给同一个节点，
    # 就认为它是 leader（刚当选时所有节点都投了它）
    if not rows:
        print("LEADER=unknown")
        sys.exit(0)
    need = len(rows) // 2 + 1
    tally = {}
    for r in rows:
        tally[(r["term"], r["votedFor"])] = tally.get((r["term"], r["votedFor"]), 0) + 1
    best = max(tally.items(), key=lambda kv: kv[1])
    print("LEADER=%s" % (best[0][1] if best[1] >= need else "unknown"))
elif "--atleast" in args:
    need = int(args[args.index("--atleast") + 1])
    idx = min(int(r["snapIdx"]) for r in rows)
    by = min(r["snapshot"] for r in rows)
    print("%s snapIdx_min=%d bytes_min=%d" % ("SNAP_OK" if idx > 0 and by >= need else "SNAP_LOW", idx, by))
elif "--same" in args:
    # 一致性只看最后日志下标(snapIdx+nlogs): KvServer 每应用一条日志就比较一次已落盘的 raftstate 总大小
    # (src/raftCore/kvServer.cpp 的 IfNeedToSendSnapShotCommand, 调用点在 GetCommandFromRaft 函数体内第 145 行附近),
    # 该大小含已收到但还没应用的日志, 各节点越阈值截快照的下标会差 3~4 条而数据一致, 故快照点只作信息打印
    lasts = sorted(set(int(r["snapIdx"]) + int(r["nlogs"]) for r in rows))
    snaps = sorted(set((int(r["snapIdx"]), int(r["snapshot"])) for r in rows))
    print("SAME(lastIdx)=%s lastIdx=%s   INFO(snapshot)=%s" % (len(lasts) == 1, lasts, snaps))
else:
    for p, r in zip(paths, rows):
        print("%-14s file=%-8d raftstate=%-8d snapshot=%-8d | term=%s votedFor=%s snapIdx=%s snapTerm=%s nlogs=%s" % (
            p, r["file"], r["raftstate"], r["snapshot"], r["term"], r["votedFor"], r["snapIdx"], r["snapTerm"], r["nlogs"]))
