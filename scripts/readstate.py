#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""解析 KyleCacheHive 节点的持久化文件，报告 raft 状态。格式见 src/raftCore/include/Persister.h：

  persist{me}.txt         checkpoint：magic "KVCP" + [4B 小端 RaftState 长度] + RaftState（protobuf）+ 状态机快照
                          + [4B 小端 crc32（前面全部字节的校验和）]
  persist{me}.wal.{seg}   当前 WAL 段：一串 [4B 大端 body 长度][4B 大端 body 的 crc32][WalRecord（protobuf）]

节点的状态 = checkpoint 里的 RaftState + 回放当前 WAL 段（段号取自 checkpoint 的 wal_segment，没有 checkpoint 就是 0 段）。
这里不依赖 protobuf 库，按 wire format 手工解出用得到的几个字段。

用法：
  readstate.py persist0.txt [persist1.txt ...]           打印每个节点的状态
  readstate.py <文件...> --same                           三节点最后日志下标（snapIdx+nlogs）是否一致
  readstate.py <文件...> --leader [--live 0,2]            多数派节点投给谁，打印 LEADER=<节点号|unknown>
  readstate.py <文件...> --atleast N                      快照字节数是否都达到 N，打印 SNAP_OK / SNAP_LOW

用法见各分支的注释。文件读不懂时抛 ValueError，由文件末尾的统一出口处理
"""
import struct
import sys
import zlib

CHECKPOINT_MAGIC = b"KVCP"
MAX_RECORD_BYTES = 1 << 30

# RaftState / WalRecord 的字段号（src/raftRpcPro/persist.proto）
RS_TERM, RS_VOTED_FOR, RS_SNAP_IDX, RS_SNAP_TERM, RS_LOGS, RS_SEGMENT, RS_LAST_SEQ, RS_VOTERS = 1, 2, 3, 4, 5, 6, 7, 8
WR_TYPE, WR_SEQ, WR_FIRST_INDEX, WR_ENTRIES, WR_TERM, WR_VOTED_FOR, WR_VOTERS = 1, 2, 3, 4, 5, 6, 7
TYPE_APPEND, TYPE_TRUNCATE_APPEND, TYPE_TERM_VOTE, TYPE_VOTERS = 0, 1, 2, 3


def read_varint(buf, pos):
    """解码 protobuf 的 varint，返回 (无符号值, 新位置)。越界抛 ValueError"""
    result = 0
    shift = 0
    while True:
        if pos >= len(buf):
            raise ValueError("varint 没有结束")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not b & 0x80:
            return result, pos
        shift += 7
        if shift > 70:
            raise ValueError("varint 超过 10 个字节")


def as_int32(u):
    """protobuf 的 int32：负数按 64 位补码编码，取低 32 位再解释成有符号数"""
    u &= (1 << 32) - 1
    return u - (1 << 32) if u >= (1 << 31) else u


def as_int32_list(values):
    """repeated int32 字段的全部取值。proto3 里它默认是打包编码：整个字段是一个长度前缀的字节串，里面一串 varint
    （decode 给出 bytes）；不打包的编码是每个元素一个 varint（decode 给出整数），两种都认"""
    result = []
    for value in values:
        if not isinstance(value, bytes):
            result.append(as_int32(value))
            continue
        pos = 0
        while pos < len(value):
            raw, pos = read_varint(value, pos)
            result.append(as_int32(raw))
    return result


def decode(buf):
    """按 wire format 把一条消息拆成 {字段号: [值, ...]}。
    varint 给无符号整数，长度前缀的给 bytes，定长 32/64 位的给整数，group（已废弃）跳过。末尾残缺抛 ValueError"""
    fields = {}
    pos = 0
    n = len(buf)
    while pos < n:
        tag, pos = read_varint(buf, pos)
        num, wire = tag >> 3, tag & 7
        if num == 0:
            raise ValueError("字段号为 0")
        if wire == 0:
            value, pos = read_varint(buf, pos)
        elif wire == 1:
            if pos + 8 > n:
                raise ValueError("64 位字段不完整")
            value = struct.unpack_from("<Q", buf, pos)[0]
            pos += 8
        elif wire == 2:
            length, pos = read_varint(buf, pos)
            if pos + length > n:
                raise ValueError("长度前缀字段不完整")
            value = buf[pos:pos + length]
            pos += length
        elif wire in (3, 4):
            continue
        elif wire == 5:
            if pos + 4 > n:
                raise ValueError("32 位字段不完整")
            value = struct.unpack_from("<I", buf, pos)[0]
            pos += 4
        else:
            raise ValueError("未知的 wire type %d" % wire)
        fields.setdefault(num, []).append(value)
    return fields


def first_int(fields, num, default=0):
    return fields[num][0] if num in fields else default


def apply_record(fields, state):
    """把一条 WAL 记录作用到 state 上（只维护这里用得到的 term / votedFor / 快照点 / 日志条数）"""
    kind = first_int(fields, WR_TYPE, TYPE_APPEND)
    entries = len(fields.get(WR_ENTRIES, []))
    if kind == TYPE_TERM_VOTE:
        state["term"] = as_int32(first_int(fields, WR_TERM))
        state["votedFor"] = as_int32(first_int(fields, WR_VOTED_FOR))
    elif kind == TYPE_APPEND:
        state["nlogs"] += entries
    elif kind == TYPE_TRUNCATE_APPEND:
        # first_index 及其之后的日志被删掉，再接上 entries
        keep = as_int32(first_int(fields, WR_FIRST_INDEX)) - state["snapIdx"] - 1
        if keep < 0:
            raise ValueError("TRUNCATE_APPEND 的 first_index 落在快照点之前")
        state["nlogs"] = keep + entries
    elif kind == TYPE_VOTERS:
        # 成员变更生效：整份替换成员表
        state["voters"] = as_int32_list(fields.get(WR_VOTERS, []))
    else:
        raise ValueError("未知的记录类型 %d" % kind)


def replay(wal, first_seq, state):
    """回放一个 WAL 段，返回 (回放的记录数, 末尾读不出来的字节数)。
    末尾读不出来是正常现象：节点正在写最后一条记录时恰好被读到。节点重启时同样在这里停下、把尾巴截掉"""
    pos, seq, count = 0, first_seq, 0
    while pos < len(wal):
        if pos + 8 > len(wal):
            break
        length, crc = struct.unpack_from(">II", wal, pos)
        body = wal[pos + 8:pos + 8 + length]
        if length == 0 or length > MAX_RECORD_BYTES or len(body) != length:
            break
        if zlib.crc32(body) & 0xFFFFFFFF != crc:
            break
        try:
            fields = decode(body)
            if first_int(fields, WR_SEQ) != seq:
                break
            apply_record(fields, state)
        except ValueError:
            break
        seq += 1
        count += 1
        pos += 8 + length
    return count, len(wal) - pos


def parse(path):
    """解析一个节点（给出它的 persist{me}.txt 路径），返回状态字典"""
    base = path[:-len(".txt")]
    node = path[len("persist"):-len(".txt")]  # 节点号的文本（路径是 .../persist{me}.txt）
    state = {"term": 0, "votedFor": -1, "snapIdx": 0, "snapTerm": 0, "nlogs": 0, "node": node,
             # 成员表（升序）。空列表 = 状态里没有成员表（加成员变更之前留下的文件），也就是全部节点都是成员
             "voters": []}
    file_size = raftstate = snapshot = 0
    segment, next_seq = 0, 1
    try:
        with open(path, "rb") as f:
            cp = f.read()
    except FileNotFoundError:
        cp = None  # 还没做过快照：没有 checkpoint，全部状态在第 0 段 WAL 里
    if cp is not None:
        if len(cp) < 12 or cp[:4] != CHECKPOINT_MAGIC:
            # 旧版本的文件不是这个格式，节点启动时也会拒绝（Persister::Recover）
            raise ValueError("%s 不是 KVCP 格式的 checkpoint（%d 字节）" % (path, len(cp)))
        body_end = len(cp) - 4  # 最后 4 字节是前面全部内容的 crc32
        if zlib.crc32(cp[:body_end]) != struct.unpack("<I", cp[body_end:])[0]:
            raise ValueError("%s 的 checkpoint 校验和对不上（文件被截短或改坏了；节点也会拒绝启动）" % path)
        n = struct.unpack("<I", cp[4:8])[0]
        if n > body_end - 8:
            raise ValueError("%s 的 RaftState 长度 %d 超过文件大小 %d" % (path, n, len(cp)))
        fields = decode(cp[8:8 + n])
        state["term"] = as_int32(first_int(fields, RS_TERM))
        state["votedFor"] = as_int32(first_int(fields, RS_VOTED_FOR))
        state["snapIdx"] = as_int32(first_int(fields, RS_SNAP_IDX))
        state["snapTerm"] = as_int32(first_int(fields, RS_SNAP_TERM))
        state["nlogs"] = len(fields.get(RS_LOGS, []))
        state["voters"] = as_int32_list(fields.get(RS_VOTERS, []))
        segment = first_int(fields, RS_SEGMENT)
        next_seq = first_int(fields, RS_LAST_SEQ) + 1
        file_size, raftstate, snapshot = len(cp), n, body_end - 8 - n
    try:
        with open("%s.wal.%d" % (base, segment), "rb") as f:
            wal = f.read()
    except FileNotFoundError:
        wal = b""
    records, torn = replay(wal, next_seq, state)
    state.update({"file": file_size, "raftstate": raftstate, "snapshot": snapshot, "wal": len(wal),
                  "walSegment": segment, "walRecords": records, "walTorn": torn,
                  "lastIdx": state["snapIdx"] + state["nlogs"]})
    return state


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
    # 已经被摘出成员表的节点不参与判定：它的文件里记着最新的成员表，自己不在里面就不算。
    #（没有成员表的老文件、以及和多数派断了联系的节点照旧算，后者用 --live 排除）
    rows = [r for r in rows if not r["voters"] or int(r["node"]) in r["voters"]]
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
    # 一致性只看最后日志下标(snapIdx+nlogs): KvServer 每应用一条日志就比较一次已落盘的 raft 状态大小
    # (src/raftCore/kvServer.cpp 的 IfNeedToSendSnapShotCommand, 调用点在 GetCommandFromRaft 函数体内),
    # 该大小含已收到但还没应用的日志, 各节点越阈值截快照的下标会差几条而数据一致, 故快照点只作信息打印
    lasts = sorted(set(int(r["lastIdx"]) for r in rows))
    snaps = sorted(set((int(r["snapIdx"]), int(r["snapshot"])) for r in rows))
    print("SAME(lastIdx)=%s lastIdx=%s   INFO(snapshot)=%s" % (len(lasts) == 1, lasts, snaps))
else:
    for p, r in zip(paths, rows):
        print("%-14s file=%-8d raftstate=%-8d snapshot=%-8d wal=%-8d | term=%s votedFor=%s snapIdx=%s snapTerm=%s nlogs=%s lastIdx=%s voters=%s" % (
            p, r["file"], r["raftstate"], r["snapshot"], r["wal"], r["term"], r["votedFor"], r["snapIdx"], r["snapTerm"],
            r["nlogs"], r["lastIdx"], ",".join(str(v) for v in r["voters"]) or "-"))
