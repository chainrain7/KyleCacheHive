//
// 网络分区安全测试（配合 RPC 故障注入，规则文件由环境变量 KVRAFT_FAULT_FILE 指定，见 src/rpc/include/rprintfault.h）
//
// 第一阶段：./kvPartitionTest -f test.conf -r fault.conf -l <当前 leader 的节点号>
//   1. 经 leader 写入 partkey=v1（全集群提交）
//   2. 用故障规则隔离 leader：它发出的请求全部丢弃，另外两个节点发给它的请求也全部丢弃
//      （测试客户端发给它的请求不受影响——要验证的正是"能连上旧 leader 的客户端拿不到旧值"）；
//      隔离后立刻向它发 3 个并发写请求：被隔离的 leader 还以为自己是 leader，会把它们记进自己的日志，
//      这 3 条永远提交不了，而且比新 leader 之后产生的日志更长——专门用来暴露"冲突日志没删干净"的问题
//   3. 在另外两个节点上找到新 leader，请它提交 partkey=v2
//   4. 隔离仍然有效时直接向旧 leader发读请求：此时 v2 已经提交，读必须失败——返回任何值都是违规
//      （返回 v1 是读到已被覆盖的旧值，返回 v2 则说明它其实还通着）；3 个写请求也必须都没有返回 OK
//   5. 解除对旧 leader 的隔离；同时让另一个 follower 发不出请求，保证之后杀掉新 leader 时只有旧 leader 能当选
//      输出 [PARTITION] new_leader=nodeX，由 scripts/regress.sh 杀掉它
// 第二阶段：./kvPartitionTest -f test.conf -c v2
//   经 Clerk 读 partkey，必须等于 v2。此时 leader 是恢复连通之后的旧 leader：
//   它日志里那 3 条没提交的写入必须已经被新 leader 的日志覆盖，状态机里只能是 v2
//  （如果旧实现在空心跳时把残留条目当成已提交去应用，这里会读到 stale-2）
//
#include <getopt.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "clerk.h"
#include "raftServerRpcUtil.h"
#include "util.h"

namespace {

constexpr const char *kKey = "partkey";
constexpr const char *kV1 = "v1";
constexpr const char *kV2 = "v2";

struct NodeAddr {
  std::string ip;
  short port;
};

std::vector<NodeAddr> LoadNodes(const std::string &configFile) {
  MprpcConfig config;
  config.LoadConfigFile(configFile.c_str());
  std::vector<NodeAddr> nodes;
  for (int i = 0;; ++i) {
    const std::string node = "node" + std::to_string(i);
    const std::string ip = config.Load(node + "ip");
    const std::string port = config.Load(node + "port");
    if (ip.empty()) {
      break;
    }
    nodes.push_back(NodeAddr{ip, static_cast<short>(atoi(port.c_str()))});
  }
  return nodes;
}

// 规则文件用"写临时文件 + rename"整体替换：节点上的故障表会不时读这个文件，不能让它读到写了一半的内容
void WriteFaultFile(const std::string &path, const std::string &content) {
  const std::string tmp = path + ".tmp";
  std::ofstream out(tmp, std::ios::trunc);
  out << content;
  out.close();
  if (rename(tmp.c_str(), path.c_str()) != 0) {
    std::perror("rename fault file");
    std::exit(2);
  }
}

enum ProbeResult { kOk = 0, kWrongLeader = 1, kRpcFailed = 2, kOther = 3 };

// 直接向指定节点发一次 Get / Put，不经 Clerk 的"换节点重试"
ProbeResult PinnedGet(const NodeAddr &addr, const std::string &key, std::string *value) {
  raftServerRpcUtil rpc(addr.ip, addr.port);
  raftKVRpcProctoc::GetArgs args;
  args.set_key(key);
  args.set_clientid("kvPartitionTest-reader");
  args.set_requestid(1);
  raftKVRpcProctoc::GetReply reply;
  if (!rpc.Get(&args, &reply)) {
    return kRpcFailed;
  }
  if (reply.err() == OK) {
    *value = reply.value();
    return kOk;
  }
  if (reply.err() == ErrWrongLeader) {
    return kWrongLeader;
  }
  return kOther;
}

ProbeResult PinnedPut(const NodeAddr &addr, const std::string &key, const std::string &value, int requestId) {
  raftServerRpcUtil rpc(addr.ip, addr.port);
  raftKVRpcProctoc::PutAppendArgs args;
  args.set_key(key);
  args.set_value(value);
  args.set_op("Put");
  args.set_clientid("kvPartitionTest-writer");
  args.set_requestid(requestId);
  raftKVRpcProctoc::PutAppendReply reply;
  if (!rpc.PutAppend(&args, &reply)) {
    return kRpcFailed;
  }
  if (reply.err() == OK) {
    return kOk;
  }
  if (reply.err() == ErrWrongLeader) {
    return kWrongLeader;
  }
  return kOther;
}

const char *NameOf(ProbeResult r) {
  switch (r) {
    case kOk:
      return "OK";
    case kWrongLeader:
      return "ErrWrongLeader";
    case kRpcFailed:
      return "RpcFailed";
    default:
      return "Other";
  }
}

int Usage(const char *argv0) {
  std::printf("usage: %s -f test.conf -r fault.conf -l <leader node id>\n", argv0);
  std::printf("       %s -f test.conf -c <expected value of partkey>\n", argv0);
  return 2;
}

}  // namespace

int main(int argc, char **argv) {
  std::string configFile = "test.conf", faultFile, checkValue;
  int oldLeader = -1;
  int opt = 0;
  while ((opt = getopt(argc, argv, "f:r:l:c:")) != -1) {
    switch (opt) {
      case 'f':
        configFile = optarg;
        break;
      case 'r':
        faultFile = optarg;
        break;
      case 'l':
        oldLeader = atoi(optarg);
        break;
      case 'c':
        checkValue = optarg;
        break;
      default:
        return Usage(argv[0]);
    }
  }

  // 第二阶段：经 Clerk 读回
  if (!checkValue.empty()) {
    Clerk clerk;
    clerk.Init(configFile);
    const std::string got = clerk.Get(kKey);
    const bool pass = (got == checkValue);
    std::printf("[PARTITION] %s (%s = %s, expect %s)\n", pass ? "PASS" : "FAIL", kKey, got.c_str(),
                checkValue.c_str());
    return pass ? 0 : 1;
  }

  const std::vector<NodeAddr> nodes = LoadNodes(configFile);
  if (nodes.size() != 3 || oldLeader < 0 || oldLeader >= 3 || faultFile.empty()) {
    std::printf("[PARTITION] FAIL 参数不对：节点数 %zu，旧 leader=%d，规则文件=%s\n", nodes.size(), oldLeader,
                faultFile.c_str());
    return Usage(argv[0]);
  }
  int other[2] = {-1, -1};
  for (int i = 0, n = 0; i < 3; ++i) {
    if (i != oldLeader) {
      other[n++] = i;
    }
  }
  std::printf("[PARTITION] old_leader=node%d\n", oldLeader);
  std::fflush(stdout);

  // 1. 写入 v1，等另外两个节点也应用（两轮心跳的时间）
  Clerk clerk;
  clerk.Init(configFile);
  clerk.Put(kKey, kV1);
  usleep(300 * 1000);

  // 2. 隔离旧 leader：它发出的请求全部丢弃；另外两个节点发给它的请求也全部丢弃（按请求头里的 caller_port 识别）。
  // 测试客户端没有监听端口（caller_port=0），不受 in 规则影响，仍然连得上旧 leader
  std::string isolateRules = "# isolate old leader (other nodes only; test client can still reach it)\n" +
                             std::to_string(nodes[oldLeader].port) + " out drop * 100\n";
  for (int n = 0; n < 2; ++n) {
    isolateRules += std::to_string(nodes[oldLeader].port) + " in drop " + std::to_string(nodes[other[n]].port) + " 100\n";
  }
  WriteFaultFile(faultFile, isolateRules);
  usleep(150 * 1000);  // 等规则生效（节点最多 100ms 检查一次规则文件）

  // 给旧 leader 发 3 个并发写请求（各走一条连接）。新 leader 之后只会多出 no-op 和 v2 两条日志，
  // 所以旧 leader 的日志一定比新 leader 的长：多出的那一条能不能被正确截掉，第二阶段见分晓
  constexpr int kWrites = 3;
  std::atomic<int> writeResults[kWrites];
  std::thread writers[kWrites];
  for (int i = 0; i < kWrites; ++i) {
    writeResults[i] = kOther;
    writers[i] = std::thread([&, i]() {
      writeResults[i] = PinnedPut(nodes[oldLeader], kKey, "stale-" + std::to_string(i), 100 + i);
    });
  }

  // 3. 在另外两个节点上找到新 leader，请它提交 v2
  int newLeader = -1;
  int attempts = 0;
  for (; attempts < 50 && newLeader < 0; ++attempts) {
    for (int n = 0; n < 2; ++n) {
      if (PinnedPut(nodes[other[n]], kKey, kV2, 200 + attempts) == kOk) {
        newLeader = other[n];
        break;
      }
    }
    if (newLeader < 0) {
      usleep(100 * 1000);
    }
  }
  if (newLeader < 0) {
    std::printf("[PARTITION] FAIL 5 秒内另外两个节点没有选出能提交写入的新 leader\n");
    for (auto &w : writers) {
      w.join();
    }
    WriteFaultFile(faultFile, "");
    return 1;
  }
  std::printf("[PARTITION] new_leader=node%d (after %d attempts)\n", newLeader, attempts);
  std::fflush(stdout);

  // 4. 旧 leader 仍被隔离：此时 v2 已提交，它上面的读必须拿不到任何值
  int readCounts[4] = {0, 0, 0, 0};
  std::string leakedValue;
  const int kReads = 12;
  for (int i = 0; i < kReads; ++i) {
    std::string value;
    const ProbeResult r = PinnedGet(nodes[oldLeader], kKey, &value);
    readCounts[r]++;
    if (r == kOk && leakedValue.empty()) {
      leakedValue = value;
    }
    usleep(50 * 1000);
  }
  int writeCounts[4] = {0, 0, 0, 0};
  std::string leakedWrite;
  for (int i = 0; i < kWrites; ++i) {
    writers[i].join();
    writeCounts[writeResults[i]]++;
    if (writeResults[i] == kOk && leakedWrite.empty()) {
      leakedWrite = "stale-" + std::to_string(i);
    }
  }
  // 新 leader 上读回
  std::string onNewLeader;
  const ProbeResult newLeaderRead = PinnedGet(nodes[newLeader], kKey, &onNewLeader);

  // 5. 解除对旧 leader 的隔离；另一个 follower 从此发不出请求（收发不受影响，仍能投票给旧 leader）
  const int lastFollower = (other[0] == newLeader) ? other[1] : other[0];
  WriteFaultFile(faultFile, "# only the old leader may campaign\n" + std::to_string(nodes[lastFollower].port) +
                                " out drop * 100\n");

  std::printf("[PARTITION] old leader while isolated: reads=%d ok=%d wrong_leader=%d rpc_failed=%d other=%d\n", kReads,
              readCounts[kOk], readCounts[kWrongLeader], readCounts[kRpcFailed], readCounts[kOther]);
  std::printf("[PARTITION] old leader while isolated: writes=%d ok=%d wrong_leader=%d rpc_failed=%d other=%d\n", kWrites,
              writeCounts[kOk], writeCounts[kWrongLeader], writeCounts[kRpcFailed], writeCounts[kOther]);
  std::printf("[PARTITION] read on new leader node%d: %s (%s)\n", newLeader, NameOf(newLeaderRead), onNewLeader.c_str());
  std::fflush(stdout);

  int fail = 0;
  if (readCounts[kOk] > 0) {
    fail++;
    std::printf("[PARTITION] 被隔离的旧 leader 在 v2 提交之后仍然返回了读结果 %d 次（例如 %s）——读到旧值\n",
                readCounts[kOk], leakedValue.c_str());
  }
  if (writeCounts[kOk] > 0) {
    fail++;
    std::printf("[PARTITION] 被隔离的旧 leader 对写入 %s 返回了 OK，而这条写入没有提交——丢写\n", leakedWrite.c_str());
  }
  if (newLeaderRead != kOk || onNewLeader != kV2) {
    fail++;
    std::printf("[PARTITION] 新 leader 上读到的不是 %s\n", kV2);
  }
  std::printf("[PARTITION] phase1 %s (%d problems)\n", fail == 0 ? "PASS" : "FAIL", fail);
  return fail == 0 ? 0 : 1;
}
