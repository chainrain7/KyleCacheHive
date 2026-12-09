//
//

#ifndef SKIP_LIST_ON_RAFT_KVSNAPSHOT_H
#define SKIP_LIST_ON_RAFT_KVSNAPSHOT_H

#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "persist.pb.h"

// KV 层状态机快照的字节（Raft::Snapshot / InstallSnapshot 里 snapshot 参数的内容）怎么编码、解码。
// 格式是 persist.proto 的 KvSnapshot：全部 kv（按 key 升序）+ 各客户端最后处理到的 request_id（去重表）。
// 做成自由函数而不放在 KvServer 的成员函数里：不用构造 KvServer（要起 RPC、等集群）就能编解码，单元测试直接测
namespace kvSnapshot {

// 编码一份快照。sortedKv 必须按 key 升序（跳表的 for_each 就是升序给出的），否则断言失败。
// 注意编码结果不保证逐字节可重现：去重表是无序容器，protobuf 的 map 字段按它内部迭代的顺序输出，
// 内容相同的两份快照可能编出不同的字节。要比较快照，解码之后比内容
std::string Encode(const std::vector<std::pair<std::string, std::string>> &sortedKv,
                   const std::unordered_map<std::string, int> &lastRequestId);

struct Decoded {
  std::vector<std::pair<std::string, std::string>> kv;  // 按 key 升序
  std::unordered_map<std::string, int> lastRequestId;
};

// 解码一份快照。字节不是合法的 KvSnapshot 时断言失败：快照只可能是程序自己写出去的（本节点的 checkpoint、
// leader 的 checkpoint），解不开说明文件坏了，不能当成空快照装进状态机
Decoded Decode(const std::string &bytes);

}  // namespace kvSnapshot

#endif  // SKIP_LIST_ON_RAFT_KVSNAPSHOT_H
