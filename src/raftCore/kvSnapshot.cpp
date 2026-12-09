//
//
#include "kvSnapshot.h"

#include <algorithm>

#include "util.h"

namespace kvSnapshot {

std::string Encode(const std::vector<std::pair<std::string, std::string>> &sortedKv,
                   const std::unordered_map<std::string, int> &lastRequestId) {
  myAssert(std::is_sorted(sortedKv.begin(), sortedKv.end(),
                          [](const auto &a, const auto &b) { return a.first < b.first; }),
           "[kvSnapshot::Encode] kv 没有按 key 升序排列");
  raftPersistProctoc::KvSnapshot snapshot;
  for (const auto &item : sortedKv) {
    auto *entry = snapshot.add_entries();
    entry->set_key(item.first);
    entry->set_value(item.second);
  }
  for (const auto &item : lastRequestId) {
    (*snapshot.mutable_last_request_id())[item.first] = item.second;
  }
  return snapshot.SerializeAsString();
}

Decoded Decode(const std::string &bytes) {
  raftPersistProctoc::KvSnapshot snapshot;
  myAssert(snapshot.ParseFromString(bytes), "[kvSnapshot::Decode] 状态机快照解析失败");
  Decoded decoded;
  decoded.kv.reserve(snapshot.entries_size());
  for (const auto &entry : snapshot.entries()) {
    decoded.kv.emplace_back(entry.key(), entry.value());
  }
  for (const auto &item : snapshot.last_request_id()) {
    decoded.lastRequestId[item.first] = item.second;
  }
  return decoded;
}

}  // namespace kvSnapshot
