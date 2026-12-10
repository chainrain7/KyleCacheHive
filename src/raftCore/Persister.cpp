//
//
#include "Persister.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <boost/crc.hpp>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace {

constexpr char kCheckpointMagic[4] = {'K', 'V', 'C', 'P'};

// 单条 WAL 记录 body 的大小上限。只用来识别损坏的长度字段（文件剩余部分不足这个长度就当记录不完整），
// 取一个远大于实际可能出现的值：一次 AppendEntries 最多带 MaxEntriesPerAppendEntries(256) 条日志
constexpr uint64_t kMaxRecordBytes = 1ull << 30;

// 持久化出错、进程主动终止时的退出码（区别于断言失败的 1 和被信号杀掉的情况）
constexpr int kFatalExitCode = 70;

void PutBE32(std::string* out, uint32_t value) {
  char buf[4];
  buf[0] = static_cast<char>((value >> 24) & 0xff);
  buf[1] = static_cast<char>((value >> 16) & 0xff);
  buf[2] = static_cast<char>((value >> 8) & 0xff);
  buf[3] = static_cast<char>(value & 0xff);
  out->append(buf, 4);
}

uint32_t GetBE32(const char* p) {
  return (static_cast<uint32_t>(static_cast<unsigned char>(p[0])) << 24) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[1])) << 16) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[2])) << 8) | static_cast<unsigned char>(p[3]);
}

void PutLE32(std::string* out, uint32_t value) {
  char buf[4];
  buf[0] = static_cast<char>(value & 0xff);
  buf[1] = static_cast<char>((value >> 8) & 0xff);
  buf[2] = static_cast<char>((value >> 16) & 0xff);
  buf[3] = static_cast<char>((value >> 24) & 0xff);
  out->append(buf, 4);
}

uint32_t GetLE32(const char* p) {
  return static_cast<unsigned char>(p[0]) | (static_cast<uint32_t>(static_cast<unsigned char>(p[1])) << 8) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[2])) << 16) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[3])) << 24);
}

uint32_t Crc32(const char* data, size_t len) {
  boost::crc_32_type crc;
  crc.process_bytes(data, len);
  return crc.checksum();
}

std::string SegmentName(const std::string& base, uint64_t segment) { return base + ".wal." + std::to_string(segment); }

bool WriteAll(int fd, const char* data, size_t size) {
  size_t written = 0;
  while (written < size) {
    ssize_t n = ::write(fd, data + written, size - written);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (n == 0) {
      errno = EIO;
      return false;
    }
    written += static_cast<size_t>(n);
  }
  return true;
}

// fsync 持久化文件所在的目录：新建文件、rename 之后目录项要落盘，否则机器掉电后文件可能不存在或者名字回退
bool FsyncDir(const std::string& dir) {
  int dirFd = ::open(dir.empty() ? "." : dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dirFd < 0) {
    return false;
  }
  const bool ok = ::fsync(dirFd) == 0;
  ::close(dirFd);
  return ok;
}

// 整个文件读进 out。文件不存在返回 false 且 errno == ENOENT；读出错也返回 false
bool ReadWholeFile(const std::string& fileName, std::string* out) {
  int fd = ::open(fileName.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return false;
  }
  out->clear();
  char buf[1 << 16];
  for (;;) {
    ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      ::close(fd);
      return false;
    }
    if (n == 0) {
      break;
    }
    out->append(buf, static_cast<size_t>(n));
  }
  ::close(fd);
  return true;
}

// checkpoint 文件：magic "KVCP" + [4B 小端 RaftState 长度] + RaftState + 快照 + [4B 小端 crc32]，
// 最后的 crc32 覆盖它之前的全部字节。
// 快照有多长没有记在文件里（就是"总长减去其余部分"），所以必须有校验和：文件被截短之后，RaftState 靠长度前缀
// 照样读得出来，快照却静默地少了一截，节点会带着残缺的状态机照常启动。WAL 的每条记录都有 crc，checkpoint 也一样要
// 解析不了时 *error 带回给人看的原因
bool DecodeCheckpoint(const std::string& raw, raftPersistProctoc::RaftState* state, std::string* snapshot,
                      int64_t* stateBytes, std::string* error) {
  constexpr size_t kHeaderBytes = 8;   // magic + RaftState 长度
  constexpr size_t kTrailerBytes = 4;  // crc32
  if (raw.size() < kHeaderBytes + kTrailerBytes || !std::equal(kCheckpointMagic, kCheckpointMagic + 4, raw.data())) {
    *error = "内容无法识别（大小 " + std::to_string(raw.size()) + " 字节）";
    return false;
  }
  const size_t bodyEnd = raw.size() - kTrailerBytes;
  if (Crc32(raw.data(), bodyEnd) != GetLE32(raw.data() + bodyEnd)) {
    *error = "校验和对不上（文件被截短或者改坏了）";
    return false;
  }
  const uint32_t len = GetLE32(raw.data() + 4);
  if (len > bodyEnd - kHeaderBytes) {
    // 校验和是对的，长度却越界：只可能是写文件的代码有 bug
    *error = "RaftState 的长度字段越界（" + std::to_string(len) + " > " + std::to_string(bodyEnd - kHeaderBytes) + "）";
    return false;
  }
  if (!state->ParseFromArray(raw.data() + kHeaderBytes, static_cast<int>(len))) {
    *error = "RaftState 解析失败（" + std::to_string(len) + " 字节）";
    return false;
  }
  snapshot->assign(raw, kHeaderBytes + len, bodyEnd - kHeaderBytes - len);
  *stateBytes = len;
  return true;
}

// 把一条 WAL 记录作用到 state 上。记录与 state 里的日志接不上时返回 false
bool ApplyRecord(const raftPersistProctoc::WalRecord& record, raftPersistProctoc::RaftState* state) {
  const int lastLogIndex = state->last_snapshot_include_index() + state->logs_size();
  switch (record.type()) {
    case raftPersistProctoc::WalRecord::TERM_VOTE:
      state->set_current_term(record.term());
      state->set_voted_for(record.voted_for());
      return true;
    case raftPersistProctoc::WalRecord::VOTERS:
      // 整份替换成员表
      state->clear_voters();
      for (int voter : record.voters()) {
        state->add_voters(voter);
      }
      return true;
    case raftPersistProctoc::WalRecord::APPEND:
      if (record.entries_size() == 0) {
        return true;
      }
      if (record.first_index() != lastLogIndex + 1) {
        return false;
      }
      for (const auto& entry : record.entries()) {
        *state->add_logs() = entry;
      }
      return true;
    case raftPersistProctoc::WalRecord::TRUNCATE_APPEND: {
      // first_index 必须落在快照点之后（含紧接末尾的位置）
      if (record.first_index() < state->last_snapshot_include_index() + 1 || record.first_index() > lastLogIndex + 1) {
        return false;
      }
      // 保留 first_index 之前的条目，之后的全部删掉
      const int keep = record.first_index() - state->last_snapshot_include_index() - 1;
      state->mutable_logs()->DeleteSubrange(keep, state->logs_size() - keep);
      for (const auto& entry : record.entries()) {
        *state->add_logs() = entry;
      }
      return true;
    }
    default:
      return false;
  }
}

// 回放一个 WAL 段的原始内容。从 firstSeq 起按序号逐条校验并作用到 state 上；
// 遇到读不出来（长度/crc/序号/内容任一不对）的记录就停在那里。
// lastSeq：最后一个成功回放的记录序号；validBytes：成功回放的部分在文件里的字节数
// 返回 false 表示文件里有读不出来的记录
bool ReplaySegment(const std::string& raw, uint64_t firstSeq, raftPersistProctoc::RaftState* state, uint64_t* lastSeq,
                   size_t* validBytes) {
  size_t off = 0;
  uint64_t expected = firstSeq;
  while (off < raw.size()) {
    // 记录头都不完整：写到一半崩溃留下的
    if (raw.size() - off < 8) {
      break;
    }
    const uint32_t len = GetBE32(raw.data() + off);
    const uint32_t crc = GetBE32(raw.data() + off + 4);
    if (len == 0 || len > kMaxRecordBytes || len > raw.size() - off - 8) {
      break;
    }
    const char* body = raw.data() + off + 8;
    raftPersistProctoc::WalRecord record;
    if (Crc32(body, len) != crc || !record.ParseFromArray(body, static_cast<int>(len)) || record.seq() != expected ||
        !ApplyRecord(record, state)) {
      break;
    }
    expected = record.seq() + 1;
    off += 8 + len;
  }
  *lastSeq = expected - 1;
  *validBytes = off;
  return off == raw.size();
}

// 列出 dir 目录下 base.wal.* 里段号不是 segment 的文件名（不带目录）
std::vector<std::string> ListOtherSegments(const std::string& dir, const std::string& base, uint64_t segment) {
  const std::string prefix = base + ".wal.";
  const std::string keep = prefix + std::to_string(segment);
  std::vector<std::string> names;
  DIR* dirp = ::opendir(dir.empty() ? "." : dir.c_str());
  if (dirp == nullptr) {
    return names;
  }
  while (dirent* entry = ::readdir(dirp)) {
    const std::string name = entry->d_name;
    if (name.size() > prefix.size() && name.compare(0, prefix.size(), prefix) == 0 && name != keep) {
      names.push_back(name);
    }
  }
  ::closedir(dirp);
  return names;
}

}  // namespace

std::string Persister::Path(const std::string& name) const { return m_dir.empty() ? name : m_dir + "/" + name; }

std::string Persister::WalName(uint64_t segment) const { return Path(SegmentName(m_base, segment)); }

void Persister::ParseFsyncPolicy(FsyncMode* mode, int* intervalMs) {
  *mode = FsyncMode::kAlways;
  *intervalMs = 10;
  const char* env = ::getenv("KVRAFT_FSYNC");
  if (env == nullptr || *env == '\0') {
    return;
  }
  const std::string value(env);
  if (value == "always") {
    return;
  }
  if (value == "never") {
    *mode = FsyncMode::kNever;
    return;
  }
  if (value == "interval") {
    *mode = FsyncMode::kInterval;
    return;
  }
  if (value.compare(0, 9, "interval=") == 0) {
    char* end = nullptr;
    const long n = std::strtol(value.c_str() + 9, &end, 10);
    if (end != value.c_str() + 9 && *end == '\0' && n >= 1 && n <= 1000) {
      *mode = FsyncMode::kInterval;
      *intervalMs = static_cast<int>(n);
      return;
    }
  }
  std::fprintf(stderr, "[Persister] 环境变量 KVRAFT_FSYNC 的值 \"%s\" 无法识别（可用 always / interval[=N] / never），按 always 处理\n",
               env);
}

Persister::Persister(int me, const std::string& dir)
    : m_dir(dir), m_base("persist" + std::to_string(me)), m_checkpointFileName(m_base + ".txt") {
  ParseFsyncPolicy(&m_fsyncMode, &m_fsyncIntervalMs);
  registerMetrics();  // 要在 Recover 之前：恢复时发现坏尾巴也要计数
  Recover();
  m_writer = std::thread(&Persister::WriterLoop, this);
}

void Persister::registerMetrics() {
  using kvmetrics::GetCounter;
  using kvmetrics::GetGauge;
  using kvmetrics::GetHistogram;
  using kvmetrics::GetLatencyHistogram;
  // 单元测试会在同一个进程里建很多个 Persister，指标名不能带节点号（节点号是进程级标签 node）
  m_metrics.records = GetCounter("persist_wal_records_total");
  m_metrics.batches = GetCounter("persist_wal_batches_total");
  m_metrics.fsyncs = GetCounter("persist_fsync_total");
  m_metrics.checkpoints = GetCounter("persist_checkpoints_total");
  m_metrics.tailsTruncated = GetCounter("persist_wal_tails_truncated_total");
  m_metrics.fsyncSeconds = GetLatencyHistogram("persist_fsync_seconds");
  m_metrics.checkpointSeconds = GetLatencyHistogram("persist_checkpoint_seconds");
  m_metrics.waitDurableSeconds = GetLatencyHistogram("persist_wait_durable_seconds");
  m_metrics.batchRecords = GetHistogram("persist_batch_records", {}, {1, 2, 4, 8, 16, 32, 64, 128, 256});
  m_metrics.raftStateBytes = GetGauge("persist_raft_state_bytes");
  m_metrics.durableSeq = GetGauge("persist_durable_seq");
}

Persister::~Persister() {
  {
    std::lock_guard<std::mutex> lg(m_mutex);
    m_stopping = true;
  }
  m_cv.notify_all();
  if (m_writer.joinable()) {
    m_writer.join();
  }
  if (m_walFd >= 0) {
    ::fsync(m_walFd);
    ::close(m_walFd);
    m_walFd = -1;
  }
}

void Persister::Recover() {
  // ---- checkpoint ----
  // 注意：不能清空已存在的持久化文件，节点重启后全靠它们恢复状态
  const std::string checkpointPath = Path(m_checkpointFileName);
  std::string raw;
  if (::access(checkpointPath.c_str(), F_OK) == 0) {
    std::string snapshot;
    int64_t stateBytes = 0;
    std::string error;
    if (!ReadWholeFile(checkpointPath, &raw)) {
      Fatal("读 checkpoint 文件 " + checkpointPath + " 失败：" + std::strerror(errno));
    }
    if (!DecodeCheckpoint(raw, &m_restoredState, &snapshot, &stateBytes, &error)) {
      // checkpoint 是原子写的（临时文件 + fsync + rename），正常不可能读到写了一半的内容；
      // 读不懂多半是文件被破坏或者旧版本的文件格式（旧格式没有校验和，也在这里被拦下），
      // 宁可拒绝启动也不能当成空状态接着跑（那等于丢掉全部数据）
      Fatal("checkpoint 文件 " + checkpointPath + " 的" + error +
            "。旧版本格式的持久化文件不能直接沿用，请在停掉节点后清掉再启动");
    }
    m_checkpointStateBytes = stateBytes;
    m_snapshot = std::make_shared<const std::string>(std::move(snapshot));
    // 必须在回放 WAL 之前取：回放会把后面的 VOTERS 记录也应用到 m_restoredState 上，那份成员表比这份快照新
    m_snapshotVoters.assign(m_restoredState.voters().begin(), m_restoredState.voters().end());
    m_segment = m_restoredState.wal_segment();
    m_nextSeq = m_restoredState.last_wal_seq() + 1;
  } else {
    // 全新节点：空状态。votedFor 的默认值是 0，必须显式置成 -1（没有投过票）
    m_restoredState = raftPersistProctoc::RaftState();
    m_restoredState.set_voted_for(-1);
    m_snapshot = std::make_shared<const std::string>();
    m_segment = 0;
    m_nextSeq = 1;
  }

  // ---- 回放当前 WAL 段 ----
  const std::string walName = WalName(m_segment);
  raw.clear();
  if (::access(walName.c_str(), F_OK) == 0 && !ReadWholeFile(walName, &raw)) {
    Fatal("读 WAL 文件 " + walName + " 失败：" + std::strerror(errno));
  }
  uint64_t lastSeq = m_nextSeq - 1;
  size_t validBytes = 0;
  if (!raw.empty()) {
    if (!ReplaySegment(raw, m_nextSeq, &m_restoredState, &lastSeq, &validBytes)) {
      // WAL 只追加：读不出来的那条一定是最后一个进程留下的半截记录（写到一半时进程被杀 / 机器掉电）。
      // 它表达的状态从没对外应答过，直接丢掉是安全的。把文件截到这里，新记录从这里接着写
      m_metrics.tailsTruncated->Inc();
      std::fprintf(stderr, "[Persister] %s 的尾部有读不出来的记录（第 %llu 条起，%zu 字节），已截掉\n", walName.c_str(),
                    static_cast<unsigned long long>(lastSeq + 1), raw.size() - validBytes);
      if (::truncate(walName.c_str(), static_cast<off_t>(validBytes)) != 0) {
        Fatal("截断 WAL 文件 " + walName + " 失败：" + std::strerror(errno));
      }
    }
  }
  // 回放出来的记录都已经落盘
  m_nextSeq = lastSeq + 1;
  m_durableSeq = m_writtenSeq = lastSeq;

  // ---- 清理 ----
  // checkpoint 的临时文件：上一个进程在做 checkpoint 时被杀留下的
  ::unlink(Path(m_checkpointFileName + ".tmp").c_str());
  const std::vector<std::string> others = ListOtherSegments(m_dir, m_base, m_segment);
  // checkpoint 不存在却留着别的 WAL 段：说明 checkpoint 文件丢了（它被删掉之前至少已经换过一段）。
  // 只回放第 0 段会丢掉后面的全部数据，拒绝启动
  if (::access(checkpointPath.c_str(), F_OK) != 0 && !others.empty()) {
    Fatal("没有 checkpoint 文件 " + checkpointPath + "，却存在 WAL 段 " + others.front() +
          "：checkpoint 文件可能丢了，只回放第 0 段会丢掉后面的全部数据，拒绝启动");
  }
  for (const std::string& name : others) {
    // 换段时旧段在新 checkpoint 落盘之后才删，进程恰好死在两者之间就会留下旧段。内容已全部在 checkpoint 里
    ::unlink(Path(name).c_str());
  }

  if (!OpenSegment(m_segment)) {
    Fatal("打开 WAL 文件 " + WalName(m_segment) + " 失败：" + std::strerror(errno));
  }
}

bool Persister::OpenSegment(uint64_t segment) {
  const std::string name = WalName(segment);
  int fd = ::open(name.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd < 0) {
    return false;
  }
  struct stat st {};
  if (::fstat(fd, &st) != 0) {
    const int saved = errno;
    ::close(fd);
    errno = saved;
    return false;
  }
  if (!FsyncDir(m_dir)) {
    const int saved = errno;
    ::close(fd);
    errno = saved;
    return false;
  }
  m_walFd = fd;
  m_segment = segment;
  m_walBytesWritten = st.st_size;
  return true;
}

uint64_t Persister::Enqueue(WriteRequest&& request) {
  std::lock_guard<std::mutex> lg(m_mutex);
  // 序号在锁里分配：按入队顺序单调递增，写线程按这个顺序处理。
  // checkpoint 不占序号：它记录的是"排在自己之前的最后一个记录序号"，新段里的记录从下一个序号接着排
  const uint64_t seq = m_nextSeq;
  if (request.kind == WriteRequest::kRecord) {
    request.record.set_seq(seq);
    m_nextSeq = seq + 1;
  } else {
    request.uptoSeq = seq - 1;
  }
  m_queue.push_back(std::move(request));
  m_cv.notify_one();
  return seq;
}

uint64_t Persister::AppendLog(int firstIndex, bool truncate, const std::vector<raftRpcProctoc::LogEntry>& entries) {
  raftPersistProctoc::WalRecord record;
  record.set_type(truncate ? raftPersistProctoc::WalRecord::TRUNCATE_APPEND : raftPersistProctoc::WalRecord::APPEND);
  record.set_first_index(firstIndex);
  for (const auto& entry : entries) {
    *record.add_entries() = entry;
  }
  WriteRequest request;
  request.kind = WriteRequest::kRecord;
  request.record = std::move(record);
  return Enqueue(std::move(request));
}

uint64_t Persister::SaveTermVote(int currentTerm, int votedFor) {
  raftPersistProctoc::WalRecord record;
  record.set_type(raftPersistProctoc::WalRecord::TERM_VOTE);
  record.set_term(currentTerm);
  record.set_voted_for(votedFor);
  WriteRequest request;
  request.kind = WriteRequest::kRecord;
  request.record = std::move(record);
  return Enqueue(std::move(request));
}

uint64_t Persister::SaveVoters(const std::vector<int>& voters) {
  raftPersistProctoc::WalRecord record;
  record.set_type(raftPersistProctoc::WalRecord::VOTERS);
  for (int voter : voters) {
    record.add_voters(voter);
  }
  WriteRequest request;
  request.kind = WriteRequest::kRecord;
  request.record = std::move(record);
  return Enqueue(std::move(request));
}

void Persister::SaveCheckpoint(const raftPersistProctoc::RaftState& state, std::string snapshot) {
  WriteRequest request;
  request.kind = WriteRequest::kCheckpoint;
  request.checkpointState = state;
  // 快照只留一份：队列里的请求和 m_snapshot 共享它。m_snapshot 要在返回之前就更新好——
  // leader 给落后节点发快照时读的就是它，要和 raft 层的快照边界（已经更新了）对得上
  request.snapshot = std::make_shared<const std::string>(std::move(snapshot));
  {
    std::lock_guard<std::mutex> lg(m_mutex);
    m_snapshot = request.snapshot;
    m_snapshotVoters.assign(request.checkpointState.voters().begin(), request.checkpointState.voters().end());
  }
  Enqueue(std::move(request));
}

bool Persister::WaitDurable(uint64_t seq, int timeoutMs) {
  const auto start = std::chrono::steady_clock::now();
  std::unique_lock<std::mutex> lk(m_mutex);
  const bool durable =
      m_durableCv.wait_for(lk, std::chrono::milliseconds(timeoutMs), [this, seq]() { return m_durableSeq >= seq; });
  // 通常是"写线程正好在这段时间里刷出去"的等待，写出路径的延迟里它是大头
  m_metrics.waitDurableSeconds->Observe(std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
  return durable;
}

uint64_t Persister::LastDurableSeq() {
  std::lock_guard<std::mutex> lg(m_mutex);
  return m_durableSeq;
}

int64_t Persister::RaftStateBytes() {
  std::lock_guard<std::mutex> lg(m_mutex);
  return m_checkpointStateBytes + m_walBytes;
}

std::shared_ptr<const std::string> Persister::ReadSnapshot(std::vector<int>* voters) {
  std::lock_guard<std::mutex> lg(m_mutex);
  if (voters != nullptr) {
    *voters = m_snapshotVoters;
  }
  return m_snapshot;
}

void Persister::WriterLoop() {
  std::vector<WriteRequest> batch;
  for (;;) {
    // 取一批，遇到 checkpoint 为止（含）。checkpoint 之后的记录属于新的 WAL 段，留给下一批
    {
      std::unique_lock<std::mutex> lk(m_mutex);
      m_cv.wait(lk, [this]() { return m_stopping || !m_queue.empty(); });
      if (m_stopping && m_queue.empty()) {
        break;
      }
      batch.reserve(m_queue.size());
      while (!m_queue.empty()) {
        WriteRequest& front = m_queue.front();
        const bool isCheckpoint = front.kind == WriteRequest::kCheckpoint;
        batch.push_back(std::move(front));
        m_queue.pop_front();
        if (isCheckpoint) {
          break;
        }
      }
    }

    uint64_t maxSeq = 0;
    bool checkpointed = false;
    size_t recordsInBatch = 0;
    for (WriteRequest& request : batch) {
      if (request.kind == WriteRequest::kRecord) {
        if (!WriteRecord(request.record)) {
          Fatal(std::string("写 WAL 失败：") + std::strerror(errno));
        }
        ++recordsInBatch;
        maxSeq = std::max(maxSeq, request.record.seq());
      } else {
        const auto checkpointStart = std::chrono::steady_clock::now();
        if (!WriteCheckpoint(request)) {
          Fatal(std::string("写 checkpoint 失败：") + std::strerror(errno));
        }
        kvmetrics::ObserveSince(m_metrics.checkpointSeconds, checkpointStart);
        m_metrics.checkpoints->Inc();
        maxSeq = std::max(maxSeq, request.uptoSeq);
        checkpointed = true;
      }
    }
    batch.clear();
    m_metrics.records->Add(recordsInBatch);
    if (recordsInBatch > 0) {
      m_metrics.batchRecords->Observe(static_cast<double>(recordsInBatch));
    }
    {
      std::lock_guard<std::mutex> lg(m_mutex);
      m_writtenSeq = std::max(m_writtenSeq, maxSeq);
    }
    if (checkpointed) {
      NotifyDurable();
      continue;  // WriteCheckpoint 里已经 fsync 过，并且把 uptoSeq 之前的记录都标成已落盘
    }
    if (m_fsyncMode == FsyncMode::kInterval) {
      // 后面还有请求在排队，且距上次 fsync 不到一个间隔：先不 fsync，继续写，攒到下一个间隔一次刷出去
      std::lock_guard<std::mutex> lg(m_mutex);
      if (!m_queue.empty() &&
          std::chrono::steady_clock::now() - m_lastFsyncTime < std::chrono::milliseconds(m_fsyncIntervalMs)) {
        continue;
      }
    }
    SyncWAL();
    NotifyDurable();
  }
  // 退出前把已经 write 但还没 fsync 的刷出去
  SyncWAL();
}

void Persister::NotifyDurable() {
  if (m_onDurable) {
    m_onDurable();
  }
}

bool Persister::WriteRecord(const raftPersistProctoc::WalRecord& record) {
  std::string body;
  if (!record.SerializeToString(&body)) {
    errno = EINVAL;
    return false;
  }
  std::string frame;
  frame.reserve(8 + body.size());
  PutBE32(&frame, static_cast<uint32_t>(body.size()));
  PutBE32(&frame, Crc32(body.data(), body.size()));
  frame += body;
  if (!WriteAll(m_walFd, frame.data(), frame.size())) {
    return false;
  }
  m_walBytesWritten += static_cast<int64_t>(frame.size());
  return true;
}

bool Persister::WriteCheckpoint(const WriteRequest& request) {
  raftPersistProctoc::RaftState state = request.checkpointState;  // 这个 checkpoint 之后的记录从新的一段开始写
  state.set_wal_segment(m_segment + 1);
  state.set_last_wal_seq(request.uptoSeq);
  std::string body;
  if (!state.SerializeToString(&body)) {
    errno = EINVAL;
    return false;
  }
  std::string file;
  file.reserve(12 + body.size() + request.snapshot->size());
  file.append(kCheckpointMagic, 4);
  PutLE32(&file, static_cast<uint32_t>(body.size()));
  file += body;
  file += *request.snapshot;
  PutLE32(&file, Crc32(file.data(), file.size()));

  // 原子落盘：写临时文件 -> fsync -> rename -> fsync 目录。
  // 崩溃时要么是旧 checkpoint、要么是完整的新 checkpoint；raftstate 和快照在同一个文件里，永远是配对的
  const std::string tmpName = Path(m_checkpointFileName + ".tmp");
  const std::string checkpointPath = Path(m_checkpointFileName);
  const int fd = ::open(tmpName.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) {
    return false;
  }
  bool ok = WriteAll(fd, file.data(), file.size()) && ::fsync(fd) == 0;
  const int saved = errno;
  ::close(fd);
  errno = saved;
  if (ok) {
    ok = ::rename(tmpName.c_str(), checkpointPath.c_str()) == 0 && FsyncDir(m_dir);
  }

  // 新 checkpoint 已经落盘：换到新的一段，之后再把旧段删掉（顺序不能反：新段建好之前删旧段，
  // 中间崩溃的话 checkpoint 指向的段还不存在）
  if (ok) {
    const uint64_t oldSegment = m_segment;
    ::close(m_walFd);
    m_walFd = -1;
    m_walBytesWritten = 0;
    ok = OpenSegment(m_segment + 1);
    if (ok) {
      ::unlink(WalName(oldSegment).c_str());
    }
  }
  if (!ok) {
    return false;
  }

  {
    std::lock_guard<std::mutex> lg(m_mutex);
    m_checkpointStateBytes = static_cast<int64_t>(body.size());
    m_walBytes = 0;
  }
  // checkpoint 里包含 uptoSeq 及之前全部记录的状态，它们不用再等 WAL 的 fsync
  MarkDurable(request.uptoSeq);
  return true;
}

void Persister::SyncWAL() {
  // fsync 可能要等几毫秒，不能拿着 m_mutex 做：raft 线程是持着 raft 锁来 AppendLog 的，
  // 这里占着锁会让它们连 raft 锁一起卡在落盘上
  uint64_t seq = 0;
  {
    std::lock_guard<std::mutex> lg(m_mutex);
    if (m_writtenSeq <= m_durableSeq) {
      return;
    }
    seq = m_writtenSeq;
  }
  // never：数据已经交给内核的页缓存，进程崩溃不丢，直接当它落盘了
  const auto fsyncStart = std::chrono::steady_clock::now();
  if (m_fsyncMode != FsyncMode::kNever && ::fsync(m_walFd) != 0) {
    Fatal(std::string("fsync WAL 失败：") + std::strerror(errno));
  }
  m_lastFsyncTime = std::chrono::steady_clock::now();
  m_metrics.batches->Inc();
  if (m_fsyncMode != FsyncMode::kNever) {
    m_metrics.fsyncs->Inc();
    m_metrics.fsyncSeconds->Observe(std::chrono::duration<double>(m_lastFsyncTime - fsyncStart).count());
  }
  MarkDurable(seq);
}

void Persister::MarkDurable(uint64_t seq) {
  std::lock_guard<std::mutex> lg(m_mutex);
  if (seq > m_durableSeq) {
    m_durableSeq = seq;
    m_walBytes = m_walBytesWritten;
    // 这两个值都归 m_mutex 保护，在这里顺手更新量表
    m_metrics.raftStateBytes->Set(m_checkpointStateBytes + m_walBytes);
    m_metrics.durableSeq->Set(static_cast<int64_t>(seq));
    m_durableCv.notify_all();
  }
}

[[noreturn]] void Persister::Fatal(const std::string& what) {
  // 落盘出问题的节点不能继续对外服务：那等于把没落盘的数据当成"已经落盘"去应答，Raft 的安全性就没了。
  // 只终止本节点，不删任何文件，现场留给人处理。
  // 用 _Exit 而不是 abort：这是环境/磁盘的问题，不是内存错误，不需要 core；
  // 退出码统一成 kFatalExitCode，外面（启动脚本、监管程序）好把它和断言失败、被信号杀死区分开
  kvlog::Flush();  // 之前的日志还在后台线程的队列里：先写出去，这条出错原因才排在它们后面
  std::fprintf(stderr, "\n[Persister] %s\n[Persister] 进程终止（退出码 %d）\n", what.c_str(), kFatalExitCode);
  std::fflush(stderr);
  std::_Exit(kFatalExitCode);
}
