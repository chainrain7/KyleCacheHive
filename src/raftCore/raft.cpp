#include "raft.h"
#include <cstdlib>
#include <memory>
#include "config.h"
#include "rpcprovider.h"
#include "util.h"

// 返回值：应答之前必须等到落盘的 WAL 记录序号（0 = 不用等），见 raft.h 里 AppendEntries1 的说明
uint64_t Raft::AppendEntries1(const raftRpcProctoc::AppendEntriesArgs* args, raftRpcProctoc::AppendEntriesReply* reply) {
  if (!m_initialized.load(std::memory_order_acquire)) {
    // init() 还没恢复出持久化状态，term 和日志都是未定义值，不能按正常流程处理。
    // 回"连接异常"应答：leader 忽略这一条（见 sendAppendEntries），下个心跳重试
    reply->set_appstate(Disconnected);
    return 0;
  }
  std::lock_guard<std::mutex> locker(m_mtx);
  reply->set_appstate(AppNormal);  // 能接收到代表网络是正常的
  // Your code here (2A, 2B).
  //	不同的人收到AppendEntries的反应是不同的，要注意无论什么时候收到rpc请求和响应都要检查term

  if (args->term() < m_currentTerm) {
    reply->set_success(false);
    reply->set_term(m_currentTerm);
    reply->set_updatenextindex(-100);  // 论文中：让领导人可以及时更新自己
    DPrintf("[func-AppendEntries-rf{%d}] 拒绝了 因为Leader{%d}的term{%d}< rf{%d}.term{%d}\n", m_me, args->leaderid(),
            args->term(), m_me, m_currentTerm);
    return 0;  // 注意从过期的领导人收到消息不要重设定时器
  }
  // 这条请求会改动持久化状态（任期或日志），应答之前要等它落盘，而等落盘会阻塞：
  // 还在网络线程上就先把 handler 转交业务线程池（转交后本函数在线程池里从头重新执行）
  if ((args->term() > m_currentTerm || args->entries_size() > 0) && RpcProvider::DeferToWorkerPool()) {
    return 0;
  }
  uint64_t waitSeq = 0;
  if (args->term() > m_currentTerm) {
    // 三变（身份、任期、投票对象）：防止遗漏，无论什么时候都是这样。
    // 这里设置成 -1 有意义：如果突然宕机然后上线，理论上是可以投票的。
    // 任期变了要落盘：重启之后还按旧任期投票的话，同一任期里就可能投出两张票。
    // 不用返回：接着尝试接收日志。candidate 收到同一任期的 leader 的 AE 也要变成 follower（下面统一置 Follower）；
    // 如果本来就是 follower，term 变了相当于"不言自明"地换了追随的对象，因为原来 leader 的 term 更小，不会再接收它的消息
    waitSeq = becomeFollowerLocked(args->term(), kStepDownHigherTerm);
  }
  myAssert(args->term() == m_currentTerm, format("assert {args.Term == rf.currentTerm} fail"));
  // 如果发生网络分区，那么candidate可能会收到同一个term的leader的消息，要转变为Follower，为了和上面，因此直接写
  m_status = Follower;  // 这里是有必要的，因为如果candidate收到同一个term的leader的AE，需要变成follower
  // term相等
  m_lastResetElectionTime = now();
  // 收到了现任 leader 的消息：之后 minRandomizedElectionTime 之内不响应投票请求（leader 租约读的安全前提）
  m_lastLeaderContact = nowSteady();
  //  DPrintf("[	AppendEntries-func-rf(%v)		] 重置了选举超时定时器\n", rf.me);

  // 不能无脑的从prevlogIndex开始阶段日志，因为rpc可能会延迟，导致发过来的log是很久之前的

  //	那么就比较日志，日志有3种情况
  if (args->prevlogindex() > getLastLogIndex()) {
    reply->set_success(false);
    reply->set_term(m_currentTerm);
    reply->set_updatenextindex(getLastLogIndex() + 1);
    //  DPrintf("[func-AppendEntries-rf{%v}] 拒绝了节点{%v}，因为日志太新,args.PrevLogIndex{%v} >
    //  lastLogIndex{%v}，返回值：{%v}\n", rf.me, args.LeaderId, args.PrevLogIndex, rf.getLastLogIndex(), reply)
    return waitSeq;
  } else if (args->prevlogindex() < m_lastSnapshotIncludeIndex) {
    // 如果prevlogIndex还没有更上快照
    reply->set_success(false);
    reply->set_term(m_currentTerm);
    reply->set_updatenextindex(
        m_lastSnapshotIncludeIndex +
        1);  // todo 如果想直接弄到最新好像不对，因为是从后慢慢往前匹配的，这里不匹配说明后面的都不匹配
    // 注意：这里必须直接 return！原实现漏掉 return 会继续走下面的 matchLog 断言，
    // 断言失败会 std::exit 导致整个节点进程崩溃退出
    //  DPrintf("[func-AppendEntries-rf{%v}] 拒绝了节点{%v}，因为log太老，返回值：{%v}\n", rf.me, args.LeaderId, reply)
    return waitSeq;
  }
  //	本机日志有那么长：先做日志一致性检查，再处理 follower 日志与本次条目的冲突
  // 注意：这里目前当args.PrevLogIndex == rf.lastSnapshotIncludeIndex与不等的时候要分开考虑，可以看看能不能优化这块
  if (matchLog(args->prevlogindex(), args->prevlogterm())) {
    // 按论文 Fig2 的规则处理冲突：找到第一条冲突的条目（下标相同、任期不同），删掉它和它之后的所有日志，
    // 再追加本次带来的条目。
    //（原来是逐条"任期不同就原地覆盖"：本次条目比本地日志短的时候，本地多出来的旧任期条目会留在日志末尾。
    //  那是上一个 leader 没提交成功的写入，按 Raft 的语义必须删除；留着的话最后日志下标和 leader 对不上，
    //  这段残留被覆盖之前，该节点因为日志的任期更旧而选不上 leader）
    // 注意只有真的遇到冲突条目才截断：空心跳（不带条目）的 prevLogIndex 可能远小于本地日志末尾
    //（读请求的确认心跳用的就是快照边界），不能据它截断
    int matched = 0;     // args->entries 里与本地日志一致、不需要改动的前缀长度
    bool conflict = false;
    while (matched < args->entries_size()) {
      const raftRpcProctoc::LogEntry &entry = args->entries(matched);
      if (entry.logindex() > getLastLogIndex()) {
        break;  // 本地日志到此为止，其余条目直接追加
      }
      const raftRpcProctoc::LogEntry &mine = m_logs[getSlicesIndexFromLogIndex(entry.logindex())];
      if (mine.logterm() != entry.logterm()) {
        conflict = true;  // 第一条冲突的条目
        break;
      }
      // 同一下标、同一任期的日志，命令必然相同：一个任期里 leader 在每个下标只会产生一条日志
      myAssert(mine.command() == entry.command(),
               format("[func-AppendEntries-rf{%d}] 两节点 logIndex{%d}、term{%d} 相同，但 command 不同（来自 leader{%d}）",
                      m_me, entry.logindex(), entry.logterm(), args->leaderid()));
      ++matched;
    }
    // 条目与本地日志完全一致（空心跳就是这种情况）：持久化状态没有变化，不用写 WAL，也就不用等落盘
    if (conflict || matched < args->entries_size()) {
      // 第一条冲突条目的下标是 prevLogIndex + matched + 1：删掉它和它之后的全部本地日志；
      // 没有冲突的话，新条目接在本地日志末尾。两种情况日志都从 prevLogIndex + matched + 1 起被改写
      std::vector<raftRpcProctoc::LogEntry> changed;
      for (int i = matched; i < args->entries_size(); ++i) {
        changed.push_back(args->entries(i));
      }
      waitSeq = persistLogAppend(args->prevlogindex() + matched + 1, conflict, changed);
      if (conflict) {
        const int firstChanged = args->prevlogindex() + matched + 1;  // 本地日志从这里起被丢掉
        const int removed = getLastLogIndex() - firstChanged + 1;
        m_metrics.logEntriesDiscarded->Add(static_cast<uint64_t>(removed));
        KVLOG_INFO("raft log truncated after a conflict: me=%d leader=%d term=%d first_removed_index=%d removed=%d", m_me,
                   args->leaderid(), m_currentTerm, firstChanged, removed);
        m_logs.resize(getSlicesIndexFromLogIndex(firstChanged));
      }
      for (raftRpcProctoc::LogEntry& entry : changed) {
        m_logs.push_back(entry);
      }
    }

    // 带来了条目，本地日志就一定覆盖到最后一条：冲突的旧条目已删除、新条目已追加。
    // 只能断言 >=，不能断言相等：条目范围之外的本地日志可能比 leader 发来的这段更长——
    // leader 回缩 nextIndex 之后重传旧区间时，follower 早就有了这些条目（全部匹配、没有冲突），日志长度不变
    myAssert(getLastLogIndex() >= args->prevlogindex() + args->entries_size(),
             format("[func-AppendEntries1-rf{%d}] rf.getLastLogIndex(){%d} != args.PrevLogIndex{%d}+len(args.Entries){%d}",
                    m_me, getLastLogIndex(), args->prevlogindex(), args->entries_size()));
    // if len(args.Entries) > 0 {
    //	fmt.Printf("[func-AppendEntries  rf:{%v}] ] : args.term:%v, rf.term:%v  ,rf.logs的长度：%v\n", rf.me, args.Term,
    // rf.currentTerm, len(rf.logs))
    // }
    if (args->leadercommit() > m_commitIndex) {
      // 提交点最多推进到本次日志匹配检查覆盖到的位置（prevLogIndex + 本次条数），且只前进不后退。
      // 不能用 getLastLogIndex() 当上限：本地日志可能比 leader 的长——上一任 leader 没提交成功的残留条目，
      // 或者本次 AE 之后才对得上的条目，它们的下标虽然 ≤ 本地最后一条，但 leader 并没有通过这一条消息确认过它们。
      //（原实现用 getLastLogIndex()：读请求的确认心跳 prevLogIndex 是快照边界，leaderCommit 却可能很靠前，
      //  follower 只要还留着旧任期的残留条目，提交点就会越过它们，把没提交过的写入应用进状态机）
      m_commitIndex =
          std::max(m_commitIndex, std::min(args->leadercommit(), args->prevlogindex() + args->entries_size()));
      m_commitCv.notify_all();  // 立即唤醒 applier
    }

    // 领导会一次发送完所有的日志
    myAssert(getLastLogIndex() >= m_commitIndex,
             format("[func-AppendEntries1-rf{%d}]  rf.getLastLogIndex{%d} < rf.commitIndex{%d}", m_me,
                    getLastLogIndex(), m_commitIndex));
    reply->set_success(true);
    reply->set_term(m_currentTerm);

    //        DPrintf("[func-AppendEntries-rf{%v}] 接收了来自节点{%v}的log，当前lastLogIndex{%v}，返回值：{%v}\n",
    //        rf.me,
    //                args.LeaderId, rf.getLastLogIndex(), reply)

    // 日志记录落盘之后才能回 success（见 Raft::AppendEntries）：leader 收到 success 就会把这一票算进提交点
    return waitSeq;
  } else {
    // 优化
    // PrevLogIndex 长度合适，但是不匹配，因此往前寻找 矛盾的term的第一个元素
    // 为什么该term的日志都是矛盾的呢？也不一定都是矛盾的，只是这么优化减少rpc而已
    // ？什么时候term会矛盾呢？很多情况，比如leader接收了日志之后马上就崩溃等等
    reply->set_updatenextindex(args->prevlogindex());

    for (int index = args->prevlogindex(); index >= m_lastSnapshotIncludeIndex; --index) {
      if (getLogTermFromLogIndex(index) != getLogTermFromLogIndex(args->prevlogindex())) {
        reply->set_updatenextindex(index + 1);
        break;
      }
    }
    reply->set_success(false);
    reply->set_term(m_currentTerm);
    // 对UpdateNextIndex待优化  todo  找到符合的term的最后一个
    //        DPrintf("[func-AppendEntries-rf{%v}]
    //        拒绝了节点{%v}，因为prevLodIndex{%v}的args.term{%v}不匹配当前节点的logterm{%v}，返回值：{%v}\n",
    //                rf.me, args.LeaderId, args.PrevLogIndex, args.PrevLogTerm,
    //                rf.logs[rf.getSlicesIndexFromLogIndex(args.PrevLogIndex)].LogTerm, reply)
    //        DPrintf("[func-AppendEntries-rf{%v}] 返回值: reply.UpdateNextIndex从{%v}优化到{%v}，优化了{%v}\n", rf.me,
    //                args.PrevLogIndex, reply.UpdateNextIndex, args.PrevLogIndex - reply.UpdateNextIndex) //
    //                很多都是优化了0
    return waitSeq;
  }

  // fmt.Printf("[func-AppendEntries,rf{%v}]:len(rf.logs):%v, rf.commitIndex:%v\n", rf.me, len(rf.logs), rf.commitIndex)
}

void Raft::applierTicker() {
  while (true) {
    std::vector<ApplyMsg> applyMsgs;
    {
      std::unique_lock<std::mutex> lk(m_mtx);
      // commitIndex 推进时被 m_commitCv 唤醒（leaderUpdateCommitIndex notify），
      // 50ms 超时兜底轮询防丢失通知。原来是固定 10ms 轮询：写路径延迟下限被卡住
      m_commitCv.wait_for(lk, std::chrono::milliseconds(50), [this]() { return m_lastApplied < m_commitIndex; });
      if (m_status == Leader) {
        DPrintf("[Raft::applierTicker() - raft{%d}]  m_lastApplied{%d}   m_commitIndex{%d}", m_me, m_lastApplied,
                m_commitIndex);
      }
      applyMsgs = getApplyLogs();
    }
    //使用匿名函数是因为传递管道的时候不用拿锁
    // todo:好像必须拿锁，因为不拿锁的话如果调用多次applyLog函数，可能会导致应用的顺序不一样
    if (!applyMsgs.empty()) {
      DPrintf("[func- Raft::applierTicker()-raft{%d}] 向kvserver報告的applyMsgs長度爲：{%d}", m_me,
              static_cast<int>(applyMsgs.size()));
    }
    for (auto& message : applyMsgs) {
      applyChan->Push(message);
    }
  }
}

// CondInstallSnapshot 已移除：raft 层的 InstallSnapshot RPC 处理器在 push 消息前就完成了
// 日志截断/快照边界更新/落盘，任何基于 raft 状态的二次校验都会因"已应用"而永远拒绝安装。
// "是否安装到状态机"的条件校验属于状态机层，见 KvServer::GetSnapShotFromRaft 对
// m_lastSnapShotRaftLogIndex 水位的检查（6.824 中 condInstallSnapshot 本就是 service 侧方法）。

void Raft::doElection() {
  std::lock_guard<std::mutex> g(m_mtx);

  if (m_status != Leader && isVoterLocked(m_me)) {
    // 不是成员的节点不参选：刚起起来、等着被加进来的节点，和已经被摘掉但进程还在跑的节点。
    //（它要是拿着旧的成员表去拉票，别人也不会投给它：RequestVote1 里只投给成员）
    DPrintf("[       ticker-func-rf(%d)              ]  选举定时器到期且不是leader，先发起预投票 \n", m_me);
    // PreVote：先试探多数派，避免被分区/重启的节点用膨胀 term 扰动集群
    startElectionRound(true);
  }
}

// 调用前必须持有 m_mtx
void Raft::startElectionRound(bool isPreVote) {
  m_status = Candidate;
  uint64_t voteSeq = 0;  // 自己投给自己的那条记录的序号（预投票轮不落盘，为 0）
  if (!isPreVote) {
    // 预投票拿到多数派支持，才真正开始选举：term+1、投自己、落盘
    m_currentTerm += 1;
    m_votedFor = m_me;  //即是自己给自己投，也避免candidate给同辈的candidate投
    // 给自己投的票要先落盘再出去拉票（sendRequestVote 里等）：否则此刻崩溃，重启后不记得投过自己，
    // 同一任期里可能再投给别人，一个任期就选出两个 leader
    voteSeq = persistTermVote();
  }
  std::shared_ptr<int> votedNum = std::make_shared<int>(1);  // 使用 make_shared 函数初始化 !! 亮点
  //	重新设置定时器
  m_lastResetElectionTime = now();

  int lastLogIndex = -1, lastLogTerm = -1;
  getLastLogIndexAndTerm(&lastLogIndex, &lastLogTerm);  //获取最后一个log的term和下标
  m_metrics.electionRounds[isPreVote ? kPreVoteRound : kVoteRound]->Inc();
  if (isPreVote) {
    KVLOG_INFO("raft prevote started: me=%d term=%d last_log_index=%d last_log_term=%d", m_me, m_currentTerm + 1, lastLogIndex,
               lastLogTerm);
  } else {
    KVLOG_INFO("raft election started: me=%d term=%d last_log_index=%d last_log_term=%d", m_me, m_currentTerm, lastLogIndex,
               lastLogTerm);
  }

  //	发布RequestVote RPC
  for (int i = 0; i < m_peers.size(); i++) {
    if (i == m_me) {
      continue;
    }
    std::shared_ptr<raftRpcProctoc::RequestVoteArgs> requestVoteArgs =
        std::make_shared<raftRpcProctoc::RequestVoteArgs>();
    requestVoteArgs->set_term(isPreVote ? m_currentTerm + 1 : m_currentTerm);  // 预投票用下一个任期试探（自己不增 term）
    requestVoteArgs->set_candidateid(m_me);
    requestVoteArgs->set_lastlogindex(lastLogIndex);
    requestVoteArgs->set_lastlogterm(lastLogTerm);
    requestVoteArgs->set_isprevote(isPreVote);
    auto requestVoteReply = std::make_shared<raftRpcProctoc::RequestVoteReply>();

    //使用匿名函数执行避免其拿到锁

    std::thread t(&Raft::sendRequestVote, this, i, requestVoteArgs, requestVoteReply,
                  votedNum, voteSeq);  // 创建新线程并执行b函数，并传递参数
    t.detach();
  }
  if (m_voters.size() == 1 && m_voters[0] == m_me) {
    // 成员表里只剩自己：没有别的节点可问，自己这一票就是多数派。
    // 不处理这种情况的话它永远停在候选人上（当选的代码只写在收到投票应答的地方）
    onVoteMajorityLocked(isPreVote, isPreVote ? m_currentTerm + 1 : m_currentTerm);
  }
}

void Raft::doHeartBeat() {
  std::lock_guard<std::mutex> g(m_mtx);

  if (m_status == Leader) {
    DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] Leader的心跳定时器触发了且拿到mutex，开始发送AE\n", m_me);
    //写路径 pipeline 化之后，心跳退化为：保活 + 慢节点/异常兜底。
    //正常复制由 Start()（新日志立即发）与 AE ack（链式续发）驱动，见 replicateToPeer。
    for (int i = 0; i < m_peers.size(); i++) {
      if (i == m_me) {
        continue;
      }
      DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] Leader的心跳定时器触发了 index:{%d}\n", m_me, i);
      myAssert(m_nextIndex[i] >= 1, format("rf.nextIndex[%d] = {%d}", i, m_nextIndex[i]));
      //日志落后于快照边界的 peer 由 replicateToPeer 内部改发快照；
      //在途时只记 pending（由 finishInflight 补发），不叠加发送
      replicateToPeer(i);
    }
    m_lastResetHearBeatTime = now();  // leader发送心跳，就不是随机时间了

    // CheckQuorum：当选满 CheckQuorumTimeoutMs 之后，如果这么久之内一直没有得到多数派对自己心跳的确认，
    // 说明已经和集群失联，主动退位成 follower。不退位的话它还占着 leader 身份：每个写请求都要白等一个共识超时
    // 才告诉客户端"我不是 leader"。阈值取得比选举超时宽（follower 落盘慢、快照传输卡住时确认会暂时中断），
    // 当选后的第一轮心跳确认也需要时间，所以先看当选了多久
    const auto nowSt = nowSteady();
    if (nowSt - m_becameLeaderTime >= std::chrono::milliseconds(CheckQuorumTimeoutMs) &&
        !quorumAckedWithin(std::chrono::milliseconds(CheckQuorumTimeoutMs), nowSt)) {
      DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] 连续 %d ms 没有得到多数派确认，退位", m_me, CheckQuorumTimeoutMs);
      becomeFollowerLocked(m_currentTerm, kStepDownLostQuorum);  // 任期不变；事件日志和指标在它里面
      m_lastResetElectionTime = now();  // 之后按普通的选举超时重新参选
    }
  }
}

void Raft::electionTimeOutTicker() {
  // Check if a Leader election should be started.
  while (true) {
    /**
     * 如果不睡眠，那么对于leader，这个函数会一直空转，浪费cpu。且加入协程之后，空转会导致其他协程无法运行，对于时间敏感的AE，会导致心跳无法正常发送导致异常
     */
    while (m_status == Leader) {
      // 注意单位：usleep 参数是微秒，HeartBeatTimeout 的单位是毫秒，必须乘 1000，
      // 原实现只睡 25 微秒会退化成忙等烧 CPU
      usleep(1000 * HeartBeatTimeout);  //定时时间没有严谨设置，因为HeartBeatTimeout比选举超时一般小一个数量级，因此就设置为HeartBeatTimeout了
    }
    std::chrono::duration<signed long int, std::ratio<1, 1000000000>> suitableSleepTime{};
    std::chrono::system_clock::time_point wakeTime{};
    {
      m_mtx.lock();
      wakeTime = now();
      suitableSleepTime = getRandomizedElectionTimeout() + m_lastResetElectionTime - wakeTime;
      m_mtx.unlock();
    }

    if (std::chrono::duration<double, std::milli>(suitableSleepTime).count() > 1) {
      KVLOG_DEBUG("electionTimeOutTicker(): sleep for %d ms",
                  static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(suitableSleepTime).count()));
      const auto start = std::chrono::steady_clock::now();

      usleep(std::chrono::duration_cast<std::chrono::microseconds>(suitableSleepTime).count());
      // std::this_thread::sleep_for(suitableSleepTime);

      // 计算实际睡了多久（单位为毫秒）
      const std::chrono::duration<double, std::milli> duration = std::chrono::steady_clock::now() - start;
      KVLOG_DEBUG("electionTimeOutTicker(): slept for %d ms", static_cast<int>(duration.count()));
    }

    // 睡醒之后看定时器在这期间有没有被重置。m_lastResetElectionTime 只在 m_mtx 里改，读也要持锁：
    // 不持锁读是非原子对象上的数据竞争，可能读到改了一半的时间
    bool resetWhileSleeping = false;
    {
      std::lock_guard<std::mutex> lock(m_mtx);
      resetWhileSleeping = m_lastResetElectionTime > wakeTime;
    }
    if (resetWhileSleeping) {
      //说明睡眠的这段时间有重置定时器，那么就没有超时，再次睡眠
      continue;
    }
    doElection();
  }
}

std::vector<ApplyMsg> Raft::getApplyLogs() {
  std::vector<ApplyMsg> applyMsgs;
  myAssert(m_commitIndex <= getLastLogIndex(), format("[func-getApplyLogs-rf{%d}] commitIndex{%d} >getLastLogIndex{%d}",
                                                      m_me, m_commitIndex, getLastLogIndex()));

  while (m_lastApplied < m_commitIndex) {
    m_lastApplied++;
    myAssert(m_logs[getSlicesIndexFromLogIndex(m_lastApplied)].logindex() == m_lastApplied,
             format("rf.logs[rf.getSlicesIndexFromLogIndex(rf.lastApplied)].LogIndex{%d} != rf.lastApplied{%d} ",
                    m_logs[getSlicesIndexFromLogIndex(m_lastApplied)].logindex(), m_lastApplied));
    const std::string& command = m_logs[getSlicesIndexFromLogIndex(m_lastApplied)].command();
    if (isConfigCommand(command)) {
      // 成员变更到这里才生效：走到这里说明它已经被提交了（见 applyConfigChangeLocked）。
      // 这条日志照样交给上层：等着它的那个管理请求靠这个被唤醒
      Op change;
      myAssert(change.parseFromString(command),
               format("[func-getApplyLogs-rf{%d}] 成员变更日志（下标 {%d}）的命令解析不了", m_me, m_lastApplied));
      applyConfigChangeLocked(change);
    }
    ApplyMsg applyMsg;
    applyMsg.CommandValid = true;
    applyMsg.SnapshotValid = false;
    applyMsg.Command = command;
    applyMsg.CommandIndex = m_lastApplied;
    applyMsgs.emplace_back(applyMsg);
    //        DPrintf("[	applyLog func-rf{%v}	] apply Log,logIndex:%v  ，logTerm：{%v},command：{%v}\n",
    //        rf.me, rf.lastApplied, rf.logs[rf.getSlicesIndexFromLogIndex(rf.lastApplied)].LogTerm,
    //        rf.logs[rf.getSlicesIndexFromLogIndex(rf.lastApplied)].Command)
  }
  return applyMsgs;
}

// 获取新命令应该分配的Index
int Raft::getNewCommandIndex() {
  //	如果len(logs)==0,就为快照的index+1，否则为log最后一个日志+1
  auto lastLogIndex = getLastLogIndex();
  return lastLogIndex + 1;
}

// getPrevLogInfo
// leader调用，传入：服务器index，传出：发送的AE的preLogIndex和PrevLogTerm
void Raft::getPrevLogInfo(int server, int* preIndex, int* preTerm) {
  // logs长度为0返回0,0，不是0就根据nextIndex数组的数值返回
  if (m_nextIndex[server] == m_lastSnapshotIncludeIndex + 1) {
    //要发送的日志是第一个日志，因此直接返回m_lastSnapshotIncludeIndex和m_lastSnapshotIncludeTerm
    *preIndex = m_lastSnapshotIncludeIndex;
    *preTerm = m_lastSnapshotIncludeTerm;
    return;
  }
  auto nextIndex = m_nextIndex[server];
  *preIndex = nextIndex - 1;
  *preTerm = m_logs[getSlicesIndexFromLogIndex(*preIndex)].logterm();
}

// GetState return currentTerm and whether this server
// believes it is the Leader.
void Raft::GetState(int* term, bool* isLeader) {
  m_mtx.lock();
  DEFER {
    // todo 暂时不清楚会不会导致死锁
    m_mtx.unlock();
  };

  // Your code here (2A).
  *term = m_currentTerm;
  *isLeader = (m_status == Leader);
}

void Raft::InstallSnapshot(const raftRpcProctoc::InstallSnapshotRequest* args,
                           raftRpcProctoc::InstallSnapshotResponse* reply) {
  if (!m_initialized.load(std::memory_order_acquire)) {
    // 尚未就绪（含义同 AppendEntries1）：回 term=0，leader 一侧不会因为任期更小的应答推进任何状态
    reply->set_term(0);
    return;
  }
  m_mtx.lock();
  DEFER { m_mtx.unlock(); };
  if (args->term() < m_currentTerm) {
    reply->set_term(m_currentTerm);
    //        DPrintf("[func-InstallSnapshot-rf{%v}] leader{%v}.term{%v}<rf{%v}.term{%v} ", rf.me, args.LeaderId,
    //        args.Term, rf.me, rf.currentTerm)

    return;
  }
  if (args->term() > m_currentTerm) {
    //后面两种情况都要接收日志
    becomeFollowerLocked(args->term(), kStepDownHigherTerm);
  }
  m_status = Follower;
  m_lastResetElectionTime = now();
  m_lastLeaderContact = nowSteady();  // 同 AppendEntries1：收到现任 leader 的消息后一段时间不响应投票
  // 任何返回路径都必须填 term：字段全是默认值的响应序列化后是 0 字节，没有分帧时客户端什么都收不到，
  // 只能等到超时。leader 重发快照时会因此误判为失败，永远不给该节点发送快照之后的日志
  reply->set_term(m_currentTerm);
  // outdated snapshot
  if (args->lastsnapshotincludeindex() <= m_lastSnapshotIncludeIndex) {
    //        DPrintf("[func-InstallSnapshot-rf{%v}] leader{%v}.LastSnapShotIncludeIndex{%v} <=
    //        rf{%v}.lastSnapshotIncludeIndex{%v} ", rf.me, args.LeaderId, args.LastSnapShotIncludeIndex, rf.me,
    //        rf.lastSnapshotIncludeIndex)
    return;
  }
  // 快照边界不高于状态机已应用水位时，状态机已经应用过这批（以及更往后的）数据，不向状态机安装：
  // 状态机安装快照是整体替换，装一份更旧的状态等于状态机回退；
  // raft 元数据（截断日志/推进水位/落盘）始终采纳快照（论文 Fig13 语义），只有状态机安装被条件化
  const bool installToStateMachine = args->lastsnapshotincludeindex() > m_lastApplied;
  //截断日志，修改commitIndex和lastApplied
  //截断日志包括：日志长了，截断一部分，日志短了，全部清空，其实两个是一种情况
  //但是由于现在getSlicesIndexFromLogIndex的实现，不能传入不存在logIndex，否则会panic
  auto lastLogIndex = getLastLogIndex();

  if (lastLogIndex > args->lastsnapshotincludeindex()) {
    m_logs.erase(m_logs.begin(), m_logs.begin() + getSlicesIndexFromLogIndex(args->lastsnapshotincludeindex()) + 1);
  } else {
    m_logs.clear();
  }
  m_commitIndex = std::max(m_commitIndex, args->lastsnapshotincludeindex());
  m_lastApplied = std::max(m_lastApplied, args->lastsnapshotincludeindex());
  m_commitCv.notify_all();  // 快照内的数据视为已提交，立即唤醒 applier
  m_lastSnapshotIncludeIndex = args->lastsnapshotincludeindex();
  m_lastSnapshotIncludeTerm = args->lastsnapshotincludeterm();

  reply->set_term(m_currentTerm);
  // 快照点之前的成员变更不再逐条生效（那段日志被截掉了），成员表直接换成 leader 随快照带来的那一份。
  // 快照不装进状态机时（快照点不高于自己的已应用水位）那些变更自己早就应用过了，现在的成员表本来就对，不动
  if (installToStateMachine && args->voters_size() > 0) {
    m_voters.assign(args->voters().begin(), args->voters().end());
    KVLOG_INFO("raft config from snapshot: me=%d leader=%d snapshot_index=%d voters=%d", m_me, args->leaderid(),
               args->lastsnapshotincludeindex(), args->voters_size());
  }
  if (installToStateMachine) {
    ApplyMsg msg;
    msg.SnapshotValid = true;
    msg.Snapshot = args->data();
    msg.SnapshotTerm = args->lastsnapshotincludeterm();
    msg.SnapshotIndex = args->lastsnapshotincludeindex();

    std::thread t(&Raft::pushMsgToKvServer, this, msg);  // 创建新线程并执行b函数，并传递参数
    t.detach();
  }
  m_metrics.snapshotInstalls->Inc();
  KVLOG_INFO("raft snapshot installed: me=%d leader=%d snapshot_index=%d snapshot_term=%d entries_before=%d state_machine=%d",
             m_me, args->leaderid(), args->lastsnapshotincludeindex(), args->lastsnapshotincludeterm(), lastLogIndex,
             installToStateMachine ? 1 : 0);
  DPrintf("[func-InstallSnapshot-rf{%d}] 收到 leader{%d} 的快照 lastsnapshotincludeindex{%d} term{%d}", m_me,
          args->leaderid(), args->lastsnapshotincludeindex(), args->term());
  // 新的 checkpoint（快照边界 + 截断后的日志 + 这份状态机快照）交给写线程异步落盘。
  // 应答不用等它落盘：快照点及之前的日志早就是已提交的，当初提交时已经在多数派节点上落过盘；
  // 现在崩溃只是丢掉这次安装、恢复成安装之前的状态，leader 发现它又落后了会重发快照。
  // 而且写线程按顺序处理请求，这之后的 WAL 记录一定排在这次 checkpoint 之后才落盘，不会出现
  // "新段的日志落盘了、checkpoint 却没有"的情况
  persistCheckpoint(args->data());
}

void Raft::pushMsgToKvServer(ApplyMsg msg) { applyChan->Push(msg); }

void Raft::leaderHearBeatTicker() {
  while (true) {
    //不是leader的话就没有必要进行后续操作，况且还要拿锁，很影响性能，目前是睡眠，后面再优化优化
    while (m_status != Leader) {
      usleep(1000 * HeartBeatTimeout);
      // std::this_thread::sleep_for(std::chrono::milliseconds(HeartBeatTimeout));
    }
    static std::atomic<int32_t> atomicCount = 0;

    std::chrono::duration<signed long int, std::ratio<1, 1000000000>> suitableSleepTime{};
    std::chrono::system_clock::time_point wakeTime{};
    {
      std::lock_guard<std::mutex> lock(m_mtx);
      wakeTime = now();
      suitableSleepTime = std::chrono::milliseconds(HeartBeatTimeout) + m_lastResetHearBeatTime - wakeTime;
    }

    if (std::chrono::duration<double, std::milli>(suitableSleepTime).count() > 1) {
      KVLOG_DEBUG("leaderHearBeatTicker(): sleep for %d ms",
                  static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(suitableSleepTime).count()));
      const auto start = std::chrono::steady_clock::now();

      usleep(std::chrono::duration_cast<std::chrono::microseconds>(suitableSleepTime).count());
      // std::this_thread::sleep_for(suitableSleepTime);

      const std::chrono::duration<double, std::milli> duration = std::chrono::steady_clock::now() - start;
      KVLOG_DEBUG("leaderHearBeatTicker(): slept for %d ms", static_cast<int>(duration.count()));
      ++atomicCount;
    }

    // 睡醒之后看定时器在这期间有没有被重置（同 electionTimeOutTicker：m_lastResetHearBeatTime 的读也要持锁）
    bool resetWhileSleeping = false;
    {
      std::lock_guard<std::mutex> lock(m_mtx);
      resetWhileSleeping = m_lastResetHearBeatTime > wakeTime;
    }
    if (resetWhileSleeping) {
      //睡眠的这段时间有重置定时器，没有超时，再次睡眠
      continue;
    }
    // DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] Leader的心跳定时器触发了\n", rf.me);
    doHeartBeat();
  }
}

// 向落后于快照边界的 follower 发送快照。自带在途保护：同一 peer 同时至多一个快照 RPC 在途，
// 因此可以从任意路径（心跳 / AE 被拒后立即触发）调用，不会堆积线程。
void Raft::leaderSendSnapShot(int server) {
  std::unique_lock<std::mutex> lk(m_mtx);
  if (m_status != Leader || m_snapshotInflight[server]) {
    return;
  }
  m_snapshotInflight[server] = true;
  // 任意返回路径都清在途标志（DEFER 在 lk 之后声明，析构时仍持锁）
  DEFER { m_snapshotInflight[server] = false; };

  raftRpcProctoc::InstallSnapshotRequest args;
  args.set_leaderid(m_me);
  args.set_term(m_currentTerm);
  args.set_lastsnapshotincludeindex(m_lastSnapshotIncludeIndex);
  args.set_lastsnapshotincludeterm(m_lastSnapshotIncludeTerm);
  // 快照点时的成员表随快照一起发：快照里的日志（包括里面的成员变更）在对方不再逐条应用
  std::vector<int> snapshotVoters;
  args.set_data(*m_persister->ReadSnapshot(&snapshotVoters));
  for (int voter : snapshotVoters) {
    args.add_voters(voter);
  }
  DPrintf("[func-leaderSendSnapShot-rf{%d}] 向节点{%d}发送快照 lastsnapshotincludeindex{%d} term{%d}", m_me, server,
          args.lastsnapshotincludeindex(), args.term());

  raftRpcProctoc::InstallSnapshotResponse reply;
  const auto sendTime = nowSteady();  // follower 回包同样算它对本任期 leader 身份的确认，按发送时刻计
  m_metrics.rpcSent[rpcMetricIndex(kRpcInstallSnapshot, server)]->Inc();
  lk.unlock();  // RPC 期间不持锁
  bool ok = m_peers[server]->InstallSnapshot(&args, &reply);
  lk.lock();
  kvmetrics::ObserveSince(m_metrics.rpcSeconds[rpcMetricIndex(kRpcInstallSnapshot, server)], sendTime);
  if (!ok) {
    m_metrics.rpcFailed[rpcMetricIndex(kRpcInstallSnapshot, server)]->Inc();
    DPrintf("[func-leaderSendSnapShot-rf{%d}] 向节点{%d}的快照 RPC 失败", m_me, server);
    return;  // 失败/超时：等下一次心跳重试
  }
  if (m_status != Leader || m_currentTerm != args.term()) {
    return;  //中间释放过锁，可能状态已经改变了
  }
  //	无论什么时候都要判断term
  if (reply.term() > m_currentTerm) {
    //三变
    becomeFollowerLocked(reply.term(), kStepDownHigherTerm);
    m_lastResetElectionTime = now();
    return;
  }
  recordLeaderAckLocked(server, m_currentTerm, sendTime);
  m_matchIndex[server] = args.lastsnapshotincludeindex();
  m_nextIndex[server] = m_matchIndex[server] + 1;
  KVLOG_INFO("raft snapshot replicated: me=%d peer=%d snapshot_index=%d bytes=%d", m_me, server,
             args.lastsnapshotincludeindex(), static_cast<int>(args.data().size()));
  DPrintf("[func-leaderSendSnapShot-rf{%d}] 节点{%d}快照安装成功 matchIndex{%d} nextIndex{%d} lastLogIndex{%d}", m_me,
          server, m_matchIndex[server], m_nextIndex[server], getLastLogIndex());
  leaderUpdateCommitIndex();  // matchIndex 变了，重新计算提交点
  // 快照装完后立即接着复制快照之后的日志，不等下一个心跳
  replicateToPeer(server);
}

void Raft::leaderUpdateCommitIndex() {
  // 从最后一条日志向下找：多数派 matchIndex 覆盖、且属于当前 term 的最大 index 即为可提交点。
  // 只有当前 term 的日志才能直接提交（论文 Fig8），之前 term 的日志靠当前 term 提交间接提交。
  // 下界取 max(commitIndex, lastSnapshotIncludeIndex)+1：
  //  - commitIndex 只前进（重置再找会把已提交进度倒退）
  //  - 快照边界之下的 index 已被截断不存在（重启恢复后 commitIndex 可能暂落后于边界，
  //    越过边界取 term 会触发断言崩溃——线上复现过 index{边界-1} 崩溃）
  int lowerBound = std::max(m_commitIndex, m_lastSnapshotIncludeIndex) + 1;
  for (int index = getLastLogIndex(); index >= lowerBound; index--) {
    int sum = 0;
    // 只数成员（m_voters）：刚被摘掉的节点即使还回 ack 也不再算数，刚加进来的节点从这一刻起要算
    for (int i : m_voters) {
      // leader 自己的一票要等这条日志在本地落盘之后才算（m_durableLogIndex，由持久化写线程的回调推进，
      // 见 onWALDurable）：
      // follower 都是落盘之后才应答的，自己这一票的标准不能更松
      if ((i == m_me && index <= m_durableLogIndex) || m_matchIndex[i] >= index) {
        sum += 1;
      }
    }
    if (sum >= static_cast<int>(m_voters.size()) / 2 + 1 && getLogTermFromLogIndex(index) == m_currentTerm) {
      m_commitIndex = index;
      m_commitCv.notify_all();  // 立即唤醒 applier，不等下一轮轮询
      break;
    }
  }
  DPrintf("[func-leaderUpdateCommitIndex-rf{%d}] commitIndex -> {%d}", m_me, m_commitIndex);
}

// 持锁调用：写路径 pipeline 核心，立即向单个 follower 复制从 nextIndex 起的日志
void Raft::replicateToPeer(int server) {
  if (m_status != Leader || server == m_me) {
    return;
  }
  if (m_nextIndex[server] <= m_lastSnapshotIncludeIndex) {
    // 该 peer 的日志落后于快照边界：发快照而不是 AE。leaderSendSnapShot 自带在途保护
    //（同一 peer 同时至多一个快照 RPC），这里直接触发，不必等下一个心跳
    std::thread t(&Raft::leaderSendSnapShot, this, server);
    t.detach();
    return;
  }
  if (m_aeInflight[server]) {
    m_aePending[server] = true;  // 上一轮 AE 还在途，返回时会补发
    return;
  }
  m_aeInflight[server] = true;
  const int epoch = ++m_aeEpoch[server];  // 新一轮 AE，旧任期的在途返回凭 epoch 失效

  // 构造 AE（从 nextIndex 起，单次上限 MaxEntriesPerAppendEntries，与心跳相同）
  int preLogIndex = -1;
  int PrevLogTerm = -1;
  getPrevLogInfo(server, &preLogIndex, &PrevLogTerm);
  std::shared_ptr<raftRpcProctoc::AppendEntriesArgs> appendEntriesArgs =
      std::make_shared<raftRpcProctoc::AppendEntriesArgs>();
  appendEntriesArgs->set_term(m_currentTerm);
  appendEntriesArgs->set_leaderid(m_me);
  appendEntriesArgs->set_prevlogindex(preLogIndex);
  appendEntriesArgs->set_prevlogterm(PrevLogTerm);
  appendEntriesArgs->clear_entries();
  appendEntriesArgs->set_leadercommit(m_commitIndex);
  if (preLogIndex != m_lastSnapshotIncludeIndex) {
    for (int j = getSlicesIndexFromLogIndex(preLogIndex) + 1;
         j < static_cast<int>(m_logs.size()) && appendEntriesArgs->entries_size() < MaxEntriesPerAppendEntries; ++j) {
      *appendEntriesArgs->add_entries() = m_logs[j];
    }
  } else {
    for (const auto& item : m_logs) {
      if (appendEntriesArgs->entries_size() >= MaxEntriesPerAppendEntries) {
        break;
      }
      *appendEntriesArgs->add_entries() = item;
    }
  }

  std::thread t(&Raft::sendAppendEntries, this, server, epoch, appendEntriesArgs,
                std::make_shared<raftRpcProctoc::AppendEntriesReply>());
  t.detach();
}

// 持锁调用：AE 返回（成功/失败/超时）后清在途标志；有 pending 且仍是 leader 则立即补发。
// epoch 不匹配说明这是旧任期/旧轮次的在途返回，其状态已被新轮次接管，直接忽略
void Raft::finishInflight(int server, int epoch) {
  if (epoch != m_aeEpoch[server]) {
    return;
  }
  m_aeInflight[server] = false;
  if (m_aePending[server]) {
    m_aePending[server] = false;
    replicateToPeer(server);
  }
}

//进来前要保证logIndex是存在的，即≥rf.lastSnapshotIncludeIndex	，而且小于等于rf.getLastLogIndex()
bool Raft::matchLog(int logIndex, int logTerm) {
  myAssert(logIndex >= m_lastSnapshotIncludeIndex && logIndex <= getLastLogIndex(),
           format("不满足：logIndex{%d}>=rf.lastSnapshotIncludeIndex{%d}&&logIndex{%d}<=rf.getLastLogIndex{%d}",
                  logIndex, m_lastSnapshotIncludeIndex, logIndex, getLastLogIndex()));
  return logTerm == getLogTermFromLogIndex(logIndex);
  // if logIndex == rf.lastSnapshotIncludeIndex {
  // 	return logTerm == rf.lastSnapshotIncludeTerm
  // } else {
  // 	return logTerm == rf.logs[rf.getSlicesIndexFromLogIndex(logIndex)].LogTerm
  // }
}

// ---- 持久化辅助（持 m_mtx 调用）。只把记录放进 Persister 的队列，落盘由它的写线程完成 ----

uint64_t Raft::persistTermVote() { return m_lastPersistSeq = m_persister->SaveTermVote(m_currentTerm, m_votedFor); }

uint64_t Raft::persistLogAppend(int firstIndex, bool truncate, const std::vector<raftRpcProctoc::LogEntry>& entries) {
  return m_lastPersistSeq = m_persister->AppendLog(firstIndex, truncate, entries);
}

raftPersistProctoc::RaftState Raft::checkpointStateLocked() const {
  raftPersistProctoc::RaftState state;
  state.set_current_term(m_currentTerm);
  state.set_voted_for(m_votedFor);
  state.set_last_snapshot_include_index(m_lastSnapshotIncludeIndex);
  state.set_last_snapshot_include_term(m_lastSnapshotIncludeTerm);
  for (const raftRpcProctoc::LogEntry& entry : m_logs) {
    *state.add_logs() = entry;
  }
  for (int voter : m_voters) {
    state.add_voters(voter);
  }
  return state;
}

void Raft::persistCheckpoint(std::string snapshot) { m_persister->SaveCheckpoint(checkpointStateLocked(), std::move(snapshot)); }

// ---- 状态转换（持 m_mtx 调用）----

uint64_t Raft::becomeFollowerLocked(int newTerm, StepDownReason reason) {
  // 退位之前是 leader 还是 candidate：m_status 改掉之后就看不出来，先记下
  const char* was = m_status == Leader ? "leader" : m_status == Candidate ? "candidate" : "follower";
  const int previousTerm = m_currentTerm;
  const bool wasLeading = m_status != Follower;
  uint64_t seq = 0;
  if (newTerm > m_currentTerm) {
    m_currentTerm = newTerm;
    m_votedFor = -1;  // 新任期还没有投票：如果此刻宕机再上线，这一任期里是可以投票的
    // 任期变了要落盘：重启之后还按旧任期投票的话，同一任期里就可能投出两张票
    seq = persistTermVote();
  }
  m_status = Follower;
  if (wasLeading) {
    // leader 丢掉多数派、leader / candidate 从别的节点那里看到更高的任期、leader 被摘出成员表：在日志里留一笔
    static const char* kReasonNames[kStepDownReasonCount] = {"higher_term", "lost_quorum", "removed_from_config"};
    myAssert(reason >= 0 && reason < kStepDownReasonCount, "becomeFollowerLocked: bad step-down reason");
    m_metrics.stepDowns[reason]->Inc();
    KVLOG_INFO("raft step down: me=%d was=%s reason=%s term=%d new_term=%d", m_me, was, kReasonNames[reason],
               previousTerm, m_currentTerm);
  }
  return seq;
}

// ---- 指标 ----

void Raft::registerMetrics() {
  RaftMetrics& m = m_metrics;
  m.electionRounds[kPreVoteRound] = kvmetrics::GetCounter("raft_election_rounds_total", {{"kind", "prevote"}});
  m.electionRounds[kVoteRound] = kvmetrics::GetCounter("raft_election_rounds_total", {{"kind", "vote"}});
  m.electionsWon = kvmetrics::GetCounter("raft_elections_won_total");
  m.stepDowns[kStepDownHigherTerm] = kvmetrics::GetCounter("raft_step_down_total", {{"reason", "higher_term"}});
  m.stepDowns[kStepDownLostQuorum] = kvmetrics::GetCounter("raft_step_down_total", {{"reason", "lost_quorum"}});
  m.stepDowns[kStepDownRemoved] = kvmetrics::GetCounter("raft_step_down_total", {{"reason", "removed_from_config"}});
  m.configChanges[kConfigAdd] = kvmetrics::GetCounter("raft_config_changes_total", {{"kind", "add"}});
  m.configChanges[kConfigRemove] = kvmetrics::GetCounter("raft_config_changes_total", {{"kind", "remove"}});
  m.voters = kvmetrics::GetGauge("raft_voters");
  m.isVoter = kvmetrics::GetGauge("raft_is_voter");
  m.logEntriesDiscarded = kvmetrics::GetCounter("raft_log_entries_discarded_total");
  m.snapshotInstalls = kvmetrics::GetCounter("raft_snapshot_installs_total");
  m.snapshotsCreated = kvmetrics::GetCounter("raft_snapshots_created_total");
  m.reads[kReadLease] = kvmetrics::GetCounter("raft_reads_total", {{"path", "lease"}});
  m.reads[kReadReadIndex] = kvmetrics::GetCounter("raft_reads_total", {{"path", "readindex"}});
  m.readIndexUnconfirmed = kvmetrics::GetCounter("raft_read_index_unconfirmed_total");
  m.persistWaitTimeouts = kvmetrics::GetCounter("raft_persist_wait_timeouts_total");
  m.term = kvmetrics::GetGauge("raft_term");
  m.isLeader = kvmetrics::GetGauge("raft_is_leader");
  m.commitIndex = kvmetrics::GetGauge("raft_commit_index");
  m.lastApplied = kvmetrics::GetGauge("raft_last_applied");
  m.lastLogIndex = kvmetrics::GetGauge("raft_log_last_index");
  m.durableLogIndex = kvmetrics::GetGauge("raft_log_durable_index");
  m.snapshotIndex = kvmetrics::GetGauge("raft_snapshot_index");

  // 单元测试会在同一个进程里建很多个 Raft，指标名不能带节点号（节点号是进程级标签 node，由节点进程启动时设置）
  static const char* kMethodNames[kRpcKindCount] = {"append_entries", "request_vote", "install_snapshot"};
  const int peers = static_cast<int>(m_peers.size());
  m.rpcSent.assign(peers * kRpcKindCount, nullptr);
  m.rpcFailed.assign(peers * kRpcKindCount, nullptr);
  m.rpcSeconds.assign(peers * kRpcKindCount, nullptr);
  for (int kind = 0; kind < kRpcKindCount; ++kind) {
    for (int peer = 0; peer < peers; ++peer) {
      const kvmetrics::Labels labels = {{"method", kMethodNames[kind]}, {"peer", std::to_string(peer)}};
      const int index = rpcMetricIndex(static_cast<RpcKind>(kind), peer);
      m.rpcSent[index] = kvmetrics::GetCounter("raft_rpc_sent_total", labels);
      m.rpcFailed[index] = kvmetrics::GetCounter("raft_rpc_failed_total", labels);
      m.rpcSeconds[index] = kvmetrics::GetLatencyHistogram("raft_rpc_seconds", labels);
    }
  }
}

void Raft::RefreshStateMetrics() {
  std::lock_guard<std::mutex> lg(m_mtx);
  if (!m_initialized.load(std::memory_order_acquire)) {
    return;  // init 之前成员还没有定义
  }
  m_metrics.term->Set(m_currentTerm);
  m_metrics.isLeader->Set(m_status == Leader ? 1 : 0);
  m_metrics.commitIndex->Set(m_commitIndex);
  m_metrics.lastApplied->Set(m_lastApplied);
  m_metrics.lastLogIndex->Set(getLastLogIndex());
  m_metrics.durableLogIndex->Set(m_durableLogIndex);
  m_metrics.snapshotIndex->Set(m_lastSnapshotIncludeIndex);
  m_metrics.voters->Set(static_cast<int64_t>(m_voters.size()));
  m_metrics.isVoter->Set(isVoterLocked(m_me) ? 1 : 0);
}

// 持久化写线程的回调（Persister::SetOnDurable）：WAL 里又有记录落盘了。
// leader 统计提交点时自己的一票要等日志落盘才计入（m_durableLogIndex），所以每次落盘之后都重算一遍：
// 客户端的写、leader 当选后追加的 no-op 都靠这里推进提交点，不依赖哪个 RPC handler 恰好来等
void Raft::onWALDurable() {
  std::lock_guard<std::mutex> lg(m_mtx);
  advanceDurableIndexLocked();
  if (m_status == Leader) {
    leaderUpdateCommitIndex();  // 自己的一票可能刚生效
  }
}

// 持锁调用。记录序号按入队顺序单调递增：最近一条入队的记录都落盘了，说明本地日志里的条目全都落盘了。
// 还有记录没落盘就先不动，它们落盘之后写线程会再回调
void Raft::advanceDurableIndexLocked() {
  if (m_lastPersistSeq != 0 && m_persister->LastDurableSeq() >= m_lastPersistSeq) {
    m_durableLogIndex = std::max(m_durableLogIndex, getLastLogIndex());
  }
}

// 返回值：应答之前必须等到落盘的 WAL 记录序号（0 = 不用等），见 raft.h 里 RequestVote1 的说明
uint64_t Raft::RequestVote1(const raftRpcProctoc::RequestVoteArgs* args, raftRpcProctoc::RequestVoteReply* reply) {
  if (!m_initialized.load(std::memory_order_acquire)) {
    // 尚未就绪（含义同 AppendEntries1）：回 term=0 并拒绝，候选人把任期更小的应答直接丢弃（见 sendRequestVote）
    reply->set_term(0);
    reply->set_votegranted(false);
    return 0;
  }
  std::lock_guard<std::mutex> lg(m_mtx);

  // Your code here (2A, 2B).

  // 只投给成员表里的节点：已经被摘掉的节点来拉票，谁也不会投给它（它自己那边也不参选，见 doElection）。
  // 自己是不是成员不影响投票：自己刚被摘掉的那一小段时间里，别的节点可能还没应用那条变更、还按旧成员表来拉票，
  // 这时候不投的话它们永远凑不够多数派（leader 把自己摘出去之后集群卡死，单测里真出过）。
  // 单步变更新旧成员表的多数派一定有交集，所以投这一票不会选出两个 leader
  if (!isVoterLocked(args->candidateid())) {
    reply->set_term(m_currentTerm);
    reply->set_votestate(Expire);
    reply->set_votegranted(false);
    return 0;
  }

  // 最近 minRandomizedElectionTime 内收到过现任 leader 的 AE/快照：说明集群里有一个自己联系得上的 leader，
  // 这时谁来拉票都不给（预投票和正式投票都一样）。两个作用：
  //  1. leader 租约读的安全前提（见 raft.h 里 m_lastLeaderContact 的说明）：旧 leader 的租约靠 follower 的确认维持，
  //     同一个 follower 在这段时间里不可能投票选出新 leader；
  //  2. 防止被分区后重新联网的节点扰乱集群：它的日志并不旧，预投票本来会赢，但 leader 其实还活着。
  // 候选人拿不到票会在下一个选举超时重试；leader 真的失联时各节点的 m_lastLeaderContact 都会过期，故障转移不受影响
  if (nowSteady() - m_lastLeaderContact < std::chrono::milliseconds(minRandomizedElectionTime)) {
    reply->set_term(m_currentTerm);
    reply->set_votestate(Voted);
    reply->set_votegranted(false);
    return 0;
  }
  if (args->isprevote()) {
    // 预投票（PreVote）：只表达"如果你的日志够新、这个 term 我愿意投你"的意见，
    // 不更新本地 term/votedFor、不落盘、不重置选举定时器（避免预投票抑制别人的正常选举）
    // 候选人发来的是它的下一个任期；不高于我的当前任期，说明它并不比我新，拒绝（回复我的任期让它跟上）
    if (args->term() <= m_currentTerm) {
      reply->set_term(m_currentTerm);
      reply->set_votestate(Expire);
      reply->set_votegranted(false);
      return 0;
    }
    if (!UpToDate(args->lastlogindex(), args->lastlogterm())) {
      reply->set_term(m_currentTerm);
      reply->set_votestate(Voted);
      reply->set_votegranted(false);
      return 0;
    }
    // 同一个预期任期内只预投给一个人。注意不能拿 m_votedFor 来判断：它记录的是当前任期的正式投票，
    // 稳定集群里每个 follower 都已经投给现任 leader，用它判断会让 leader 宕机后永远选不出新 leader
    if (m_preVoteTerm == args->term() && m_preVotedFor != -1 && m_preVotedFor != args->candidateid()) {
      reply->set_term(m_currentTerm);
      reply->set_votestate(Voted);
      reply->set_votegranted(false);
      return 0;
    }
    m_preVoteTerm = args->term();
    m_preVotedFor = args->candidateid();
    reply->set_term(m_currentTerm);
    reply->set_votestate(Normal);
    reply->set_votegranted(true);
    return 0;
  }

  // 正式投票可能改动持久化状态（任期、投票对象），投出去之前要等它落盘，而等落盘会阻塞：
  // 还在网络线程上就先把 handler 转交业务线程池（转交后本函数在线程池里从头重新执行）。
  // 任期比自己的旧则一定被拒，什么都不用写
  if (args->term() >= m_currentTerm && RpcProvider::DeferToWorkerPool()) {
    return 0;
  }
  //对args的term的三种情况分别进行处理，大于小于等于自己的term都是不同的处理
  // reason: 出现网络分区，该竞选者已经OutOfDate(过时）
  if (args->term() < m_currentTerm) {
    reply->set_term(m_currentTerm);
    reply->set_votestate(Expire);
    reply->set_votegranted(false);
    return 0;
  }
  // fig2:右下角，如果任何时候rpc请求或者响应的term大于自己的term，更新term，并变成follower
  if (args->term() > m_currentTerm) {
    //        DPrintf("[	    func-RequestVote-rf(%v)		] : 变成follower且更新term
    //        因为candidate{%v}的term{%v}> rf{%v}.term{%v}\n ", rf.me, args.CandidateId, args.Term, rf.me,
    // rf.currentTerm)
    // 任期变了就落盘；票给不给是下面的事。更新了 term 之后 votedFor 也被清成 -1
    becomeFollowerLocked(args->term(), kStepDownHigherTerm);
  }
  myAssert(args->term() == m_currentTerm,
           format("[func--rf{%d}] 前面校验过args.Term==rf.currentTerm，这里却不等", m_me));
  //	现在节点任期都是相同的(任期小的也已经更新到新的args的term了)，还需要检查log的term和index是不是匹配的了

  int lastLogTerm = getLastLogTerm();
  //只有没投票，且candidate的日志的新的程度 ≥ 接受者的日志新的程度 才会授票
  if (!UpToDate(args->lastlogindex(), args->lastlogterm())) {
    // args.LastLogTerm < lastLogTerm || (args.LastLogTerm == lastLogTerm && args.LastLogIndex < lastLogIndex) {
    //日志太旧了
    if (args->lastlogterm() < lastLogTerm) {
      //                    DPrintf("[	    func-RequestVote-rf(%v)		] : refuse voted rf[%v] ,because
      //                    candidate_lastlog_term{%v} < lastlog_term{%v}\n", rf.me, args.CandidateId, args.LastLogTerm,
      // lastLogTerm)
    } else {
      //            DPrintf("[	    func-RequestVote-rf(%v)		] : refuse voted rf[%v] ,because
      //            candidate_log_index{%v} < log_index{%v}\n", rf.me, args.CandidateId, args.LastLogIndex,
      // rf.getLastLogIndex())
    }
    reply->set_term(m_currentTerm);
    reply->set_votestate(Voted);
    reply->set_votegranted(false);

    return 0;  // 票没投出去，任期更新不等落盘也可以应答
  }
  // todo ： 啥时候会出现rf.votedFor == args.CandidateId ，就算candidate选举超时再选举，其term也是不一样的呀
  //     当因为网络质量不好导致的请求丢失重发就有可能！！！！
  if (m_votedFor != -1 && m_votedFor != args->candidateid()) {
    //        DPrintf("[	    func-RequestVote-rf(%v)		] : refuse voted rf[%v] ,because has voted\n",
    //        rf.me, rf.CandidateId)
    reply->set_term(m_currentTerm);
    reply->set_votestate(Voted);
    reply->set_votegranted(false);

    return 0;
  } else {
    m_votedFor = args->candidateid();
    m_lastResetElectionTime = now();  //认为必须要在投出票的时候才重置定时器，
    //        DPrintf("[	    func-RequestVote-rf(%v)		] : voted rf[%v]\n", rf.me, rf.votedFor)
    reply->set_term(m_currentTerm);
    reply->set_votestate(Normal);
    reply->set_votegranted(true);

    // 这张票必须落盘之后才能应答（见 Raft::RequestVote）：没落盘就重启，本节点不记得投过他，
    // 同一任期里再投给别人，一个任期就可能出现两个 leader。
    // 重复的投票请求（votedFor 本来就是他）也照记一条，然后等这一条：上一次的记录可能还没落盘就超时了
    return persistTermVote();
  }
}

bool Raft::UpToDate(int index, int term) {
  // lastEntry := rf.log[len(rf.log)-1]

  int lastIndex = -1;
  int lastTerm = -1;
  getLastLogIndexAndTerm(&lastIndex, &lastTerm);
  return term > lastTerm || (term == lastTerm && index >= lastIndex);
}

void Raft::getLastLogIndexAndTerm(int* lastLogIndex, int* lastLogTerm) {
  if (m_logs.empty()) {
    *lastLogIndex = m_lastSnapshotIncludeIndex;
    *lastLogTerm = m_lastSnapshotIncludeTerm;
    return;
  } else {
    *lastLogIndex = m_logs[m_logs.size() - 1].logindex();
    *lastLogTerm = m_logs[m_logs.size() - 1].logterm();
    return;
  }
}
/**
 *
 * @return 最新的log的logindex，即log的逻辑index。区别于log在m_logs中的物理index
 * 可见：getLastLogIndexAndTerm()
 */
int Raft::getLastLogIndex() {
  int lastLogIndex = -1;
  int _ = -1;
  getLastLogIndexAndTerm(&lastLogIndex, &_);
  return lastLogIndex;
}

int Raft::getLastLogTerm() {
  int _ = -1;
  int lastLogTerm = -1;
  getLastLogIndexAndTerm(&_, &lastLogTerm);
  return lastLogTerm;
}

/**
 *
 * @param logIndex log的逻辑index。注意区别于m_logs的物理index
 * @return
 */
int Raft::getLogTermFromLogIndex(int logIndex) {
  myAssert(logIndex >= m_lastSnapshotIncludeIndex,
           format("[func-getSlicesIndexFromLogIndex-rf{%d}]  index{%d} < rf.lastSnapshotIncludeIndex{%d}", m_me,
                  logIndex, m_lastSnapshotIncludeIndex));

  int lastLogIndex = getLastLogIndex();

  myAssert(logIndex <= lastLogIndex, format("[func-getSlicesIndexFromLogIndex-rf{%d}]  logIndex{%d} > lastLogIndex{%d}",
                                            m_me, logIndex, lastLogIndex));

  if (logIndex == m_lastSnapshotIncludeIndex) {
    return m_lastSnapshotIncludeTerm;
  } else {
    return m_logs[getSlicesIndexFromLogIndex(logIndex)].logterm();
  }
}

int64_t Raft::GetRaftStateSize() { return m_persister->RaftStateBytes(); }

// 找到index对应的真实下标位置！！！
// 限制，输入的logIndex必须保存在当前的logs里面（不包含snapshot）
int Raft::getSlicesIndexFromLogIndex(int logIndex) {
  myAssert(logIndex > m_lastSnapshotIncludeIndex,
           format("[func-getSlicesIndexFromLogIndex-rf{%d}]  index{%d} <= rf.lastSnapshotIncludeIndex{%d}", m_me,
                  logIndex, m_lastSnapshotIncludeIndex));
  int lastLogIndex = getLastLogIndex();
  myAssert(logIndex <= lastLogIndex, format("[func-getSlicesIndexFromLogIndex-rf{%d}]  logIndex{%d} > lastLogIndex{%d}",
                                            m_me, logIndex, lastLogIndex));
  int SliceIndex = logIndex - m_lastSnapshotIncludeIndex - 1;
  return SliceIndex;
}

bool Raft::sendRequestVote(int server, std::shared_ptr<raftRpcProctoc::RequestVoteArgs> args,
                           std::shared_ptr<raftRpcProctoc::RequestVoteReply> reply, std::shared_ptr<int> votedNum,
                           uint64_t voteSeq) {
  //这个ok是网络是否正常通信的ok，而不是requestVote rpc是否投票的rpc
  // ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
  // todo
  // 正式选举：自己投给自己的那张票（记录 voteSeq）落盘之后才能出去拉票。等不到（磁盘卡住）这一轮就放弃，
  // 反正拿不到多数派，下一个选举超时重来
  if (voteSeq != 0 && !m_persister->WaitDurable(voteSeq, PersistWaitMs)) {
    DPrintf("[func-sendRequestVote rf{%d}] 自己那一票（WAL 记录 %llu）没有在 %d ms 内落盘，本轮选举不发起", m_me,
            static_cast<unsigned long long>(voteSeq), PersistWaitMs);
    return false;
  }
  auto start = now();
  DPrintf("[func-sendRequestVote rf{%d}] 向server{%d} 發送 RequestVote 開始，term{%d} lastLogIndex{%d}", m_me, server,
          args->term(), args->lastlogindex());
  const auto sendTime = nowSteady();
  m_metrics.rpcSent[rpcMetricIndex(kRpcRequestVote, server)]->Inc();
  bool ok = m_peers[server]->RequestVote(args.get(), reply.get());
  kvmetrics::ObserveSince(m_metrics.rpcSeconds[rpcMetricIndex(kRpcRequestVote, server)], sendTime);
  DPrintf("[func-sendRequestVote rf{%d}] 向server{%d} 發送 RequestVote 完畢，耗時:{%d} ms", m_me, server,
          static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(now() - start).count()));

  if (!ok) {
    m_metrics.rpcFailed[rpcMetricIndex(kRpcRequestVote, server)]->Inc();
    return ok;  //不知道为什么不加这个的话如果服务器宕机会出现问题的，通不过2B  todo
  }
  // for !ok {
  //
  //	//ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
  //	//if ok {
  //	//	break
  //	//}
  // } //这里是发送出去了，但是不能保证他一定到达
  //对回应进行处理，要记得无论什么时候收到回复就要检查term
  std::lock_guard<std::mutex> lg(m_mtx);
  if (reply->term() > m_currentTerm) {
    becomeFollowerLocked(reply->term(), kStepDownHigherTerm);  //三变：身份，term，和投票
    return true;
  } else if (reply->term() < m_currentTerm) {
    return true;
  }
  myAssert(reply->term() == m_currentTerm, format("assert {reply.Term==rf.currentTerm} fail"));

  if (!reply->votegranted()) {
    return true;
  }
  if (!isVoterLocked(m_me) || !isVoterLocked(server)) {
    return true;  // 这张票到的时候成员表已经变了（比如自己刚被摘掉）：不再计数
  }

  *votedNum = *votedNum + 1;
  // 过半线按成员表算
  if (*votedNum >= static_cast<int>(m_voters.size()) / 2 + 1) {
    //变成leader
    *votedNum = 0;
    onVoteMajorityLocked(args->isprevote(), args->term());
  }
  return true;
}

// 持锁调用：这一轮选举拿到了成员的多数派
void Raft::onVoteMajorityLocked(bool isPreVote, int roundTerm) {
  if (m_status == Leader) {
    //如果已经是leader了，那么是就是了，不会进行下一步处理了k
    myAssert(false, format("[func-sendRequestVote-rf{%d}]  term:{%d} 同一个term当两次领导，error", m_me, m_currentTerm));
  }
  if (isPreVote) {
    // 预投票拿到多数派，且本轮预投票仍然有效（期间没有因为收到 leader 心跳/更高任期而作废），
    // 才真正开始选举（term+1、投自己、落盘、重发正式投票）
    if (m_status == Candidate && roundTerm == m_currentTerm + 1) {
      DPrintf("[func-sendRequestVote rf{%d}] pre-vote majority granted, start real election, term will bump from %d",
              m_me, m_currentTerm);
      startElectionRound(false);
    }
    return;
  }
  //	第一次变成leader，初始化状态和nextIndex、matchIndex
  m_status = Leader;
  m_becameLeaderTime = nowSteady();
  m_metrics.electionsWon->Inc();
  KVLOG_INFO("raft became leader: me=%d term=%d last_log_index=%d peers=%d voters=%d", m_me, m_currentTerm,
             getLastLogIndex(), static_cast<int>(m_peers.size()), static_cast<int>(m_voters.size()));

  DPrintf("[func-sendRequestVote rf{%d}] elect success  ,current term:{%d} ,lastLogIndex:{%d}\n", m_me, m_currentTerm,
          getLastLogIndex());

  int lastLogIndex = getLastLogIndex();
  // 当选时本地的日志全部是落盘的：别的节点是在自己那张票落盘之后才投的票（见 sendRequestVote 开头），
  // 那条记录排在本地全部日志记录之后。leader 统计提交点时自己的一票以 m_durableLogIndex 为准
  m_durableLogIndex = lastLogIndex;
  for (int i = 0; i < m_nextIndex.size(); i++) {
    m_nextIndex[i] = lastLogIndex + 1;  //有效下标从1开始，因此要+1
    m_matchIndex[i] = 0;                //每换一个领导都是从0开始，见fig2
    m_aeInflight[i] = false;            // 新任期清理上一任期的在途状态
    m_aePending[i] = false;
    m_aeEpoch[i]++;  // 旧任期的在途 AE 返回后凭 epoch 比对自动失效
    m_ackTerm[i] = -1;  // 新任期的租约从零开始：选举时的选票不算心跳确认，要等 follower 对本任期心跳的真实应答
  }
  {
    // 日志里可能有一个还没提交的成员变更（上一个 leader 提出来之后就宕机了）。同一时间只允许一个在途，
    // 它提交之前不能再提新的：记下它的下标，ProposeConfigChange 据此拒绝。它被别的日志覆盖也不要紧，
    // 那个下标迟早会提交，之后就不拦了
    m_confChangePendingIndex = 0;
    for (const raftRpcProctoc::LogEntry& entry : m_logs) {
      if (entry.logindex() > m_commitIndex && isConfigCommand(entry.command())) {
        m_confChangePendingIndex = entry.logindex();
        break;
      }
    }
  }
  {
    // 当选后立即追加一条 no-op 空操作（etcd/TiKV 同款实践）：
    // 新 leader 不能直接提交旧 term 的日志（论文 Fig8），必须当前 term 先提交一条，
    // 才能间接提交历史日志。ReadIndex 化后纯读负载不再产生新日志，
    // 没有这条 no-op 的话重启集群的历史日志将永远无法提交重放（恢复实测 0/10 丢数据的根因）。
    // kvServer 侧 apply 到该条目时 Operation 为空，不会执行任何状态机操作
    Op noOp{};  // 值初始化（RequestId=0），kvServer 侧 Operation 为空不执行任何操作
    raftRpcProctoc::LogEntry noOpEntry;
    noOpEntry.set_command(noOp.asString());
    noOpEntry.set_logterm(m_currentTerm);
    noOpEntry.set_logindex(getNewCommandIndex());
    persistLogAppend(noOpEntry.logindex(), false, {noOpEntry});
    m_logs.emplace_back(noOpEntry);
  }
  std::thread t(&Raft::doHeartBeat, this);  //马上向其他节点宣告自己就是leader
  t.detach();
}

bool Raft::sendAppendEntries(int server, int epoch, std::shared_ptr<raftRpcProctoc::AppendEntriesArgs> args,
                             std::shared_ptr<raftRpcProctoc::AppendEntriesReply> reply) {
  //这个ok是网络是否正常通信的ok，而不是requestVote rpc是否投票的rpc
  // 如果网络不通的话肯定是没有返回的，不用一直重试（心跳 tick 会兜底重发）
  DPrintf("[func-Raft::sendAppendEntries-raft{%d}] leader 向节点{%d}发送AE rpc開始 ， args->entries_size():{%d}", m_me,
          server, args->entries_size());
  const auto sendTime = nowSteady();  // leader 租约按 AE 的发送时刻计时
  m_metrics.rpcSent[rpcMetricIndex(kRpcAppendEntries, server)]->Inc();
  bool ok = m_peers[server]->AppendEntries(args.get(), reply.get());
  kvmetrics::ObserveSince(m_metrics.rpcSeconds[rpcMetricIndex(kRpcAppendEntries, server)], sendTime);

  std::lock_guard<std::mutex> lg1(m_mtx);
  // 任意 return 路径都要清在途标志并处理 pending 补发（DEFER 在 lg1 之后创建，持锁执行）
  DEFER { finishInflight(server, epoch); };

  if (!ok) {
    m_metrics.rpcFailed[rpcMetricIndex(kRpcAppendEntries, server)]->Inc();
    DPrintf("[func-Raft::sendAppendEntries-raft{%d}] leader 向节点{%d}发送AE rpc失敗", m_me, server);
    return ok;
  }
  DPrintf("[func-Raft::sendAppendEntries-raft{%d}] leader 向节点{%d}发送AE rpc成功", m_me, server);
  if (reply->appstate() == Disconnected) {
    return ok;
  }

  //对reply进行处理
  // 对于rpc通信，无论什么时候都要检查term
  if (reply->term() > m_currentTerm) {
    becomeFollowerLocked(reply->term(), kStepDownHigherTerm);  //三变
    return ok;
  } else if (reply->term() < m_currentTerm) {
    DPrintf("[func -sendAppendEntries  rf{%d}]  节点：{%d}的term{%d}<rf{%d}的term{%d}\n", m_me, server, reply->term(),
            m_me, m_currentTerm);
    return ok;
  }

  if (m_status != Leader) {
    //如果不是leader，那么就不要对返回的情况进行处理了
    return ok;
  }
  // term相等

  myAssert(reply->term() == m_currentTerm,
           format("reply.Term{%d} != rf.currentTerm{%d}   ", reply->term(), m_currentTerm));
  // follower 处理了这次 AE 并回了本任期的 term：它的日志可能没跟上（success=false），但身份确认有效，
  // 给 leader 租约和 CheckQuorum 记一笔
  recordLeaderAckLocked(server, m_currentTerm, sendTime);
  if (!reply->success()) {
    //日志不匹配，正常来说就是index要往前-1，既然能到这里，第一个日志（idnex =
    // 1）发送后肯定是匹配的，因此不用考虑变成负数 因为真正的环境不会知道是服务器宕机还是发生网络分区了
    if (reply->updatenextindex() != -100) {
      DPrintf("[func -sendAppendEntries  rf{%d}]  返回的日志term相等，但是不匹配，回缩nextIndex[%d]：{%d}\n", m_me,
              server, reply->updatenextindex());
      // 只回缩不前进：迟到的旧 reply 不能把 nextIndex 拉回（原来直接赋值有此隐患）。
      // 这里不能加不低于快照点+1 的下限：follower 的日志落后于快照点时，nextIndex 必须能落到
      // 快照点及以下，replicateToPeer 才会改发快照。之前加了下限，快照同步永远触发不了，
      // 掉队的节点永远追不上（且 leader 对着它无限重发 AE）
      m_nextIndex[server] = std::min(m_nextIndex[server], reply->updatenextindex());  //失败时不更新matchIndex
    }
    //回缩后重试（pipeline：立即补发，不等下个心跳）；若已回缩到快照点内，replicateToPeer 会改发快照
    m_aePending[server] = true;
  } else {
    // rf.matchIndex[server] = len(args.Entries) //只要返回一个响应就对其matchIndex应该对其做出反应，
    //但是这么修改是有问题的，如果对某个消息发送了多遍（心跳时就会再发送），那么一条消息会导致n次上涨
    m_matchIndex[server] = std::max(m_matchIndex[server], args->prevlogindex() + args->entries_size());
    m_nextIndex[server] = m_matchIndex[server] + 1;

    myAssert(m_nextIndex[server] <= getLastLogIndex() + 1,
             format("error msg:rf.nextIndex[%d] > lastLogIndex+1, len(rf.logs) = %d", server, m_logs.size()));

    // matchIndex 变化后按论文 Fig2 重新计算提交点（替换原"单轮心跳批次计数"提交，
    // pipeline 下 ack 跨批次分布，计数法无法正确工作）
    leaderUpdateCommitIndex();
    myAssert(m_commitIndex <= getLastLogIndex(),
             format("[func-sendAppendEntries,rf{%d}] lastLogIndex:%d  rf.commitIndex:%d\n", m_me, getLastLogIndex(),
                    m_commitIndex));

    //还有剩余日志没同步完 -> 链式续发（pipeline 核心：ack 即触发下一批）
    if (m_nextIndex[server] <= getLastLogIndex()) {
      m_aePending[server] = true;
    }
  }
  return ok;
}

void Raft::AppendEntries(google::protobuf::RpcController* controller,
                         const ::raftRpcProctoc::AppendEntriesArgs* request,
                         ::raftRpcProctoc::AppendEntriesReply* response, ::google::protobuf::Closure* done) {
  const uint64_t waitSeq = AppendEntries1(request, response);
  // 改了日志的请求要等记录落盘才能回 success：leader 把 success 当成"这一票在它那儿已经落盘"来算提交点。
  // AppendEntries1 在需要等的时候已经把 handler 转到了业务线程池，这里阻塞等的不是网络线程
  if (waitSeq != 0 && !m_persister->WaitDurable(waitSeq, PersistWaitMs)) {
    m_metrics.persistWaitTimeouts->Inc();
    // 磁盘卡住的征兆：落盘比 RPC 超时还慢。这次按失败应答，leader 会重发
    KVLOG_WARN("raft append entries: waiting for the WAL timed out, replying as a failure: me=%d record=%llu waited_ms=%d",
               m_me, static_cast<unsigned long long>(waitSeq), PersistWaitMs);
    DPrintf("[func-Raft::AppendEntries-rf{%d}] WAL 记录 %llu 没有在 %d ms 内落盘，本次应答按失败处理", m_me,
            static_cast<unsigned long long>(waitSeq), PersistWaitMs);
    // 不能回 success。回成"连接异常"：leader 忽略这一条，下个心跳重发
    response->set_appstate(Disconnected);
    response->set_success(false);
  }
  done->Run();
}

void Raft::InstallSnapshot(google::protobuf::RpcController* controller,
                           const ::raftRpcProctoc::InstallSnapshotRequest* request,
                           ::raftRpcProctoc::InstallSnapshotResponse* response, ::google::protobuf::Closure* done) {
  InstallSnapshot(request, response);

  done->Run();
}

void Raft::RequestVote(google::protobuf::RpcController* controller, const ::raftRpcProctoc::RequestVoteArgs* request,
                       ::raftRpcProctoc::RequestVoteReply* response, ::google::protobuf::Closure* done) {
  const uint64_t waitSeq = RequestVote1(request, response);
  // 票必须落盘之后才能给：没落盘就重启，本节点不记得投过他，同一任期里可能再投给别人
  if (waitSeq != 0 && !m_persister->WaitDurable(waitSeq, PersistWaitMs)) {
    m_metrics.persistWaitTimeouts->Inc();
    KVLOG_WARN("raft request vote: waiting for the WAL timed out, the vote is not granted: me=%d record=%llu waited_ms=%d",
               m_me, static_cast<unsigned long long>(waitSeq), PersistWaitMs);
    DPrintf("[func-Raft::RequestVote-rf{%d}] 投票记录 %llu 没有在 %d ms 内落盘，这张票不给", m_me,
            static_cast<unsigned long long>(waitSeq), PersistWaitMs);
    response->set_votegranted(false);
    response->set_votestate(Voted);
  }
  done->Run();
}

int Raft::GetLastSnapshotIncludeIndex() {
  std::lock_guard<std::mutex> lg(m_mtx);
  return m_lastSnapshotIncludeIndex;
}

bool Raft::LeaseReadIndex(int* readIndex) {
  std::lock_guard<std::mutex> lg(m_mtx);
  if (m_status != Leader) {
    return false;
  }
  // 成员表里只剩自己（或者和单节点集群一样只有自己能投票）时自己就是多数派，没有心跳确认可言
  if (!quorumAckedWithin(std::chrono::milliseconds(LeaderLeaseTimeoutMs), nowSteady())) {
    return false;
  }
  m_metrics.reads[kReadLease]->Inc();
  *readIndex = m_commitIndex;
  return true;
}

// 持锁调用
bool Raft::quorumAckedWithin(std::chrono::milliseconds window, std::chrono::steady_clock::time_point now) {
  if (m_voters.size() <= 1) {
    return true;  // 单节点集群自己就是多数派
  }
  // 自己算一票：凑过半还需要 m_voters.size() / 2 个别的成员（3 个成员要 1 个，5 个要 2 个）。
  // 只数成员：非成员节点（还没加进来的、已经摘掉的）回了心跳也不算
  const size_t need = m_voters.size() / 2;
  size_t acked = 0;
  for (int i : m_voters) {
    if (i == m_me || m_ackTerm[i] != m_currentTerm) {
      continue;  // 旧任期的确认不算数
    }
    if (now - m_lastAckSendTime[i] <= window) {
      ++acked;
    }
  }
  return acked >= need;
}

void Raft::recordLeaderAckLocked(int server, int term, std::chrono::steady_clock::time_point sendTime) {
  if (server < 0 || server >= static_cast<int>(m_lastAckSendTime.size())) {
    return;
  }
  m_ackTerm[server] = term;
  m_lastAckSendTime[server] = sendTime;
}

bool Raft::GetReadIndex(int* readIndex) {
  // 租约有效就不用发确认轮：正常情况下读都从这里直接返回
  if (LeaseReadIndex(readIndex)) {
    return true;
  }
  m_metrics.reads[kReadReadIndex]->Inc();
  // 租约无效（刚当选、follower 失联、自己被分区）时的兜底：向所有 follower 发一轮心跳，等多数派确认。
  // 最长阻塞 100ms，调用方要保证自己运行在业务线程池里（KvServer::Get 先调用了 DeferToWorkerPool）
  // 多数派确认上下文：acks 从 1 起步（算上自己）
  struct ReadConfirmCtx {
    std::mutex m;
    std::condition_variable cv;
    int acks = 1;
    bool confirmed = false;
  };
  auto ctx = std::make_shared<ReadConfirmCtx>();

  int term = 0;
  int commitIdx = 0;
  // 多数派按这一刻的成员表算：确认只发给成员，过半线也是按它算的（等确认的这 100ms 里成员表可能再变）
  std::vector<int> voters;
  {
    std::lock_guard<std::mutex> lg(m_mtx);
    if (m_status != Leader) {
      *readIndex = -1;
      m_metrics.readIndexUnconfirmed->Inc();
      return false;
    }
    term = m_currentTerm;
    commitIdx = m_commitIndex;
    voters = m_voters;
  }
  if (voters.size() <= 1) {
    *readIndex = commitIdx;  // 成员表里只有自己：自己就是多数派
    return true;
  }
  const int need = static_cast<int>(voters.size()) / 2 + 1;

  for (int i : voters) {
    if (i == m_me) {
      continue;
    }
    std::thread confirmThread([this, i, term, need, ctx]() {
      // 轻量心跳确认：只关心 follower 是否仍认可本 term 的 leader 身份（reply.term == term）。
      // follower 日志落后/冲突时回 success=false 但 term 已更新为我方 term，同样是有效 ack。
      // 注意：prevLogIndex 不能用 m_nextIndex[i]-1（getPrevLogInfo）——follower 落后于快照边界时
      // 该 index 可能已被截断（nextIndex <= lastSnapshotIncludeIndex 的窗口），直接用永远合法的
      // 快照边界即可，确认语义与日志匹配无关。
      auto args = std::make_shared<raftRpcProctoc::AppendEntriesArgs>();
      {
        std::lock_guard<std::mutex> lg(m_mtx);
        args->set_term(term);
        args->set_leaderid(m_me);
        args->set_prevlogindex(m_lastSnapshotIncludeIndex);
        args->set_prevlogterm(m_lastSnapshotIncludeTerm);
        // leadercommit 照实填。follower 的提交点不会因为这条消息越过快照边界
        //（提交点最多推进到 prevLogIndex + 本次条数），推进 follower 的提交点靠正常心跳
        args->set_leadercommit(m_commitIndex);
      }
      auto reply = std::make_shared<raftRpcProctoc::AppendEntriesReply>();
      const auto sendTime = nowSteady();
      bool ok = m_peers[i]->AppendEntries(args.get(), reply.get());
      if (!ok) {
        return;
      }
      {
        std::lock_guard<std::mutex> lg(m_mtx);
        if (reply->term() > m_currentTerm) {
          // 发现更高任期：立即退位，本轮确认作废
          becomeFollowerLocked(reply->term(), kStepDownHigherTerm);
          return;
        }
        // 这一轮确认本身就是一次心跳：给租约记一笔，之后的读就能走租约快路径，不用再发确认轮
        if (reply->term() == term && m_status == Leader && m_currentTerm == term) {
          recordLeaderAckLocked(i, term, sendTime);
        }
      }
      if (reply->term() != term) {
        return;  // 过期回复，不计入
      }
      std::lock_guard<std::mutex> cl(ctx->m);
      if (!ctx->confirmed) {
        ctx->acks++;
        if (ctx->acks >= need) {
          ctx->confirmed = true;
          ctx->cv.notify_all();
        }
      }
    });
    confirmThread.detach();
  }

  std::unique_lock<std::mutex> cl(ctx->m);
  bool signaled = ctx->cv.wait_for(cl, std::chrono::milliseconds(100), [&ctx] { return ctx->confirmed; });
  cl.unlock();
  if (!signaled) {
    m_metrics.readIndexUnconfirmed->Inc();
    return false;  // 100ms 内没拿到多数派确认（网络问题），让调用方重试
  }
  // 复核：等待确认期间身份/任期没有变化
  std::lock_guard<std::mutex> lg(m_mtx);
  if (m_status != Leader || m_currentTerm != term) {
    m_metrics.readIndexUnconfirmed->Inc();
    return false;
  }
  *readIndex = commitIdx;
  return true;
}

void Raft::Start(Op command, int* newLogIndex, int* newLogTerm, bool* isLeader) {
  std::lock_guard<std::mutex> lg1(m_mtx);
  //    m_mtx.lock();
  //    Defer ec1([this]()->void {
  //       m_mtx.unlock();
  //    });
  if (m_status != Leader) {
    DPrintf("[func-Start-rf{%d}]  is not leader", m_me);
    *newLogIndex = -1;
    *newLogTerm = -1;
    *isLeader = false;
    return;
  }

  *newLogIndex = appendEntryLocked(command);
  *newLogTerm = m_currentTerm;
  *isLeader = true;
}

// 持锁调用，且自己是 leader：把一条命令追加到日志末尾，立刻向全部节点复制。返回这条日志的下标
int Raft::appendEntryLocked(Op command) {
  raftRpcProctoc::LogEntry newLogEntry;
  newLogEntry.set_command(command.asString());
  newLogEntry.set_logterm(m_currentTerm);
  newLogEntry.set_logindex(getNewCommandIndex());
  // 先把这条日志记进 WAL（只是入队，落盘由写线程做），再复制给 follower。
  // leader 自己这一票要等它落盘才算数：写线程落盘之后回调 onWALDurable，提交点在那里推进
  persistLogAppend(newLogEntry.logindex(), false, {newLogEntry});
  m_logs.emplace_back(newLogEntry);

  int lastLogIndex = getLastLogIndex();

  // 写路径 pipeline：新日志提交后立即向所有 follower 复制，不等下一个心跳 tick
  //（原实现要等最多 HeartBeatTimeout=25ms，写延迟/吞吐被心跳节奏卡死）
  for (int i = 0; i < static_cast<int>(m_peers.size()); i++) {
    replicateToPeer(i);
  }

  DPrintf("[func-Start-rf{%d}]  lastLogIndex:%d\n", m_me, lastLogIndex);
  return newLogEntry.logindex();
}

// Make
// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
RaftStateView Raft::GetStateView() {
  std::lock_guard<std::mutex> lg(m_mtx);
  RaftStateView view;
  if (!m_initialized.load(std::memory_order_acquire)) {
    return view;  // init 之前成员还没有定义
  }
  view.term = m_currentTerm;
  view.votedFor = m_votedFor;
  view.isLeader = m_status == Leader;
  view.commitIndex = m_commitIndex;
  view.lastApplied = m_lastApplied;
  view.durableLogIndex = m_durableLogIndex;
  view.snapshotIndex = m_lastSnapshotIncludeIndex;
  view.snapshotTerm = m_lastSnapshotIncludeTerm;
  view.voters = m_voters;
  view.logTerms.reserve(m_logs.size());
  for (const raftRpcProctoc::LogEntry& entry : m_logs) {
    view.logTerms.push_back(entry.logterm());
  }
  return view;
}

void Raft::init(std::vector<std::shared_ptr<RaftRpcTransport>> peers, int me, std::shared_ptr<Persister> persister,
                std::shared_ptr<LockQueue<ApplyMsg>> applyCh, const std::vector<int> &initialVoters) {
  m_peers = peers;
  m_persister = persister;
  m_me = me;
  registerMetrics();  // 之后各处直接用 m_metrics 里的指针
  // Your initialization code here (2A, 2B, 2C).
  m_mtx.lock();

  // applier
  this->applyChan = applyCh;
  //    rf.ApplyMsgQueue = make(chan ApplyMsg)
  m_currentTerm = 0;
  m_status = Follower;
  m_commitIndex = 0;
  m_lastApplied = 0;
  m_logs.clear();
  for (int i = 0; i < m_peers.size(); i++) {
    m_matchIndex.push_back(0);
    m_nextIndex.push_back(0);
    m_aeInflight.push_back(false);
    m_aePending.push_back(false);
    m_aeEpoch.push_back(0);
    m_snapshotInflight.push_back(false);
    m_lastAckSendTime.push_back(std::chrono::steady_clock::time_point{});
    m_ackTerm.push_back(-1);
  }
  m_votedFor = -1;

  m_lastSnapshotIncludeIndex = 0;
  m_lastSnapshotIncludeTerm = 0;
  // 刚启动（或重启）：从现在起 minRandomizedElectionTime 之内不响应投票请求。
  // 重启的节点可能在崩溃前刚确认过某个 leader 的心跳、而这份记忆没有持久化，保守地当成"刚收到过"处理。
  // 冷启动时各节点几乎同时启动，选举定时器（300~500ms）几乎都在这个窗口之后才到期；
  // 偶尔有一轮选举正好卡在窗口边缘被拒，候选人下一个选举超时重试即可
  m_lastLeaderContact = nowSteady();
  m_becameLeaderTime = nowSteady();
  m_lastResetElectionTime = now();
  m_lastResetHearBeatTime = now();

  // initialize from state persisted before a crash：
  // checkpoint + WAL 在 Persister 构造的时候已经读完、回放好了
  const raftPersistProctoc::RaftState& restored = m_persister->RestoredRaftState();
  m_currentTerm = restored.current_term();
  m_votedFor = restored.voted_for();
  m_lastSnapshotIncludeIndex = restored.last_snapshot_include_index();
  m_lastSnapshotIncludeTerm = restored.last_snapshot_include_term();
  m_logs.clear();
  for (const raftRpcProctoc::LogEntry& entry : restored.logs()) {
    m_logs.push_back(entry);
  }
  if (m_lastSnapshotIncludeIndex > 0) {
    m_lastApplied = m_lastSnapshotIncludeIndex;
    // 快照边界内的数据视为已提交：Snapshot() 只在 index <= commitIndex 时执行，
    // 因此恢复时 commitIndex 至少是快照边界（回答上游 todo：可以且应该恢复到边界）。
    // 不恢复的话 leaderUpdateCommitIndex 的循环下界会落到边界之下，越界断言崩溃
    m_commitIndex = m_lastSnapshotIncludeIndex;
  }
  // 恢复出来的日志都是落盘了的
  m_durableLogIndex = getLastLogIndex();

  // 成员表：持久化状态里带着的（最近一次生效的）优先，初始成员表只对全新节点起作用。
  // 两种都没给（或者这份持久化状态是加成员变更之前留下的）：m_peers 里的全部节点
  if (restored.voters_size() > 0) {
    m_voters.assign(restored.voters().begin(), restored.voters().end());
  } else if (!initialVoters.empty()) {
    m_voters = initialVoters;
  } else {
    for (int i = 0; i < static_cast<int>(m_peers.size()); ++i) {
      m_voters.push_back(i);
    }
  }
  std::sort(m_voters.begin(), m_voters.end());
  m_voters.erase(std::unique(m_voters.begin(), m_voters.end()), m_voters.end());
  const size_t given = m_voters.size();
  m_voters.erase(std::remove_if(m_voters.begin(), m_voters.end(),
                                [this](int server) { return server < 0 || server >= static_cast<int>(m_peers.size()); }),
                 m_voters.end());
  if (m_voters.size() != given) {
    KVLOG_WARN("raft node started with unknown server ids in the voter list: me=%d given=%zu kept=%zu", m_me, given,
               m_voters.size());
  }
  if (m_voters.empty()) {
    // 成员表一个都不剩（只可能是持久化状态坏了）：退回"全部节点都是成员"，否则这个节点既不参选也选不出别人
    for (int i = 0; i < static_cast<int>(m_peers.size()); ++i) {
      m_voters.push_back(i);
    }
    KVLOG_WARN("raft node started with an empty voter list, falling back to all peers: me=%d peers=%zu", m_me,
               m_peers.size());
  }

  KVLOG_INFO("raft node started: me=%d term=%d last_log_index=%d last_log_term=%d snapshot_index=%d voted_for=%d peers=%d "
             "voters=%s is_voter=%d",
             m_me, m_currentTerm, getLastLogIndex(), getLastLogTerm(), m_lastSnapshotIncludeIndex, m_votedFor,
             static_cast<int>(m_peers.size()), FormatVoters(m_voters).c_str(), isVoterLocked(m_me) ? 1 : 0);
  DPrintf("[Init&ReInit] Sever %d, term %d, lastSnapshotIncludeIndex {%d} , lastSnapshotIncludeTerm {%d}", m_me,
          m_currentTerm, m_lastSnapshotIncludeIndex, m_lastSnapshotIncludeTerm);

  m_mtx.unlock();

  // 落盘回调必须赶在任何记录入队之前注册好：m_initialized 放开之前不会有记录入队（RPC handler 都提前返回，
  // 定时器也还没启动），所以放在它前面
  m_persister->SetOnDurable([this]() { onWALDurable(); });

  // 持久化状态已恢复、各成员均有定义，此后到达的 RPC 可以按正常流程处理
  m_initialized.store(true, std::memory_order_release);

  m_ioManager = std::make_unique<monsoon::IOManager>(FIBER_THREAD_NUM, FIBER_USE_CALLER_THREAD);

  // start ticker fiber to start elections
  // 启动三个循环定时器
  // todo:原来是启动了三个线程，现在是直接使用了协程，三个函数中leaderHearBeatTicker
  // 、electionTimeOutTicker执行时间是恒定的，applierTicker时间受到数据库响应延迟和两次apply之间请求数量的影响，这个随着数据量增多可能不太合理，最好其还是启用一个线程。
  m_ioManager->scheduler([this]() -> void { this->leaderHearBeatTicker(); });
  m_ioManager->scheduler([this]() -> void { this->electionTimeOutTicker(); });

  std::thread t3(&Raft::applierTicker, this);
  t3.detach();

  // std::thread t(&Raft::leaderHearBeatTicker, this);
  // t.detach();
  //
  // std::thread t2(&Raft::electionTimeOutTicker, this);
  // t2.detach();
  //
  // std::thread t3(&Raft::applierTicker, this);
  // t3.detach();
}

void Raft::Snapshot(int index, std::string snapshot) {
  std::lock_guard<std::mutex> lg(m_mtx);

  if (m_lastSnapshotIncludeIndex >= index || index > m_commitIndex) {
    DPrintf(
        "[func-Snapshot-rf{%d}] rejects replacing log with snapshotIndex %d as current snapshotIndex %d is larger or "
        "smaller ",
        m_me, index, m_lastSnapshotIncludeIndex);
    return;
  }
  auto lastLogIndex = getLastLogIndex();  //为了检查snapshot前后日志是否一样，防止多截取或者少截取日志

  //制造完此快照后剩余的所有日志
  int newLastSnapshotIncludeIndex = index;
  int newLastSnapshotIncludeTerm = m_logs[getSlicesIndexFromLogIndex(index)].logterm();
  std::vector<raftRpcProctoc::LogEntry> trunckedLogs;
  // todo :这种写法有点笨，待改进，而且有内存泄漏的风险
  for (int i = index + 1; i <= getLastLogIndex(); i++) {
    //注意有=，因为要拿到最后一个日志
    trunckedLogs.push_back(m_logs[getSlicesIndexFromLogIndex(i)]);
  }
  m_lastSnapshotIncludeIndex = newLastSnapshotIncludeIndex;
  m_lastSnapshotIncludeTerm = newLastSnapshotIncludeTerm;
  m_logs = trunckedLogs;
  m_commitIndex = std::max(m_commitIndex, index);
  m_lastApplied = std::max(m_lastApplied, index);

  // rf.lastApplied = index //lastApplied 和 commit应不应该改变呢？？？ 为什么  不应该改变吧
  // 新的 checkpoint（快照边界 + 截断后的日志 + 状态机快照）交给写线程异步落盘
  persistCheckpoint(std::move(snapshot));

  DPrintf("[SnapShot]Server %d snapshot snapshot index {%d}, term {%d}, loglen {%d}", m_me, index,
          m_lastSnapshotIncludeTerm, static_cast<int>(m_logs.size()));
  myAssert(m_logs.size() + m_lastSnapshotIncludeIndex == lastLogIndex,
           format("len(rf.logs){%d} + rf.lastSnapshotIncludeIndex{%d} != lastLogjInde{%d}", m_logs.size(),
                  m_lastSnapshotIncludeIndex, lastLogIndex));
  m_metrics.snapshotsCreated->Inc();
  KVLOG_INFO("raft snapshot created: me=%d snapshot_index=%d snapshot_term=%d remaining_entries=%d", m_me, index,
             m_lastSnapshotIncludeTerm, static_cast<int>(m_logs.size()));
}

// =====================================================================
// 成员变更
// =====================================================================

std::vector<int> Raft::Voters() {
  std::lock_guard<std::mutex> lg(m_mtx);
  return m_voters;
}

bool Raft::isConfigCommand(const std::string &command) {
  // 只看前缀：后面还有别的字段（Key 里的节点号、ClientId 等）。
  //（十六进制转义后面要接别的字符时得拆成两个字面量，否则 \x09A 会被当成一个转义）
  static const std::string kAdd = std::string("\x0a\x09", 2) + kOpAddServer;
  static const std::string kRemove = std::string("\x0a\x0c", 2) + kOpRemoveServer;
  return command.compare(0, kAdd.size(), kAdd) == 0 || command.compare(0, kRemove.size(), kRemove) == 0;
}

// 持锁调用，change 所在的日志下标是 m_lastApplied（见 getApplyLogs）
void Raft::applyConfigChangeLocked(const Op &change) {
  const bool add = change.Operation == kOpAddServer;
  myAssert(add || change.Operation == kOpRemoveServer,
           format("[func-applyConfigChangeLocked-rf{%d}] 不是成员变更命令：%s", m_me, change.Operation.c_str()));
  const int server = std::atoi(change.Key.c_str());
  auto it = std::lower_bound(m_voters.begin(), m_voters.end(), server);
  if (add) {
    if (it == m_voters.end() || *it != server) {
      m_voters.insert(it, server);
    }
  } else if (it != m_voters.end() && *it == server) {
    m_voters.erase(it);
  }
  // 成员表记进 WAL（checkpoint 里的那一份要到下次做 checkpoint 才更新，这中间重启靠这条记录恢复）。
  // 不动 m_lastPersistSeq：它表示的是"本地日志都记进去了"，这条记录不是日志
  m_persister->SaveVoters(m_voters);
  if (m_confChangePendingIndex == m_lastApplied) {
    m_confChangePendingIndex = 0;
  }
  m_metrics.configChanges[add ? kConfigAdd : kConfigRemove]->Inc();
  KVLOG_INFO("raft config changed: me=%d log_index=%d op=%s server=%d voters=%s", m_me, m_lastApplied, add ? "add" : "remove",
             server, FormatVoters(m_voters).c_str());
  if (m_status != Follower && !isVoterLocked(m_me)) {
    // 自己被摘出成员表：不能再当 leader。新成员表里的多数派已经不包含自己，还按旧成员表提交日志就是脑裂。
    // 退位之前先把最新的提交点发一轮：别的节点此刻多半已经存下这条日志、只是还不知道它提交了，
    // 不知道就还按旧成员表算多数派。发出去它们就能直接应用这条变更，不用先经历一轮选举
    //（这一轮丢了也不要紧：它们按旧成员表来拉票，自己这边照样投票）
    for (int i = 0; i < static_cast<int>(m_peers.size()); ++i) {
      replicateToPeer(i);
    }
    becomeFollowerLocked(m_currentTerm, kStepDownRemoved);
  }
}

bool Raft::ProposeConfigChange(const Op &change, int *newLogIndex, int *newLogTerm, std::string *why,
                               bool *retryable) {
  std::lock_guard<std::mutex> lg(m_mtx);
  *newLogIndex = -1;
  *newLogTerm = -1;
  *retryable = true;
  const bool add = change.Operation == kOpAddServer;
  myAssert(add || change.Operation == kOpRemoveServer,
           format("[func-ProposeConfigChange-rf{%d}] 不是成员变更命令：%s", m_me, change.Operation.c_str()));
  // 先看是不是 leader：follower 手里的成员表可能落后于集群，不能拿它回答"已经是这个状态了"
  if (m_status != Leader) {
    *why = "不是 leader";
    return false;
  }
  const bool numeric = !change.Key.empty() && change.Key.find_first_not_of("0123456789") == std::string::npos;
  const long value = numeric ? std::strtol(change.Key.c_str(), nullptr, 10) : -1;
  const int server = value < static_cast<long>(m_peers.size()) ? static_cast<int>(value) : -1;
  if (server < 0) {
    // 换个节点重试也没用
    *retryable = false;
    *why = format("节点号不存在：%s（已有 0~%d）", change.Key.c_str(), static_cast<int>(m_peers.size()) - 1);
    return false;
  }
  if (!add && m_voters.size() == 1 && isVoterLocked(server)) {
    *retryable = false;
    *why = "去掉它之后一个成员都不剩了";
    return false;
  }
  if (m_confChangePendingIndex > m_commitIndex) {
    *why = format("上一个成员变更（日志下标 %d）还没提交", m_confChangePendingIndex);
    return false;
  }
  if (add && m_matchIndex[server] < m_commitIndex) {
    // 要加进来的节点得先以非成员身份追平日志：加进来之后提交点就要按新的多数派算，它要是落后很多，集群会卡住
    *why = format("节点 %d 还没追平日志（已复制到 %d，提交点 %d），稍后再试", server, m_matchIndex[server],
                  m_commitIndex);
    return false;
  }
  *newLogIndex = appendEntryLocked(change);
  *newLogTerm = m_currentTerm;
  m_confChangePendingIndex = *newLogIndex;
  return true;
}