//
//

#ifndef SKIP_LIST_ON_RAFT_CLERK_H
#define SKIP_LIST_ON_RAFT_CLERK_H
#include <arpa/inet.h>
#include <netinet/in.h>
#include <raftServerRpcUtil.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <cerrno>
#include <random>
#include <string>
#include <vector>
#include "kvServerRPC.pb.h"
#include "mprpcconfig.h"
class Clerk {
 private:
  std::vector<std::shared_ptr<raftServerRpcUtil>>
      m_servers;  //保存所有raft节点的fd //todo：全部初始化为-1，表示没有连接上
  std::string m_clientId;
  int m_requestId;
  int m_recentLeaderId;  //只是有可能是领导

  std::string Uuid() {
    // rand() 未播种：不同进程的首个 rand() 返回值固定相同，多个 clerk 会拿到同一 clientId，
    // 服务端去重表（clientId->requestId）会把别的客户端请求误判为重复 -> 丢写。
    // 改用 thread_local 随机引擎 + 真随机种子。
    static thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<int> dist(0, 999999999);
    return std::to_string(dist(rng)) + std::to_string(dist(rng)) + std::to_string(dist(rng)) +
           std::to_string(dist(rng));
  }  //用于返回随机的clientId

  //    MakeClerk  todo
  void PutAppend(std::string key, std::string value, std::string op);

 public:
  //对外暴露的三个功能和初始化
  void Init(std::string configFileName);
  std::string Get(std::string key);

  void Put(std::string key, std::string value);
  void Append(std::string key, std::string value);

  // 成员变更：op 是 kOpAddServer / kOpRemoveServer（见 util.h），server 是节点号。和读写一样自己找 leader，
  // 提不出来就换节点重试，直到成功或者过了 timeoutMs。
  // 成功返回 true，voters 是生效之后的成员表（"voters=0,1,2"）；失败返回 false，error 是原因：
  // 以 ErrConfig 开头的是重试也没用的（节点号不存在、去掉之后一个成员都不剩），其余是超时之前没有成功
  //（调用的线程不能是 raft 的网络线程：PutAppend 在 leader 上要等共识）
  bool Configure(const std::string &op, int server, std::string *voters, std::string *error, int timeoutMs = 15000);

 public:
  Clerk();
};

#endif  // SKIP_LIST_ON_RAFT_CLERK_H
