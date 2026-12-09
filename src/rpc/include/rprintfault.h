#pragma once

#include <cstdint>
#include <string>

// RPC 故障注入（测试用）：按规则文件对指定节点之间的 RPC 请求做丢弃 / 延迟，用来模拟网络分区、丢包和延迟。
//
// 开启方式：环境变量 KVRAFT_FAULT_FILE 指向规则文件。不设置时所有判定都是"不注入"，只剩一次原子读的开销，
// 所以正常部署不需要关心这个模块。
//
// 规则文件每行一条，# 开头是注释：
//   <本机端口|*> <in|out> <drop>  <对端端口|*> <百分比>
//   <本机端口|*> <in|out> <delay> <对端端口|*> <最小毫秒> <最大毫秒>
// 例：
//   7788 out drop * 100      监听端口是 7788 的进程：发出的所有请求全部丢弃（发不出去）
//   *    in  drop 7788 50    任何进程：收到来自端口 7788 的请求丢弃一半（不处理也不回包，调用方等到接收超时）
//   7788 out delay * 50 150  监听端口是 7788 的进程：发出的请求延迟 50~150ms 再发
// "本机端口" 是本进程的 RPC 监听端口（RpcProvider::Run 里登记）；纯客户端进程没有监听端口，只能匹配到 *。
// out 规则在发送方生效，in 规则在接收方生效；对端的端口取自请求头里的 caller_port（in 规则）或连接目标端口（out 规则）。
// 文件改动后自动生效：判定时按修改时间惰性检查，最多每 100ms 检查一次。规则解析失败的行会被跳过并打印提示。
namespace rpcfault {

// 一条规则解析之后的内容。端口为 0 表示 *（任意端口）
struct FaultRule {
  int localPort = 0;  // 0 表示 *（任何本机端口）
  bool inbound = false;
  bool drop = true;
  int peerPort = 0;  // 0 表示 *
  int percent = 0;   // drop：丢弃百分比
  int minMs = 0;     // delay：延迟区间
  int maxMs = 0;
};

// 解析一行规则（格式见文件开头，行里的 # 注释要先去掉）。格式不对返回 false，reason 带回原因。
// 规则表加载规则文件时用它，单元测试也直接测它
bool ParseFaultRule(const std::string &line, FaultRule *rule, std::string *reason);

// 登记本进程的 RPC 监听端口（RpcProvider::Run 调用）
void SetLocalPort(int port);
// 本进程的 RPC 监听端口，没有则为 0
int LocalPort();

// 发往对端端口 peerPort 的请求是否应被丢弃
bool ShouldDropOut(int peerPort);
// 发往对端端口 peerPort 的请求应延迟多少毫秒再发，0 表示不延迟
int DelayMsOut(int peerPort);

// 来自端口 callerPort 的入站请求是否应被丢弃
bool ShouldDropIn(int callerPort);
// 来自端口 callerPort 的入站请求应延迟多少毫秒再处理，0 表示不延迟
int DelayMsIn(int callerPort);

// 当前生效的规则条数（测试和诊断用）
int ActiveRules();

}  // namespace rpcfault
