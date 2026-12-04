#include "mprpcchannel.h"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cerrno>
#include <chrono>
#include <string>
#include <thread>
#include "config.h"
#include "mprpccontroller.h"
#include "rpcheader.pb.h"
#include "rpcframe.h"
#include "rprintfault.h"
#include "util.h"

namespace {

// 从 fd 上恰好读满 n 字节（循环处理短读）。fd 已设置 SO_RCVTIMEO：超时、出错、对端关闭都返回 false
bool RecvAll(int fd, char *buf, size_t n) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = recv(fd, buf + got, n - got, 0);
    if (r < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (r == 0) {
      return false;  // 对端关闭连接
    }
    got += static_cast<size_t>(r);
  }
  return true;
}

// 带超时的连接：非阻塞 connect + poll 等可写 + SO_ERROR 判定成败，返回时 fd 已恢复原来的阻塞属性。
// *errOut 是失败原因（errno 值；超时为 ETIMEDOUT）
bool ConnectWithTimeout(int fd, const struct sockaddr* addr, socklen_t addrlen, int timeoutMs, int* errOut) {
  const int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    *errOut = errno;
    return false;
  }
  bool ok = true;
  if (connect(fd, addr, addrlen) != 0) {
    if (errno != EINPROGRESS) {
      ok = false;
      *errOut = errno;
    } else {
      struct pollfd pfd = {};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      int ret;
      do {
        ret = poll(&pfd, 1, timeoutMs);
      } while (ret < 0 && errno == EINTR);
      if (ret == 0) {
        ok = false;
        *errOut = ETIMEDOUT;
      } else if (ret < 0) {
        ok = false;
        *errOut = errno;
      } else {
        int soError = 0;
        socklen_t len = sizeof(soError);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soError, &len) < 0) {
          soError = errno;
        }
        if (soError != 0) {
          ok = false;
          *errOut = soError;
        }
      }
    }
  }
  // 恢复阻塞模式：之后的 send/recv 由 SO_SNDTIMEO/SO_RCVTIMEO 约束时长
  fcntl(fd, F_SETFL, flags);
  return ok;
}

}  // namespace

/*
线上格式（请求、响应两个方向相同）：[4 字节大端长度][payload]
请求 payload：header_size + service_name method_name args_size + args
*/
// 所有通过stub代理对象调用的rpc方法，都会走到这里了，
// 统一通过rpcChannel来调用方法
// 统一做rpc方法调用的数据数据序列化和网络发送
void MprpcChannel::CallMethod(const google::protobuf::MethodDescriptor* method,
                              google::protobuf::RpcController* controller, const google::protobuf::Message* request,
                              google::protobuf::Message* response, google::protobuf::Closure* done) {
  // 故障注入（测试用；没设置 KVRAFT_FAULT_FILE 时这两步什么都不做）：发送方一侧的延迟 / 丢弃。
  // 放在串行锁之前：被丢弃的请求不排在同一连接的在途请求后面，直接失败
  const int faultDelayMs = rpcfault::DelayMsOut(m_port);
  if (faultDelayMs > 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(faultDelayMs));
  }
  if (rpcfault::ShouldDropOut(m_port)) {
    controller->SetFailed("dropped by fault injection (out)");
    return;
  }
  // 单连接串行化：整个 连接->发送->接收 过程持锁，防止并发调用同一 fd 导致帧交错
  std::lock_guard<std::mutex> callLock(m_callMtx);
  if (m_clientFd == -1) {
    std::string errMsg;
    bool rt = newConnect(m_ip.c_str(), m_port, &errMsg);
    if (!rt) {
      DPrintf("[func-MprpcChannel::CallMethod]重连接ip：{%s} port{%d}失败", m_ip.c_str(), m_port);
      controller->SetFailed(errMsg);
      return;
    } else {
      DPrintf("[func-MprpcChannel::CallMethod]连接ip：{%s} port{%d}成功", m_ip.c_str(), m_port);
    }
  }

  const google::protobuf::ServiceDescriptor* sd = method->service();
  std::string service_name = sd->name();     // service_name
  std::string method_name = method->name();  // method_name

  // 获取参数的序列化字符串长度 args_size
  uint32_t args_size{};
  std::string args_str;
  if (request->SerializeToString(&args_str)) {
    args_size = args_str.size();
  } else {
    controller->SetFailed("serialize request error!");
    return;
  }
  RPC::RpcHeader rpcHeader;
  rpcHeader.set_service_name(service_name);
  rpcHeader.set_method_name(method_name);
  rpcHeader.set_args_size(args_size);
  // 告诉对端请求来自哪个节点（本进程的 RPC 监听端口，纯客户端为 0），故障注入的 in 规则按它匹配
  rpcHeader.set_caller_port(static_cast<uint32_t>(rpcfault::LocalPort()));

  std::string rpc_header_str;
  if (!rpcHeader.SerializeToString(&rpc_header_str)) {
    controller->SetFailed("serialize rpc header error!");
    return;
  }

  // 使用protobuf的CodedOutputStream来构建发送的数据流
  std::string send_rpc_str;  // 用来存储最终发送的数据
  {
    // 创建一个StringOutputStream用于写入send_rpc_str
    google::protobuf::io::StringOutputStream string_output(&send_rpc_str);
    google::protobuf::io::CodedOutputStream coded_output(&string_output);

    // 先写入header的长度（变长编码）
    coded_output.WriteVarint32(static_cast<uint32_t>(rpc_header_str.size()));

    // 不需要手动写入header_size，因为上面的WriteVarint32已经包含了header的长度信息
    // 然后写入rpc_header本身
    coded_output.WriteString(rpc_header_str);
  }

  // 最后，将请求参数附加到send_rpc_str后面，并加上 4 字节长度前缀组成一帧
  send_rpc_str += args_str;
  send_rpc_str = rpcframe::Encode(send_rpc_str);

  // 打印调试信息
  //    std::cout << "============================================" << std::endl;
  //    std::cout << "header_size: " << header_size << std::endl;
  //    std::cout << "rpc_header_str: " << rpc_header_str << std::endl;
  //    std::cout << "service_name: " << service_name << std::endl;
  //    std::cout << "method_name: " << method_name << std::endl;
  //    std::cout << "args_str: " << args_str << std::endl;
  //    std::cout << "============================================" << std::endl;

  // 发送rpc请求：循环处理部分写（send 返回 < size 时继续写完），失败重连一次重发
  size_t sent = 0;
  while (sent < send_rpc_str.size()) {
    ssize_t n = send(m_clientFd, send_rpc_str.data() + sent, send_rpc_str.size() - sent, 0);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      char errtxt[512] = {0};
      sprintf(errtxt, "send error! errno:%d", errno);
      close(m_clientFd);
      m_clientFd = -1;
      std::string errMsg;
      bool rt = newConnect(m_ip.c_str(), m_port, &errMsg);
      if (!rt) {
        controller->SetFailed(errMsg);
        return;
      }
      sent = 0;  // 重连成功后从头重发
      continue;
    }
    sent += static_cast<size_t>(n);
  }
  /*
从时间节点来说，这里将请求发送过去之后rpc服务的提供者就会开始处理，返回的时候就代表着已经返回响应了
*/

  // 接收响应：[4 字节长度][response]，按长度把整帧读满。
  // 原实现只 recv 一次、缓冲区 4096 字节：响应超过 4KB 或分多个 TCP 段到达时解析失败，
  // 空响应则一个字节都收不到（只能等超时）。fd 已设置 SO_RCVTIMEO，对端卡死时不会无限阻塞
  auto failRecv = [this, controller](const char *stage) {
    const int err = errno;
    close(m_clientFd);  // 超时/错误后连接状态不可信（半截响应可能还在路上），强制重连
    m_clientFd = -1;
    char errtxt[512] = {0};
    sprintf(errtxt, "recv %s! stage:%s errno:%d", (err == EAGAIN || err == EWOULDBLOCK) ? "timeout" : "error", stage,
            err);
    controller->SetFailed(errtxt);
  };

  char lenBuf[4] = {0};
  if (!RecvAll(m_clientFd, lenBuf, sizeof(lenBuf))) {
    failRecv("frame header");
    return;
  }
  const uint32_t frameLen = rpcframe::DecodeLength(lenBuf);
  if (frameLen > rpcframe::kMaxFrameLength) {
    close(m_clientFd);
    m_clientFd = -1;
    controller->SetFailed("recv error! invalid frame length");
    return;
  }
  std::string recv_buf(frameLen, '\0');
  if (frameLen > 0 && !RecvAll(m_clientFd, &recv_buf[0], frameLen)) {
    failRecv("frame body");
    return;
  }

  // 反序列化rpc调用的响应数据（失败说明帧内容损坏，连接已不可信）
  if (!response->ParseFromString(recv_buf)) {
    close(m_clientFd);
    m_clientFd = -1;
    controller->SetFailed("parse error! invalid response frame");
    return;
  }
}

bool MprpcChannel::newConnect(const char* ip, uint16_t port, string* errMsg) {
  int clientfd = socket(AF_INET, SOCK_STREAM, 0);
  if (-1 == clientfd) {
    char errtxt[512] = {0};
    sprintf(errtxt, "create socket error! errno:%d", errno);
    m_clientFd = -1;
    *errMsg = errtxt;
    return false;
  }

  // 收发超时：对端卡死/被 STOP（TCP 连接不断但不回数据）时，recv 不能无限阻塞，
  // 否则调用线程永久挂起（心跳/选举线程泄漏，客户端死锁）
  struct timeval tv;
  tv.tv_sec = RpcRecvTimeoutMs / 1000;
  tv.tv_usec = (RpcRecvTimeoutMs % 1000) * 1000;
  setsockopt(clientfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  setsockopt(clientfd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(port);
  server_addr.sin_addr.s_addr = inet_addr(ip);
  // 连接rpc服务节点（带超时，不用阻塞 connect）
  int err = 0;
  if (!ConnectWithTimeout(clientfd, (struct sockaddr*)&server_addr, sizeof(server_addr), RpcConnectTimeoutMs, &err)) {
    close(clientfd);
    char errtxt[512] = {0};
    sprintf(errtxt, "connect fail! errno:%d", err);
    m_clientFd = -1;
    *errMsg = errtxt;
    return false;
  }
  m_clientFd = clientfd;
  return true;
}

MprpcChannel::MprpcChannel(string ip, short port, bool connectNow) : m_ip(ip), m_port(port), m_clientFd(-1) {
  // connectNow=false：延迟连接，第一次 CallMethod 时才建连（raft 节点间用这种）；
  // connectNow=true：构造时就尝试连接，最多试 4 次，都失败了也照常构造，之后调用时再重连
  if (!connectNow) {
    return;
  }
  std::string errMsg;
  auto rt = newConnect(ip.c_str(), port, &errMsg);
  int tryCount = 3;
  while (!rt && tryCount--) {
    std::cout << errMsg << std::endl;
    rt = newConnect(ip.c_str(), port, &errMsg);
  }
}