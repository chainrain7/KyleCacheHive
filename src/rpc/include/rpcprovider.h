#pragma once
#include <google/protobuf/descriptor.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include "google/protobuf/service.h"
#include "handlerpool.h"
#include "metrics.h"

// 框架提供的专门发布rpc服务的网络对象类
// todo:现在rpc客户端变成了 长连接，因此rpc服务器这边最好提供一个定时器，用以断开很久没有请求的连接。
// todo：为了配合这个，那么rpc客户端那边每次发送之前也需要真正的
class RpcProvider {
 public:
  // 这里是框架提供给外部使用的，可以发布rpc方法的函数接口
  void NotifyService(google::protobuf::Service *service);

  // 启动rpc服务节点，开始提供rpc远程网络调用服务
  // configFileName：节点信息文件，本节点的 ip/port 在监听建立之后追加到这个文件里（默认 test.conf）
  void Run(int nodeIndex, short port, const std::string &configFileName = "test.conf");

  // 供 handler 调用：把当前这个请求转交给业务线程池，从头重新执行一遍。
  //
  // handler 默认在收包的网络线程里直接执行（没有线程切换的开销）。会长时间阻塞的 handler 在即将阻塞的位置
  // 先调用这个函数：返回 true 表示请求已转交，当前这次调用直接 return，什么都不用做；返回 false 表示当前已经在
  // 业务线程里（或者不在 RPC handler 上下文中），按慢路径继续执行即可。
  // 要求函数返回 true 之前不做任何有副作用的操作，因为整个 handler 会被重新执行。
  //（服务包装函数在 handler 返回后照常调用 done->Run()：这次作废调用的回包会被自动忽略，不用特殊处理）
  static bool DeferToWorkerPool();

 private:
  // 组合EventLoop
  muduo::net::EventLoop m_eventLoop;
  std::shared_ptr<muduo::net::TcpServer> m_muduo_server;

  // service服务类型信息
  // 每个方法一个"收到的请求数"和一个"handler 执行耗时"的指标（rpc_requests_total / rpc_handler_seconds，
  // 标签 service、method），NotifyService 里登记一次，之后无锁更新
  struct MethodInfo {
    google::protobuf::MethodDescriptor const *descriptor;
    kvmetrics::Counter *received;
    kvmetrics::Histogram *seconds;
    kvmetrics::Histogram *queueSeconds;  // rpc_queue_seconds：请求到达到 handler 开始执行之间排队的时间
  };
  struct ServiceInfo {
    google::protobuf::Service *m_service;                           // 保存服务对象
    std::unordered_map<std::string, MethodInfo> m_methodMap;  // 保存服务方法
  };
  // 存储注册成功的服务对象和其服务方法的所有信息
  std::unordered_map<std::string, ServiceInfo> m_serviceMap;

  // handler 的工作线程池。handler 默认在网络线程里执行，只有调用 DeferToWorkerPool() 的请求才到这里执行，
  // 所以下面只放会被阻塞的 handler，不会占住网络线程
  HandlerPool m_handlerPool;

  // 正在当前线程里执行、还没有决定去留的那个请求（只在网络线程分发 handler 的期间非空）
  struct PendingDispatch {
    std::function<void()> run;          // 完整的一次 handler 调用，可以拿到别的线程重新执行
    std::shared_ptr<bool> deferred;     // handler 是否要求转交线程池（与回包闭包共享）
  };
  inline static thread_local PendingDispatch *t_pending = nullptr;

  // 把 node<index>ip / node<index>port 两行追加到节点信息文件
  static void AppendNodeInfo(const std::string &configFileName, int nodeIndex, const std::string &ip, short port);

  // 新的socket连接回调
  void OnConnection(const muduo::net::TcpConnectionPtr &);
  // 已建立连接用户的读写事件回调
  void OnMessage(const muduo::net::TcpConnectionPtr &, muduo::net::Buffer *, muduo::Timestamp);
  // 解析并分发一帧完整的请求；返回 false 表示协议错误，需要断开连接
  bool HandleFrame(const muduo::net::TcpConnectionPtr &, const std::string &recv_buf);
  // Closure的回调操作，用于序列化rpc的响应和网络发送
  void SendRpcResponse(const muduo::net::TcpConnectionPtr &, std::shared_ptr<google::protobuf::Message> response);
  // handler 完成后的回调对象（定义在 rpcprovider.cpp）
  class ResponseClosure;

 public:
  ~RpcProvider();
};