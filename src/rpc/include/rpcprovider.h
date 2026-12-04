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

 private:
  // 组合EventLoop
  muduo::net::EventLoop m_eventLoop;
  std::shared_ptr<muduo::net::TcpServer> m_muduo_server;

  // service服务类型信息
  struct ServiceInfo {
    google::protobuf::Service *m_service;                                                     // 保存服务对象
    std::unordered_map<std::string, const google::protobuf::MethodDescriptor *> m_methodMap;  // 保存服务方法
  };
  // 存储注册成功的服务对象和其服务方法的所有信息
  std::unordered_map<std::string, ServiceInfo> m_serviceMap;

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

 public:
  ~RpcProvider();
};