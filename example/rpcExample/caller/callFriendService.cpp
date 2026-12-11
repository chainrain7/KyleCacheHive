//
//
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>

// #include "mprpcapplication.h"
#include "rpcExample/friend.pb.h"

#include "mprpcchannel.h"
#include "mprpcconfig.h"
#include "mprpccontroller.h"
#include "rpcprovider.h"

namespace {

// provider 监听建立之后才把本节点的地址追加进这个文件（见 RpcProvider::Run），所以等它出现再连。
// 地址不能写死：写死的话，换一台主机名解析结果不同的机器（provider 监听的是解析出来的地址）就连不上了
const char *const kNodeInfoFile = "rpc_test.conf";
constexpr int kWaitMs = 10000;

bool WaitForProvider(std::string *ip, short *port) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(kWaitMs);
  while (true) {
    // MprpcConfig::LoadConfigFile 在文件不存在时直接退出进程，所以先看文件在不在
    if (access(kNodeInfoFile, F_OK) == 0) {
      MprpcConfig config;
      config.LoadConfigFile(kNodeInfoFile);
      const std::string nodeIp = config.Load("node1ip");
      const std::string nodePort = config.Load("node1port");
      if (!nodeIp.empty() && !nodePort.empty()) {
        *ip = nodeIp;
        *port = static_cast<short>(atoi(nodePort.c_str()));
        return true;
      }
    }
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    usleep(20 * 1000);
  }
}

}  // namespace

int main(int argc, char **argv) {
  std::string ip;
  short port = 0;
  if (!WaitForProvider(&ip, &port)) {
    std::cout << kWaitMs / 1000 << " 秒内 " << kNodeInfoFile << " 里没有出现 provider 的地址（node1ip / node1port）"
              << std::endl;
    return 1;
  }
  std::cout << "provider 地址：" << ip << ":" << port << std::endl;

  // 演示调用远程发布的rpc方法Login
  fixbug::FiendServiceRpc_Stub stub(
      new MprpcChannel(ip, port, true));  //注册进自己写的channel类，channel类用于自定义发送格式和负责序列化等操作
  // rpc方法的请求参数
  fixbug::GetFriendsListRequest request;
  request.set_userid(1000);
  // rpc方法的响应
  fixbug::GetFriendsListResponse response;
  // 发起rpc方法的调用,消费这的stub最后都会调用到channel的 call_method方法  同步的rpc调用过程  MprpcChannel::callmethod
  MprpcController controller;
  //長連接測試 ，發送10次請求
  int count = 10;
  while (count--) {
    std::cout << " 倒数" << count << "次发起RPC请求" << std::endl;
    stub.GetFriendsList(&controller, &request, &response, nullptr);
    // RpcChannel->RpcChannel::callMethod 集中来做所有rpc方法调用的参数序列化和网络发送

    // 一次rpc调用完成，读调用的结果
    // rpc调用是否失败由框架来决定（rpc调用失败 ！= 业务逻辑返回false）
    // rpc和业务本质上是隔离的
    if (controller.Failed()) {
      std::cout << controller.ErrorText() << std::endl;
    } else {
      if (0 == response.result().errcode()) {
        std::cout << "rpc GetFriendsList response success!" << std::endl;
        int size = response.friends_size();
        for (int i = 0; i < size; i++) {
          std::cout << "index:" << (i + 1) << " name:" << response.friends(i) << std::endl;
        }
      } else {
        //这里不是rpc失败，
        // 而是业务逻辑的返回值是失败
        // 两者要区分清楚
        std::cout << "rpc GetFriendsList response error : " << response.result().errmsg() << std::endl;
      }
    }
    sleep(5);  // sleep 5 seconds
  }
  return 0;
}
