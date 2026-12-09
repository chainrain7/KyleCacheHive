#include "rpcprovider.h"
#include <arpa/inet.h>
#include <netdb.h>
#include <unistd.h>
#include <chrono>
#include <cstring>
#include <fstream>
#include <string>
#include <thread>
#include "rpcheader.pb.h"
#include "rpcframe.h"
#include "rprintfault.h"
#include "util.h"

namespace {

// RPC 框架自己的指标。进程里第一次用到时登记一次，之后无锁更新（登记表里有一把锁，不能每个请求都去查）
enum ProtocolError {
  kFrameTooLarge = 0,
  kHeaderUnparsable,
  kArgsUnreadable,
  kRequestUnparsable,
  kUnknownService,
  kUnknownMethod,
  kResponseUnserializable,
  kProtocolErrorCount
};
const char *const kProtocolErrorNames[kProtocolErrorCount] = {"frame_too_large", "header_unparsable", "args_unreadable",
                                                             "request_unparsable", "unknown_service", "unknown_method",
                                                             "response_unserializable"};

struct ProviderMetrics {
  kvmetrics::Counter *deferred = kvmetrics::GetCounter("rpc_deferred_total");  // 转交业务线程池执行的请求
  kvmetrics::Counter *faultDropped = kvmetrics::GetCounter("rpc_fault_injected_total", {{"effect", "dropped"}});
  kvmetrics::Counter *faultDelayed = kvmetrics::GetCounter("rpc_fault_injected_total", {{"effect", "delayed"}});
  kvmetrics::Counter *errors[kProtocolErrorCount]{};

  ProviderMetrics() {
    for (int i = 0; i < kProtocolErrorCount; ++i) {
      errors[i] = kvmetrics::GetCounter("rpc_protocol_errors_total", {{"reason", kProtocolErrorNames[i]}});
    }
  }
};

ProviderMetrics &PM() {
  static ProviderMetrics metrics;
  return metrics;
}

}  // namespace

/*
service_name =>  service描述
                        =》 service* 记录服务对象
                        method_name  =>  method方法对象
json   protobuf
*/
// handler 完成后的回调：序列化并发送响应，然后自我销毁（与 protobuf NewCallback 创建的闭包语义一致）。
// 持有一份 response 的 shared_ptr 和连接：即使 handler 转交到业务线程池执行，发送前两者也一定存活。
// 请求被转交时，网络线程里那次作废的调用同样会走到 Run()——这次不发送，回调对象留给线程池里的重新执行用
class RpcProvider::ResponseClosure : public google::protobuf::Closure {
 public:
  ResponseClosure(RpcProvider *provider, const muduo::net::TcpConnectionPtr &conn,
                  std::shared_ptr<google::protobuf::Message> response, std::shared_ptr<bool> deferred)
      : m_provider(provider), m_conn(conn), m_response(std::move(response)), m_deferred(std::move(deferred)) {}

  void Run() override {
    if (*m_deferred) {
      return;
    }
    m_provider->SendRpcResponse(m_conn, m_response);
    delete this;
  }

 private:
  RpcProvider *m_provider;
  muduo::net::TcpConnectionPtr m_conn;
  std::shared_ptr<google::protobuf::Message> m_response;
  std::shared_ptr<bool> m_deferred;
};

// 这里是框架提供给外部使用的，可以发布rpc方法的函数接口
// 只是简单的把服务描述符和方法描述符全部保存在本地而已
void RpcProvider::NotifyService(google::protobuf::Service *service) {
  ServiceInfo service_info;

  // 获取了服务对象的描述信息
  const google::protobuf::ServiceDescriptor *pserviceDesc = service->GetDescriptor();
  // 获取服务的名字
  std::string service_name = pserviceDesc->name();
  // 获取服务对象service的方法的数量
  int methodCnt = pserviceDesc->method_count();

  KVLOG_INFO("rpc service published: service=%s methods=%d", service_name.c_str(), methodCnt);

  for (int i = 0; i < methodCnt; ++i) {
    // 获取了服务对象指定下标的服务方法的描述（抽象描述） UserService   Login
    const google::protobuf::MethodDescriptor *pmethodDesc = pserviceDesc->method(i);
    std::string method_name = pmethodDesc->name();
    // 每个方法的指标登记一次，之后在 HandleFrame 里无锁更新
    const kvmetrics::Labels labels = {{"service", service_name}, {"method", method_name}};
    MethodInfo info{};
    info.descriptor = pmethodDesc;
    info.received = kvmetrics::GetCounter("rpc_requests_total", labels);
    info.seconds = kvmetrics::GetLatencyHistogram("rpc_handler_seconds", labels);
    info.queueSeconds = kvmetrics::GetLatencyHistogram("rpc_queue_seconds", labels);
    service_info.m_methodMap.insert({method_name, info});
  }
  service_info.m_service = service;
  m_serviceMap.insert({service_name, service_info});
}

// 取本机的 IPv4 地址：hostname 解析出来的最后一个地址；解析不出来时退回环回地址
//（原实现直接解引用 gethostbyname 的返回值，解析失败时进程崩溃）
static std::string GetLocalIp() {
  char hname[128] = {0};
  if (gethostname(hname, sizeof(hname)) != 0) {
    return "127.0.0.1";
  }
  struct hostent *hent = gethostbyname(hname);
  if (hent == nullptr || hent->h_addr_list[0] == nullptr) {
    return "127.0.0.1";
  }
  std::string ip = "127.0.0.1";
  for (int i = 0; hent->h_addr_list[i]; i++) {
    ip = inet_ntoa(*reinterpret_cast<struct in_addr *>(hent->h_addr_list[i]));
  }
  return ip;
}

void RpcProvider::AppendNodeInfo(const std::string &configFileName, int nodeIndex, const std::string &ip, short port) {
  const std::string node = "node" + std::to_string(nodeIndex);
  std::ofstream outfile(configFileName, std::ios::app);  //打开文件并追加写入
  if (!outfile.is_open()) {
    KVLOG_ERROR("rpc provider cannot open the node info file %s", configFileName.c_str());
    exit(EXIT_FAILURE);
  }
  // 两行拼成一次写出：追加模式下单次 write 不会被其他节点的追加穿插，读的一方不会看到行内残缺的内容
  outfile << node << "ip=" << ip << "\n" << node << "port=" << port << "\n";
  outfile.close();
}

// 启动rpc服务节点，开始提供rpc远程网络调用服务
void RpcProvider::Run(int nodeIndex, short port, const std::string &configFileName) {
  //登记监听端口：本进程发出的请求会在请求头里带上它，故障注入按端口区分请求来自哪个节点
  rpcfault::SetLocalPort(port);

  //获取可用ip
  std::string ip = GetLocalIp();

  //创建服务器
  muduo::net::InetAddress address(ip, port);

  // 创建TcpServer对象
  m_muduo_server = std::make_shared<muduo::net::TcpServer>(&m_eventLoop, address, "RpcProvider");

  // 绑定连接回调和消息读写回调方法  分离了网络代码和业务代码
  /*
  bind的作用：
  如果不使用std::bind将回调函数和TcpConnection对象绑定起来，那么在回调函数中就无法直接访问和修改TcpConnection对象的状态。因为回调函数是作为一个独立的函数被调用的，它没有当前对象的上下文信息（即this指针），也就无法直接访问当前对象的状态。
  如果要在回调函数中访问和修改TcpConnection对象的状态，需要通过参数的形式将当前对象的指针传递进去，并且保证回调函数在当前对象的上下文环境中被调用。这种方式比较复杂，容易出错，也不便于代码的编写和维护。因此，使用std::bind将回调函数和TcpConnection对象绑定起来，可以更加方便、直观地访问和修改对象的状态，同时也可以避免一些常见的错误。
  */
  m_muduo_server->setConnectionCallback(std::bind(&RpcProvider::OnConnection, this, std::placeholders::_1));
  m_muduo_server->setMessageCallback(
      std::bind(&RpcProvider::OnMessage, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));

  // 设置muduo库的线程数量
  m_muduo_server->setThreadNum(4);

  // rpc服务端准备启动，打印信息
  KVLOG_INFO("rpc provider listening: ip=%s port=%d", ip.c_str(), static_cast<int>(port));

  // 启动网络服务
  m_muduo_server->start();
  // start() 在 loop 线程里同步完成 bind + listen，此时端口已经在监听，再把本节点地址公布到节点信息文件：
  // 其他节点以"文件里出现全部节点地址"作为启动信号，看到这一项时来连接一定不会被拒绝。
  //（原实现在创建监听之前写文件，节点之间只能靠启动后固定 sleep 来错开）
  AppendNodeInfo(configFileName, nodeIndex, ip, port);

  m_eventLoop.loop();
  /*
  这段代码是在启动网络服务和事件循环，其中server是一个TcpServer对象，m_eventLoop是一个EventLoop对象。

首先调用server.start()函数启动网络服务。在Muduo库中，TcpServer类封装了底层网络操作，包括TCP连接的建立和关闭、接收客户端数据、发送数据给客户端等等。通过调用TcpServer对象的start函数，可以启动底层网络服务并监听客户端连接的到来。

接下来调用m_eventLoop.loop()函数启动事件循环。在Muduo库中，EventLoop类封装了事件循环的核心逻辑，包括定时器、IO事件、信号等等。通过调用EventLoop对象的loop函数，可以启动事件循环，等待事件的到来并处理事件。

在这段代码中，首先启动网络服务，然后进入事件循环阶段，等待并处理各种事件。网络服务和事件循环是两个相对独立的模块，它们的启动顺序和调用方式都是确定的。启动网络服务通常是在事件循环之前，因为网络服务是事件循环的基础。启动事件循环则是整个应用程序的核心，所有的事件都在事件循环中被处理。
  */
}

// 新的socket连接回调
void RpcProvider::OnConnection(const muduo::net::TcpConnectionPtr &conn) {
  // 如果是新连接就什么都不干，即正常的接收连接即可
  if (!conn->connected()) {
    // 和rpc client的连接断开了
    conn->shutdown();
  }
}

/*
在框架内部，RpcProvider和RpcConsumer协商好之间通信用的protobuf数据类型
service_name method_name args    定义proto的message类型，进行数据头的序列化和反序列化
                                 service_name method_name args_size
16UserServiceLoginzhang san123456

header_size(4个字节) + header_str + args_str
10 "10"
10000 "1000000"
std::string   insert和copy方法
*/
// 已建立连接用户的读写事件回调 如果远程有一个rpc服务的调用请求，那么OnMessage方法就会响应
// 这里来的肯定是一个远程调用请求
// 因此本函数需要：解析请求，根据服务名，方法名，参数，来调用service的来callmethod来调用本地的业务
void RpcProvider::OnMessage(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *buffer, muduo::Timestamp) {
  // 协议分帧：[4 字节大端长度][payload]。一帧可能分多次到达（超过单个 TCP 段的大请求），
  // 必须等整帧到齐再解析，并循环处理缓冲区里所有完整的帧。
  // 原实现一次取走全部字节直接解析：半包时请求被丢弃，约 64KB 以上的快照请求无法成功传输
  while (true) {
    if (buffer->readableBytes() < 4) {
      return;  // 连长度头都没到齐，等下一次可读事件
    }
    const uint32_t frameLen = rpcframe::DecodeLength(buffer->peek());
    if (frameLen > rpcframe::kMaxFrameLength) {
      PM().errors[kFrameTooLarge]->Inc();
      KVLOG_ERROR("rpc frame length %u exceeds the limit %u, closing the connection", frameLen, rpcframe::kMaxFrameLength);
      conn->forceClose();
      return;
    }
    if (buffer->readableBytes() < 4 + frameLen) {
      return;  // 帧未到齐：不消费缓冲区，等剩余数据到达
    }
    buffer->retrieve(4);
    if (!HandleFrame(conn, buffer->retrieveAsString(frameLen))) {
      conn->forceClose();  // 帧内容损坏，连接已不可信
      return;
    }
  }
}

// 解析并分发一帧完整的请求：payload = varint(rpcHeader 长度) + RpcHeader + args
bool RpcProvider::HandleFrame(const muduo::net::TcpConnectionPtr &conn, const std::string &recv_buf) {
  // 使用protobuf的CodedInputStream来解析数据流
  google::protobuf::io::ArrayInputStream array_input(recv_buf.data(), recv_buf.size());
  google::protobuf::io::CodedInputStream coded_input(&array_input);
  uint32_t header_size{};

  coded_input.ReadVarint32(&header_size);  // 解析header_size

  // 根据header_size读取数据头的原始字符流，反序列化数据，得到rpc请求的详细信息
  std::string rpc_header_str;
  RPC::RpcHeader rpcHeader;
  std::string service_name;
  std::string method_name;

  // 设置读取限制，不必担心数据读多
  google::protobuf::io::CodedInputStream::Limit msg_limit = coded_input.PushLimit(header_size);
  coded_input.ReadString(&rpc_header_str, header_size);
  // 恢复之前的限制，以便安全地继续读取其他数据
  coded_input.PopLimit(msg_limit);
  uint32_t args_size{};
  if (rpcHeader.ParseFromString(rpc_header_str)) {
    // 数据头反序列化成功
    service_name = rpcHeader.service_name();
    method_name = rpcHeader.method_name();
    args_size = rpcHeader.args_size();
  } else {
    // 数据头反序列化失败
    PM().errors[kHeaderUnparsable]->Inc();
    KVLOG_ERROR("rpc header parse error, closing the connection");
    return false;
  }

  // 故障注入（测试用；没设置 KVRAFT_FAULT_FILE 时下面两步什么都不做）：接收方一侧的丢弃 / 延迟。
  // 丢弃：这一帧直接扔掉，不处理也不回包，调用方等到接收超时。
  // 延迟：不能睡在收包的网络线程里，后面把这个请求直接交给业务线程池，由它睡完再执行
  const int callerPort = static_cast<int>(rpcHeader.caller_port());
  if (rpcfault::ShouldDropIn(callerPort)) {
    PM().faultDropped->Inc();
    return true;
  }
  const int inDelayMs = rpcfault::DelayMsIn(callerPort);
  if (inDelayMs > 0) {
    PM().faultDelayed->Inc();
  }

  // 获取rpc方法参数的字符流数据
  std::string args_str;
  // 直接读取args_size长度的字符串数据
  bool read_args_success = coded_input.ReadString(&args_str, args_size);

  if (!read_args_success) {
    // 处理错误：参数数据读取失败
    PM().errors[kArgsUnreadable]->Inc();
    return false;
  }

  // 打印调试信息
  //    std::cout << "============================================" << std::endl;
  //    std::cout << "header_size: " << header_size << std::endl;
  //    std::cout << "rpc_header_str: " << rpc_header_str << std::endl;
  //    std::cout << "service_name: " << service_name << std::endl;
  //    std::cout << "method_name: " << method_name << std::endl;
  //    std::cout << "args_str: " << args_str << std::endl;
  //    std::cout << "============================================" << std::endl;

  // 获取service对象和method对象
  auto it = m_serviceMap.find(service_name);
  if (it == m_serviceMap.end()) {
    // 新旧版本的可执行文件混在一起用时就会出现这个（RPC 协议变了，对端发来的是不认识的服务）
    PM().errors[kUnknownService]->Inc();
    KVLOG_WARN("rpc request for an unknown service %s (from caller port %d)", service_name.c_str(), callerPort);
    return true;  // 应用层错误（未知服务）：帧已完整消费，连接仍然可用，只是不回响应
  }

  auto mit = it->second.m_methodMap.find(method_name);
  if (mit == it->second.m_methodMap.end()) {
    PM().errors[kUnknownMethod]->Inc();
    KVLOG_WARN("rpc request for an unknown method %s:%s (from caller port %d)", service_name.c_str(), method_name.c_str(),
               callerPort);
    return true;
  }

  google::protobuf::Service *service = it->second.m_service;       // 获取service对象  new UserService
  const google::protobuf::MethodDescriptor *method = mit->second.descriptor;  // 获取method对象  Login
  MethodInfo &info = mit->second;

  // 生成rpc方法调用的请求request和响应response参数,由于是rpc的请求，因此请求需要通过request来序列化
  // 请求/响应消息都必须释放：原实现 New() 之后从不 delete，每个 RPC 都泄漏两个消息对象
  // 用 shared_ptr：请求可能先在网络线程里执行一次、被转交到业务线程池后重新执行，两次执行共享同一份请求对象；
  // 响应对象由下面创建的回调对象一直持有到发送完成
  std::shared_ptr<google::protobuf::Message> request(service->GetRequestPrototype(method).New());
  if (!request->ParseFromString(args_str)) {
    PM().errors[kRequestUnparsable]->Inc();
    KVLOG_ERROR("rpc request parse error: service=%s method=%s args_size=%u", service_name.c_str(), method_name.c_str(),
                args_size);
    return true;
  }
  std::shared_ptr<google::protobuf::Message> response(service->GetResponsePrototype(method).New());

  // 注意不能 delete done：回调对象在 Run() 之后自行销毁
  //（本项目的 handler 都是同步实现，返回前已经调用过 done->Run()）
  PendingDispatch dispatch;
  dispatch.deferred = std::make_shared<bool>(false);
  google::protobuf::Closure *done = new ResponseClosure(this, conn, response, dispatch.deferred);
  const auto arrival = std::chrono::steady_clock::now();
  info.received->Inc();
  dispatch.run = [service, method, &info, request, response, done, deferred = dispatch.deferred, arrival]() {
    const auto begin = std::chrono::steady_clock::now();
    // 在业务线程里执行（t_pending 为空）的才是转交过来的那次重跑：它从到达到开始执行之间在队列里等了一段
    if (t_pending == nullptr) {
      info.queueSeconds->Observe(std::chrono::duration<double>(begin - arrival).count());
    }
    service->CallMethod(method, nullptr, request.get(), response.get(), done);
    // 网络线程里那次作废的调用（handler 要求转交后立刻返回）不是一次完整的处理，不计时
    if (!*deferred) {
      info.seconds->Observe(std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count());
    }
  };

  // handler 先在当前网络线程里直接执行（与转交线程池相比，省掉"唤醒工作线程"和"回包时切回网络线程"
  // 两次线程切换）。会长时间阻塞的 handler 自己调用 DeferToWorkerPool() 把请求转交业务线程池：
  // 那次调用什么都没做就返回了（没有调用 done），这里把同一个请求重新提交到线程池执行。
  // 否则一个等共识的 PutAppend（最长 500ms）会占住网络线程，落在同一个网络线程上的其他连接
  //（包括心跳）都排在他后面得不到处理
  struct RestorePending {
    PendingDispatch *saved;
    ~RestorePending() { t_pending = saved; }
  } restore{t_pending};
  t_pending = &dispatch;
  if (inDelayMs > 0) {
    // 故障注入的入站延迟：到业务线程池里睡够再执行，不占网络线程
    m_handlerPool.Submit([run = dispatch.run, inDelayMs]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(inDelayMs));
      run();
    });
    return true;
  }
  dispatch.run();
  if (*dispatch.deferred) {
    // 重新执行是一次完整的调用，它结束时的回包必须发出去：先把标志清掉再提交
    *dispatch.deferred = false;
    PM().deferred->Inc();
    m_handlerPool.Submit(std::move(dispatch.run));
  }
  return true;
}

bool RpcProvider::DeferToWorkerPool() {
  if (t_pending == nullptr) {
    return false;  // 已经在业务线程里，或者不是在 RPC handler 的上下文中
  }
  *t_pending->deferred = true;
  return true;
}

// Closure的回调操作，用于序列化rpc的响应和网络发送,发送响应回去
// 多数情况下在收包的网络线程里被调用；handler 转交了业务线程池时在池的工作线程里调用。
// TcpConnection::send 是线程安全的：其他线程调用时它会切回该连接所在的网络线程再写，字符串内容随任务一起拷贝
void RpcProvider::SendRpcResponse(const muduo::net::TcpConnectionPtr &conn,
                                  std::shared_ptr<google::protobuf::Message> response) {
  std::string response_str;
  if (response->SerializeToString(&response_str))  // response进行序列化
  {
    // 序列化成功后，通过网络把rpc方法执行的结果发送会rpc的调用方。
    // 响应同样带长度前缀：否则字段全是默认值的空响应是 0 字节，客户端什么都收不到
    conn->send(rpcframe::Encode(response_str));
  } else {
    PM().errors[kResponseUnserializable]->Inc();
    KVLOG_ERROR("rpc response cannot be serialized");
  }
  //    conn->shutdown(); // 模拟http的短链接服务，由rpcprovider主动断开连接  //改为长连接，不主动断开
}

RpcProvider::~RpcProvider() {
  KVLOG_INFO("rpc provider stopping");
  m_eventLoop.quit();
  //    m_muduo_server.   怎么没有stop函数，奇奇怪怪，看csdn上面的教程也没有要停止，甚至上面那个都没有
}
