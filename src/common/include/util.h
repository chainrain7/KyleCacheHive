
#ifndef UTIL_H
#define UTIL_H

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#include <condition_variable>  // pthread_condition_t
#include <functional>
#include <iostream>
#include <mutex>  // pthread_mutex_t
#include <queue>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
#include "config.h"
#include "logger.h"
#include "persist.pb.h"  // Op 的序列化

template <class F>
class DeferClass {
 public:
  DeferClass(F&& f) : m_func(std::forward<F>(f)) {}
  DeferClass(const F& f) : m_func(f) {}
  ~DeferClass() { m_func(); }

  DeferClass(const DeferClass& e) = delete;
  DeferClass& operator=(const DeferClass& e) = delete;

 private:
  F m_func;
};

#define _CONCAT(a, b) a##b
#define _MAKE_DEFER_(line) DeferClass _CONCAT(defer_placeholder, line) = [&]()

#undef DEFER
#define DEFER _MAKE_DEFER_(__LINE__)

// 调试日志。Release 构建里整个不编进去；Debug 构建里走异步日志（级别 DEBUG，见 logger.h）
#define DPrintf(...) KVLOG_DEBUG(__VA_ARGS__)

void myAssert(bool condition, std::string message = "Assertion failed!");

template <typename... Args>
std::string format(const char* format_str, Args... args) {
    int size_s = std::snprintf(nullptr, 0, format_str, args...) + 1; // "\0"
    if (size_s <= 0) { throw std::runtime_error("Error during formatting."); }
    auto size = static_cast<size_t>(size_s);
    std::vector<char> buf(size);
    std::snprintf(buf.data(), size, format_str, args...);
    return std::string(buf.data(), buf.data() + size - 1);  // remove '\0'
}

std::chrono::_V2::system_clock::time_point now();

// 单调时钟的当前时刻。"距上次过了多久"这类判断（leader lease、CheckQuorum、最近一次收到 leader 消息的时间）
// 都用它：系统时间被 NTP 往回拨的时候，system_clock 会让"刚发生的事"看起来是很久以前的
inline std::chrono::steady_clock::time_point nowSteady() { return std::chrono::steady_clock::now(); }

std::chrono::milliseconds getRandomizedElectionTimeout();
void sleepNMilliseconds(int N);

// ////////////////////////异步写日志的日志队列
// read is blocking!!! LIKE  go chan
template <typename T>
class LockQueue {
 public:
  // 多个worker线程都会写日志queue
  void Push(const T& data) {
    std::lock_guard<std::mutex> lock(m_mutex);  //使用lock_gurad，即RAII的思想保证锁正确释放
    m_queue.push(data);
    m_condvariable.notify_one();
  }

  // 一个线程读日志queue，写日志文件
  T Pop() {
    std::unique_lock<std::mutex> lock(m_mutex);
    while (m_queue.empty()) {
      // 日志队列为空，线程进入wait状态
      m_condvariable.wait(lock);  //这里用unique_lock是因为lock_guard不支持解锁，而unique_lock支持
    }
    T data = m_queue.front();
    m_queue.pop();
    return data;
  }

  bool timeOutPop(int timeout, T* ResData)  // 添加一个超时时间参数，默认为 50 毫秒
  {
    std::unique_lock<std::mutex> lock(m_mutex);

    // 获取当前时间点，并计算出超时时刻
    auto now = std::chrono::system_clock::now();
    auto timeout_time = now + std::chrono::milliseconds(timeout);

    // 在超时之前，不断检查队列是否为空
    while (m_queue.empty()) {
      // 如果已经超时了，就返回一个空对象
      if (m_condvariable.wait_until(lock, timeout_time) == std::cv_status::timeout) {
        return false;
      } else {
        continue;
      }
    }

    T data = m_queue.front();
    m_queue.pop();
    *ResData = data;
    return true;
  }

 private:
  std::queue<T> m_queue;
  std::mutex m_mutex;
  std::condition_variable m_condvariable;
};
// 两个对锁的管理用到了RAII的思想，防止中途出现问题而导致资源无法释放的问题！！！
// std::lock_guard 和 std::unique_lock 都是 C++11 中用来管理互斥锁的工具类，它们都封装了 RAII（Resource Acquisition Is
// Initialization）技术，使得互斥锁在需要时自动加锁，在不需要时自动解锁，从而避免了很多手动加锁和解锁的繁琐操作。
// std::lock_guard 是一个模板类，它的模板参数是一个互斥量类型。当创建一个 std::lock_guard
// 对象时，它会自动地对传入的互斥量进行加锁操作，并在该对象被销毁时对互斥量进行自动解锁操作。std::lock_guard
// 不能手动释放锁，因为其所提供的锁的生命周期与其绑定对象的生命周期一致。 std::unique_lock
// 也是一个模板类，同样的，其模板参数也是互斥量类型。不同的是，std::unique_lock 提供了更灵活的锁管理功能。可以通过
// lock()、unlock()、try_lock() 等方法手动控制锁的状态。当然，std::unique_lock 也支持 RAII
// 技术，即在对象被销毁时会自动解锁。另外， std::unique_lock 还支持超时等待和可中断等待的操作。

// 这个Op是kv传递给raft的command
class Op {
 public:
  // Your definitions here.
  // Field names must start with capital letters,
  // otherwise RPC will break.
  std::string Operation;  // "Put" "Append"；空串是 leader 当选时追加的 no-op（Get 不进日志）
  std::string Key;
  std::string Value;
  std::string ClientId;  //客户端号码
  int RequestId = 0;     //客户端号码请求的Request的序列号，为了保证线性一致性
                         // IfDuplicate bool // Duplicate command can't be applied twice , but only for PUT and APPEND

 public:
  // raft 日志条目的 command 字段只放得下一个字符串：用 protobuf（persist.proto 里的 Op）序列化，
  // 任意字节串的 key / value 都能原样往返。原来是 boost text archive：体积大、序列化慢，
  // 而且恢复用的持久化格式被绑死在 boost 上
  std::string asString() const {
    raftPersistProctoc::Op op;
    op.set_operation(Operation);
    op.set_key(Key);
    op.set_value(Value);
    op.set_client_id(ClientId);
    op.set_request_id(RequestId);
    return op.SerializeAsString();
  }

  bool parseFromString(const std::string& str) {
    raftPersistProctoc::Op op;
    if (!op.ParseFromString(str)) {
      return false;
    }
    Operation = op.operation();
    Key = op.key();
    Value = op.value();
    ClientId = op.client_id();
    RequestId = op.request_id();
    return true;
  }

 public:
  friend std::ostream& operator<<(std::ostream& os, const Op& obj) {
    os << "[MyClass:Operation{" + obj.Operation + "},Key{" + obj.Key + "},Value{" + obj.Value + "},ClientId{" +
              obj.ClientId + "},RequestId{" + std::to_string(obj.RequestId) + "}";  // 在这里实现自定义的输出格式
    return os;
  }
};

///////////////////////////////////////////////kvserver reply err to clerk

const std::string OK = "OK";
const std::string ErrNoKey = "ErrNoKey";
const std::string ErrWrongLeader = "ErrWrongLeader";
// 成员变更被拒绝，而且重试也没用（节点号不存在、去掉之后一个成员都不剩）。PutAppendReply.Message 里是原因
const std::string ErrConfig = "ErrConfig";

///////////////////////////////////////////////成员变更

// 成员变更命令（Op.Operation / PutAppendArgs.Op）：key 是节点号的十进制。走的是普通写请求的通道（PutAppend RPC），
// 日志里是一条普通的条目，由 raft 层在它提交的时候生效（Raft::applyConfigChangeLocked），不进 KV 状态机
constexpr const char *kOpAddServer = "AddServer";
constexpr const char *kOpRemoveServer = "RemoveServer";

inline bool IsConfigOp(const std::string &operation) { return operation == kOpAddServer || operation == kOpRemoveServer; }

// 成员表的文本形式："0,1,2"（空表是空串）。日志、给客户端的应答都用这个形式
inline std::string FormatVoters(const std::vector<int> &voters) {
    std::string text;
    for (int voter : voters) {
        if (!text.empty()) {
            text += ',';
        }
        text += std::to_string(voter);
    }
    return text;
}

////////////////////////////////////获取可用端口

bool isReleasePort(unsigned short usPort);

bool getReleasePort(short& port);

// int main(int argc, char** argv)
//{
//     short port = 9060;
//     if(getReleasePort(port)) //在port的基础上获取一个可用的port
//     {
//         std::cout << "可用的端口号为：" << port << std::endl;
//     }
//     else
//     {
//         std::cout << "获取可用端口号失败！" << std::endl;
//     }
//     return 0;
// }

#endif  //  UTIL_H