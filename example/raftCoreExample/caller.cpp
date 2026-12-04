//
// 顺序写读一致性客户端：500 轮 Put(x, i) 后立刻 Get(x)，校验读回的值就是刚写入的值。
// 单客户端读自己刚写的值必须读到新值（线性一致性的最基本要求），读到旧值或空值都算 FAIL。
//
#include <cstdio>
#include <string>

#include "clerk.h"
#include "util.h"

int main() {
  Clerk client;
  client.Init("test.conf");
  const int count = 500;
  int fail = 0;
  for (int i = count; i > 0; i--) {
    const std::string expected = std::to_string(i - 1);
    client.Put("x", expected);
    const std::string got = client.Get("x");
    if (got != expected) {
      fail++;
      std::printf("mismatch: put {%s} but got {%s}\n", expected.c_str(), got.c_str());
    }
  }
  std::printf("[CALLER] %s (%d/%d rounds consistent)\n", fail == 0 ? "PASS" : "FAIL", count - fail, count);
  return fail == 0 ? 0 : 1;
}
