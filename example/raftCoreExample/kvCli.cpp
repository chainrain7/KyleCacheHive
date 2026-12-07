//
// KV 命令行小工具（回归脚本用）：经 Clerk 访问集群，Clerk 自己会找 leader 并重试
//   ./kvCli -f test.conf put <key> <value>      写入，成功打印 OK
//   ./kvCli -f test.conf append <key> <value>   追加，成功打印 OK
//   ./kvCli -f test.conf get <key>              读出 value 并打印；key 不存在打印空行
// 参数不对退出码 2；读写没有成功（例如 20 秒内集群不可用，由脚本的 timeout 兜住）时退出码非 0
//

#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <string>

#include "clerk.h"

namespace {
int Usage(const char *argv0) {
  std::printf("usage: %s [-f test.conf] put|append <key> <value> | get <key>\n", argv0);
  return 2;
}
}  // namespace

int main(int argc, char **argv) {
  std::string configFile = "test.conf";
  int opt = 0;
  while ((opt = getopt(argc, argv, "f:")) != -1) {
    if (opt == 'f') {
      configFile = optarg;
    } else {
      return Usage(argv[0]);
    }
  }
  const int rest = argc - optind;
  if (rest < 2) {
    return Usage(argv[0]);
  }
  const std::string command = argv[optind];
  const std::string key = argv[optind + 1];
  Clerk clerk;
  clerk.Init(configFile);

  if (command == "get") {
    if (rest != 2) {
      return Usage(argv[0]);
    }
    // Get 返回空串有两种情况：key 不存在、或者存在但值就是空串，这里不区分
    std::printf("%s\n", clerk.Get(key).c_str());
    return 0;
  }
  if (command == "put" || command == "append") {
    if (rest != 3) {
      return Usage(argv[0]);
    }
    const std::string value = argv[optind + 2];
    if (command == "put") {
      clerk.Put(key, value);
    } else {
      clerk.Append(key, value);
    }
    std::printf("OK\n");
    return 0;
  }
  return Usage(argv[0]);
}
