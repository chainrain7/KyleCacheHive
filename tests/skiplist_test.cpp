// 跳表（状态机的存储引擎）的单元测试：基本操作、做快照和安装快照用到的 for_each / reload_sorted，
// 以及和 std::map 对比的随机操作
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "skipList.h"
#include "test_util.h"

namespace {

using StringSkipList = SkipList<std::string, std::string>;

using KeyValue = std::pair<std::string, std::string>;

std::vector<KeyValue> SnapshotOf(StringSkipList* list) {
  std::vector<KeyValue> items;
  list->for_each([&items](const std::string& key, const std::string& value) { items.emplace_back(key, value); });
  return items;
}

TEST(SkipListTest, InsertThenSearch) {
  StringSkipList list(16, 0.25);
  EXPECT_EQ(list.size(), 0);
  // 乱序插入，find 仍然都能找到
  EXPECT_EQ(list.insert_element("b", "2"), 0);
  EXPECT_EQ(list.insert_element("a", "1"), 0);
  EXPECT_EQ(list.insert_element("c", "3"), 0);
  EXPECT_EQ(list.size(), 3);

  std::string value;
  ASSERT_TRUE(list.search_element("a", value));
  EXPECT_EQ(value, "1");
  ASSERT_TRUE(list.search_element("b", value));
  EXPECT_EQ(value, "2");
  ASSERT_TRUE(list.search_element("c", value));
  EXPECT_EQ(value, "3");
  EXPECT_FALSE(list.search_element("d", value));
}

TEST(SkipListTest, InsertExistingKeyKeepsOldValue) {
  StringSkipList list(16, 0.25);
  EXPECT_EQ(list.insert_element("k", "old"), 0);
  // key 已经存在：返回 1，值不变
  EXPECT_EQ(list.insert_element("k", "new"), 1);
  std::string value;
  ASSERT_TRUE(list.search_element("k", value));
  EXPECT_EQ(value, "old");
  EXPECT_EQ(list.size(), 1);
}

TEST(SkipListTest, InsertSetElementOverwrites) {
  StringSkipList list(16, 0.25);
  std::string key = "k";
  std::string value = "old";
  list.insert_set_element(key, value);
  value = "new";
  list.insert_set_element(key, value);
  std::string found;
  ASSERT_TRUE(list.search_element(key, found));
  EXPECT_EQ(found, "new");
  EXPECT_EQ(list.size(), 1);
}

TEST(SkipListTest, DeleteRemovesOnlyThatKey) {
  StringSkipList list(16, 0.25);
  for (const std::string& key : {"a", "b", "c"}) {
    list.insert_element(key, "v-" + key);
  }
  list.delete_element("b");
  std::string value;
  EXPECT_FALSE(list.search_element("b", value));
  ASSERT_TRUE(list.search_element("a", value));
  EXPECT_EQ(value, "v-a");
  ASSERT_TRUE(list.search_element("c", value));
  EXPECT_EQ(value, "v-c");
  EXPECT_EQ(list.size(), 2);
  // 删不存在的 key 什么都不做
  list.delete_element("zzz");
  EXPECT_EQ(list.size(), 2);
}

TEST(SkipListTest, ForEachVisitsEveryKeyInAscendingOrder) {
  StringSkipList list(16, 0.25);
  std::mt19937 rng(7);
  std::map<std::string, std::string> model;
  for (int i = 0; i < 500; ++i) {
    const std::string key = "key-" + std::to_string(rng() % 100000);
    list.insert_element(key, "v");
    model[key] = "v";
  }
  const std::vector<KeyValue> expected(model.begin(), model.end());
  EXPECT_EQ(SnapshotOf(&list), expected);
  EXPECT_EQ(list.size(), static_cast<int>(expected.size()));
}

TEST(SkipListTest, ClearRemovesEverythingAndListIsReusable) {
  StringSkipList list(16, 0.25);
  for (int i = 0; i < 200; ++i) {
    list.insert_element("k" + std::to_string(i), "v");
  }
  list.clear();
  EXPECT_EQ(list.size(), 0);
  EXPECT_TRUE(SnapshotOf(&list).empty());
  // 清空之后还能继续插
  list.insert_element("again", "1");
  std::string value;
  ASSERT_TRUE(list.search_element("again", value));
  EXPECT_EQ(value, "1");
  EXPECT_EQ(list.size(), 1);
}

TEST(SkipListTest, ReloadSortedReplacesPreviousContent) {
  // 安装快照走的就是它：必须整体替换。原来安装快照是往现有跳表里逐条补插，已存在的 key 不覆盖，
  // 靠快照追上来的节点会一直留着旧值
  StringSkipList list(16, 0.25);
  list.insert_element("a", "stale-a");
  list.insert_element("b", "stale-b");
  list.insert_element("gone", "stale-gone");

  const std::vector<KeyValue> snapshot = {{"a", "new-a"}, {"c", "new-c"}, {"z", "new-z"}};
  list.reload_sorted(snapshot);

  EXPECT_EQ(SnapshotOf(&list), snapshot);
  EXPECT_EQ(list.size(), 3);
  std::string value;
  ASSERT_TRUE(list.search_element("a", value));
  EXPECT_EQ(value, "new-a");
  EXPECT_FALSE(list.search_element("gone", value));

  // 再装一份空的：同样整体替换，什么都不剩
  list.reload_sorted({});
  EXPECT_EQ(list.size(), 0);
  EXPECT_TRUE(SnapshotOf(&list).empty());
}

TEST(SkipListTest, ReloadSortedHandlesManyKeys) {
  // 元素多到最上层开始有节点之后，forward 指针也要都接对。
  // 注意 key 是字符串，"升序"指字典序（"k10" < "k2"）：先按数字生成，再排一次序
  StringSkipList list(16, 0.25);
  std::vector<KeyValue> items;
  for (int i = 0; i < 20000; ++i) {
    items.emplace_back("k" + std::to_string(i), "v" + std::to_string(i));
  }
  std::sort(items.begin(), items.end());
  list.reload_sorted(items);
  ASSERT_EQ(list.size(), 20000);
  // 每一个 key 都找得到、值都对（只看头尾两个的话，中间接错了发现不了）
  std::string value;
  for (const KeyValue& item : items) {
    ASSERT_TRUE(list.search_element(item.first, value)) << item.first;
    ASSERT_EQ(value, item.second) << item.first;
  }
  EXPECT_EQ(SnapshotOf(&list), items);
}

// 装入乱序的数据会让进程断言退出（退出码 1）。死亡测试放在单独的 suite 里，gtest 会在同一个程序里最先跑它们
TEST(SkipListDeathTest, ReloadSortedRejectsUnsortedInput) {
  // 乱序输入原来是静默接受的：装出来的表查找会漏元素，之后不会有任何报错
  const std::vector<KeyValue> unsorted = {{"b", "2"}, {"a", "1"}};
  StringSkipList list(16, 0.25);
  EXPECT_EXIT(list.reload_sorted(unsorted), ::testing::ExitedWithCode(EXIT_FAILURE), "reload_sorted");
}

TEST(SkipListTest, RandomLevelStaysWithinMaxLevel) {
  for (int maxLevel : {1, 4, 16}) {
    StringSkipList list(maxLevel, 0.25);
    int highest = 0;
    for (int i = 0; i < 100000; ++i) {
      const int level = list.get_random_level();
      ASSERT_GE(level, 1);
      ASSERT_LE(level, maxLevel);
      highest = std::max(highest, level);
    }
    // p=0.25：每多一层概率乘 0.25。10 万次抽样里应该抽到过接近上限的层数（层数没有被意外压低）。
    // 上限 16 时最顶层出现的概率是 0.25 的 15 次方，抽不到是正常的，所以只看到第 5 层
    EXPECT_GE(highest, maxLevel <= 4 ? maxLevel : 5) << "max_level = " << maxLevel;
  }
}

TEST(SkipListTest, MatchesStdMapUnderRandomOperations) {
  std::mt19937 rng(20261207);
  for (int round = 0; round < 20; ++round) {
    StringSkipList list(16, 0.25);
    std::map<std::string, std::string> model;
    for (int op = 0; op < 2000; ++op) {
      const std::string key = "key" + std::to_string(rng() % 300);
      const std::string value = "v" + std::to_string(op);
      std::string found;
      switch (rng() % 5) {
        case 0:
        case 1: {
          std::string k = key;
          std::string v = value;
          list.insert_set_element(k, v);  // 有则覆盖
          model[key] = value;
          break;
        }
        case 2:
          // 已存在时不覆盖，返回 1；不存在时插入，返回 0
          if (model.count(key) > 0) {
            EXPECT_EQ(list.insert_element(key, value), 1);
          } else {
            EXPECT_EQ(list.insert_element(key, value), 0);
            model[key] = value;
          }
          break;
        case 3:
          list.delete_element(key);
          model.erase(key);
          break;
        default:
          EXPECT_EQ(list.search_element(key, found), model.count(key) > 0);
          if (model.count(key) > 0) {
            EXPECT_EQ(found, model[key]);
          }
          break;
      }
      ASSERT_EQ(list.size(), static_cast<int>(model.size())) << "round " << round << " op " << op;
    }
    const std::vector<KeyValue> expected(model.begin(), model.end());
    EXPECT_EQ(SnapshotOf(&list), expected) << "round " << round;
  }
}

TEST(SkipListTest, ConcurrentReadersAndWritersOnDifferentKeys) {
  // 加锁约定（skipList.h）：读共享、写独占。写线程反复插入、删除各自的 key；
  // 读线程查一个一直存在的 key：不能崩，不能查不到，也不能读到别的值
  StringSkipList list(16, 0.25);
  list.insert_element("fixed", "F");
  std::atomic<bool> stop{false};
  std::atomic<int> badReads{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([t, &list, &stop]() {
      std::mt19937 rng(static_cast<unsigned>(t));
      const std::string prefix = "k" + std::to_string(t) + "-";
      for (int i = 0; !stop.load(); ++i) {
        std::string key = prefix + std::to_string(rng() % 50);
        std::string value = "v" + std::to_string(i);
        list.insert_set_element(key, value);
        list.delete_element(key);
      }
    });
    threads.emplace_back([&list, &stop, &badReads]() {
      std::string value;
      while (!stop.load()) {
        if (!list.search_element("fixed", value) || value != "F") {
          badReads.fetch_add(1);
        }
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  stop.store(true);
  for (std::thread& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(badReads.load(), 0);
  EXPECT_EQ(list.size(), 1);
}

}  // namespace

int main(int argc, char** argv) { return rafttest::RunTests(argc, argv); }
