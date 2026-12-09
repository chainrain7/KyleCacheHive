// skiplist.h: 跳表 KV 存储引擎（Raft 状态机的底层存储）
// 整表一把读写锁（读共享 / 写独占）+ thread_local 随机层数引擎。
// 序列化不在这里做：KvServer 用 for_each 取出全部 kv 生成 protobuf 快照，用 reload_sorted 把快照整体装回来
// 层数概率 p 可配（默认 0.25，同 Redis / LevelDB）：每多升一层的概率是 p。

#ifndef SKIPLIST_H
#define SKIPLIST_H

#include <cmath>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iostream>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "config.h"
#include "util.h"  // reload_sorted 检查前置条件用的 myAssert / format

// Class template to implement node
template <typename K, typename V>
class Node {
 public:
  Node() {}

  Node(K k, V v, int);

  ~Node();

  K get_key() const;

  V get_value() const;

  void set_value(V);

  // Linear array to hold pointers to next node of different level
  Node<K, V> **forward;

  int node_level;

 private:
  K key;
  V value;
};

template <typename K, typename V>
Node<K, V>::Node(const K k, const V v, int level) {
  this->key = k;
  this->value = v;
  this->node_level = level;

  // level + 1, because array index is from 0 - level
  this->forward = new Node<K, V> *[level + 1];

  // Fill forward array with 0(NULL)
  memset(this->forward, 0, sizeof(Node<K, V> *) * (level + 1));
};

template <typename K, typename V>
Node<K, V>::~Node() {
  delete[] forward;
};

template <typename K, typename V>
K Node<K, V>::get_key() const {
  return key;
};
template <typename K, typename V>
V Node<K, V>::get_value() const {
  return value;
};
template <typename K, typename V>
void Node<K, V>::set_value(V value) {
  this->value = value;
};
// Class template for Skip list
template <typename K, typename V>
class SkipList {
 public:
  // max_level 是层数上限，必须与 p 配套：第 i 层平均只有 n * p^i 个节点，
  // n 超过 (1/p)^max_level 之后最上层会退化成长链表。p=0.25 时取 16 可支撑千万级元素
  SkipList(int max_level, double p = 0.25);
  ~SkipList();
  int get_random_level();
  Node<K, V> *create_node(K, V, int);
  int insert_element(K, V);
  void display_list();
  bool search_element(K, V &value);
  void delete_element(K);
  void insert_set_element(K &, V &);
  int size();
  // 按 key 升序对每个元素调用一次 fn
  void for_each(const std::function<void(const K &, const V &)> &fn);
  // 清空
  void clear();
  // 用 items 整体替换当前内容。items 必须按 key 升序、没有重复的 key（状态机快照就是这个顺序）
  void reload_sorted(const std::vector<std::pair<K, V>> &items);

 private:
  void clearLocked();

 private:
  // Maximum level of the skip list
  int _max_level;

  // 层数概率：节点每多升一层的概率（0 < p < 1）
  double _p;

  // current level of skip list
  int _skip_list_level;

  // pointer to header node
  Node<K, V> *_header;

  // skiplist current element count
  int _element_count;

  std::shared_mutex _mtx;  // 读写锁：读操作共享加锁，写操作独占加锁
};

// create new node
template <typename K, typename V>
Node<K, V> *SkipList<K, V>::create_node(const K k, const V v, int level) {
  Node<K, V> *n = new Node<K, V>(k, v, level);
  return n;
}

// Insert given key and value in skip list
// return 1 means element exists
// return 0 means insert successfully
/*
                           +------------+
                           |  insert 50 |
                           +------------+
level 4     +-->1+                                                      100
                 |
                 |                      insert +----+
level 3         1+-------->10+---------------> | 50 |          70       100
                                               |    |
                                               |    |
level 2         1          10         30       | 50 |          70       100
                                               |    |
                                               |    |
level 1         1    4     10         30       | 50 |          70       100
                                               |    |
                                               |    |
level 0         1    4   9 10         30   40  | 50 |  60      70       100
                                               +----+

*/
template <typename K, typename V>
int SkipList<K, V>::insert_element(const K key, const V value) {
  std::unique_lock<std::shared_mutex> lock(_mtx);
  Node<K, V> *current = this->_header;

  // create update array and initialize it
  // update is array which put node that the node->forward[i] should be operated later
  Node<K, V> *update[_max_level + 1];
  memset(update, 0, sizeof(Node<K, V> *) * (_max_level + 1));

  // start form highest level of skip list
  for (int i = _skip_list_level; i >= 0; i--) {
    while (current->forward[i] != NULL && current->forward[i]->get_key() < key) {
      current = current->forward[i];
    }
    update[i] = current;
  }

  // reached level 0 and forward pointer to right node, which is desired to insert key.
  current = current->forward[0];

  // if current node have key equal to searched key, we get it
  if (current != NULL && current->get_key() == key) {
    if (Debug) {
      std::cout << "key: " << key << ", exists" << std::endl;
    }
    return 1;
  }

  // if current is NULL that means we have reached to end of the level
  // if current's key is not equal to key that means we have to insert node between update[0] and current node
  if (current == NULL || current->get_key() != key) {
    // Generate a random level for node
    int random_level = get_random_level();

    // If random level is greater thar skip list's current level, initialize update value with pointer to header
    if (random_level > _skip_list_level) {
      for (int i = _skip_list_level + 1; i < random_level + 1; i++) {
        update[i] = _header;
      }
      _skip_list_level = random_level;
    }

    // create new node with random level generated
    Node<K, V> *inserted_node = create_node(key, value, random_level);

    // insert node
    for (int i = 0; i <= random_level; i++) {
      inserted_node->forward[i] = update[i]->forward[i];
      update[i]->forward[i] = inserted_node;
    }
    if (Debug) {
      std::cout << "Successfully inserted key:" << key << ", value:" << value << std::endl;
    }
    _element_count++;
  }
  return 0;
}

// Display skip list
template <typename K, typename V>
void SkipList<K, V>::display_list() {
  std::shared_lock<std::shared_mutex> lock(_mtx);
  std::cout << "\n*****Skip List*****"
            << "\n";
  for (int i = 0; i <= _skip_list_level; i++) {
    Node<K, V> *node = this->_header->forward[i];
    std::cout << "Level " << i << ": ";
    while (node != NULL) {
      std::cout << node->get_key() << ":" << node->get_value() << ";";
      node = node->forward[i];
    }
    std::cout << std::endl;
  }
}

// 加锁约定：search_element / size / for_each 持共享锁；insert / delete 持独占锁；
// clear / reload_sorted 整体持独占锁
template <typename K, typename V>
void SkipList<K, V>::for_each(const std::function<void(const K &, const V &)> &fn) {
  std::shared_lock<std::shared_mutex> lock(_mtx);
  for (Node<K, V> *node = _header->forward[0]; node != nullptr; node = node->forward[0]) {
    fn(node->get_key(), node->get_value());
  }
}

// 持锁调用。清空之后表头留着，其余节点全部释放
template <typename K, typename V>
void SkipList<K, V>::clearLocked() {
  // 沿第 0 层逐个删除。不能递归删除：递归深度等于节点数，元素一多就爆栈
  Node<K, V> *cur = _header->forward[0];
  while (cur != nullptr) {
    Node<K, V> *next = cur->forward[0];
    delete cur;
    cur = next;
  }
  for (int i = 0; i <= _max_level; i++) {
    _header->forward[i] = nullptr;
  }
  _skip_list_level = 0;
  _element_count = 0;
}

template <typename K, typename V>
void SkipList<K, V>::clear() {
  std::unique_lock<std::shared_mutex> lock(_mtx);
  clearLocked();
}

template <typename K, typename V>
void SkipList<K, V>::reload_sorted(const std::vector<std::pair<K, V>> &items) {
    // 输入必须按 key 升序、没有重复：下面的装法是把每个节点直接接在当前各层的末尾，顺序不对的话表结构就乱了
    //（查找会漏掉元素），而且之后不会有任何报错。状态机快照本来就是升序的，这里只防调用方传错
    for (size_t i = 1; i < items.size(); ++i) {
        myAssert(items[i - 1].first < items[i].first,
                 format("[SkipList::reload_sorted] 第 %zu 个元素没有按 key 升序排列（或者和前一个重复）", i));
    }
    std::unique_lock<std::shared_mutex> lock(_mtx);
  clearLocked();
  // 元素按 key 升序到来，每个新节点都接在当前各层的末尾：update[i] 记着第 i 层目前的最后一个节点。
  // 不能逐条调 insert_element：那是从头查找，装 n 个元素要 n*n/2 步
  Node<K, V> *update[_max_level + 1];
  for (int i = 0; i <= _max_level; i++) {
    update[i] = _header;
  }
  _element_count = static_cast<int>(items.size());
  for (const auto &item : items) {
    const int level = get_random_level();
    Node<K, V> *node = create_node(item.first, item.second, level);
    for (int i = 0; i <= level; i++) {
      update[i]->forward[i] = node;
      update[i] = node;  // node->forward[i] 构造时已置空
    }
    if (level > _skip_list_level) {
      _skip_list_level = level;
    }
  }
}

// Get current SkipList size
template <typename K, typename V>
int SkipList<K, V>::size() {
  std::shared_lock<std::shared_mutex> lock(_mtx);
  return _element_count;
}

// Delete element from skip list
template <typename K, typename V>
void SkipList<K, V>::delete_element(K key) {
  std::unique_lock<std::shared_mutex> lock(_mtx);
  Node<K, V> *current = this->_header;
  Node<K, V> *update[_max_level + 1];
  memset(update, 0, sizeof(Node<K, V> *) * (_max_level + 1));

  // start from highest level of skip list
  for (int i = _skip_list_level; i >= 0; i--) {
    while (current->forward[i] != NULL && current->forward[i]->get_key() < key) {
      current = current->forward[i];
    }
    update[i] = current;
  }

  current = current->forward[0];
  if (current != NULL && current->get_key() == key) {
    // start for lowest level and delete the current node of each level
    for (int i = 0; i <= _skip_list_level; i++) {
      // if at level i, next node is not target node, break the loop.
      if (update[i]->forward[i] != current) break;

      update[i]->forward[i] = current->forward[i];
    }

    // Remove levels which have no elements
    while (_skip_list_level > 0 && _header->forward[_skip_list_level] == 0) {
      _skip_list_level--;
    }

    if (Debug) {
      std::cout << "Successfully deleted key " << key << std::endl;
    }
    delete current;
    _element_count--;
  }
  return;
}

/**
 * \brief 作用与insert_element相同类似，
 * insert_element是插入新元素，
 * insert_set_element是插入元素，如果元素存在则改变其值
 */
template <typename K, typename V>
void SkipList<K, V>::insert_set_element(K &key, V &value) {
  V oldValue;
  if (search_element(key, oldValue)) {
    delete_element(key);
  }
  insert_element(key, value);
}

// Search for element in skip list
/*
                           +------------+
                           |  select 60 |
                           +------------+
level 4     +-->1+                                                      100
                 |
                 |
level 3         1+-------->10+------------------>50+           70       100
                                                   |
                                                   |
level 2         1          10         30         50|           70       100
                                                   |
                                                   |
level 1         1    4     10         30         50|           70       100
                                                   |
                                                   |
level 0         1    4   9 10         30   40    50+-->60      70       100
*/
template <typename K, typename V>
bool SkipList<K, V>::search_element(K key, V &value) {
  std::shared_lock<std::shared_mutex> lock(_mtx);
  if (Debug) {
    std::cout << "search_element-----------------" << std::endl;
  }
  Node<K, V> *current = _header;

  // start from highest level of skip list
  for (int i = _skip_list_level; i >= 0; i--) {
    while (current->forward[i] && current->forward[i]->get_key() < key) {
      current = current->forward[i];
    }
  }

  // reached level 0 and advance pointer to right node, which we search
  current = current->forward[0];

  // if current node have key equal to searched key, we get it
  if (current and current->get_key() == key) {
    value = current->get_value();
    if (Debug) {
      std::cout << "Found key: " << key << ", value: " << current->get_value() << std::endl;
    }
    return true;
  }

  if (Debug) {
    std::cout << "Not Found Key:" << key << std::endl;
  }
  return false;
}

// construct skip list
template <typename K, typename V>
SkipList<K, V>::SkipList(int max_level, double p) {
  this->_max_level = max_level;
  this->_p = (p > 0.0 && p < 1.0) ? p : 0.25;
  this->_skip_list_level = 0;
  this->_element_count = 0;

  // create header node and initialize key and value to null
  K k;
  V v;
  this->_header = new Node<K, V>(k, v, _max_level);
};

template <typename K, typename V>
SkipList<K, V>::~SkipList() {
  // 沿第 0 层逐个删除。不能递归删除：递归深度等于节点数，元素一多就爆栈
  Node<K, V> *cur = _header->forward[0];
  while (cur != nullptr) {
    Node<K, V> *next = cur->forward[0];
    delete cur;
    cur = next;
  }
  delete _header;
}

template <typename K, typename V>
int SkipList<K, V>::get_random_level() {
  // thread_local 引擎：rand() 未播种且非线程安全。层数分布：P(层数 >= i) = p^(i-1)，
  // 查找的平均比较次数约 (1/p) * log_{1/p} n，p=0.25 时每层期望 4 次比较、层数增长最慢
  static thread_local std::mt19937 rng{std::random_device{}()};
  std::bernoulli_distribution dist(_p);
  int k = 1;
  while (dist(rng)) {
    k++;
  }
  k = (k < _max_level) ? k : _max_level;
  return k;
};
// vim: et tw=100 ts=4 sw=4 cc=120
#endif  // SKIPLIST_H
