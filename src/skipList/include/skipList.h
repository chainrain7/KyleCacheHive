// skiplist.h: 跳表 KV 存储引擎（Raft 状态机的底层存储）
// 整表一把读写锁（读共享 / 写独占）+ thread_local 随机层数引擎 + boost text archive 快照序列化
// 层数概率 p 可配（默认 0.25，同 Redis / LevelDB）：每多升一层的概率是 p。

#ifndef SKIPLIST_H
#define SKIPLIST_H

#include <boost/archive/text_iarchive.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/serialization/string.hpp>
#include <boost/serialization/vector.hpp>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <vector>

#include "config.h"

static std::string delimiter = ":";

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
// Class template to implement node
template <typename K, typename V>
class SkipListDump {
 public:
  friend class boost::serialization::access;

  template <class Archive>
  void serialize(Archive &ar, const unsigned int version) {
    ar &keyDumpVt_;
    ar &valDumpVt_;
  }
  std::vector<K> keyDumpVt_;
  std::vector<V> valDumpVt_;

 public:
  void insert(const Node<K, V> &node);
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
  std::string dump_file();
  void load_file(const std::string &dumpStr);
  int size();

 private:
  void get_key_value_from_string(const std::string &str, std::string *key, std::string *value);
  bool is_valid_string(const std::string &str);

 private:
  // Maximum level of the skip list
  int _max_level;

  // 层数概率：节点每多升一层的概率（0 < p < 1）
  double _p;

  // current level of skip list
  int _skip_list_level;

  // pointer to header node
  Node<K, V> *_header;

  // file operator
  std::ofstream _file_writer;
  std::ifstream _file_reader;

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

// Dump data in memory to file
// 加锁约定：dump_file / search_element / size 持共享锁；insert / delete 持独占锁；
// load_file 不加外层锁（内部逐条 insert_element 已独占加锁，shared_mutex 不可重入）
template <typename K, typename V>
std::string SkipList<K, V>::dump_file() {
  std::shared_lock<std::shared_mutex> lock(_mtx);
  // std::cout << "dump_file-----------------" << std::endl;
  //
  //
  // _file_writer.open(STORE_FILE);
  Node<K, V> *node = this->_header->forward[0];
  SkipListDump<K, V> dumper;
  while (node != nullptr) {
    dumper.insert(*node);
    // _file_writer << node->get_key() << ":" << node->get_value() << "\n";
    // std::cout << node->get_key() << ":" << node->get_value() << ";\n";
    node = node->forward[0];
  }
  std::stringstream ss;
  boost::archive::text_oarchive oa(ss);
  oa << dumper;
  return ss.str();
  // _file_writer.flush();
  // _file_writer.close();
}

// Load data from disk
template <typename K, typename V>
void SkipList<K, V>::load_file(const std::string &dumpStr) {
  // 注意：不得在此加外层锁：本函数内部逐条调用 insert_element，其内部已独占加锁，
  // shared_mutex 不可重入，外层再加锁会自锁死。调用方应保证不加锁调用本函数。
  // _file_reader.open(STORE_FILE);
  // std::cout << "load_file-----------------" << std::endl;
  // std::string line;
  // std::string* key = new std::string();
  // std::string* value = new std::string();
  // while (getline(_file_reader, line)) {
  //     get_key_value_from_string(line, key, value);
  //     if (key->empty() || value->empty()) {
  //         continue;
  //     }
  //     // Define key as int type
  //     insert_element(stoi(*key), *value);
  //     std::cout << "key:" << *key << "value:" << *value << std::endl;
  // }
  // delete key;
  // delete value;
  // _file_reader.close();

  if (dumpStr.empty()) {
    return;
  }
  SkipListDump<K, V> dumper;
  std::stringstream iss(dumpStr);
  boost::archive::text_iarchive ia(iss);
  ia >> dumper;
  for (int i = 0; i < dumper.keyDumpVt_.size(); ++i) {
    // 注意：这里第二个参数必须是 valDumpVt_，恢复时误用 keyDumpVt_ 会导致所有 value 变成 key
    insert_element(dumper.keyDumpVt_[i], dumper.valDumpVt_[i]);
  }
}

// Get current SkipList size
template <typename K, typename V>
int SkipList<K, V>::size() {
  std::shared_lock<std::shared_mutex> lock(_mtx);
  return _element_count;
}

template <typename K, typename V>
void SkipList<K, V>::get_key_value_from_string(const std::string &str, std::string *key, std::string *value) {
  if (!is_valid_string(str)) {
    return;
  }
  *key = str.substr(0, str.find(delimiter));
  *value = str.substr(str.find(delimiter) + 1, str.length());
}

template <typename K, typename V>
bool SkipList<K, V>::is_valid_string(const std::string &str) {
  if (str.empty()) {
    return false;
  }
  if (str.find(delimiter) == std::string::npos) {
    return false;
  }
  return true;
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

template <typename K, typename V>
void SkipListDump<K, V>::insert(const Node<K, V> &node) {
  keyDumpVt_.emplace_back(node.get_key());
  valDumpVt_.emplace_back(node.get_value());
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
  if (_file_writer.is_open()) {
    _file_writer.close();
  }
  if (_file_reader.is_open()) {
    _file_reader.close();
  }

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
