#pragma once

#include <memory>
#include <mutex>
#include <unordered_map>

#include "storage/chunk_sealing/table_runtime_state.hpp"

namespace hyrise {

class Table;


class TableRuntimeRegistry {
 public:

  static TableRuntimeRegistry& instance();

  TableRuntimeState& runtime(Table* table);


 private:

  TableRuntimeRegistry() = default;


  std::unordered_map<Table*, std::unique_ptr<TableRuntimeState>> _states;

  std::mutex _mutex;
};


} // namespace hyrise
