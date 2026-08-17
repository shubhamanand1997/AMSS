#include "storage/chunk_sealing/table_runtime_registry.hpp"

namespace hyrise {


TableRuntimeRegistry& TableRuntimeRegistry::instance() {

  static TableRuntimeRegistry registry;

  return registry;
}



TableRuntimeState&
TableRuntimeRegistry::runtime(Table* table) {


  std::lock_guard<std::mutex> lock(_mutex);


  auto it = _states.find(table);


  if (it == _states.end()) {

    auto [new_it, inserted] =
        _states.emplace(
            table,
            std::make_unique<TableRuntimeState>());

    return *new_it->second;
  }


  return *it->second;
}


} // namespace hyrise
