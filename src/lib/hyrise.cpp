#include "hyrise.hpp"

#include <memory>
#include <memory_resource>
#include <utility>

#include "concurrency/transaction_manager.hpp"
#include "memory/default_memory_resource.hpp"
#include "scheduler/abstract_scheduler.hpp"
#include "scheduler/immediate_execution_scheduler.hpp"
#include "scheduler/topology.hpp"
#include "storage/storage_manager.hpp"
#include "utils/log_manager.hpp"
#include "utils/meta_table_manager.hpp"
#include "utils/plugin_manager.hpp"
#include "utils/settings_manager.hpp"
#include "storage/chunk_sealing/amss2_background_scheduler.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"  
namespace hyrise {

Hyrise::Hyrise() {

  std::pmr::set_default_resource(&DefaultResource::get());

  storage_manager = StorageManager{};
  plugin_manager = PluginManager{};
  transaction_manager = TransactionManager{};
  meta_table_manager = MetaTableManager{};
  settings_manager = SettingsManager{};
  log_manager = LogManager{};
  topology = Topology{};
  _scheduler = std::make_shared<ImmediateExecutionScheduler>();

if (g_scheduler_mode != SchedulerMode::NoMerge) {
    AMSS2BackgroundScheduler::instance().start();
}

}

Hyrise& Hyrise::operator=(Hyrise&& other) noexcept {
  if (this == &other) {
    return *this;
  }

  // It is important to assign these values in the order that the old values of the old instance should be destructed.
  set_scheduler(other.scheduler());
  benchmark_runner = std::move(other.benchmark_runner);
  default_lqp_cache = std::move(other.default_lqp_cache);
  default_pqp_cache = std::move(other.default_pqp_cache);
  topology = std::move(other.topology);
  log_manager = std::move(other.log_manager);
  settings_manager = std::move(other.settings_manager);
  meta_table_manager = std::move(other.meta_table_manager);
  transaction_manager = std::move(other.transaction_manager);
  plugin_manager = std::move(other.plugin_manager);
  storage_manager = std::move(other.storage_manager);

  return *this;
}

void Hyrise::reset() {
  Hyrise::get().scheduler()->finish();
  get() = Hyrise{};
}

const std::shared_ptr<AbstractScheduler>& Hyrise::scheduler() const {
  return _scheduler;
}

bool Hyrise::is_multi_threaded() const {
  return std::dynamic_pointer_cast<ImmediateExecutionScheduler>(_scheduler) == nullptr;
}

void Hyrise::set_scheduler(const std::shared_ptr<AbstractScheduler>& new_scheduler) {
  _scheduler->finish();
  _scheduler = new_scheduler;
  _scheduler->begin();
}

}  // namespace hyrise
