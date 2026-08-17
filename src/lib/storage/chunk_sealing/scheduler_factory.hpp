#pragma once

#include <memory>

#include "storage/chunk_sealing/scheduler.hpp"
#include "storage/chunk_sealing/scheduler_mode.hpp"

namespace hyrise {

/*
 * Creates scheduler instances based on the
 * selected scheduling mode.
 */
class SchedulerFactory {
 public:
  static std::unique_ptr<Scheduler> create(SchedulerMode mode);
};

}  // namespace hyrise
