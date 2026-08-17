#pragma once

#include <memory>

#include "storage/snapshot_scheduler/scheduler.hpp"

namespace hyrise {


class SchedulerFactory {

 public:

  static std::unique_ptr<Scheduler> create();

};


}
