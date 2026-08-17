#pragma once

#include <memory>

#include "storage/snapshot_scheduler/scheduler.hpp"

namespace hyrise {

class GlobalSystemState {

 public:

  static GlobalSystemState& instance() {
    static GlobalSystemState state;
    return state;
  }


  void set_scheduler(std::unique_ptr<Scheduler> scheduler) {
    _scheduler = std::move(scheduler);
  }


  Scheduler& scheduler() {
    return *_scheduler;
  }


 private:

  GlobalSystemState() = default;

  std::unique_ptr<Scheduler> _scheduler;

};

}
