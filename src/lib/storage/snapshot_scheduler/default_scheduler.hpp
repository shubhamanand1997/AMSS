#pragma once

#include "storage/snapshot_scheduler/scheduler.hpp"


namespace hyrise {


class DefaultScheduler : public Scheduler {

 public:

  bool should_seal(
      const Table&,
      ChunkID
  ) override {

      return false;

  }

};


}
