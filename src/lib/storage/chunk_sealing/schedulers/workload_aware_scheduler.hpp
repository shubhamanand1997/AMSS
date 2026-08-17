#pragma once

#include "storage/chunk_sealing/scheduler.hpp"

namespace hyrise {

/*
 * Adapts chunk sealing based on the
 * current workload intensity.
 */
class WorkloadAwareScheduler : public Scheduler {
 public:
  bool should_seal(const ActiveChunkSnapshot& snapshot) const override;
};

}  // namespace hyrise
