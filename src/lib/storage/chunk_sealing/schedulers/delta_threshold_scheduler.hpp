#pragma once

#include "storage/chunk_sealing/scheduler.hpp"

namespace hyrise {

/*
 * Baseline scheduler that seals a chunk
 * once its fill ratio reaches a fixed threshold.
 */
class DeltaThresholdScheduler : public Scheduler {
 public:
  bool should_seal(const ActiveChunkSnapshot& snapshot) const override;
};

}  // namespace hyrise
