#pragma once

#include "storage/chunk_sealing/scheduler.hpp"

namespace hyrise {

/*
 * Uses a simple consensus of multiple runtime
 * signals to determine whether a chunk should
 * be sealed.
 */
class ReactiveConsensusScheduler : public Scheduler {
 public:
  bool should_seal(const ActiveChunkSnapshot& snapshot) const override;
};

}  // namespace hyrise
