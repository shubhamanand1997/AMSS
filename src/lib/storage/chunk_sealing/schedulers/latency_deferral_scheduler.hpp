#pragma once

#include "storage/chunk_sealing/scheduler.hpp"

namespace hyrise {

/*
 * Delays chunk sealing when system latency
 * is high and the chunk is not yet full.
 */
class LatencyDeferralScheduler : public Scheduler {
 public:
  bool should_seal(const ActiveChunkSnapshot& snapshot) const override;
};

}  // namespace hyrise
