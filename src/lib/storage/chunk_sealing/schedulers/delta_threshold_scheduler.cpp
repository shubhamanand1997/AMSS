#include "storage/chunk_sealing/schedulers/delta_threshold_scheduler.hpp"

namespace hyrise {

bool DeltaThresholdScheduler::should_seal(
    const ActiveChunkSnapshot& snapshot) const {

  constexpr double kFillThreshold = 0.90;

  return snapshot.fill_ratio >= kFillThreshold;
}

}  // namespace hyrise
