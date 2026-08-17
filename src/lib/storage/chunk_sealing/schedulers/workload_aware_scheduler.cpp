#include "storage/chunk_sealing/schedulers/workload_aware_scheduler.hpp"

namespace hyrise {

bool WorkloadAwareScheduler::should_seal(
    const ActiveChunkSnapshot& snapshot) const {

  constexpr double kHighWorkload = 0.8;
  constexpr double kBusyFillRatio = 0.95;
  constexpr double kNormalFillRatio = 0.90;

  // During heavy workload, allow the chunk to fill more
  // before sealing to reduce sealing frequency.
  if (snapshot.workload_score >= kHighWorkload) {
    return snapshot.fill_ratio >= kBusyFillRatio;
  }

  // Under normal workload, use a lower threshold.
  return snapshot.fill_ratio >= kNormalFillRatio;
}

}  // namespace hyrise
