#include "storage/chunk_sealing/schedulers/latency_deferral_scheduler.hpp"

namespace hyrise {

bool LatencyDeferralScheduler::should_seal(
    const ActiveChunkSnapshot& snapshot) const {

  constexpr double kHighLatency = 10.0;   // ms
  constexpr double kFullRatio = 0.98;

  // If latency is high, wait until the chunk is almost full.
  if (snapshot.latency_jitter > kHighLatency) {
    return snapshot.fill_ratio >= kFullRatio;
  }

  // Otherwise, seal when the chunk is full.
  return snapshot.row_count >= snapshot.target_chunk_size;
}

}  // namespace hyrise
