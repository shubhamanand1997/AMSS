#include "storage/chunk_sealing/trackers/workload_tracker.hpp"

#include <algorithm>

namespace hyrise {

void WorkloadTracker::update(
        ActiveChunkSnapshot& snapshot) const {

  // mutable_ratio: how much of table needs merging
  const double mutable_ratio =
      snapshot.chunk_count == 0 ? 0.0 :
      static_cast<double>(snapshot.mutable_chunks) /
      static_cast<double>(snapshot.chunk_count);

  // chunk_pressure: table scale indicator
  const double chunk_pressure = std::min(
      static_cast<double>(snapshot.chunk_count) / 50.0,
      1.0);

  // immutable_ratio: compression progress
  const double immutable_ratio =
      snapshot.chunk_count == 0 ? 0.0 :
      static_cast<double>(snapshot.immutable_chunks) /
      static_cast<double>(snapshot.chunk_count);

  snapshot.workload_score = std::clamp(
      0.50 * mutable_ratio   +   // main pressure signal
      0.30 * chunk_pressure  +   // scale pressure
      0.20 * (1.0 - immutable_ratio), // compression debt
      0.0, 1.0);
}
}
