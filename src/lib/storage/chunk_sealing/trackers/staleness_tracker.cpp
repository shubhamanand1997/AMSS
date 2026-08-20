#include "storage/chunk_sealing/trackers/staleness_tracker.hpp"
#include "storage/chunk_sealing/table_runtime_state.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include <algorithm>
#include <chrono>
#include <iostream>

namespace hyrise {

void StalenessTracker::update(
        ActiveChunkSnapshot& snapshot) const {

  if (!snapshot.runtime) {
    snapshot.staleness = 0.0;
    return;
  }

  // S_t = mutable_chunks / total_chunks
  // Independent from fill — different signal entirely
  if (snapshot.chunk_count == 0) {
    snapshot.staleness = 0.0;
    return;
  }

  snapshot.staleness = std::clamp(
      static_cast<double>(snapshot.mutable_chunks) /
      static_cast<double>(snapshot.chunk_count),
      0.0, 1.0);

  snapshot.runtime->staleness = snapshot.staleness;
  snapshot.runtime->staleness_history
      .push_back(snapshot.staleness);

  if (snapshot.runtime->staleness_history.size() >
          TableRuntimeState::history_window)
    snapshot.runtime->staleness_history.pop_front();

if (g_amss2_verbose) {
    std::cout << "[Staleness] mutable=" << snapshot.mutable_chunks
              << " total="   << snapshot.chunk_count
              << " staleness=" << snapshot.staleness << "\n";
}
}
}  // namespace hyrise
