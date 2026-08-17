#include "storage/chunk_sealing/schedulers/reactive_consensus_scheduler.hpp"

namespace hyrise {

bool ReactiveConsensusScheduler::should_seal(
    const ActiveChunkSnapshot& snapshot) const {

  int votes = 0;

  // Signal 1: Chunk is nearly full.
  if (snapshot.fill_ratio >= 0.90) {
    ++votes;
  }

  // Signal 2: Staleness is high.
  if (snapshot.staleness >= 1.0) {
    ++votes;
  }

  // Signal 3: Workload is high.
  if (snapshot.workload_score >= 0.80) {
    ++votes;
  }

  // Seal if at least two signals agree.
  return votes >= 2;
}

}  // namespace hyrise
