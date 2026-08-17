#pragma once

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

/*
 * Computes how long the current mutable chunk
 * has remained open.
 */
class StalenessTracker {
 public:
  void update(ActiveChunkSnapshot& snapshot) const;
};

}  // namespace hyrise
