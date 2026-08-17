#pragma once

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

class WorkloadTracker {
 public:
  void update(ActiveChunkSnapshot& snapshot) const;
};

}
