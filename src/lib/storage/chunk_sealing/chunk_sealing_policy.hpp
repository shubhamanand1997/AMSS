#pragma once

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

class ChunkSealingPolicy {
 public:
  bool should_seal(
      const ActiveChunkSnapshot& snapshot) const;
};

}
