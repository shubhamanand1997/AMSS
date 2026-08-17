#include "storage/chunk_sealing/chunk_sealing_policy.hpp"

namespace hyrise {

bool ChunkSealingPolicy::should_seal(
    const ActiveChunkSnapshot&) const {

  return false;
}

}  // namespace hyrise
