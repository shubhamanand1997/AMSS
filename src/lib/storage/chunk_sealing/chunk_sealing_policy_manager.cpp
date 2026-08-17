#include "storage/chunk_sealing/chunk_sealing_policy_manager.hpp"

namespace hyrise {

ChunkSealingPolicyManager& ChunkSealingPolicyManager::instance() {
  static ChunkSealingPolicyManager manager;
  return manager;
}

ChunkSealingPolicy& ChunkSealingPolicyManager::policy() {
  return _policy;
}

}  // namespace hyrise
