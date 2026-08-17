#pragma once

#include "storage/chunk_sealing/chunk_sealing_policy.hpp"

namespace hyrise {

/*
 * Singleton manager that owns the chunk
 * sealing policy used throughout the system.
 */
class ChunkSealingPolicyManager {
 public:
  static ChunkSealingPolicyManager& instance();

  ChunkSealingPolicy& policy();

 private:
  ChunkSealingPolicyManager() = default;

  ChunkSealingPolicy _policy;
};

}  // namespace hyrise
